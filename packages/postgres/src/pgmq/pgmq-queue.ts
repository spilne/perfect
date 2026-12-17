// ---------------------------------------------------------------------------
// PgmqQueue<T> — high-level typed queue implementing core connect contracts
// Streamable + Sinkable + Acknowledgeable
//
// Ported from promin (Effect-TS StreamPipeline → perfect Stream): the
// spaced-schedule poll loops became pollStream (sleep only after an empty
// batch); database and schema failures remain in the Stream effect channel.
// ---------------------------------------------------------------------------

import {
  sleep,
  suspend,
  fromPromise,
  succeed,
  type Eff,
  type Throws,
  type Transactor,
  type Tx,
} from "@spilne/perfect-core";
import { Stream, type SchemaParser } from "@spilne/perfect-core/stream";
import {
  workerInteger,
  workerInterval,
  JsonCodec,
  queueWorker,
} from "@spilne/perfect-core/connect";
import type {
  Streamable,
  Sinkable,
  Acknowledgeable,
  Codec,
  ConsumerGroup,
  TransactionalEnvelope,
  TransactionalSinkable,
} from "@spilne/perfect-core/connect";
import type { DrizzleDb } from "../lib/drizzle-db.js";
import type { PgTx } from "../lib/pg-transactor.js";
import { pollStream } from "../lib/poll-stream.js";
import { PostgresError, toPostgresError } from "../lib/postgres-error.js";
import type { ReadMode, AckMode, PgmqRecord } from "./types.js";
import * as pgmq from "./pgmq.js";

// Stands in for a message that failed its schema and was handled (skipped,
// sent to the DLQ). Filtered out before values reach the consumer.
const SKIPPED: unique symbol = Symbol("pgmq/skipped");

// ---------------------------------------------------------------------------
// Schema errors
// ---------------------------------------------------------------------------

/**
 * What to do when a read message fails schema validation.
 *
 * - `"throw"` (default) — let the error propagate; the consumer stream
 *   fails. Safest default for initial rollout: loud failures beat silent
 *   bad data. The poison message is NOT deleted — operator must intervene.
 * - `"skip"` — log (TODO once we have a hook), delete the bad message
 *   from the queue so it doesn't re-appear, and continue. Use when bad
 *   messages are acceptable losses (e.g. observability pipelines).
 * - `"dlq"` — publish the raw message to `{queue}_dlq` for inspection,
 *   then delete the original. The DLQ is auto-created on first use.
 */
export type PgmqOnSchemaError = "throw" | "skip" | "dlq";

/**
 * Thrown from the subscribe stream when `onSchemaError: "throw"` and a
 * message fails validation. Carries the original payload + the schema's
 * error so the operator can reproduce locally.
 */
export class PgmqSchemaValidationError extends Error {
  readonly _tag = "PgmqSchemaValidationError";
  constructor(
    readonly queueName: string,
    readonly msgId: number,
    readonly raw: unknown,
    readonly schemaError: unknown,
  ) {
    super(
      `PgmqQueue "${queueName}": message ${msgId} failed schema validation. ` +
        `Set onSchemaError to "skip" or "dlq" to handle invalid messages without ` +
        `killing the consumer.`,
    );
  }
}

export type PgmqQueueError = PostgresError | PgmqSchemaValidationError;

function toPgmqQueueError(operation: string, cause: unknown): PgmqQueueError {
  return cause instanceof PgmqSchemaValidationError ? cause : toPostgresError(operation, cause);
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

interface PgmqQueueReadOptions {
  group?: ConsumerGroup;
  readMode?: ReadMode;
  pollIntervalMs?: number;
  ackMode?: AckMode;
}

export interface PgmqQueueConfig<T> {
  /** Drizzle database instance. */
  db: DrizzleDb;
  /** Queue name. */
  queue: string;
  /** Codec for message serialization. Default: JsonCodec. */
  codec?: Codec<T>;
  /** Default visibility timeout in seconds. Default: 30. */
  defaultVt?: number;
  /** Default read batch size. Default: 10. */
  defaultQty?: number;
  /** Default poll interval in ms (client-side). Default: 1000. */
  defaultPollIntervalMs?: number;
  /** Default ack mode. Default: "delete". */
  defaultAckMode?: AckMode;
  /** Enable per-group FIFO defaults and create the recommended FIFO index. */
  fifo?: boolean;
  /**
   * Optional runtime schema validator for consumed messages. Zod, Valibot,
   * and ArkType all satisfy `SchemaParser<T>` out of the box. Applied AFTER
   * codec decode; catches silent producer-side drift (right JSON shape
   * after JSON.parse, wrong fields after validation).
   *
   * Skip if `T` is self-describing enough for you (e.g. you own both
   * producer + consumer and trust the types). Required if you're reading
   * messages published by another service.
   */
  schema?: SchemaParser<T>;
  /**
   * How to handle messages that fail `schema.safeParse`. Ignored when
   * `schema` is unset. Default: `"throw"` — loud failures are the right
   * default for schema drift; silent drops hide bugs.
   */
  onSchemaError?: PgmqOnSchemaError;
}

export interface PgmqWorkerOptions {
  /** Renew at half the visibility timeout, or specify a shorter interval in ms. */
  readonly autoRenew?: boolean | { intervalMs: number };
  readonly concurrency?: number;
  readonly visibilityTimeoutSeconds?: number;
  readonly pollIntervalMs?: number;
  readonly ackMode?: AckMode;
}

export type PgmqMetadata = Pick<PgmqRecord, "msgId" | "readCt" | "enqueuedAt" | "headers"> & {
  readonly topic: string;
  readonly partition: 0;
  readonly offset: string;
};

export interface PgmqEnvelope<T> extends TransactionalEnvelope<
  T,
  Throws<PgmqQueueError>,
  DrizzleDb
> {
  readonly metadata: PgmqMetadata;
  extendVisibility(vtSeconds: number): Eff<void, Throws<PgmqQueueError>>;
}

// ---------------------------------------------------------------------------
// PgmqQueue
// ---------------------------------------------------------------------------

export class PgmqQueue<T>
  implements
    Streamable<T, Throws<PgmqQueueError>>,
    Sinkable<T, Throws<PgmqQueueError>>,
    TransactionalSinkable<T, Throws<PgmqQueueError>, DrizzleDb>,
    Acknowledgeable<T, Throws<PgmqQueueError>>
{
  readonly codec: Codec<T>;
  readonly transactionDomain: object;
  private readonly db: DrizzleDb;
  readonly queue: string;
  private readonly defaultVt: number;
  private readonly defaultQty: number;
  private readonly defaultPollIntervalMs: number;
  private readonly defaultAckMode: AckMode;
  private readonly fifo: boolean;
  private readonly schema?: SchemaParser<T>;
  private readonly onSchemaError: PgmqOnSchemaError;
  /** Lazy-init flag — DLQ queue is created the first time a message is routed there. */
  private dlqEnsured = false;

  private constructor(config: PgmqQueueConfig<T>) {
    this.db = config.db;
    this.transactionDomain = config.db;
    this.queue = config.queue;
    this.codec = config.codec ?? (JsonCodec as Codec<T>);
    this.defaultVt = workerInteger("defaultVt", config.defaultVt ?? 30, { max: 2147483647 });
    this.defaultQty = workerInteger("defaultQty", config.defaultQty ?? 10, { max: 2147483647 });
    this.defaultPollIntervalMs = workerInterval(
      "defaultPollIntervalMs",
      config.defaultPollIntervalMs ?? 1000,
      0,
    );
    this.defaultAckMode = config.defaultAckMode ?? "delete";
    this.fifo = config.fifo ?? false;
    this.schema = config.schema;
    this.onSchemaError = config.onSchemaError ?? "throw";
  }

  /** Name of the auto-managed dead-letter queue for this PgmqQueue. */
  get dlqName(): string {
    return `${this.queue}_dlq`;
  }

  /**
   * Decode + validate a message. Returns a result carrying the validated
   * value on success or a tagged failure that the caller dispatches via
   * `onSchemaError`.
   */
  private decodeAndValidate(raw: unknown): { ok: true; value: T } | { ok: false; error: unknown } {
    try {
      const decoded = this.codec.decode(raw);
      if (!this.schema) return { ok: true, value: decoded };
      const result = this.schema.safeParse(decoded);
      if (result.success) return { ok: true, value: result.data };
      return { ok: false, error: result.error };
    } catch (error) {
      return { ok: false, error };
    }
  }

  /**
   * Route a failed message per `onSchemaError`. Throws when the policy is
   * `"throw"`. Performs all side effects (DLQ publish, original delete)
   * before returning.
   */
  private async handleSchemaError(params: {
    msgId: number;
    rawMessage: unknown;
    error: unknown;
    // When true (read/manual-ack path), we still own the lock — the
    // caller needs us to delete the original so it doesn't retry. When
    // false (pop/auto-ack path), the message is already gone.
    deleteOriginal: boolean;
  }): Promise<void> {
    const { msgId, rawMessage, error, deleteOriginal } = params;
    if (this.onSchemaError === "throw") {
      throw new PgmqSchemaValidationError(this.queue, msgId, rawMessage, error);
    }
    if (this.onSchemaError === "dlq") {
      if (!this.dlqEnsured) {
        await pgmq.createQueue(this.db, this.dlqName);
        this.dlqEnsured = true;
      }
      await pgmq.send(this.db, this.dlqName, { data: rawMessage });
    }
    if (deleteOriginal) {
      await pgmq.deleteMessage(this.db, this.queue, msgId);
    }
  }

  /**
   * Create a PgmqQueue and ensure the underlying pgmq queue exists.
   *
   * @example
   * ```ts
   * const jobQueue = await PgmqQueue.create<{ userId: string }>(db, "onboard-jobs");
   * ```
   */
  static async create<T>(
    db: DrizzleDb,
    queue: string,
    config?: Omit<PgmqQueueConfig<T>, "db" | "queue">,
  ): Promise<PgmqQueue<T>> {
    await pgmq.createQueue(db, queue);
    if (config?.fifo) await pgmq.createFifoIndex(db, queue);
    return new PgmqQueue({ db, queue, ...config });
  }

  /**
   * Wrap an existing pgmq queue (assumes it already exists).
   */
  static wrap<T>(config: PgmqQueueConfig<T>): PgmqQueue<T> {
    return new PgmqQueue(config);
  }

  // ---------------------------------------------------------------------------
  // Sinkable<T> — publish messages
  // ---------------------------------------------------------------------------

  publish(
    value: T,
    params?: { delay?: number; headers?: Record<string, string>; group?: string },
  ): Eff<void, Throws<PgmqQueueError>> {
    return fromPromise(
      async () => {
        const headers =
          params?.group === undefined
            ? params?.headers
            : { ...params.headers, "x-pgmq-group": params.group };
        await pgmq.send(this.db, this.queue, {
          data: this.codec.encode(value),
          delay: params?.delay,
          headers,
        });
      },
      (cause) => toPgmqQueueError("pgmq.publish", cause),
    );
  }

  /** Publish inside an open transaction: the message is sent only if it commits. */
  publishIn<K extends string>(
    transactor: Transactor<K, PgTx, Throws<PostgresError>>,
    value: T,
  ): Eff<void, Tx<K, PgTx> | Throws<PgmqQueueError>> {
    return transactor.withHandle(({ db }) =>
      fromPromise(
        async () => {
          await pgmq.send(db, this.queue, { data: this.codec.encode(value) });
        },
        (cause) => toPgmqQueueError("pgmq.publishIn", cause),
      ),
    );
  }

  async publishInTransaction(transaction: DrizzleDb, value: T): Promise<void> {
    await pgmq.send(transaction, this.queue, { data: this.codec.encode(value) });
  }

  async publishBatch(
    values: T[],
    params?: { delay?: number; groupBy?: (value: T) => string },
  ): Promise<number[]> {
    return pgmq.sendBatch(
      this.db,
      this.queue,
      values.map((value) => ({
        data: this.codec.encode(value),
        delay: params?.delay,
        headers: params?.groupBy ? { "x-pgmq-group": params.groupBy(value) } : undefined,
      })),
    );
  }

  // ---------------------------------------------------------------------------
  // Streamable<T> — subscribe to messages (auto-ack via pop)
  // ---------------------------------------------------------------------------

  subscribe(_params?: { group?: ConsumerGroup }): Stream<T, Throws<PgmqQueueError>> {
    return pollStream(
      () => pgmq.pop<unknown>(this.db, this.queue, this.defaultQty),
      this.defaultPollIntervalMs,
      "pgmq.pop",
    )
      .evalMap((record): Eff<T | typeof SKIPPED, Throws<PgmqQueueError>> => {
        const res = this.decodeAndValidate(record.message);
        if (res.ok) return succeed(res.value);
        // pop() already removed the message — no delete needed.
        return fromPromise(
          () =>
            this.handleSchemaError({
              msgId: record.msgId,
              rawMessage: record.message,
              error: res.error,
              deleteOriginal: false,
            }),
          (cause) => toPgmqQueueError("pgmq.decode", cause),
        ).map(() => SKIPPED);
      })
      .filter((value): value is T => value !== SKIPPED);
  }

  // ---------------------------------------------------------------------------
  // Acknowledgeable<T> — subscribe with manual ack/nack
  // ---------------------------------------------------------------------------

  worker(options: PgmqWorkerOptions = {}) {
    const concurrency = options.concurrency ?? 1;
    const vt = options.visibilityTimeoutSeconds ?? this.defaultVt;
    const pollIntervalMs = options.pollIntervalMs ?? this.defaultPollIntervalMs;
    workerInteger("visibilityTimeoutSeconds", vt, { max: 2147483647 });
    workerInterval("pollIntervalMs", pollIntervalMs, 0);
    const interval =
      typeof options.autoRenew === "object" ? options.autoRenew.intervalMs : vt * 500;
    if (
      options.autoRenew &&
      (!Number.isSafeInteger(interval) ||
        interval < 1 ||
        interval >= vt * 1000 ||
        interval > 2147483647)
    )
      throw new RangeError("Renewal interval must be positive and shorter than visibility");
    const renew = (delivery: PgmqEnvelope<T>): Eff<never, Throws<PgmqQueueError>> => {
      const loop: Eff<never, Throws<PgmqQueueError>> = suspend(() =>
        sleep(interval)
          .flatMap(() => delivery.extendVisibility(vt).uninterruptible())
          .flatMap(() => loop),
      );
      return loop;
    };
    return queueWorker({
      renew: options.autoRenew ? renew : undefined,
      depth: async () => {
        const { queueLength, oldestMsgAgeSec } = await this.metrics();
        return {
          backlog: queueLength,
          oldestAgeMs: oldestMsgAgeSec === null ? null : oldestMsgAgeSec * 1000,
        };
      },
      concurrency,
      source: (slots) =>
        this.subscribeAck({
          readMode: { _tag: this.fifo ? "grouped-head" : "standard", vt, qty: slots },
          pollIntervalMs,
          ackMode: options.ackMode,
        }),
      context: ({ metadata, extendVisibility }) => ({ ...metadata, extendVisibility }),
    });
  }

  records(options?: PgmqQueueReadOptions) {
    return this.subscribeAck(options);
  }

  subscribeAck(params?: PgmqQueueReadOptions): Stream<PgmqEnvelope<T>, Throws<PgmqQueueError>> {
    const db = this.db;
    const queue = this.queue;
    const pollMs = params?.pollIntervalMs ?? this.defaultPollIntervalMs;
    const ackMode = params?.ackMode ?? this.defaultAckMode;
    const readMode: ReadMode =
      params?.readMode ??
      (this.fifo
        ? { _tag: "grouped-head", vt: this.defaultVt, qty: this.defaultQty }
        : { _tag: "standard", vt: this.defaultVt, qty: this.defaultQty });

    const ack = async (target: DrizzleDb, msgId: number): Promise<void> => {
      const acknowledged =
        ackMode === "archive"
          ? await pgmq.archive(target, queue, msgId)
          : await pgmq.deleteMessage(target, queue, msgId);
      if (!acknowledged) throw new Error("PGMQ could not acknowledge message " + msgId);
    };

    const setVisibility = async (id: number, seconds: number) => {
      const updated = await pgmq.setVt(db, queue, id, seconds);
      if (!updated || updated.msgId !== id)
        throw new Error("PGMQ could not update visibility for message " + id);
    };

    const envelopeFor = (record: PgmqRecord<unknown>, value: T): PgmqEnvelope<T> => ({
      value,
      transactionDomain: this.transactionDomain,
      ack: () =>
        fromPromise(
          () => ack(db, record.msgId),
          (cause) => toPgmqQueueError("pgmq.ack", cause),
        ),
      ackInTransaction: (transaction) => ack(transaction, record.msgId),
      nack: () =>
        fromPromise(
          () => setVisibility(record.msgId, 1),
          (cause) => toPgmqQueueError("pgmq.nack", cause),
        ),
      extendVisibility: (vtSeconds) =>
        fromPromise(
          () => setVisibility(record.msgId, vtSeconds),
          (cause) => toPgmqQueueError("pgmq.extendVisibility", cause),
        ),
      metadata: {
        topic: queue,
        partition: 0,
        offset: String(record.msgId),
        msgId: record.msgId,
        readCt: record.readCt,
        enqueuedAt: record.enqueuedAt,
        headers: record.headers,
      },
    });

    return pollStream(() => pgmq.read<unknown>(db, queue, readMode), pollMs, "pgmq.read")
      .evalMap((record): Eff<PgmqEnvelope<T> | typeof SKIPPED, Throws<PgmqQueueError>> => {
        const res = this.decodeAndValidate(record.message);
        if (res.ok) return succeed(envelopeFor(record, res.value));
        // read() kept the message in the queue (locked via vt) — we delete
        // it ourselves for skip/dlq so it doesn't retry after vt expires.
        // For "throw", leave the lock to expire naturally (the error
        // surfaces again on retry, which is the point).
        return fromPromise(
          () =>
            this.handleSchemaError({
              msgId: record.msgId,
              rawMessage: record.message,
              error: res.error,
              deleteOriginal: true,
            }),
          (cause) => toPgmqQueueError("pgmq.decode", cause),
        ).map(() => SKIPPED);
      })
      .filter((envelope): envelope is PgmqEnvelope<T> => envelope !== SKIPPED);
  }

  // ---------------------------------------------------------------------------
  // Queue management
  // ---------------------------------------------------------------------------

  async purge(): Promise<number> {
    return pgmq.purgeQueue(this.db, this.queue);
  }

  async drop(): Promise<boolean> {
    return pgmq.dropQueue(this.db, this.queue);
  }

  async metrics(): Promise<{
    queueName: string;
    queueLength: number;
    newestMsgAgeSec: number | null;
    oldestMsgAgeSec: number | null;
    totalMessages: number;
  }> {
    return pgmq.metrics(this.db, this.queue);
  }

  async enableNotify(throttleIntervalMs?: number): Promise<void> {
    await pgmq.enableNotify(this.db, this.queue, throttleIntervalMs);
  }

  async disableNotify(): Promise<void> {
    await pgmq.disableNotify(this.db, this.queue);
  }
}
