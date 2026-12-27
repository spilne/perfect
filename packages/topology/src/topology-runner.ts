import {
  Transactor,
  uninterruptible,
  TaggedError,
  App,
  failCause,
  type Eff,
  type Fiber,
  type Throws,
  Cause,
  Exit,
  fail,
  all,
  awaitFiber,
  forkDaemon,
  tryPromise,
  join,
  Queue,
  runExit,
  succeed,
  suspend,
  sync,
} from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import {
  CheckpointName,
  InMemoryPartitionedState,
  InMemoryState,
  committedSourceIds,
  Partition,
  SourceRecordId,
  StageId,
  StateCheckpointId,
  TopologyId,
  TopologyInstanceId,
  isManagedAcknowledgeable,
  isTransactionalEnvelope,
  isTransactionalPartitionedStateBackend,
  isTransactionalSinkable,
  type Acknowledgeable,
  type Envelope,
  type PartitionedStateBackend,
  type PartitionStateCommit,
  type PartitionStateSnapshot,
  type Sinkable,
  type StateMutation,
  type StatePartitionLease,
  type StatePartitionScope,
  type Streamable,
  type TransactionalPartitionedStateBackend,
  type TransactionalSinkable,
} from "@spilne/perfect-core/connect";
import type { StateBackend } from "./state-backend.js";
import { BuiltTopology } from "./stream-topology.js";
import { WindowManager } from "./window-manager.js";
import { JoinBuffer } from "./join-buffer.js";
import { PartitionLifecycle, type PartitionContext } from "./partition-lifecycle.js";
import type {
  DeadLetter,
  TopologyConfig,
  TopologyHandle,
  TopologyMetrics,
  TopologyNode,
  SinkNode,
} from "./types.js";

export class TopologyLifecycleError extends TaggedError("TopologyLifecycleError")<{
  operation: "start" | "shutdown";
  cause: unknown;
}>() {}

export class TopologyRunner {
  /** Run the scoped topology until completion or cancellation. Propagate branch failures. */
  static app(topology: BuiltTopology, config: TopologyConfig) {
    return App.instrumented((_signal, register) =>
      TopologyRunner.scoped(topology, config).use((handle) => {
        register?.(() => ({ kind: "topology", ...handle.metrics() }));
        return tryPromise(
          () => handle.awaitExit(),
          (cause) => cause,
        ).flatMap((exits) => {
          const failed =
            exits.find((exit) => exit._tag === "Failure" && !Cause.isInterruptedOnly(exit.cause)) ??
            exits.find((exit) => exit._tag === "Failure");
          return failed?._tag === "Failure" ? failCause(failed.cause) : succeed(undefined);
        });
      }),
    );
  }
  static scoped(
    topology: BuiltTopology,
    config: TopologyConfig,
  ): Eff<TopologyHandle, Throws<TopologyLifecycleError>> {
    return tryPromise(
      () => TopologyRunner.run(topology, config),
      (cause) => new TopologyLifecycleError({ operation: "start", cause }),
    )
      .acquireRelease((handle) =>
        tryPromise(
          () => handle.shutdown(),
          (cause) => new TopologyLifecycleError({ operation: "shutdown", cause }),
        ),
      )
      .uninterruptible();
  }

  static async run(topology: BuiltTopology, config: TopologyConfig): Promise<TopologyHandle> {
    return new TopologyRunnerInstance(topology, config).start();
  }
}

class InsertionOrderSet {
  private readonly set = new Set<string>();
  private readonly order: string[] = [];

  constructor(private readonly maxSize: number) {}

  has(key: string): boolean {
    return this.set.has(key);
  }

  add(key: string): string | undefined {
    if (this.set.has(key)) return undefined;
    this.set.add(key);
    this.order.push(key);
    if (this.set.size <= this.maxSize) return undefined;
    const oldest = this.order.shift()!;
    this.set.delete(oldest);
    return oldest;
  }

  get size(): number {
    return this.set.size;
  }
}

class RateLimiter {
  private tokens: number;
  private lastRefill = Date.now();

  constructor(private readonly maxPerSecond: number) {
    this.tokens = maxPerSecond;
  }

  async acquire(): Promise<void> {
    while (true) {
      const now = Date.now();
      const elapsed = (now - this.lastRefill) / 1000;
      // A rate below 1 still has to be able to save up one whole token.
      const burst = Math.max(1, this.maxPerSecond);
      this.tokens = Math.min(burst, this.tokens + elapsed * this.maxPerSecond);
      this.lastRefill = now;
      if (this.tokens >= 1) {
        this.tokens -= 1;
        return;
      }
      const waitMs = Math.ceil(((1 - this.tokens) / this.maxPerSecond) * 1000);
      await new Promise((resolve) => setTimeout(resolve, waitMs));
    }
  }
}

interface RecordCompletion {
  pending: number;
  readonly context: PartitionContext;
  readonly mutations: Map<string, StateMutation<unknown>>;
  readonly envelope?: Envelope<unknown, unknown>;
  readonly sourceId?: SourceRecordId;
  readonly sourceOffset?: string;
  readonly knownDuplicate: boolean;
  /** This record put its sourceId in the context's inflightSources. */
  readonly tracksSource: boolean;
  readonly outputs: { readonly sink: Sinkable<unknown, unknown>; readonly value: unknown }[];
  /** Set when a step threw on this record and it goes to the dead-letter sink. */
  failure?: { readonly error: unknown };
  /** The dead letter was sent (records branched into several reach the sink more than once). */
  deadLettered?: boolean;
}

interface TopologyRecord {
  readonly value: unknown;
  readonly partition: Partition;
  readonly completion: RecordCompletion;
  readonly skip: boolean;
  /** Explicit event time overrides the source timestamp. */
  readonly eventTime?: number;
  /**
   * A marker sent after the last record of a source that has ended: window
   * steps emit what they still have open. It is skipped by every other step.
   */
  readonly endOfInput?: boolean;
}

/** Finished records of one partition waiting to be committed together. */
class CommitBatch {
  records: RecordCompletion[] = [];
  timer: ReturnType<typeof setTimeout> | undefined;
  // The commit in progress; the next one waits for it.
  committing: Promise<void> = Promise.resolve();
}

/** A window step's working state for one partition. */
class WindowOperatorState {
  /** Newest event time seen in the partition; the watermark follows it. */
  newestEventTime = -Infinity;

  constructor(
    readonly manager: WindowManager<unknown, unknown, unknown>,
    readonly lateness: number,
  ) {}
}

class TopologyRunnerInstance {
  private readonly topologyId: TopologyId;
  private readonly stageId: StageId;
  private readonly instanceId: TopologyInstanceId;
  private readonly leaseMs: number;
  private readonly tx?: Transactor<"topology", unknown, Throws<unknown>>;
  private readonly stateBackend: PartitionedStateBackend<unknown>;
  private readonly legacyStateBackend?: StateBackend<string, unknown>;
  private readonly partitionLifecycle: PartitionLifecycle;
  private readonly operatorIds = new Map<TopologyNode, string>();
  private readonly operatorCounts = new Map<string, number>();
  // Ids of stateful steps without a name (see warnAboutUnnamedSteps).
  private readonly unnamedSteps: string[] = [];

  private running = true;
  private stopping = false;
  private checkpointInterval: ReturnType<typeof setInterval> | null = null;
  private leaseInterval: ReturnType<typeof setInterval> | null = null;
  private readonly stopDrains = new AbortController();
  private drainPromise: Promise<readonly Exit<unknown, void>[]> = Promise.resolve([]);
  private checkpointInFlight: Promise<void> | null = null;
  private checkpointFailure: unknown;
  private readonly closeFailures: unknown[] = [];
  private shutdownPromise: Promise<void> | null = null;
  private checkpointSequence = 0;

  private itemsProcessed = 0;
  // Finished records waiting to be committed together (see ackBatchSize).
  private readonly batches = new WeakMap<PartitionContext, CommitBatch>();
  private readonly batchSize: number;
  private readonly batchWaitMs: number;
  // Which managed sources hold each partition. A join's two sources share a
  // partition's state and lease, so only the last one to give it up releases it.
  private readonly holders = new Map<Partition, Set<object>>();
  // Assignment changes of one partition run one at a time.
  private readonly ownershipChanges = new Map<Partition, Promise<void>>();
  // How many sources the topology reads, and how many have ended.
  private sources = 0;
  private endedSources = 0;
  private lateRecords = 0;
  private deadLetters = 0;
  private readonly metricsStartTime = Date.now();
  private readonly rateLimiter: RateLimiter | null;

  constructor(
    private readonly topology: BuiltTopology,
    private readonly config: TopologyConfig,
  ) {
    validateTopologyConfig(config);
    this.topologyId = config.topologyId ?? TopologyId(config.group);
    this.stageId = config.stageId ?? StageId("stage-0");
    this.instanceId = config.instanceId ?? TopologyInstanceId(crypto.randomUUID());
    this.leaseMs = config.partitionLeaseMs ?? 30_000;
    this.legacyStateBackend = config.stateBackend;
    this.stateBackend =
      config.partitionedStateBackend ??
      (config.stateBackend
        ? new LegacyPartitionedStateBackend(config.stateBackend, config.processedRetentionMs)
        : new InMemoryPartitionedState({ processedRetentionMs: config.processedRetentionMs }));
    if (config.deliveryGuarantee === "exactly-once") {
      const backend = this.stateBackend;
      if (!isTransactionalPartitionedStateBackend(backend)) {
        throw new TypeError(
          "exactly-once delivery requires a transactional partitionedStateBackend",
        );
      }
      this.tx = Transactor.fromCallback({
        kind: "topology",
        transaction: (work) => backend.transaction(work),
        onError: (_, cause) => cause,
      });
    }
    this.partitionLifecycle = new PartitionLifecycle({
      topologyId: this.topologyId,
      stageId: this.stageId,
      instanceId: this.instanceId,
      leaseMs: this.leaseMs,
      stateBackend: this.stateBackend,
      nextCheckpointId: () =>
        StateCheckpointId(`${this.instanceId}:revoke:${++this.checkpointSequence}`),
    });
    this.rateLimiter = config.maxItemsPerSecond ? new RateLimiter(config.maxItemsPerSecond) : null;
    this.batchSize = config.ackBatchSize ?? 100;
    this.batchWaitMs = config.ackMaxWaitMs ?? 1_000;
  }

  async start(): Promise<TopologyHandle> {
    if (this.legacyStateBackend) {
      await this.legacyStateBackend.restore({
        name: CheckpointName(`topology:${this.config.group}`),
      });
    }

    const drains: Eff<void, unknown>[] = [];
    if (this.topology.compiled.sinks.length > 0) {
      for (const sink of this.topology.compiled.sinks) {
        let pipeline = this.compile(sink.parent);
        const sinkTarget = sink.sink as Sinkable<unknown, unknown>;
        this.validateSink(sinkTarget);
        const routes = sink.routes;
        for (const route of routes ?? []) this.validateSink(route.sink);
        if (this.config.deadLetter) {
          this.validateSink(this.config.deadLetter as Sinkable<unknown, unknown>);
        }
        if (this.config.maxBufferSize) pipeline = pipeline.buffer(this.config.maxBufferSize);

        drains.push(
          (routes
            ? pipeline.flatMap((record) => this.routeRecord(record, routes))
            : pipeline.evalMap((record) => this.deliverRecord(record, sinkTarget))
          )
            .drain()
            .flatMap(() => this.commitPendingBatches()),
        );
      }
    } else {
      const terminal = this.topology.compiled.nodes[this.topology.compiled.nodes.length - 1]!;
      let pipeline = this.compile(terminal);
      if (this.config.maxBufferSize) pipeline = pipeline.buffer(this.config.maxBufferSize);
      drains.push(
        pipeline
          .evalMap((record) => this.deliverRecord(record))
          .drain()
          .flatMap(() => this.commitPendingBatches()),
      );
    }

    this.warnAboutUnnamedSteps();
    const exits = drains.map((drain) =>
      runExit(drain, { signal: this.stopDrains.signal }).then((exit) => {
        if (!this.stopping && exit._tag === "Failure" && !Cause.isInterruptedOnly(exit.cause)) {
          this.running = false;
          this.stopDrains.abort();
        }
        return exit;
      }),
    );
    this.drainPromise = Promise.all(exits).then((completed) => {
      this.running = false;
      return completed;
    });

    this.leaseInterval = setInterval(
      () => void this.partitionLifecycle.renew().catch((error) => this.failBackground(error)),
      Math.max(1, Math.floor(this.leaseMs / 3)),
    );
    if (this.config.checkpointIntervalMs) {
      this.checkpointInterval = setInterval(
        () => this.startCheckpoint(),
        this.config.checkpointIntervalMs,
      );
    }

    return {
      shutdown: () => this.shutdown(),
      awaitExit: () => this.awaitExit(),
      isRunning: () => this.running,
      metrics: () => this.getMetrics(),
    };
  }

  private compile(node: TopologyNode): Stream<TopologyRecord, unknown> {
    switch (node.type) {
      case "source":
        return this.compileSource(node);
      case "map":
        return this.compile(node.parent).map((record) =>
          record.skip
            ? record
            : this.guard(record, () =>
                this.withValue(
                  record,
                  node.timed ? node.fn(record.value, this.timeOf(record)) : node.fn(record.value),
                ),
              ),
        );
      case "filter":
        return this.compile(node.parent).map((record) =>
          record.skip
            ? record
            : this.guard(record, () => (node.fn(record.value) ? record : this.skipped(record))),
        );
      case "mapAsync":
        return this.compile(node.parent).parEvalMap(node.concurrency, (record) =>
          record.skip
            ? succeed(record)
            : tryPromise(
                async () => node.fn(record.value),
                (error) => error,
              )
                .map((value) => this.withValue(record, value))
                .catch((error) =>
                  this.config.deadLetter ? succeed(this.failed(record, error)) : fail(error),
                ),
        );
      case "eventTime":
        return this.compile(node.parent).map((record) => {
          if (record.skip) return record;
          return this.guard(record, () => {
            const eventTime = node.fn(record.value);
            if (!Number.isFinite(eventTime)) {
              throw new TypeError(
                `eventTime() must return milliseconds as a finite number, got ${String(eventTime)}`,
              );
            }
            return { ...record, eventTime };
          });
        });
      case "keyBy":
      case "shuffle":
      case "window":
        return this.compile(node.parent);
      case "aggregate":
        return this.compileAggregate(node);
      case "process":
        return this.compileProcess(node);
      case "dedupe":
        return this.compileDedupe(node);
      case "join":
        return this.compileJoin(node);
      case "sink":
        return this.compile(node.parent);
    }
  }

  private compileSource(node: { source: unknown }): Stream<TopologyRecord, unknown> {
    const source = node.source as Streamable<unknown, unknown> & Acknowledgeable<unknown, unknown>;
    let envelopes: Stream<Envelope<unknown, unknown>, unknown>;

    if (isManagedAcknowledgeable(source)) {
      const subscription = source.subscribeAckManaged({ group: this.config.group });
      // The source is closed only after processing has ended (finished,
      // failed or interrupted). Partitions it gives up then have nothing in
      // flight that can still finish, so their revocation must not wait.
      let closing = false;
      subscription.setPartitionLifecycle({
        assigned: async ({ partitions }) => {
          await Promise.all(
            partitions.map((partition) =>
              this.changeOwnership(partition, async () => {
                const holders = this.holders.get(partition) ?? new Set();
                this.holders.set(partition, holders.add(subscription));
                await this.partitionLifecycle.activate(partition);
              }),
            ),
          );
        },
        revoking: async ({ partitions }) => {
          await Promise.all(
            partitions.map((partition) =>
              this.changeOwnership(partition, async () => {
                const context = this.partitionLifecycle.contexts.get(partition);
                if (context) await this.commitBatch(context);
                const holders = this.holders.get(partition);
                holders?.delete(subscription);
                if (holders?.size) return;
                await this.partitionLifecycle.revoke(partition, {
                  waitForInflight: !closing,
                  // Records that finish during the wait must be committed to count as done.
                  flush: context && (() => this.commitBatch(context)),
                });
              }),
            ),
          );
        },
      });
      envelopes = subscription.stream.onFinalize(
        tryPromise(
          async () => {
            closing = true;
            try {
              await subscription.close();
            } catch (cause) {
              this.closeFailures.push(cause);
              throw cause;
            }
          },
          (error) => error,
        ),
      );
    } else {
      envelopes = source.subscribeAck({ group: this.config.group });
    }

    const managed = isManagedAcknowledgeable(source);
    this.sources += 1;
    return this.prepareRecords(envelopes, managed).concat(
      Stream.suspend(() => Stream.fromArray(this.endOfInputMarkers())),
    );
  }

  private changeOwnership(partition: Partition, change: () => Promise<void>): Promise<void> {
    const previous = this.ownershipChanges.get(partition) ?? Promise.resolve();
    const next = previous.then(change);
    this.ownershipChanges.set(
      partition,
      next.catch(() => {}),
    );
    return next;
  }

  /**
   * Turn envelopes into records, without letting one partition hold up the
   * others.
   *
   * A partition can't be processed until this instance holds its lease. While
   * it takes the lease over (the previous owner may still be finishing, for up
   * to `leaseMs`), that partition's records wait in a backlog of their own and
   * the other partitions' records keep going. When the lease is ours, the
   * backlog follows in order. Each record is checked again then: if the
   * partition was taken away in the meantime, it is dropped without an ack,
   * for the new owner to process.
   */
  private prepareRecords(
    envelopes: Stream<Envelope<unknown, unknown>, unknown>,
    managed: boolean,
  ): Stream<TopologyRecord, unknown> {
    type Item =
      | { readonly record: TopologyRecord }
      | { readonly error: unknown }
      | { readonly end: true };

    const start = Queue.bounded<Item>(64).flatMap((queue) => {
      const backlogs = new Map<Partition, Envelope<unknown, unknown>[]>();
      const waiting = new Set<Fiber<void, never>>();
      const offer = (item: Item) => queue.offer(item).catch(() => succeed(false));

      const emit = (envelope: Envelope<unknown, unknown>): Eff<void, Throws<unknown>> =>
        tryPromise(
          () => this.prepareEnvelope(envelope, managed),
          (error) => error,
        ).flatMap((record) =>
          record ? offer({ record }).map(() => undefined) : succeed(undefined),
        );

      const drainBacklog = (partition: Partition): Eff<void, Throws<unknown>> =>
        suspend(() => {
          const next = backlogs.get(partition)?.shift();
          if (next === undefined) {
            backlogs.delete(partition);
            return succeed(undefined);
          }
          return emit(next).flatMap(() => drainBacklog(partition));
        });

      const handle = (envelope: Envelope<unknown, unknown>): Eff<void, Throws<unknown>> =>
        suspend(() => {
          const partition = partitionOf(envelope);
          const backlog = backlogs.get(partition);
          if (backlog) {
            backlog.push(envelope);
            return succeed(undefined);
          }
          const owned =
            this.partitionLifecycle.owned(partition) ??
            (managed ? undefined : this.partitionLifecycle.activate(partition));
          // Not ours (a managed source just took it away): leave it unacked.
          if (owned === undefined) return succeed(undefined);
          if (!(owned instanceof Promise)) return emit(envelope);
          backlogs.set(partition, [envelope]);
          const waitForLease = tryPromise(
            () => owned,
            (error) => error,
          )
            .flatMap(() => drainBacklog(partition))
            .catch((error) => offer({ error }).map(() => undefined));
          return forkDaemon(waitForLease).map((fiber) => {
            waiting.add(fiber);
          });
        });

      const produce = envelopes
        .forEach(handle)
        // Once the source has ended, the backlogs still have to go out.
        .flatMap(() => all([...waiting].map((fiber) => join(fiber))))
        .flatMap(() => offer({ end: true }))
        .catch((error) => offer({ error }));

      return forkDaemon(produce).map((producer) => ({ queue, producer, waiting }));
    });

    return Stream.bracket(start, ({ producer, waiting }) =>
      suspend(() => {
        producer.interrupt();
        for (const fiber of waiting) fiber.interrupt();
        return awaitFiber(producer).flatMap(() =>
          all([...waiting].map((fiber) => awaitFiber(fiber))),
        );
      }),
    ).flatMap(({ queue }) =>
      Stream.unfoldEffect(undefined, () =>
        queue.take().map((item) => ("end" in item ? null : ([item, undefined] as const))),
      ).flatMap((item) =>
        "error" in item ? Stream.fail(item.error) : Stream.fromArray([item.record]),
      ),
    );
  }

  /**
   * Called when a source has no more records. Once every source of the
   * topology has ended, send one end marker per partition so window steps
   * emit what they still have open. (A source stopped by shutdown or a
   * failure never gets here: it is interrupted, not ended.)
   */
  private endOfInputMarkers(): TopologyRecord[] {
    this.endedSources += 1;
    if (this.endedSources < this.sources) return [];
    return [...this.partitionLifecycle.contexts].map(([partition, context]) => {
      context.inflight += 1;
      return {
        value: undefined,
        partition,
        skip: true,
        endOfInput: true,
        completion: {
          pending: 1,
          context,
          mutations: new Map(),
          knownDuplicate: false,
          tracksSource: false,
          outputs: [],
        },
      };
    });
  }

  private compileProcess(
    node: Extract<TopologyNode, { type: "process" }>,
  ): Stream<TopologyRecord, unknown> {
    const keyFn = this.findKeyBy(node.parent).keyFn;
    const operatorId = this.operatorId(node, "process");
    const legacyKey = `process-map:${operatorId.split(":")[1]}`;
    const migrated = `${operatorId}:migrated`;
    const prefix = `${operatorId}:key:`;
    const touched = `${operatorId}:touched:`;
    const { ttlMs } = node.spec;
    const clock = this.config.stateClock ?? Date.now;

    const migrate = (record: TopologyRecord, legacy: unknown[]) => {
      const { values } = record.completion.context;
      for (const entry of legacy) {
        if (!Array.isArray(entry) || typeof entry[0] !== "string") continue;
        const key = prefix + encodeURIComponent(entry[0]);
        if (!values.has(key)) this.putMutation(record, key, entry[1]);
      }
      // A legacy unpartitioned checkpoint can still exist after deleting its partitioned copy.
      this.deleteMutation(record, legacyKey);
      this.putMutation(record, migrated, true);
    };

    const step = (record: TopologyRecord): TopologyRecord[] => {
      const context = record.completion.context;
      const key = encodeURIComponent(keyFn(record.value));
      const stateKey = prefix + key;
      const legacy = context.values.get(legacyKey);
      if (Array.isArray(legacy) && !context.values.has(migrated)) migrate(record, legacy);

      const remove = (id: string) => {
        this.deleteMutation(record, prefix + id);
        if (context.values.has(touched + id)) this.deleteMutation(record, touched + id);
      };
      let expiry: ProcessExpiry | undefined;
      if (ttlMs !== undefined) {
        const now = clock(record.completion.envelope?.metadata);
        if (!Number.isSafeInteger(now))
          throw new RangeError("stateClock must return integer milliseconds");
        const cached = context.operatorCaches.get(operatorId);
        if (cached instanceof ProcessExpiry) expiry = cached;
        else {
          const entries: [string, number][] = [];
          for (const savedKey of context.values.keys()) {
            if (!savedKey.startsWith(prefix)) continue;
            const id = savedKey.slice(prefix.length);
            const time = context.values.get(touched + id);
            if (typeof time === "number") entries.push([id, time]);
            else {
              entries.push([id, now]);
              this.putMutation(record, touched + id, now);
            }
          }
          expiry = new ProcessExpiry(entries);
          context.operatorCaches.set(operatorId, expiry);
        }
        expiry.expire(now, ttlMs, remove);
      }
      const current = context.values.has(stateKey)
        ? context.values.get(stateKey)
        : node.spec.init();
      const result = node.spec.process(current, record.value);
      if (result.delete) {
        expiry?.forget(key);
        remove(key);
      } else {
        this.putMutation(record, stateKey, result.state);
        if (expiry) this.putMutation(record, touched + key, expiry.refresh(key));
        else if (context.values.has(touched + key)) this.deleteMutation(record, touched + key);
      }
      if (result.emitMany) return this.branch(record, result.emitMany);
      return [
        result.emit === undefined ? this.skipped(record) : this.withValue(record, result.emit),
      ];
    };
    return this.compile(node.parent).flatMap((record) =>
      Stream.fromArray(record.skip ? [record] : this.guardMany(record, () => step(record))),
    );
  }

  private compileAggregate(
    node: Extract<TopologyNode, { type: "aggregate" }>,
  ): Stream<TopologyRecord, unknown> {
    const { window, keyFn } = this.findWindowAndKey(node.parent);
    const lateness = window.allowedLatenessMs ?? 0;
    const operatorId = this.operatorId(node, "window");

    // Each key's windows are saved under their own state entry, so a record
    // only rewrites the keys whose windows changed.
    const windowsEntry = (key: string) => `${operatorId}:windows:${encodeURIComponent(key)}`;
    const windowsPrefix = `${operatorId}:windows:`;
    // The newest event time the partition has seen, saved so that a restart
    // doesn't reopen windows that were already emitted.
    const newestEntry = `${operatorId}:newest-event-time`;
    // Partitions restored from the old single-entry format. Their first
    // record writes every key in the new format, removes the old entry and
    // sets a marker. The marker matters because the old entry can sit where
    // a commit can't delete it (the store's root, for partition 0); after
    // the marker it is ignored, so flushed windows can't come back from it.
    const migrating = new WeakSet<PartitionContext>();
    const migratedMarker = `${operatorId}:windows-migrated`;

    const windowsOf = (context: PartitionContext): WindowOperatorState => {
      let state = context.operatorCaches.get(operatorId) as WindowOperatorState | undefined;
      if (state) return state;
      state = new WindowOperatorState(new WindowManager(window.windowType, node.spec), lateness);
      const legacy = context.values.get(operatorId);
      if (Array.isArray(legacy) && context.values.get(migratedMarker) !== true) {
        // Saved by this step in the old format; read back as written.
        state.manager.restore(legacy as Parameters<typeof state.manager.restore>[0]);
        migrating.add(context);
      }
      for (const [entryKey, saved] of context.values) {
        if (entryKey.startsWith(windowsPrefix) && Array.isArray(saved)) {
          state.manager.restore(saved as Parameters<typeof state.manager.restore>[0]);
        }
      }
      const newest = context.values.get(newestEntry);
      if (typeof newest === "number") state.newestEventTime = newest;
      context.operatorCaches.set(operatorId, state);
      return state;
    };

    const saveChangedWindows = (
      record: TopologyRecord,
      manager: WindowManager<unknown, unknown, unknown>,
    ) => {
      const context = record.completion.context;
      const changed = new Set(manager.takeChangedKeys());
      if (migrating.delete(context)) {
        for (const openKey of manager.keys()) changed.add(openKey);
        this.deleteMutation(record, operatorId);
        this.putMutation(record, migratedMarker, true);
      }
      for (const key of changed) {
        const windows = manager.snapshotKey(key);
        if (windows.length > 0) this.putMutation(record, windowsEntry(key), windows);
        else this.deleteMutation(record, windowsEntry(key));
      }
    };

    return this.compile(node.parent).flatMap((record) => {
      if (record.endOfInput) {
        // No more input: every open window is complete.
        const { manager } = windowsOf(record.completion.context);
        const outputs = manager.flushAll();
        saveChangedWindows(record, manager);
        return Stream.fromArray(this.emitBeforeEnd(record, outputs));
      }
      if (record.skip) return Stream.fromArray([record]);
      return Stream.fromArray(
        this.guardMany(record, () => {
          const state = windowsOf(record.completion.context);
          const time = this.timeOf(record);
          if (state.manager.isLate(time, state.newestEventTime - lateness)) {
            this.lateRecords += 1;
            return [this.skipped(record)];
          }

          state.manager.add(
            keyFn(record.value),
            record.value,
            time,
            state.newestEventTime - lateness,
          );
          if (time > state.newestEventTime) {
            state.newestEventTime = time;
            this.putMutation(record, newestEntry, time);
          }
          // Close the windows of every key, not just this record's, that ended
          // before the watermark.
          const outputs = state.manager.close(state.newestEventTime - lateness);
          saveChangedWindows(record, state.manager);
          return this.branch(record, outputs);
        }),
      );
    });
  }

  private compileDedupe(
    node: Extract<TopologyNode, { type: "dedupe" }>,
  ): Stream<TopologyRecord, unknown> {
    const operatorId = this.operatorId(node, "dedupe");
    const maxSize = this.config.maxDedupeSize ?? 100_000;

    const step = (record: TopologyRecord): TopologyRecord => {
      const context = record.completion.context;
      let seen = context.operatorCaches.get(operatorId) as InsertionOrderSet | undefined;
      if (!seen) {
        seen = new InsertionOrderSet(maxSize);
        const prefix = `${operatorId}:item:`;
        for (const key of context.values.keys()) {
          if (key.startsWith(prefix)) seen.add(decodeURIComponent(key.slice(prefix.length)));
        }
        context.operatorCaches.set(operatorId, seen);
      }

      const key = node.keyFn(record.value);
      if (seen.has(key)) return this.skipped(record);
      const evicted = seen.add(key);
      this.putMutation(record, `${operatorId}:item:${encodeURIComponent(key)}`, true);
      if (evicted !== undefined) {
        this.deleteMutation(record, `${operatorId}:item:${encodeURIComponent(evicted)}`);
      }
      return record;
    };
    return this.compile(node.parent).map((record) =>
      record.skip ? record : this.guard(record, () => step(record)),
    );
  }

  private compileJoin(
    node: Extract<TopologyNode, { type: "join" }>,
  ): Stream<TopologyRecord, unknown> {
    const operatorId = this.operatorId(node, "join");
    // Each key's buffered items are saved under their own state entry.
    const keyPrefix = `${operatorId}:key:`;
    const keyEntry = (key: string) => `${keyPrefix}${encodeURIComponent(key)}`;
    const migrating = new WeakSet<PartitionContext>();
    const leftKeyFn = node.routed ? undefined : this.findKeyBy(node.left).keyFn;
    const rightKeyFn = node.routed ? undefined : this.findKeyBy(node.right).keyFn;

    type Tagged = { record: TopologyRecord; side: "left" | "right"; key: string; ts: number };
    // Skipped records (filtered out, duplicates, the end-of-input marker)
    // pass through untouched: their value may not be a record at all, so the
    // key function must not see it.
    const tag = (record: TopologyRecord, side: Tagged["side"]): Tagged => {
      if (record.skip) return { record, side, key: "", ts: 0 };
      try {
        return {
          record,
          side,
          key: (side === "left" ? leftKeyFn : rightKeyFn)!(record.value),
          ts: this.timeOf(record),
        };
      } catch (error) {
        if (!this.config.deadLetter) throw error;
        return { record: this.failed(record, error), side, key: "", ts: 0 };
      }
    };
    const input = node.routed
      ? this.compile(node.routed).map((record): Tagged => {
          if (record.skip) return tag(record, "left");
          const item = record.value as {
            side: unknown;
            value: unknown;
            timestamp: unknown;
            key: unknown;
          };
          if (
            !item ||
            (item.side !== "left" && item.side !== "right") ||
            typeof item.key !== "string" ||
            typeof item.timestamp !== "number" ||
            !Number.isFinite(item.timestamp)
          )
            throw new TypeError("Invalid distributed join record");
          return {
            record: { ...record, value: item.value, eventTime: item.timestamp },
            side: item.side,
            key: item.key,
            ts: item.timestamp,
          };
        })
      : this.compile(node.left)
          .map((record) => tag(record, "left"))
          .merge(this.compile(node.right).map((record) => tag(record, "right")));

    return input.flatMap((tagged) => {
      const record = tagged.record;
      if (record.skip) return Stream.fromArray([record]);
      return Stream.fromArray(
        this.guardMany(record, () => {
          const context = record.completion.context;
          let buffer = context.operatorCaches.get(operatorId) as
            | JoinBuffer<unknown, unknown>
            | undefined;
          if (!buffer) {
            buffer = new JoinBuffer(node.config.windowMs);
            for (const [entryKey, saved] of context.values) {
              if (entryKey.startsWith(keyPrefix)) {
                buffer.restoreKey(
                  decodeURIComponent(entryKey.slice(keyPrefix.length)),
                  saved as Parameters<JoinBuffer<unknown, unknown>["restoreKey"]>[1],
                );
              }
            }
            // State saved before keys had their own entries: load it, and the
            // first record below saves every key in the new format.
            const legacy = context.values.get(operatorId);
            if (legacy !== undefined) {
              buffer.restore(legacy as Parameters<JoinBuffer<unknown, unknown>["restore"]>[0]);
              migrating.add(context);
            }
            context.operatorCaches.set(operatorId, buffer);
          }
          const outputs =
            tagged.side === "left"
              ? buffer.addLeft(tagged.key, record.value, tagged.ts)
              : buffer.addRight(tagged.key, record.value, tagged.ts);

          // Save only the keys that changed. (Before, every record saved the
          // whole buffer under one entry, so the cost grew with the buffer.)
          const changed = new Set(buffer.takeChangedKeys());
          if (migrating.delete(context)) {
            for (const key of buffer.keys()) changed.add(key);
            this.deleteMutation(record, operatorId);
          }
          for (const key of changed) {
            const saved = buffer.snapshotKey(key);
            if (saved) this.putMutation(record, keyEntry(key), saved);
            else this.deleteMutation(record, keyEntry(key));
          }
          return this.branch(record, outputs as unknown[]);
        }),
      );
    });
  }

  /**
   * Turn a source envelope into a record, or undefined to drop it.
   *
   * A managed source tells us which partitions we own. A record can still
   * arrive for a partition it just took away (it was already fetched). Such a
   * record is dropped without an ack, so the new owner processes it. Taking
   * the partition's lease back here would lock the new owner out.
   */
  private async prepareEnvelope(
    envelope: Envelope<unknown, unknown>,
    managed: boolean,
  ): Promise<TopologyRecord | undefined> {
    const partition = partitionOf(envelope);
    const owned = managed
      ? this.partitionLifecycle.owned(partition)
      : this.partitionLifecycle.activate(partition);
    if (owned === undefined) return undefined;
    const context = await owned;
    // The lease is being given up, so this record is for the next owner.
    if (context.releasing) return undefined;
    const sourceOffset =
      envelope.metadata.offset === undefined ? undefined : String(envelope.metadata.offset);
    const sourceId =
      sourceOffset === undefined
        ? undefined
        : SourceRecordId(
            `${String(envelope.metadata.topic ?? this.topologyId)}:${partition}:${sourceOffset}`,
          );
    // Counted before the duplicate check, so a revocation waits for this record.
    context.inflight += 1;
    let duplicate: boolean;
    try {
      duplicate =
        sourceId !== undefined &&
        (context.inflightSources.has(sourceId) ||
          (await this.stateBackend.isProcessed({ lease: context.lease, sourceId })));
    } catch (error) {
      context.inflight -= 1;
      throw error;
    }
    // Another copy of this record is skipped while this one is in flight. It
    // is still acked: records commit in order, so by the time the copy
    // commits, this one has, and the backend reports the copy as a duplicate.
    const tracksSource = sourceId !== undefined && !duplicate;
    if (tracksSource) context.inflightSources.add(sourceId);

    const raw = envelope.metadata.timestamp;
    const timestamp = typeof raw === "string" && /^\d+$/.test(raw) ? Number(raw) : raw;
    return {
      eventTime:
        typeof timestamp === "number" && Number.isSafeInteger(timestamp) && timestamp >= 0
          ? timestamp
          : undefined,
      value: envelope.value,
      partition,
      skip: duplicate,
      completion: {
        pending: 1,
        context,
        mutations: new Map(),
        envelope,
        sourceId,
        sourceOffset,
        knownDuplicate: duplicate,
        tracksSource,
        outputs: [],
      },
    };
  }

  /**
   * The dead letter to send for a record a step failed on, once per source
   * record (a record that branched reaches the sink more than once).
   */
  private takeDeadLetter(
    record: TopologyRecord,
  ): { readonly sink: Sinkable<unknown, unknown>; readonly value: DeadLetter } | undefined {
    const completion = record.completion;
    const sink = this.config.deadLetter;
    if (!sink || !completion.failure || completion.deadLettered) return undefined;
    completion.deadLettered = true;
    this.deadLetters += 1;
    const { error } = completion.failure;
    const metadata = completion.envelope?.metadata;
    return {
      sink: sink as Sinkable<unknown, unknown>,
      value: {
        value: completion.envelope?.value,
        error:
          error instanceof Error
            ? { name: error.name, message: error.message }
            : { name: "Error", message: String(error) },
        source: {
          topic: metadata?.topic === undefined ? undefined : String(metadata.topic),
          partition: record.partition,
          offset: completion.sourceOffset,
        },
        failedAt: Date.now(),
      },
    };
  }

  private routeRecord(
    record: TopologyRecord,
    routes: NonNullable<SinkNode<unknown>["routes"]>,
  ): Stream<void, unknown> {
    if (record.skip) return Stream.fromEffect(this.deliverRecord(record));
    let targets: typeof routes;
    try {
      targets = routes.filter((route) => !route.when || route.when(record.value));
    } catch (error) {
      if (!this.config.deadLetter) throw error;
      return Stream.fromEffect(this.deliverRecord(this.failed(record, error)));
    }
    if (!targets.length) return Stream.fromEffect(this.deliverRecord(this.skipped(record)));
    record.completion.pending += targets.length - 1;
    return Stream.fromArray(targets).evalMap((route) => this.deliverRecord(record, route.sink));
  }

  private deliverRecord(
    record: TopologyRecord,
    sink?: Sinkable<unknown, unknown>,
  ): Eff<void, unknown> {
    const waitForRate =
      this.rateLimiter && !record.skip && sink
        ? tryPromise(
            () => this.rateLimiter!.acquire(),
            (error) => error,
          )
        : succeed(undefined);

    const deadLetter = this.takeDeadLetter(record);

    if (this.config.deliveryGuarantee === "exactly-once") {
      if (!record.skip && sink) {
        record.completion.outputs.push({ sink, value: record.value });
      }
      // Published in the record's transaction, with its other outputs.
      if (deadLetter) record.completion.outputs.push(deadLetter);
      // maxItemsPerSecond limits outputs here too (it used to be ignored).
      return waitForRate.flatMap(() => this.finishRecord(record, true));
    }

    const publishDeadLetter = deadLetter
      ? deadLetter.sink.publish(deadLetter.value)
      : succeed(undefined);
    const publish = publishDeadLetter.flatMap(() =>
      record.skip || !sink
        ? succeed(undefined)
        : waitForRate.flatMap(() => sink.publish(record.value)),
    );
    // A finalizer, not tapErrorCause: the in-flight count must drop even when
    // the publish is interrupted.
    return publish
      .onExit((exit) =>
        exit._tag === "Success"
          ? succeed(undefined)
          : sync(() => {
              if (record.completion.pending > 0) {
                record.completion.pending = 0;
                this.recordDone(record.completion);
              }
            }),
      )
      .flatMap(() => this.finishRecord(record, false));
  }

  private finishRecord(record: TopologyRecord, exactlyOnce: boolean): Eff<void, unknown> {
    if (record.completion.pending > 1) {
      record.completion.pending -= 1;
      return succeed(undefined);
    }
    record.completion.pending = 0;
    const completion = record.completion;
    // An end marker that had nothing open to flush has nothing to save.
    if (record.endOfInput && completion.mutations.size === 0 && completion.outputs.length === 0) {
      this.recordDone(completion);
      return succeed(undefined);
    }
    if (!exactlyOnce && this.batchSize > 1) return this.addToBatch(completion);
    const checkpointId = StateCheckpointId(`${this.instanceId}:${++this.checkpointSequence}`);

    const commit = exactlyOnce
      ? suspend(() => this.commitExactlyOnce(completion, checkpointId))
      : tryPromise(
          async () => {
            const result = await this.stateBackend.commit({
              lease: completion.context.lease,
              mutations: [...completion.mutations.values()],
              sourceId: completion.sourceId,
              sourceOffset: completion.sourceOffset,
              checkpointId,
            });
            if (result === "fenced") throw new Error("partition state lease was fenced");
          },
          (error) => error,
        ).flatMap(() => completion.envelope?.ack() ?? succeed(undefined));

    return commit
      .map(() => {
        if (completion.sourceOffset !== undefined) {
          completion.context.sourceOffset = completion.sourceOffset;
        }
        // End markers are not source records.
        if (completion.envelope) this.itemsProcessed += 1;
      })
      .ensuring(sync(() => this.recordDone(completion)));
  }

  /** The record is finished (committed, or given up), so it is no longer in flight. */
  private recordDone(completion: RecordCompletion): void {
    completion.context.inflight -= 1;
    if (completion.tracksSource) completion.context.inflightSources.delete(completion.sourceId!);
  }

  // ── Batched commits ────────────────────────────────────────────────

  /**
   * Add a finished record to its partition's batch. A full batch is
   * committed before the next record is taken, so a slow store slows the
   * input down instead of letting batches pile up.
   */
  private addToBatch(completion: RecordCompletion): Eff<void, unknown> {
    const context = completion.context;
    let batch = this.batches.get(context);
    if (!batch) this.batches.set(context, (batch = new CommitBatch()));
    batch.records.push(completion);
    if (batch.records.length >= this.batchSize) {
      return tryPromise(
        () => this.commitBatch(context),
        (error) => error,
      );
    }
    batch.timer ??= setTimeout(
      () => void this.commitBatch(context).catch((error) => this.failBackground(error)),
      this.batchWaitMs,
    );
    return succeed(undefined);
  }

  /** Commit what is in a partition's batch now. Batches of one partition commit in order. */
  private commitBatch(context: PartitionContext): Promise<void> {
    const batch = this.batches.get(context);
    if (!batch) return Promise.resolve();
    clearTimeout(batch.timer);
    batch.timer = undefined;
    const records = batch.records;
    batch.records = [];
    if (records.length > 0) {
      batch.committing = batch.committing.then(() => this.saveBatch(context, records));
    }
    return batch.committing;
  }

  private commitAllBatches(): Promise<void> {
    return Promise.all(
      [...this.partitionLifecycle.contexts.values()].map((context) => this.commitBatch(context)),
    ).then(() => undefined);
  }

  private commitPendingBatches(): Eff<void, unknown> {
    return tryPromise(
      () => this.commitAllBatches(),
      (error) => error,
    );
  }

  /** One commit for the whole batch, then every record's ack, in order. */
  private async saveBatch(context: PartitionContext, records: RecordCompletion[]): Promise<void> {
    try {
      // Only the last change to each key matters.
      const mutations = new Map<string, StateMutation<unknown>>();
      for (const record of records) {
        for (const [key, mutation] of record.mutations) {
          mutations.delete(key);
          mutations.set(key, mutation);
        }
      }
      // Records already known to be duplicates were processed before; they
      // only need their ack.
      const sourceIds = records.flatMap((record) =>
        record.sourceId !== undefined && !record.knownDuplicate ? [record.sourceId] : [],
      );
      const sourceOffset = records.findLast(
        (record) => record.sourceOffset !== undefined,
      )?.sourceOffset;
      const result = await this.stateBackend.commit({
        lease: context.lease,
        mutations: [...mutations.values()],
        sourceIds,
        sourceOffset,
        checkpointId: StateCheckpointId(`${this.instanceId}:${++this.checkpointSequence}`),
      });
      if (result === "fenced") throw new Error("partition state lease was fenced");
      // Duplicates are filtered out before processing, so this means another
      // instance processed the same records, which the lease should prevent.
      if (result === "duplicate") {
        throw new Error("a batch contained a source record that another commit already saved");
      }
      for (const record of records) {
        if (record.envelope) await runOrThrow(record.envelope.ack());
        if (record.sourceOffset !== undefined) context.sourceOffset = record.sourceOffset;
        if (record.envelope) this.itemsProcessed += 1;
      }
    } finally {
      for (const record of records) this.recordDone(record);
    }
  }

  private commitExactlyOnce(
    completion: RecordCompletion,
    checkpointId: StateCheckpointId,
  ): Eff<void, unknown> {
    const backend = this.stateBackend as TransactionalPartitionedStateBackend<unknown, unknown>;
    // An end marker has no source record: its flushed windows are saved and
    // published in one transaction, with nothing to ack.
    const envelope = completion.envelope;
    if (envelope !== undefined) {
      if (!isTransactionalEnvelope(envelope)) {
        throw new TypeError("exactly-once delivery requires transactional source envelopes");
      }
      if (envelope.transactionDomain !== backend.transactionDomain) {
        throw new TypeError("source and state backend do not share a transaction domain");
      }
    }

    const tx = this.tx!;
    // A callback store cannot cancel a query already sent. Wait for it before rollback.
    const store = <A>(operation: (handle: unknown) => Promise<A>) =>
      tx.withHandle((handle) =>
        uninterruptible(
          tryPromise(
            () => operation(handle),
            (cause) => cause,
          ),
        ),
      );
    return tx.transact(function* () {
      const result = yield* store((handle) =>
        backend.commitInTransaction(handle, {
          lease: completion.context.lease,
          mutations: [...completion.mutations.values()],
          sourceId: completion.sourceId,
          sourceOffset: completion.sourceOffset,
          checkpointId,
        }),
      );
      if (result === "fenced") throw new Error("partition state lease was fenced");
      if (result === "duplicate" && !completion.knownDuplicate) {
        throw new Error("source record was concurrently committed by another transaction");
      }
      if (result === "committed") {
        for (const output of completion.outputs) {
          const sink = output.sink as TransactionalSinkable<unknown, unknown, unknown>;
          yield* store((handle) => sink.publishInTransaction(handle, output.value));
        }
      }
      if (envelope !== undefined) yield* store((handle) => envelope.ackInTransaction(handle));
    });
  }

  private validateSink(sink: Sinkable<unknown, unknown>): void {
    if (this.config.deliveryGuarantee !== "exactly-once") return;
    if (!isTransactionalSinkable(sink)) {
      throw new TypeError("exactly-once delivery requires transactional sinks");
    }
    const backend = this.stateBackend as TransactionalPartitionedStateBackend<unknown, unknown>;
    if (sink.transactionDomain !== backend.transactionDomain) {
      throw new TypeError("sink and state backend do not share a transaction domain");
    }
  }

  private checkpointAllState(): Promise<void> {
    return (async () => {
      for (const context of this.partitionLifecycle.contexts.values()) {
        const result = await this.stateBackend.commit({
          lease: context.lease,
          mutations: [],
          sourceOffset: context.sourceOffset,
          checkpointId: StateCheckpointId(
            `${this.instanceId}:checkpoint:${++this.checkpointSequence}`,
          ),
        });
        // A revocation may have released the lease while this was on its way.
        if (result === "fenced" && !context.releasing) {
          throw new Error("partition state lease was fenced");
        }
      }
      if (this.legacyStateBackend) {
        await this.legacyStateBackend.checkpoint({
          name: CheckpointName(`topology:${this.config.group}`),
        });
      }
    })();
  }

  private startCheckpoint(): void {
    if (this.checkpointInFlight || this.stopping) return;
    this.checkpointInFlight = this.checkpointAllState()
      .catch((error) => this.failBackground(error))
      .finally(() => {
        this.checkpointInFlight = null;
      });
  }

  private failBackground(error: unknown): void {
    if (this.checkpointFailure !== undefined) return;
    this.checkpointFailure = error;
    this.running = false;
    this.stopDrains.abort();
  }

  private async awaitExit(): Promise<readonly Exit<unknown, void>[]> {
    const exits = await this.drainPromise;
    return this.checkpointFailure === undefined
      ? exits
      : [...exits, Exit.die(this.checkpointFailure)];
  }

  private shutdown(): Promise<void> {
    if (this.shutdownPromise) return this.shutdownPromise;
    this.shutdownPromise = (async () => {
      this.stopping = true;
      this.running = false;
      if (this.checkpointInterval) clearInterval(this.checkpointInterval);
      if (this.leaseInterval) clearInterval(this.leaseInterval);
      this.checkpointInterval = null;
      this.leaseInterval = null;
      this.stopDrains.abort();
      await this.drainPromise;
      // Records waiting in a batch were fully processed (and published), so
      // save them before giving the partitions up.
      await this.commitAllBatches();
      await this.checkpointInFlight;
      await this.checkpointAllState();
      // Processing has stopped, so records still counted as in flight will
      // never finish; don't wait for them.
      for (const partition of this.partitionLifecycle.contexts.keys())
        await this.partitionLifecycle.revoke(partition, { waitForInflight: false });
      if (this.closeFailures.length === 1) throw this.closeFailures[0];
      if (this.closeFailures.length > 1)
        throw new AggregateError(this.closeFailures, "Failed to close subscriptions");
    })();
    return this.shutdownPromise;
  }

  private *operatorCaches(): Iterable<unknown> {
    for (const context of this.partitionLifecycle.contexts.values())
      yield* context.operatorCaches.values();
  }

  private getMetrics(): TopologyMetrics {
    let oldest = Infinity;
    for (const cache of this.operatorCaches()) {
      if (cache instanceof WindowOperatorState && Number.isFinite(cache.newestEventTime))
        oldest = Math.min(oldest, cache.newestEventTime - cache.lateness);
    }
    const elapsed = (Date.now() - this.metricsStartTime) / 1000;
    return {
      itemsProcessed: this.itemsProcessed,
      itemsPerSecond: elapsed > 0 ? this.itemsProcessed / elapsed : 0,
      dedupeSize: sum(this.operatorCaches(), (cache) =>
        cache instanceof InsertionOrderSet ? cache.size : 0,
      ),
      activeWindows: sum(this.operatorCaches(), (cache) =>
        cache instanceof WindowOperatorState ? cache.manager.size : 0,
      ),
      joinBufferSize: sum(this.operatorCaches(), (cache) => {
        if (!(cache instanceof JoinBuffer)) return 0;
        const stats = cache.stats();
        return stats.leftItems + stats.rightItems;
      }),
      lateRecords: this.lateRecords,
      watermarkMs: Number.isFinite(oldest) ? oldest : null,
      watermarkLagMs: Number.isFinite(oldest) ? Math.max(0, Date.now() - oldest) : null,
      deadLetters: this.deadLetters,
    };
  }

  /**
   * With durable state, an unnamed stateful step's state is tied to its
   * position, so changing the topology later can hand it to another step.
   * Say so once at startup, with the ids to use as names to keep the state.
   */
  private warnAboutUnnamedSteps(): void {
    const backend = this.config.partitionedStateBackend ?? this.config.stateBackend;
    // State kept in memory is gone after a deploy, so positions can't go stale.
    const durable =
      backend !== undefined &&
      !(backend instanceof InMemoryPartitionedState) &&
      !(backend instanceof InMemoryState);
    if (!durable || this.unnamedSteps.length === 0) return;
    const warn = this.config.onWarning ?? ((message: string) => console.warn(message));
    warn(
      `[perfect-topology] stateful steps without a name: ${this.unnamedSteps.join(", ")}. ` +
        "Their saved state is tied to their position, so adding a step of the same kind " +
        "before them later would hand their state to another step. Give each a name, e.g. " +
        '`.process(spec, { name: "dedupe-orders" })`; to keep existing state, use the number ' +
        'after the colon as the name (`{ name: "0" }` for "process:0").',
    );
  }

  /**
   * The id a stateful step saves its state under: `type:name`, or
   * `type:position` among the unnamed steps of that type. Named steps don't
   * take a position, so naming one step doesn't move the others' state, and
   * naming a step after its current position ("0") keeps its existing state.
   */
  private operatorId(node: TopologyNode, type: string): string {
    const existing = this.operatorIds.get(node);
    if (existing) return existing;
    const name = stepName(node);
    let id: string;
    if (name === undefined) {
      const index = this.operatorCounts.get(type) ?? 0;
      this.operatorCounts.set(type, index + 1);
      id = `${type}:${index}`;
      this.unnamedSteps.push(id);
    } else {
      if (!/^[\w.-]+$/.test(name)) {
        throw new TypeError(`step name "${name}" may only use letters, digits, "_", "-" and "."`);
      }
      id = `${type}:${name}`;
    }
    if ([...this.operatorIds.values()].includes(id)) {
      throw new TypeError(
        `two stateful steps would save their state under "${id}"; give them different names`,
      );
    }
    this.operatorIds.set(node, id);
    return id;
  }

  private putMutation(record: TopologyRecord, key: string, value: unknown): void {
    record.completion.context.values.set(key, value);
    // The commit can happen after later records have run (batched, or still in
    // an async step), and operators keep changing the same objects (an open
    // window, say). Save a copy as it is now, so a later record's change,
    // which may never be committed, can't sneak into this one.
    record.completion.mutations.set(key, { type: "put", key, value: structuredClone(value) });
  }

  private deleteMutation(record: TopologyRecord, key: string): void {
    record.completion.context.values.delete(key);
    record.completion.mutations.set(key, { type: "delete", key });
  }

  private withValue(record: TopologyRecord, value: unknown): TopologyRecord {
    return { ...record, value, skip: false };
  }

  private skipped(record: TopologyRecord): TopologyRecord {
    return { ...record, skip: true };
  }

  /**
   * Run a step's code for one record. If it throws and there is a
   * dead-letter sink, the record is set aside for it instead of failing the
   * topology.
   */
  private guard(record: TopologyRecord, run: () => TopologyRecord): TopologyRecord {
    if (!this.config.deadLetter) return run();
    try {
      return run();
    } catch (error) {
      return this.failed(record, error);
    }
  }

  /** guard() for steps that can produce several records. */
  private guardMany(record: TopologyRecord, run: () => TopologyRecord[]): TopologyRecord[] {
    if (!this.config.deadLetter) return run();
    try {
      return run();
    } catch (error) {
      return [this.failed(record, error)];
    }
  }

  /** Mark the source record as failed (the first error wins); it skips the remaining steps. */
  private failed(record: TopologyRecord, error: unknown): TopologyRecord {
    record.completion.failure ??= { error };
    return this.skipped(record);
  }

  /** The flushed results as records, then the end marker itself, which goes on. */
  private emitBeforeEnd(marker: TopologyRecord, values: readonly unknown[]): TopologyRecord[] {
    marker.completion.pending += values.length;
    const results = values.map((value) => ({ ...marker, value, skip: false, endOfInput: false }));
    return [...results, marker];
  }

  private branch(record: TopologyRecord, values: readonly unknown[]): TopologyRecord[] {
    if (values.length === 0) return [this.skipped(record)];
    record.completion.pending += values.length - 1;
    return values.map((value) => this.withValue(record, value));
  }

  private findWindowAndKey(node: TopologyNode): {
    window: Extract<TopologyNode, { type: "window" }>;
    keyFn: (value: unknown) => string;
  } {
    let window: Extract<TopologyNode, { type: "window" }> | undefined;
    let keyFn: ((value: unknown) => string) | undefined;
    let current: TopologyNode | undefined = node;
    while (current) {
      if (current.type === "window" && !window) window = current;
      if (current.type === "keyBy" && !keyFn) {
        keyFn = current.keyFn as (value: unknown) => string;
      }
      if (window && keyFn) break;
      current = "parent" in current ? (current.parent as TopologyNode) : undefined;
    }
    if (!window) throw new Error("aggregate requires a window");
    if (!keyFn) throw new Error("windowed aggregate requires keyBy");
    return { window, keyFn };
  }

  private findKeyBy(node: TopologyNode): { keyFn: (value: unknown) => string } {
    let current: TopologyNode | undefined = node;
    while (current) {
      if (current.type === "join") {
        const { keyFn } = this.findKeyBy(current.left);
        return { keyFn: (pair) => keyFn((pair as { left: unknown }).left) };
      }
      if (current.type === "keyBy") {
        return { keyFn: current.keyFn as (value: unknown) => string };
      }
      current = "parent" in current ? (current.parent as TopologyNode) : undefined;
    }
    throw new Error("stateful operator requires keyBy");
  }

  /** The record's event time: explicit step, source timestamp, then payload fallback. */
  private timeOf(record: TopologyRecord): number {
    return record.eventTime ?? this.extractTimestamp(record.value);
  }

  private extractTimestamp(value: unknown): number {
    if (value && typeof value === "object") {
      const candidate = value as Record<string, unknown>;
      if (typeof candidate.ts === "number") return candidate.ts;
      if (typeof candidate.timestamp === "number") return candidate.timestamp;
      if (typeof candidate.eventTime === "number") return candidate.eventTime;
      if (typeof candidate.createdAt === "string") return new Date(candidate.createdAt).getTime();
    }
    return Date.now();
  }
}

/** The name given to a stateful step, if any. A window's name sits on its window step. */
function stepName(node: TopologyNode): string | undefined {
  switch (node.type) {
    case "process":
    case "dedupe":
      return node.name;
    case "join":
      return node.config.name;
    case "aggregate": {
      let current: TopologyNode | undefined = node.parent;
      while (current && current.type !== "window") {
        current = "parent" in current ? current.parent : undefined;
      }
      return current?.type === "window" ? current.name : undefined;
    }
    default:
      return undefined;
  }
}

/** Run an effect from promise code, rejecting with its failure. */
async function runOrThrow(effect: Eff<unknown, unknown>): Promise<void> {
  const exit = await runExit(effect);
  if (exit._tag === "Failure") throw Cause.squash(exit.cause);
}

function sum<T>(items: Iterable<T>, count: (item: T) => number): number {
  let total = 0;
  for (const item of items) total += count(item);
  return total;
}

function validateTopologyConfig(config: TopologyConfig): void {
  const positiveIntegers: Array<[string, number | undefined]> = [
    ["partitionLeaseMs", config.partitionLeaseMs],
    ["checkpointIntervalMs", config.checkpointIntervalMs],
    ["maxBufferSize", config.maxBufferSize],
    ["maxDedupeSize", config.maxDedupeSize],
    ["processedRetentionMs", config.processedRetentionMs],
    ["ackBatchSize", config.ackBatchSize],
    ["ackMaxWaitMs", config.ackMaxWaitMs],
  ];
  for (const [name, value] of positiveIntegers) {
    if (value !== undefined && (!Number.isSafeInteger(value) || value < 1)) {
      throw new RangeError(`${name} must be a positive safe integer, got ${value}`);
    }
  }
  if (
    config.maxItemsPerSecond !== undefined &&
    (!Number.isFinite(config.maxItemsPerSecond) || config.maxItemsPerSecond <= 0)
  ) {
    throw new RangeError(
      `maxItemsPerSecond must be a positive finite number, got ${config.maxItemsPerSecond}`,
    );
  }
}

class LegacyPartitionedStateBackend implements PartitionedStateBackend<unknown> {
  private readonly leases = new InMemoryPartitionedState<unknown>();
  // "@seen:" keys this process knows about, with the time each was written,
  // roughly oldest first. Used to delete them once they are older than the
  // retention. Keys already in the store are added when a partition loads
  // (in store order, so one of those may be deleted up to one retention
  // period late). Only kept when a retention is set.
  private readonly seenAt = new Map<string, number>();

  constructor(
    private readonly backend: StateBackend<string, unknown>,
    private readonly processedRetentionMs?: number,
  ) {}

  // A "@seen:" value is the time it was written (older versions wrote
  // `true`). It counts as seen unless it is older than the retention.
  private stillSeen(value: unknown): boolean {
    if (value === true) return true;
    if (typeof value !== "number") return false;
    return (
      this.processedRetentionMs === undefined || value >= Date.now() - this.processedRetentionMs
    );
  }

  acquire(params: {
    scope: StatePartitionScope;
    ownerId: TopologyInstanceId;
    leaseMs: number;
  }): Promise<StatePartitionLease | undefined> {
    return this.leases.acquire(params);
  }

  renew(params: {
    lease: StatePartitionLease;
    leaseMs: number;
  }): Promise<StatePartitionLease | undefined> {
    return this.leases.renew(params);
  }

  async load(lease: StatePartitionLease): Promise<PartitionStateSnapshot<unknown> | undefined> {
    if (!(await this.leases.load(lease))) return undefined;
    const prefix = this.prefix(lease.scope);
    const values = new Map<string, unknown>();
    for (const [key, value] of await this.backend.entries()) {
      if (key.startsWith(prefix)) {
        const relative = key.slice(prefix.length);
        if (relative.startsWith("@seen:")) {
          // Keys from older versions hold `true`: count their age from now.
          if (this.processedRetentionMs !== undefined) {
            this.seenAt.set(key, typeof value === "number" ? value : Date.now());
          }
        } else if (!relative.startsWith("@")) values.set(relative, value);
      } else if (lease.scope.partition === 0 && !key.startsWith("@partition/"))
        values.set(key, value);
    }
    const checkpoint = await this.backend.get(`${prefix}@checkpoint`);
    return {
      values,
      sourceOffset: (await this.backend.get(`${prefix}@offset`)) as string | undefined,
      ...(checkpoint === undefined ? {} : { checkpointId: StateCheckpointId(String(checkpoint)) }),
    };
  }

  async isProcessed(params: {
    lease: StatePartitionLease;
    sourceId: SourceRecordId;
  }): Promise<boolean> {
    if (!(await this.leases.load(params.lease))) return false;
    return this.stillSeen(
      await this.backend.get(`${this.prefix(params.lease.scope)}@seen:${params.sourceId}`),
    );
  }

  async commit(commit: PartitionStateCommit<unknown>) {
    if (!(await this.leases.load(commit.lease))) return "fenced" as const;
    const prefix = this.prefix(commit.lease.scope);
    const sourceIds = committedSourceIds(commit);
    const seen = await Promise.all(sourceIds.map((id) => this.backend.get(`${prefix}@seen:${id}`)));
    if (seen.some((value) => this.stillSeen(value))) return "duplicate" as const;
    // Only the last mutation of each key matters, and different keys don't
    // depend on each other, so they are written in parallel instead of one
    // round trip at a time.
    const lastByKey = new Map<string, (typeof commit.mutations)[number]>();
    for (const mutation of commit.mutations) lastByKey.set(mutation.key, mutation);
    const writes: Promise<unknown>[] = [...lastByKey.values()].map((mutation) =>
      mutation.type === "put"
        ? this.backend.put(`${prefix}${mutation.key}`, mutation.value)
        : this.backend.delete(`${prefix}${mutation.key}`),
    );
    const now = Date.now();
    for (const id of sourceIds) {
      const seenKey = `${prefix}@seen:${id}`;
      writes.push(this.backend.put(seenKey, now));
      if (this.processedRetentionMs !== undefined) {
        this.seenAt.delete(seenKey);
        this.seenAt.set(seenKey, now);
      }
    }
    writes.push(...this.forgetOldSeenKeys());
    if (commit.sourceOffset) writes.push(this.backend.put(`${prefix}@offset`, commit.sourceOffset));
    if (commit.checkpointId) {
      writes.push(this.backend.put(`${prefix}@checkpoint`, commit.checkpointId));
    }
    await Promise.all(writes);
    await this.leases.commit(commit);
    return "committed" as const;
  }

  release(lease: StatePartitionLease): Promise<boolean> {
    return this.leases.release(lease);
  }

  // Delete "@seen:" keys older than the retention, oldest first.
  private forgetOldSeenKeys(): Promise<unknown>[] {
    if (this.processedRetentionMs === undefined) return [];
    const cutoff = Date.now() - this.processedRetentionMs;
    const deletes: Promise<unknown>[] = [];
    for (const [key, writtenAt] of this.seenAt) {
      if (writtenAt >= cutoff) break;
      this.seenAt.delete(key);
      deletes.push(this.backend.delete(key));
    }
    return deletes;
  }

  private prefix(scope: StatePartitionScope): string {
    return `@partition/${encodeURIComponent(scope.topologyId)}/${encodeURIComponent(scope.stageId)}/${scope.partition}/`;
  }
}

/** The partition an envelope belongs to; 0 when the source doesn't say. */
function partitionOf(envelope: Envelope<unknown, unknown>): Partition {
  const raw = envelope.metadata.partition;
  return Partition(typeof raw === "number" && Number.isInteger(raw) ? raw : 0);
}

// One entry per live key, oldest first. Only restore needs a sort.
class ProcessExpiry {
  private readonly times: Map<string, number>;
  private now: number;

  constructor(entries: [string, number][]) {
    entries.sort((a, b) => a[1] - b[1]);
    this.times = new Map(entries);
    this.now = entries.at(-1)?.[1] ?? -Infinity;
  }

  expire(now: number, ttlMs: number, remove: (key: string) => void): void {
    this.now = Math.max(this.now, now);
    for (const [key, time] of this.times) {
      if (this.now - time < ttlMs) break;
      this.times.delete(key);
      remove(key);
    }
  }

  forget(key: string): void {
    this.times.delete(key);
  }

  refresh(key: string): number {
    this.times.delete(key);
    this.times.set(key, this.now);
    return this.now;
  }
}
