import { tryPromise, sleep, succeed, suspend } from "../constructors.js";
import type { Eff, Throws } from "../eff.js";
import { Stream } from "../stream/index.js";
import type { Codec } from "./codec.js";
import type { Acknowledgeable, Envelope, Sinkable } from "./contracts.js";
import { queueWorker } from "./queue-worker.js";
import { workerInterval } from "./worker-settings.js";

export class BrokerError extends Error {
  readonly _tag = "BrokerError";
  constructor(
    readonly broker: string,
    readonly operation: "publish" | "receive" | "ack" | "nack" | "renew" | "quarantine",
    cause: unknown,
  ) {
    super(`${broker} ${operation} failed`, { cause });
  }
}

type Metadata = Record<string, unknown>;
export interface Delivery<M extends Metadata> {
  renew?(): Promise<unknown> | void;
  body: string;
  metadata: M;
  ack(): Promise<unknown> | void;
  nack(): Promise<unknown> | void;
}

export type Quarantine = (message: {
  body: string;
  metadata: Metadata;
  cause: unknown;
}) => Promise<void>;
interface Broker<T, M extends Metadata> {
  renewEveryMs?: number;
  quarantine?: Quarantine;
  name: string;
  codec: Codec<T>;
  idleMs?: number;
  send(body: string, signal: AbortSignal): Promise<unknown>;
  receive(slots: number, signal: AbortSignal): Promise<Delivery<M>[]>;
}

type Errors = Throws<BrokerError>;
type Receipt<T, M extends Metadata> = Envelope<T, Errors> & { readonly metadata: M };
export class BrokerQueue<T, M extends Metadata = Metadata>
  implements Acknowledgeable<T, Errors>, Sinkable<T, Errors>
{
  readonly codec: Codec<T>;
  private readonly leases = new WeakMap<Receipt<T, M>, Delivery<M>>();
  private readonly idleMs: number;
  constructor(private readonly broker: Broker<T, M>) {
    if (broker.renewEveryMs !== undefined) workerInterval("renewEveryMs", broker.renewEveryMs);
    this.codec = broker.codec;
    this.idleMs = workerInterval("idleMs", broker.idleMs ?? 50);
  }
  publish(value: T) {
    return tryPromise(
      async (signal) => {
        const body = JSON.stringify(this.codec.encode(value));
        if (body === undefined) throw new TypeError("Expected a JSON value");
        await this.broker.send(body, signal);
      },
      (cause) => new BrokerError(this.broker.name, "publish", cause),
    );
  }

  records() {
    return this.subscribeAck();
  }
  subscribeAck() {
    return this.read(1, false);
  }
  subscribe() {
    return this.subscribeAck().evalMap((item) => item.ack().map(() => item.value));
  }
  private renew(receipt: Receipt<T, M>, interval: number): Eff<never, Errors> {
    const loop: Eff<never, Errors> = suspend(() =>
      sleep(interval)
        .flatMap(() =>
          tryPromise(
            async () => {
              const delivery = this.leases.get(receipt);
              if (!delivery?.renew) throw new Error("Delivery does not support lease renewal");
              await delivery.renew();
            },
            (cause) => new BrokerError(this.broker.name, "renew", cause),
          ).uninterruptible(),
        )
        .flatMap(() => loop),
    );
    return loop;
  }

  worker(options: { concurrency?: number } = {}) {
    const interval = this.broker.renewEveryMs;
    return queueWorker<Errors, Receipt<T, M>, M>({
      concurrency: options.concurrency,
      renew: interval === undefined ? undefined : (item) => this.renew(item, interval),
      source: (slots) => this.read(slots, true),
      context: (item) => item.metadata,
    });
  }

  private read(slots: number, managed: boolean): Stream<Receipt<T, M>, Errors> {
    const { broker, codec, idleMs } = this;
    return Stream.suspend(() => {
      const pending = new Set<Delivery<M>>();
      const release = async (items: Iterable<Delivery<M>>) => {
        await Promise.allSettled(Array.from(items, async (item) => item.nack()));
      };
      const poll = tryPromise(
        async (signal) => {
          const items = await broker.receive(slots, signal);
          if (signal.aborted) {
            await release(items);
            return [];
          }
          const decoded: Receipt<T, M>[] = [];
          const held: Delivery<M>[] = [];
          // Gives back what this read will not hand out. A managed stream's
          // finalizer already returns the decoded ones.
          const releaseFrom = (start: number) =>
            release([...(managed ? [] : held), ...items.slice(start)]);
          for (const [index, item] of items.entries()) {
            let value: T;
            try {
              value = codec.decode(JSON.parse(item.body));
            } catch (cause) {
              try {
                if (!broker.quarantine) throw new BrokerError(broker.name, "receive", cause);
                await broker.quarantine({ body: item.body, metadata: item.metadata, cause });
              } catch (error) {
                await releaseFrom(index);
                throw error instanceof BrokerError
                  ? error
                  : new BrokerError(broker.name, "quarantine", error);
              }
              try {
                await item.ack();
              } catch (error) {
                await releaseFrom(index + 1);
                throw new BrokerError(broker.name, "ack", error);
              }
              continue;
            }
            if (signal.aborted) {
              await releaseFrom(index);
              return [];
            }
            if (managed) pending.add(item);
            let settled = false;
            const settle = (action: "ack" | "nack") =>
              tryPromise(
                async () => {
                  if (settled) throw new Error("Delivery already settled");
                  settled = true;
                  pending.delete(item);
                  await item[action]();
                },
                (cause) => new BrokerError(broker.name, action, cause),
              );
            const receipt = {
              value,
              metadata: item.metadata,
              ack: () => settle("ack"),
              nack: () => settle("nack"),
            };
            if (managed && broker.renewEveryMs !== undefined) this.leases.set(receipt, item);
            decoded.push(receipt);
            held.push(item);
          }
          return decoded;
        },
        (cause) =>
          cause instanceof BrokerError ? cause : new BrokerError(broker.name, "receive", cause),
      );
      const source = Stream.unfoldChunkEffect<Receipt<T, M>, void, Errors>(undefined, () =>
        poll.flatMap((items) =>
          (items.length ? succeed(undefined) : sleep(idleMs)).map(
            () => [items, undefined] as const,
          ),
        ),
      );
      return managed
        ? source.onFinalize(
            tryPromise(
              () => release(pending),
              (cause) => new BrokerError(broker.name, "nack", cause),
            ),
          )
        : source;
    });
  }
}
