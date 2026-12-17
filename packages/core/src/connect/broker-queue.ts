import { fromPromise, sleep, succeed } from "../constructors.js";
import type { Throws } from "../eff.js";
import { Stream } from "../stream/index.js";
import type { Codec } from "./codec.js";
import type { Acknowledgeable, Envelope, Sinkable } from "./contracts.js";
import { queueWorker } from "./queue-worker.js";
import { workerInterval } from "./worker-settings.js";

export class BrokerError extends Error {
  readonly _tag = "BrokerError";
  constructor(
    readonly broker: string,
    readonly operation: "publish" | "receive" | "ack" | "nack",
    cause: unknown,
  ) {
    super(`${broker} ${operation} failed`, { cause });
  }
}

type Metadata = Record<string, unknown>;
export interface Delivery<M extends Metadata> {
  body: string;
  metadata: M;
  ack(): Promise<unknown> | void;
  nack(): Promise<unknown> | void;
}

interface Broker<T, M extends Metadata> {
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
  private readonly idleMs: number;
  constructor(private readonly broker: Broker<T, M>) {
    this.codec = broker.codec;
    this.idleMs = workerInterval("idleMs", broker.idleMs ?? 50);
  }
  publish(value: T) {
    return fromPromise(
      async (signal) => {
        const body = JSON.stringify(this.codec.encode(value));
        if (body === undefined) throw new TypeError("Expected a JSON value");
        await this.broker.send(body, signal);
      },
      (cause) => new BrokerError(this.broker.name, "publish", cause),
    );
  }

  subscribeAck() {
    return this.read(1, false);
  }
  subscribe() {
    return this.subscribeAck().evalMap((item) => item.ack().map(() => item.value));
  }
  worker() {
    return queueWorker<Errors, Receipt<T, M>, M>({
      concurrency: 1,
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
      const poll = fromPromise(
        async (signal) => {
          const items = await broker.receive(slots, signal);
          if (signal.aborted) {
            await release(items);
            return [];
          }
          try {
            const decoded = items.map((item) => codec.decode(JSON.parse(item.body)));
            return items.map((item, index): Receipt<T, M> => {
              if (managed) pending.add(item);
              let settled: "ack" | "nack" | undefined;
              const settle = (action: "ack" | "nack") =>
                fromPromise(
                  async () => {
                    if (settled) throw new Error("Delivery already settled");
                    settled = action;
                    pending.delete(item);
                    await item[action]();
                  },
                  (cause) => new BrokerError(broker.name, action, cause),
                );
              return {
                value: decoded[index]!,
                metadata: item.metadata,
                ack: () => settle("ack"),
                nack: () => settle("nack"),
              };
            });
          } catch (error) {
            await release(items);
            throw error;
          }
        },
        (cause) => new BrokerError(broker.name, "receive", cause),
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
            fromPromise(
              () => release(pending),
              (cause) => new BrokerError(broker.name, "nack", cause),
            ),
          )
        : source;
    });
  }
}
