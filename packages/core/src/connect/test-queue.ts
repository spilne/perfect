import { fail, succeed, suspend, sync } from "../constructors.js";
import type { Throws } from "../eff.js";
import { Stream } from "../stream/index.js";
import type { Envelope } from "./contracts.js";
import { queueWorker } from "./queue-worker.js";

export class TestQueueError extends Error {
  readonly _tag = "TestQueueError";
  constructor(
    readonly operation: "read" | "ack",
    readonly index: number,
  ) {
    super(`Injected ${operation} failure at message ${index}`);
  }
}

/** Finite, independently acknowledged deliveries. Rerun to replay pending messages. */
export class TestQueue<T> {
  private readonly done = new Set<number>();
  private readonly attempts = new Map<number, number>();
  private readonly faults = new Set<string>();
  constructor(private readonly messages: readonly T[]) {}

  failOnce(operation: "read" | "ack", index: number): this {
    if (!Number.isSafeInteger(index) || index < 0 || index >= this.messages.length)
      throw new RangeError("Invalid message index");
    this.faults.add(operation + index);
    return this;
  }

  get acknowledged(): T[] {
    return this.messages.filter((_, i) => this.done.has(i));
  }
  get pending(): T[] {
    return this.messages.filter((_, i) => !this.done.has(i));
  }

  records() {
    return this.read(1);
  }

  worker(options: { concurrency?: number } = {}) {
    return queueWorker({
      source: (slots) => this.read(slots),
      concurrency: options.concurrency,
      context: (item) => item.metadata,
    });
  }

  private read(slots: number) {
    type Delivery = Envelope<T, Throws<TestQueueError>> & {
      metadata: { index: number; attempt: number };
    };
    return Stream.suspend(() =>
      Stream.fromArray(
        this.messages.flatMap((value, index) => (this.done.has(index) ? [] : [{ value, index }])),
      )
        .rechunk(slots)
        .evalMap(({ value, index }) =>
          suspend(() => {
            if (this.faults.delete("read" + index)) return fail(new TestQueueError("read", index));
            const attempt = (this.attempts.get(index) ?? 0) + 1;
            this.attempts.set(index, attempt);
            return succeed<Delivery>({
              value,
              metadata: { index, attempt },
              ack: () =>
                suspend(() =>
                  this.faults.delete("ack" + index)
                    ? fail(new TestQueueError("ack", index))
                    : sync(() => {
                        this.done.add(index);
                      }),
                ),
              nack: () => succeed(undefined),
            });
          }),
        ),
    );
  }
}
