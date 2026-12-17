import { forEachParDiscard } from "../combinators.js";
import type { Eff } from "../eff.js";
import { Chunk, type Stream } from "../stream/index.js";
import type { Envelope } from "./contracts.js";

export interface QueueWorker<T, S, Context> {
  handle<B, H>(handler: (value: T, context: Context) => Eff<B, H>): Eff<void, S | H>;
}

/** For independently acknowledged queues. Ordered logs need a partition scheduler. */
export function queueWorker<S, D extends Envelope<unknown, S>, M>(options: {
  source: Stream<D, S>;
  context: (delivery: D) => M;
  concurrency: number;
}): QueueWorker<D["value"], S, M> {
  const { source, context, concurrency } = options;
  if (!Number.isSafeInteger(concurrency) || concurrency < 1)
    throw new RangeError("concurrency must be a positive integer");
  return {
    handle(handler) {
      const process = (delivery: D) =>
        handler(delivery.value, context(delivery)).flatMap(() => delivery.ack());
      if (concurrency === 1) return source.forEach(process);
      // The lease starts at read time. Don't prefetch another batch while slots are busy.
      return source
        .mapChunks((batch) => Chunk.of(batch))
        .forEach((batch) => forEachParDiscard(batch, process, { concurrency }));
    },
  };
}
