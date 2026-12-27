import { Deferred, Semaphore, succeed, suspend, type Eff, type Throws } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type { PartitionId } from "./brands.js";
import type { KafkaError } from "./kafka-error.js";
import type { KafkaEnvelope, KafkaRecordMetadata } from "./kafka-topic.js";

const revoked = Symbol("revoked");

export function processPartitions<T, B, S>(params: {
  gate?: import("@spilne/perfect-core/connect").WorkerDrain;
  source: () => Stream<KafkaEnvelope<T>, Throws<KafkaError>>;
  concurrency: number;
  maxInFlight: number;
  handle: (value: T, metadata: KafkaRecordMetadata) => Eff<B, S>;
}): Stream<B, S | Throws<KafkaError>> {
  return Stream.fromEffect(Semaphore.make(params.concurrency)).flatMap((permits) => {
    const tails = new Map<PartitionId, Deferred<void>>();
    const process = (record: KafkaEnvelope<T>): Eff<B | typeof revoked, S | Throws<KafkaError>> => {
      if (!record.isCurrent()) return succeed(revoked);
      return params
        .handle(record.value, record.metadata)
        .flatMap((result) => record.ack().map(() => result));
    };

    return (
      params
        .source()
        // Link in delivery order, before workers are scheduled. Waiting for
        // a predecessor never consumes a handler permit.
        .evalMap((record) =>
          Deferred.make<void>().map((done) => {
            const partition = record.metadata.partition;
            const previous = tails.get(partition);
            tails.set(partition, done);
            return { record, previous, done };
          }),
        )
        .parEvalMapUnordered(params.maxInFlight, ({ record, previous, done }) =>
          (previous?.await ?? succeed(undefined))
            .flatMap(() =>
              permits.withPermit(
                params.gate
                  ? params.gate.admit(() => process(record))
                  : suspend(() => process(record)),
              ),
            )
            // On failure the stream cancels waiting workers. Never unblock
            // the next handler on this partition after a failed write.
            .flatMap((result) =>
              done.succeed(undefined).map(() => {
                const partition = record.metadata.partition;
                if (tails.get(partition) === done) tails.delete(partition);
                return result;
              }),
            ),
        )
        .filter((result): result is B => result !== revoked)
    );
  });
}
