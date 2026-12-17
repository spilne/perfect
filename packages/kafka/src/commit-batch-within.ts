import type { Eff, Throws } from "@spilne/perfect-core";
import { fromPromise } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type { Pipe } from "@spilne/perfect-core/stream";
import { PartitionProgress } from "./partition-progress.js";
import type { Envelope } from "@spilne/perfect-core/connect";
import type { KafkaConsumer, KafkaOffsetCommit } from "./kafka-types.js";
import { type TopicName, PartitionId, type KafkaOffset } from "./brands.js";
import { KafkaCommitError, type KafkaError } from "./kafka-error.js";

export interface CommitBatchWithinConfig {
  /** Commit after this many messages. */
  maxBatchSize: number;
  /** Commit after this many ms, even if batch isn't full. */
  maxWaitMs: number;
  /** Kafka consumer to commit offsets on. */
  consumer: KafkaConsumer;
  /** Topic name (for offset commits). */
  topic: TopicName;
  /** First offset to process per partition, captured before parallel processing.
   * Recreate the pipe with new positions after a seek or reassignment. */
  startingOffsets: ReadonlyMap<PartitionId, KafkaOffset>;
}

/**
 * Pipe that batches envelope acks and commits offsets to Kafka.
 *
 * Collects processed envelopes, tracks the acknowledged delivery prefix,
 * and flushes commits when either `maxBatchSize` or `maxWaitMs` is reached.
 *
 * The pipe unwraps `Envelope<T>` → `T`, so downstream sees plain values.
 */
export function commitBatchWithin<T, AckS = Throws<KafkaError>>(
  config: CommitBatchWithinConfig,
): Pipe<Envelope<T, AckS>, T, Throws<KafkaCommitError>> {
  const { maxBatchSize, maxWaitMs } = config;
  if (!(Number.isInteger(maxBatchSize) && maxBatchSize >= 1) && maxBatchSize !== Infinity) {
    throw new RangeError(
      `commitBatchWithin: maxBatchSize must be a positive integer or Infinity, got ${String(maxBatchSize)}`,
    );
  }
  if (!Number.isFinite(maxWaitMs) || maxWaitMs < 0) {
    throw new RangeError(
      `commitBatchWithin: maxWaitMs must be a finite, non-negative number of milliseconds, got ${String(maxWaitMs)}`,
    );
  }
  return <S>(stream: Stream<Envelope<T, AckS>, S>) => {
    const positions = new Map<PartitionId, PartitionProgress>();
    for (const [partition, rawOffset] of config.startingOffsets) {
      if (!/^\d+$/.test(rawOffset)) {
        throw new Error("commitBatchWithin: starting offsets must be non-negative integers");
      }
      positions.set(partition, new PartitionProgress(BigInt(rawOffset)));
    }

    return stream
      .groupWithin(config.maxBatchSize, config.maxWaitMs)
      .evalMap((chunk) => {
        const attemptedOffsets: KafkaOffsetCommit[] = [];
        return fromPromise(
          async () => {
            for (const env of chunk) {
              const { partition, offset, previousOffset } = env.metadata;
              const position =
                typeof partition === "number" && positions.get(PartitionId(partition));
              const raw =
                typeof offset === "number" && Number.isSafeInteger(offset)
                  ? String(offset)
                  : offset;
              if (
                !position ||
                typeof raw !== "string" ||
                !/^\d+$/.test(raw) ||
                BigInt(raw) < position.start
              ) {
                throw new Error(`Missing or invalid starting position for partition ${partition}`);
              }
              position.complete(
                BigInt(raw),
                typeof previousOffset === "string"
                  ? BigInt(previousOffset)
                  : previousOffset === null
                    ? null
                    : undefined,
              );
            }

            for (const [partition, position] of positions) {
              const offset = position.take();
              if (offset !== undefined)
                attemptedOffsets.push({ topic: config.topic, partition, offset });
            }
            if (attemptedOffsets.length) await config.consumer.commitOffsets(attemptedOffsets);

            return chunk;
          },
          (cause) =>
            new KafkaCommitError({
              cause,
              topic: config.topic,
              offsets: attemptedOffsets,
            }),
        ) as Eff<typeof chunk, Throws<KafkaCommitError>>;
      })
      .flatMap((chunk) => Stream.fromChunk(chunk).map((env) => env.value));
  };
}
