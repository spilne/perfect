import {
  Cause,
  Queue,
  awaitFiber,
  fail,
  forkDaemon,
  fromPromise,
  succeed,
  suspend,
  sync,
  type Eff,
  type Throws,
} from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import { workerInteger, type Partition } from "@spilne/perfect-core/connect";
import type { KafkaAckSubscription, KafkaEnvelope } from "./kafka-topic.js";
import { toKafkaError, type KafkaError } from "./kafka-error.js";

/** One consumer owns the outer stream. Partition streams live until revocation or outer shutdown. */
export function partitionedStream<T>(open: () => KafkaAckSubscription<T>, capacity: number) {
  workerInteger("bufferPerPartition", capacity);
  type Record = KafkaEnvelope<T>;
  type Lane = Stream<Record, never>;
  return Stream.suspend(() => {
    const subscription = open();
    const queues = new Map<Partition, Queue<Record>>();
    let stop: Eff<void, never> = succeed(undefined);
    const closeLane = async (id: Partition) => {
      const queue = queues.get(id);
      queues.delete(id);
      if (queue) await queue.close().run();
    };
    subscription.setPartitionLifecycle({
      async assigned() {},
      async revoking({ partitions }) {
        await Promise.all(partitions.map(closeLane));
      },
    });
    const error = (cause: unknown) => toKafkaError("topic.partitioned", subscription.topic, cause);
    const outer = Stream.async<Lane, Throws<KafkaError>>((emit, close, abort) => {
      const route = (record: Record): Eff<void, Throws<KafkaError>> =>
        suspend(() => {
          if (!record.isCurrent()) return succeed(undefined);
          const id = record.metadata.partition;
          const offer = (queue: Queue<Record>) =>
            queue
              .offer(record)
              .catch(() =>
                record.isCurrent()
                  ? fail(error(new Error("Partition stream ended early")))
                  : succeed(false),
              )
              .map(() => undefined);
          const running = queues.get(id);
          if (running) return offer(running);
          return Queue.bounded<Record>(capacity).flatMap((queue) => {
            if (!record.isCurrent()) return succeed(undefined);
            queues.set(id, queue);
            const lane = Stream.fromQueue(queue)
              .filter((item) => item.isCurrent())
              .onFinalize(queue.close());
            const wait = emit(lane);
            return wait ? fromPromise(() => wait, error).flatMap(() => offer(queue)) : offer(queue);
          });
        });
      const pump = subscription.stream
        .forEach(route)
        .exit()
        .flatMap((exit) =>
          fromPromise(async () => {
            await Promise.all([...queues.keys()].map(closeLane));
            if (exit._tag === "Failure") abort(error(Cause.squash(exit.cause)));
            else close();
          }, error).catch((cause) => sync(() => abort(cause))),
        );
      return forkDaemon(pump).map((fiber) => {
        stop = sync(() => fiber.interrupt())
          .flatMap(() => awaitFiber(fiber))
          .map(() => undefined);
      });
    });
    return outer.onFinalize(
      suspend(() => stop).ensuring(
        fromPromise(async () => {
          await Promise.all([...queues.keys()].map(closeLane));
          await subscription.close();
        }, error),
      ),
    );
  });
}
