import { expect, test } from "bun:test";
import { fail, run, runExit, sync } from "@spilne/perfect-core";
import {
  kafkaConfig,
  KafkaError,
  KafkaOffset,
  PartitionId,
  TopicName,
  type KafkaHealth,
  type KafkaClient,
  type KafkaConsumer,
} from "../src";

const topic = TopicName("orders");
const transient = Object.assign(new Error("connection reset"), { code: "ECONNRESET" });
function setup(failures: number) {
  const events: string[] = [];
  const kafka: KafkaClient = {
    admin() {
      throw new Error("monitoring disabled");
    },
    producer() {
      throw new Error("consumer only");
    },
    consumer(): KafkaConsumer {
      return {
        async connect() {
          events.push("open");
          if (failures-- > 0) throw transient;
        },
        async disconnect() {
          events.push("close");
        },
        async subscribe(params) {
          expect(params.fromBeginning).toBe(true);
        },
        async commitOffsets(rows) {
          events.push("commit " + rows[0]!.offset);
        },
        async *stream() {
          yield {
            topic,
            partition: PartitionId(0),
            message: { key: null, value: '{"id":42}', offset: KafkaOffset("5"), timestamp: "0" },
          };
        },
      };
    },
  };
  return {
    events,
    worker: kafkaConfig<{ id: number }>()
      .client(kafka)
      .topic(topic)
      .group("billing")
      .worker({ concurrency: 2, onMissingOffset: "earliest" }),
  };
}

test("recovery closes the failed consumer before a new attempt and only commits successful work", async () => {
  const { events, worker } = setup(1);
  const job = worker
    .recover({
      times: 2,
      initialDelayMs: 1,
      onRetry: ({ attempt }) => {
        events.push("retry " + attempt);
      },
    })
    .handle(({ id }, { partition }) =>
      sync(() => {
        events.push(id + " @ " + partition);
      }),
    );
  await run(job.orDie());
  expect(events).toEqual(["open", "close", "retry 1", "open", "42 @ 0", "commit 6", "close"]);
});

test("recovery stops at its retry budget", async () => {
  const { events, worker } = setup(10);
  const result = await runExit(
    worker.recover({ times: 2, initialDelayMs: 1 }).handle(() => sync(() => {})),
  );
  expect(result._tag).toBe("Failure");
  expect(events).toEqual(["open", "close", "open", "close", "open", "close"]);
});

test("a Kafka failure returned by the handler is not a subscription restart", async () => {
  const { events, worker } = setup(0);
  const result = await runExit(
    worker.recover({ initialDelayMs: 1 }).handle(() =>
      fail(
        new KafkaError({
          topic,
          operation: "topic.subscribe",
          cause: transient,
        }),
      ),
    ),
  );
  expect(result._tag).toBe("Failure");
  expect(events).toEqual(["open", "close"]);
});

test("a short-lived worker reports the shutdown commit before its first sampling interval", async () => {
  const { worker, events } = setup(0);
  const samples: KafkaHealth[] = [];
  const job = worker
    .monitor({
      intervalMs: 60000,
      onSample(sample) {
        samples.push(sample);
      },
    })
    .handle((order) => sync(() => order.id));
  await run(job.orDie());
  expect(events).toEqual(["open", "commit 6", "close"]);
  expect(samples).toHaveLength(1);
  expect(samples[0]).toMatchObject({ closed: true, commits: 1, commitFailures: 0, partitions: [] });
  expect(typeof samples[0]?.lastCommitMs).toBe("number");
});
