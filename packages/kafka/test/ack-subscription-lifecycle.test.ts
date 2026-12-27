import { AssignmentTracker } from "../src/assignment-tracker";
import { expect, test } from "bun:test";
import { AckSubscriptionLifecycle } from "../src/ack-subscription-lifecycle";
import { TopicName, PartitionId, KafkaOffset } from "../src/brands";
import type { KafkaConsumer, KafkaOffsetCommit } from "../src/kafka-types";

test("failed commits retain their batch and concurrent flushes share one request", async () => {
  const requests: KafkaOffsetCommit[][] = [];
  let rejectCommit: (cause: unknown) => void = () => {};
  const consumer: KafkaConsumer = {
    async connect() {},
    async disconnect() {},
    async subscribe() {},
    commitOffsets(offsets) {
      requests.push(offsets);
      return requests.length === 1
        ? new Promise<void>((_, reject) => {
            rejectCommit = reject;
          })
        : Promise.resolve();
    },
  };
  const lifecycle = new AckSubscriptionLifecycle({
    consumer,
    topic: TopicName("orders"),
    autoCommit: true,
  });
  lifecycle.deliver(PartitionId(0), KafkaOffset("10")).acknowledge();
  const first = lifecycle.flushCommits();
  expect(lifecycle.flushCommits()).toBe(first);
  rejectCommit(new Error("broker unavailable"));
  await expect(first).rejects.toThrow("broker unavailable");
  await lifecycle.flushCommits();
  expect(requests).toHaveLength(2);
  expect(requests[1]).toBe(requests[0]);
  expect(requests[1]?.[0]?.offset).toBe(KafkaOffset("11"));
  await lifecycle.close();
});

test("closing is idempotent and disconnects even when the final commit fails", async () => {
  const events: string[] = [];
  const consumer: KafkaConsumer = {
    async connect() {},
    async subscribe() {},
    async disconnect() {
      events.push("disconnect");
    },
    async commitOffsets() {
      events.push("commit");
      throw new Error("commit failed");
    },
    onPartitionsAssigned() {
      return () => {
        events.push("remove assigned");
      };
    },
    onPartitionsRevoked() {
      return () => {
        events.push("remove revoked");
      };
    },
  };
  const lifecycle = new AckSubscriptionLifecycle({
    consumer,
    topic: TopicName("orders"),
    autoCommit: true,
  });
  lifecycle.deliver(PartitionId(0), KafkaOffset("0")).acknowledge();
  const closed = lifecycle.close();
  expect(lifecycle.close()).toBe(closed);
  expect(lifecycle.stopped).toBe(true);
  await expect(closed).rejects.toThrow("commit failed");
  expect(events).toEqual(["commit", "remove assigned", "remove revoked", "disconnect"]);
});

test("close drains acknowledgements that arrived during an earlier commit", async () => {
  const gate = Promise.withResolvers<void>();
  const committed: string[] = [];
  const lifecycle = new AckSubscriptionLifecycle({
    topic: TopicName("orders"),
    autoCommit: true,
    consumer: {
      async connect() {},
      async disconnect() {},
      async subscribe() {},
      async commitOffsets(offsets) {
        committed.push(offsets[0]!.offset);
        await gate.promise;
      },
    },
  });
  const deliver = (offset: string) => lifecycle.deliver(PartitionId(0), KafkaOffset(offset));
  deliver("0").acknowledge();
  const first = lifecycle.flushCommits();
  const earlier = deliver("2");
  deliver("9007199254740993").acknowledge();
  const close = lifecycle.close();
  earlier.acknowledge();
  gate.resolve();
  await Promise.all([first, close]);
  expect(committed).toEqual(["1", "9007199254740994"]);
});

test("failed flushes and late acknowledgements cannot advance a reassigned partition", async () => {
  const topic = TopicName("orders");
  const partition = PartitionId(0);
  const committed: string[] = [];
  let revoke!: () => Promise<void>;
  let failFirst = true;
  const lifecycle = new AckSubscriptionLifecycle({
    topic,
    autoCommit: true,
    consumer: {
      async connect() {},
      async disconnect() {},
      async subscribe() {},
      async commitOffsets(offsets) {
        if (failFirst) {
          failFirst = false;
          throw new Error("lost generation");
        }
        committed.push(offsets[0]!.offset);
      },
      onPartitionsRevoked(listener) {
        revoke = async () => listener({ topic, partitions: [partition] });
        return () => {};
      },
    },
  });
  lifecycle.deliver(partition, KafkaOffset("6")).acknowledge();
  const old = lifecycle.deliver(partition, KafkaOffset("7"));
  await expect(revoke()).rejects.toThrow("lost generation");
  const replay = lifecycle.deliver(partition, KafkaOffset("7"));
  old.acknowledge();
  await lifecycle.flushCommits();
  expect(old.isCurrent()).toBe(false);
  expect(replay.isCurrent()).toBe(true);
  expect(committed).toEqual([]);
  replay.acknowledge();
  await lifecycle.close();
  expect(committed).toEqual(["8"]);
});

test("a cooperative handoff drops lost offsets and retains progress on owned partitions", async () => {
  const tracker = new AssignmentTracker();
  const topic = TopicName("orders");
  const committed: KafkaOffsetCommit[][] = [];
  const lifecycle = new AckSubscriptionLifecycle({
    topic,
    autoCommit: true,
    consumer: {
      async connect() {},
      async disconnect() {},
      async subscribe() {},
      async commitOffsets(offsets) {
        committed.push(offsets);
      },
      onPartitionsAssigned: (listener) => tracker.onAssigned(listener),
      onPartitionsRevoked: (listener) => tracker.onRevoked(listener),
    },
  });
  tracker.assignAll([[topic, [0, 1]]]);
  await tracker.settle();
  const kept = lifecycle.deliver(PartitionId(0), KafkaOffset("8"));
  kept.acknowledge();
  const lost = lifecycle.deliver(PartitionId(1), KafkaOffset("9"));
  lost.acknowledge();
  tracker.reconcile(topic, [0]);
  await tracker.settle();
  expect(lost.isCurrent()).toBe(false);
  expect(kept.isCurrent()).toBe(true);
  expect(committed).toEqual([]);
  await lifecycle.close();
  expect(committed).toEqual([[{ topic, partition: PartitionId(0), offset: KafkaOffset("9") }]]);
});

test("handoff waits for a commit and close waits for the handoff", async () => {
  const tracker = new AssignmentTracker();
  const topic = TopicName("orders");
  const events: string[] = [];
  const gate = Promise.withResolvers<void>();
  const lifecycle = new AckSubscriptionLifecycle({
    topic,
    autoCommit: true,
    consumer: {
      async connect() {},
      async subscribe() {},
      async disconnect() {
        events.push("disconnect");
      },
      async commitOffsets() {
        events.push("commit");
        await gate.promise;
        events.push("accepted");
      },
      onPartitionsAssigned: (listener) => tracker.onAssigned(listener),
      onPartitionsRevoked: (listener) => tracker.onRevoked(listener),
    },
  });
  lifecycle.setPartitionLifecycle({
    async assigned() {},
    async revoking() {
      events.push("revoke");
    },
  });
  tracker.assignAll([[topic, [0]]]);
  await tracker.settle();
  lifecycle.deliver(PartitionId(0), KafkaOffset("1")).acknowledge();
  const commit = lifecycle.flushCommits();
  tracker.revokeAll();
  await Promise.resolve();
  const close = lifecycle.close();
  expect(events).toEqual(["commit"]);
  gate.resolve();
  await Promise.all([commit, tracker.settle(), close]);
  expect(events).toEqual(["commit", "accepted", "revoke", "disconnect"]);
});

test("a rejected generation fences the entire old prefix, including later completions", async () => {
  const generation = Object.assign(new Error("illegal generation"), {
    code: "PLT_KFK_PROTOCOL",
    apiId: "ILLEGAL_GENERATION",
  });
  for (const errors of [[generation], [generation, new Error("unauthorized")]]) {
    const response = Object.assign(new AggregateError(errors), { code: "PLT_KFK_RESPONSE" });
    const commits: KafkaOffsetCommit[][] = [];
    const lifecycle = new AckSubscriptionLifecycle({
      topic: TopicName("orders"),
      autoCommit: true,
      consumer: {
        async connect() {},
        async subscribe() {},
        async disconnect() {},
        async commitOffsets(rows) {
          commits.push(rows);
          throw response;
        },
      },
    });
    lifecycle.deliver(PartitionId(0), KafkaOffset("1")).acknowledge();
    const late = lifecycle.deliver(PartitionId(1), KafkaOffset("9"));
    if (errors.length === 1)
      await expect(lifecycle.flushCommits()).rejects.toMatchObject({
        operation: "topic.commit.fenced",
        cause: response,
      });
    else await expect(lifecycle.flushCommits()).rejects.toBe(response);
    expect(late.isCurrent()).toBe(false);
    late.acknowledge();
    await lifecycle.close();
    expect(commits).toHaveLength(1);
  }
});
