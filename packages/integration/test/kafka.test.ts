// ---------------------------------------------------------------------------
// Real-broker integration tests for @spilne/perfect-kafka — Redpanda via
// testcontainers. Suites skip cleanly when Docker is unavailable
// (see src/infra.ts).
// ---------------------------------------------------------------------------

import { describe, it, expect, setDefaultTimeout } from "bun:test";
// These tests await effects directly (await queue.publish(x)).
import "@spilne/perfect-core/thenable";
// Kafka operations (consumer group join, rebalancing, commits) need generous timeouts
setDefaultTimeout(300_000);

import { Cause, die, run, runExit, sync } from "@spilne/perfect-core";
import {
  autoCommitBatchWithin,
  ChannelName,
  ConsumerGroup,
  JsonCodec,
  type Codec,
} from "@spilne/perfect-core/connect";
import {
  KafkaTopic,
  KafkaShuffleTransport,
  commitBatchWithin,
  TopicName,
  GroupId,
  KafkaOffset,
  PartitionId,
  KafkaError,
  type KafkaClient,
} from "@spilne/perfect-kafka";
import type { Throws } from "@spilne/perfect-core";
import { DistributedRunner, StreamTopology } from "../../topology/src";
import { withKafka, eventually, uniqueName } from "../src/infra";
import { createKafkajsClient, createKafkajsTopic } from "@spilne/perfect-kafka-kafkajs";

// ---------------------------------------------------------------------------
// Shared test suite — same tests, different adapter
// ---------------------------------------------------------------------------

function adapterTests(
  name: string,
  getBroker: () => string,
  makeClient: (broker: string) => KafkaClient,
) {
  describe(name, () => {
    it("sets and reads a checkpoint on an inactive group", async () => {
      const broker = getBroker();
      const topic = TopicName(uniqueName("checkpoint"));
      const group = GroupId(uniqueName("g"));
      await createKafkajsTopic(broker, topic, 1);
      const kt = new KafkaTopic<number>({ kafka: makeClient(broker), topic, groupId: group });
      try {
        await run(kt.publish(1).orDie());
        await kt.commitOffset({ group, offset: "1" });
        expect(await kt.getCommittedOffset({ group })).toBe("1");
      } finally {
        await kt.disconnect();
      }
    });

    it("reports invalid JSON after consumer startup as a typed failure", async () => {
      const broker = getBroker();
      const topic = TopicName(uniqueName("invalid"));
      await createKafkajsTopic(broker, topic, 1);
      const kafka = makeClient(broker);
      const producer = kafka.producer();
      await producer.connect();
      try {
        await producer.send({ topic, messages: [{ value: "invalid JSON", key: null }] });
        const kt = new KafkaTopic<number>({ kafka, topic, groupId: GroupId(uniqueName("g")) });
        const exit = await runExit(kt.subscribeAck({ fromBeginning: true }).take(1).drain(), {
          signal: AbortSignal.timeout(20000),
        });
        expect(exit._tag === "Failure" && Cause.failures(exit.cause)[0]).toBeInstanceOf(KafkaError);
      } finally {
        await producer.disconnect();
      }
    });

    it("publishes and consumes a single message", async () => {
      const broker = getBroker();
      const topic = TopicName(uniqueName("single"));
      await createKafkajsTopic(broker, topic);

      const kt = new KafkaTopic<{ orderId: string }>({
        kafka: makeClient(broker),
        topic,
        groupId: GroupId(uniqueName("g")),
      });

      await kt.publish({ orderId: "o-1" });

      const items = await run(
        kt
          .subscribeFrom({ offset: { type: "earliest" }, group: ConsumerGroup(uniqueName("g")) })
          .take(1)
          .toArray()
          .orDie(),
      );

      expect(items).toEqual([{ orderId: "o-1" }]);
      await kt.disconnect();
    });

    it("publishBatch sends multiple messages", async () => {
      const broker = getBroker();
      const topic = TopicName(uniqueName("batch"));
      await createKafkajsTopic(broker, topic);

      const kt = new KafkaTopic<{ v: number }>({
        kafka: makeClient(broker),
        topic,
        groupId: GroupId(uniqueName("g")),
      });

      await kt.publishBatch([{ value: { v: 1 } }, { value: { v: 2 } }, { value: { v: 3 } }]);

      const items = await run(
        kt
          .subscribeFrom({ offset: { type: "earliest" }, group: ConsumerGroup(uniqueName("g")) })
          .take(3)
          .toArray()
          .orDie(),
      );

      expect(items.map((i) => i.v).sort()).toEqual([1, 2, 3]);
      await kt.disconnect();
    });

    it("keyed messages preserve partition ordering", async () => {
      const broker = getBroker();
      const topic = TopicName(uniqueName("keyed"));
      await createKafkajsTopic(broker, topic, 3);

      const kt = new KafkaTopic<{ seq: number }>({
        kafka: makeClient(broker),
        topic,
        groupId: GroupId(uniqueName("g")),
      });

      await kt.publish({ seq: 1 }, { key: "u1" });
      await kt.publish({ seq: 2 }, { key: "u1" });
      await kt.publish({ seq: 3 }, { key: "u1" });

      const items = await run(
        kt
          .subscribeFrom({ offset: { type: "earliest" }, group: ConsumerGroup(uniqueName("g")) })
          .take(3)
          .toArray()
          .orDie(),
      );

      expect(items.map((i) => i.seq)).toEqual([1, 2, 3]);
      await kt.disconnect();
    });
  });
}

// ---------------------------------------------------------------------------
// All tests under one Redpanda container
// ---------------------------------------------------------------------------

withKafka("Kafka integration (Redpanda)", (ctx) => {
  const getBroker = () => ctx.broker;

  adapterTests("kafkajs adapter (callback-based)", getBroker, createKafkajsClient);

  describe("replay controls", () => {
    it("rewinds a committed consumer group to the earliest offset", async () => {
      const client = createKafkajsClient(ctx.broker);
      const topic = TopicName(uniqueName("replay"));
      await createKafkajsTopic(ctx.broker, topic);
      const group = GroupId(uniqueName("replay-group"));
      const kt = new KafkaTopic<{ v: number }>({ kafka: client, topic, groupId: group });
      await kt.publishBatch([{ value: { v: 1 } }, { value: { v: 2 } }, { value: { v: 3 } }]);

      const subscription = kt.subscribeAckWithHandle({
        group,
        offset: { type: "earliest" },
        autoCommit: false,
      });
      await run(
        subscription.stream
          .take(3)
          .through(
            commitBatchWithin<{ v: number }>({
              maxBatchSize: 3,
              maxWaitMs: 1000,
              consumer: subscription.consumer,
              topic: subscription.topic,
              startingOffsets: new Map([[PartitionId(0), KafkaOffset("0")]]),
            }),
          )
          .drain()
          .catchTag("KafkaCommitError", (error) => die(error))
          .orDie(),
      );
      await subscription.close();

      const replayed = await run(
        kt
          .subscribeFrom({ offset: { type: "earliest" }, group })
          .take(3)
          .toArray()
          .orDie(),
      );

      expect(replayed).toEqual([{ v: 1 }, { v: 2 }, { v: 3 }]);
      await kt.disconnect();
    });
  });

  describe("batch emission", () => {
    it("consumes callback-driver fetch batches as Stream chunks", async () => {
      const client = createKafkajsClient(ctx.broker);
      const topic = TopicName(uniqueName("batch-emit"));
      await createKafkajsTopic(ctx.broker, topic);
      const kt = new KafkaTopic<{ v: number }>({
        kafka: client,
        topic,
        groupId: GroupId(uniqueName("batch-group")),
        batchEmit: true,
      });
      await kt.publishBatch(Array.from({ length: 6 }, (_, value) => ({ value: { v: value + 1 } })));
      const chunkSizes: number[] = [];

      const values = await run(
        kt
          .subscribeFrom({
            offset: { type: "earliest" },
            group: ConsumerGroup(uniqueName("batch-consumer")),
          })
          .mapChunks((chunk) => {
            chunkSizes.push(chunk.length);
            return chunk;
          })
          .take(6)
          .toArray()
          .orDie(),
      );

      expect(values.map((value) => value.v)).toEqual([1, 2, 3, 4, 5, 6]);
      expect(chunkSizes.reduce((total, size) => total + size, 0)).toBeGreaterThanOrEqual(6);
      await kt.disconnect();
    });
  });

  describe("managed partition lifecycle", () => {
    it("blocks delivery until assignment restore and awaits revocation on close", async () => {
      const client = createKafkajsClient(ctx.broker);
      const topic = TopicName(uniqueName("lifecycle"));
      await createKafkajsTopic(ctx.broker, topic);
      const kt = new KafkaTopic<{ v: number }>({
        kafka: client,
        topic,
        groupId: GroupId(uniqueName("lifecycle-group")),
      });
      await kt.publish({ v: 1 });

      const events: string[] = [];
      const subscription = kt.subscribeAckWithHandle({ fromBeginning: true, autoCommit: false });
      subscription.setPartitionLifecycle({
        assigned: async () => {
          events.push("restore:start");
          await Bun.sleep(25);
          events.push("restore:end");
        },
        revoking: async () => {
          events.push("revoke:start");
          await Bun.sleep(25);
          events.push("revoke:end");
        },
      });

      const envelopes = await run(subscription.stream.take(1).toArray().orDie());
      events.push("delivery");
      expect(envelopes.map((envelope) => envelope.value)).toEqual([{ v: 1 }]);
      expect(events.slice(0, 3)).toEqual(["restore:start", "restore:end", "delivery"]);

      await subscription.close();
      expect(events.slice(-2)).toEqual(["revoke:start", "revoke:end"]);
      await kt.disconnect();
    });
  });

  // -- subscribeAck + autoCommitBatchWithin: the production ack flow --
  describe("subscribeAck + autoCommitBatchWithin — batched ack flow", () => {
    it("processes all messages and commits acked offsets for the group", async () => {
      const client = createKafkajsClient(ctx.broker);
      const topic = TopicName(uniqueName("ack"));
      await createKafkajsTopic(ctx.broker, topic);
      const group = GroupId(uniqueName("g"));

      const kt = new KafkaTopic<{ v: number }>({ kafka: client, topic, groupId: group });
      for (let i = 0; i < 10; i++) await kt.publish({ v: i });

      const seen: number[] = [];

      // take() sits AFTER the commit pipe so all 10 envelopes are acked
      // before the source is finalized — the shutdown flush then commits
      // the full watermark.
      const values: { v: number }[] = await run(
        kt
          .subscribeAck({ group, fromBeginning: true, commitIntervalMs: 200 })
          .through(autoCommitBatchWithin<{ v: number }, Throws<KafkaError>>(5, 300))
          .take(10)
          .toArray()
          .catchTag("AckError", (error) => die(error))
          .orDie(),
      );

      for (const v of values) seen.push(v.v);
      expect(seen.sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

      // The shutdown flush is fire-and-forget — poll the committed offset.
      await eventually(
        async () => {
          const committed = await kt.getCommittedOffset({ group });
          expect(committed).toBe("10");
        },
        { timeoutMs: 20_000, intervalMs: 500 },
      );

      await kt.disconnect();
    });
  });

  // -- subscribeAck + commitBatchWithin: offset-writing commit pipe --
  describe("subscribeAck + commitBatchWithin — batched offset commits", () => {
    it("commits batched offsets through a real consumer", async () => {
      const client = createKafkajsClient(ctx.broker);
      const topic = TopicName(uniqueName("commit"));
      await createKafkajsTopic(ctx.broker, topic);

      const kt = new KafkaTopic<{ v: number }>({
        kafka: client,
        topic,
        groupId: GroupId(uniqueName("read")),
      });
      for (let i = 0; i < 10; i++) await kt.publish({ v: i });

      const commitGroup = GroupId(uniqueName("committer"));
      const subscription = kt.subscribeAckWithHandle({
        group: commitGroup,
        offset: { type: "earliest" },
        autoCommit: false,
      });

      const seen: number[] = [];

      await run(
        subscription.stream
          .take(10)
          .evalMap((env) =>
            sync(() => {
              seen.push(env.value.v);
              return env;
            }),
          )
          .through(
            commitBatchWithin<{ v: number }>({
              maxBatchSize: 4,
              maxWaitMs: 1_000,
              consumer: subscription.consumer,
              topic: subscription.topic,
              startingOffsets: new Map([[PartitionId(0), KafkaOffset("0")]]),
            }),
          )
          .drain()
          .catchTag("KafkaCommitError", (error) => die(error))
          .orDie(),
      );

      expect(seen.sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

      await eventually(
        async () => {
          const admin = client.admin();
          await admin.connect();
          const offsets = await admin.fetchOffsets({ groupId: commitGroup, topics: [topic] });
          await admin.disconnect();
          const p0 = offsets[0]?.partitions.find((p) => p.partition === 0);
          expect(p0?.offset).toBe(KafkaOffset("10"));
        },
        { timeoutMs: 20_000, intervalMs: 500 },
      );

      await subscription.close();
      await kt.disconnect();
    });
  });

  // -- KafkaShuffleTransport: repartition channel over a real broker --
  describe("KafkaShuffleTransport — repartition channel", () => {
    it("joins differently partitioned Kafka inputs through one keyed subscription", async () => {
      const kafka = createKafkajsClient(ctx.broker);
      const transport = new KafkaShuffleTransport({ kafka, partitions: 3 });
      const group = ConsumerGroup(uniqueName("joined"));
      const input = async (partitions: number) => {
        const topic = TopicName(uniqueName("input"));
        await createKafkajsTopic(ctx.broker, topic, partitions);
        return new KafkaTopic<{ id: string; n: number }>({
          kafka,
          topic,
          groupId: group,
          onMissingOffset: "earliest",
        });
      };
      const left = await input(2);
      const right = await input(3);
      const received: string[] = [];
      try {
        for (const id of ["a", "b", "c"]) {
          await left.publish({ id, n: 1 }, { key: "first" }).orDie().run();
          await right.publish({ id, n: 2 }, { key: "second" }).orDie().run();
        }
        const joined = StreamTopology.source(left)
          .keyBy((v) => v.id)
          .shuffle()
          .join(
            StreamTopology.source(right).keyBy((v) => v.id),
            { windowMs: 60_000, name: "pair" },
          )
          .map((pair) => pair.left.id + pair.right.id + (pair.left.n + pair.right.n))
          .to({
            codec: { encode: (v) => v, decode: String },
            publish: (value) => sync(() => void received.push(value)),
          });
        const handle = await DistributedRunner.run(joined, {
          group,
          shuffleTransport: transport,
          ackBatchSize: 1,
        });
        try {
          await eventually(
            async () => expect([...received].sort()).toEqual(["aa3", "bb3", "cc3"]),
            { timeoutMs: 30000, intervalMs: 100 },
          );
        } finally {
          await handle.shutdown();
        }
      } finally {
        await Promise.all([left.disconnect(), right.disconnect(), transport.disconnect()]);
      }
    });

    it("routes keyed values through a repartition channel with sticky partitions", async () => {
      const client = createKafkajsClient(ctx.broker);
      const transport = new KafkaShuffleTransport({ kafka: client, partitions: 3 });

      type Ev = { user: string; n: number };
      const { source, sink } = await transport.getOrCreateRepartitionChannel<Ev>({
        name: ChannelName(uniqueName("shuffle")),
        group: ConsumerGroup(uniqueName("sg")),
        codec: JsonCodec as Codec<Ev>,
      });

      const events: Ev[] = [
        { user: "alice", n: 1 },
        { user: "bob", n: 1 },
        { user: "alice", n: 2 },
        { user: "bob", n: 2 },
      ];
      for (const e of events) await sink.publish(e, { key: e.user });

      const envelopes = await run(source.subscribeAck().take(4).toArray().orDie());

      const received = envelopes
        .map((e) => e.value)
        .sort((a, b) => a.user.localeCompare(b.user) || a.n - b.n);
      expect(received).toEqual([
        { user: "alice", n: 1 },
        { user: "alice", n: 2 },
        { user: "bob", n: 1 },
        { user: "bob", n: 2 },
      ]);

      // Same key must always land on the same partition.
      const partitionsByUser = new Map<string, Set<unknown>>();
      for (const env of envelopes) {
        const set = partitionsByUser.get(env.value.user) ?? new Set();
        set.add(env.metadata.partition);
        partitionsByUser.set(env.value.user, set);
      }
      for (const [, partitions] of partitionsByUser) {
        expect(partitions.size).toBe(1);
      }

      await transport.disconnect();
    });
  });
});
