import { test, expect } from "bun:test";
import { SubscriptionMonitor, type KafkaHealth } from "../src/subscription-monitor";
import {
  diagnoseKafka,
  PartitionId,
  GroupId,
  TopicName,
  KafkaOffset,
  type KafkaClient,
  type KafkaConsumer,
} from "../src";

test("health distinguishes idle partitions, stuck lag, progress, and failed admin samples", async () => {
  const topic = TopicName("orders");
  const partition = PartitionId(0);
  const samples: KafkaHealth[] = [];
  let signal!: Parameters<NonNullable<KafkaConsumer["onSignal"]>>[0];
  let removed = false;
  let failed = false;
  let unavailable = false;
  let registrations = 0;
  let next = "9007199254740993";
  let closed = 0;
  const consumer: KafkaConsumer = {
    async connect() {},
    async disconnect() {},
    async subscribe() {},
    async commitOffsets() {},
    onSignal(listener) {
      registrations++;
      signal = listener;
      return () => {
        removed = true;
      };
    },
  };
  const kafka: KafkaClient = {
    consumer: () => consumer,
    producer() {
      throw new Error("unused");
    },
    admin: () => ({
      async connect() {
        if (unavailable) throw new Error("connection failed");
      },
      async disconnect() {
        closed++;
      },
      async fetchOffsets() {
        if (failed) throw new Error("admin down");
        return [{ topic, partitions: [{ partition, offset: KafkaOffset(next) }] }];
      },
      async fetchTopicOffsetsByTimestamp(_, time) {
        expect(time).toBe(-1);
        return [{ partition, offset: KafkaOffset("9007199254740995") }];
      },
    }),
  };
  const monitor = new SubscriptionMonitor({
    consumer,
    kafka,
    topic,
    group: GroupId("billing"),
    stallAfterMs: 100,
    onSample: (sample) => {
      samples.push(sample);
    },
  });
  monitor.assigned(partition);
  monitor.start();
  try {
    signal("ok");
    signal("rebalance");
    signal("stalled", { code: "ECONNRESET", stalledMs: 12000 });
    monitor.commit(14, true);
    monitor.commit(16, false);
    await monitor.sample(() => 0);
    expect(samples[0]).toMatchObject({
      rebalances: 1,
      heartbeat: "stalled",
      commits: 1,
      commitFailures: 1,
      lastCommitMs: 16,
    });
    expect(samples[0]?.recentEvents.map((e) => e.kind)).toEqual(["rebalance", "heartbeat-stalled"]);
    expect(samples[0]?.recentEvents[1]).toMatchObject({ code: "ECONNRESET", stalledMs: 12000 });
    expect(samples[0]?.recentEvents[0]?.heartbeatGapMs).toBeGreaterThanOrEqual(0);
    expect(samples[0]!.partitions[0]).toMatchObject({ lag: "2", stalled: false });
    await monitor.sample(() => 100);
    expect(samples[1]!.partitions[0]?.stallReason).toBe("commit-lag");
    next = "9007199254740994";
    await monitor.sample(() => 101);
    expect(samples[2]!.partitions[0]).toMatchObject({ lag: "1", stalled: false });
    expect(diagnoseKafka(samples[1]!)).toMatchObject([
      { reason: "heartbeat-stalled" },
      { reason: "commit-lag", partition: { partition, lag: "2" } },
    ]);
    signal("ok");
    next = "9007199254740995";
    await monitor.sample(() => 300);
    expect(samples[3]!.partitions[0]).toMatchObject({ lag: "0", stalled: false });
    expect(diagnoseKafka(samples[3]!)).toEqual([]);
    failed = true;
    await monitor.sample(() => 400);
    expect(samples[4]?.sampleError).toBeInstanceOf(Error);
    expect(samples[4]!.partitions[0]?.lag).toBeNull();
    expect(closed).toBe(5);
    const delivered = KafkaOffset("9007199254740995");
    monitor.delivered(partition, delivered);
    await monitor.sample(() => Date.now() + 150);
    expect(samples.at(-1)?.partitions[0]).toMatchObject({ stallReason: "awaiting-ack", delivered });
    expect(diagnoseKafka(samples.at(-1)!).map((f) => f.reason)).toEqual([
      "sample-failed",
      "awaiting-ack",
    ]);
    monitor.acknowledged(partition, delivered);
    await monitor.sample(() => Date.now() + 200);
    expect(samples.at(-1)?.partitions[0]?.stalled).toBe(false);
    unavailable = true;
    await monitor.sample();
    expect(samples.at(-1)?.sampleError).toBeInstanceOf(Error);
    expect(closed).toBe(8);
    monitor.revoked(partition);
    await monitor.sample();
    expect(samples.at(-1)?.partitions).toEqual([]);
    expect(closed).toBe(8);
    signal("rebalance");
    signal("rebalance");
    await monitor.sample();
    expect(diagnoseKafka(samples.at(-1)!)).toMatchObject([{ reason: "rebalance-storm" }]);
    await monitor.sample(() => Date.now() + 60001);
    expect(diagnoseKafka(samples.at(-1)!)).toEqual([]);
  } finally {
    monitor.close();
  }
  expect(diagnoseKafka(samples.at(-1)!)).toEqual([]);
  expect(removed).toBe(true);
  expect(registrations).toBe(1);
  const count = samples.length;
  monitor.close();
  expect(samples).toHaveLength(count);
  expect(samples.at(-1)).toMatchObject({ closed: true, partitions: [], commitFailures: 1 });
});
