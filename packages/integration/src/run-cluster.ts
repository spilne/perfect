import assert from "node:assert/strict";
import { Kafka, logLevel } from "kafkajs";
import { sleep, sync } from "@spilne/perfect-core";
import { kafkaConfig, GroupId, TopicName } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";
import { createPlatformaticClient } from "@spilne/perfect-kafka-platformatic";
import { eventually } from "./adapter-suite";
import { batchSize, ClusterProgress } from "./cluster-progress";
import { withCluster } from "./kafka-cluster";

const batches = Number(process.env.KAFKA_LOAD_BATCHES ?? 0);
assert.ok(Number.isSafeInteger(batches) && batches >= 0 && batches <= 10000);
const partitions = Number(process.env.KAFKA_LOAD_PARTITIONS ?? 1);
assert.ok(
  Number.isSafeInteger(partitions) && partitions > 0 && batchSize % partitions === 0,
  "Partition count must divide 100",
);

// The shell owns cleanup even if a driver never settles a pending request.
setTimeout(() => {
  console.error("Cluster test exceeded 20 minutes");
  process.exit(1);
}, 20 * 60_000).unref();

await withCluster(async ({ direct, workers, isolate, offline }) => {
  const kafka = new Kafka({ brokers: direct, logLevel: logLevel.NOTHING, retry: { retries: 8 } });
  const admin = kafka.admin();
  const producer = kafka.producer({ idempotent: true, retry: { retries: 5 } });
  const topic = TopicName("orders");
  const checks = { timeoutMs: 120000, intervalMs: 500 };
  const metadata = async (name: string) =>
    (await admin.fetchTopicMetadata({ topics: [name] })).topics[0]!.partitions;
  const leaderOf = async (name: string) =>
    (await metadata(name)).find((p) => p.partitionId === 0)!.leader;
  const pendingLimit = 2000;
  const sent = new Float64Array(batches);
  let loading = false;
  const handlers = [
    createKafkajsClient({ brokers: workers, logLevel: logLevel.NOTHING, retry: { retries: 3 } }),
    createPlatformaticClient({
      bootstrapBrokers: workers,
      consumerOptions: { groupProtocol: "consumer" },
    }),
  ].map((client, index) => {
    const group = GroupId(index ? "platformatic" : "kafkajs");
    const source = kafkaConfig<number>({ client, topic, group })
      .onMissingOffset("earliest")
      .build();
    const progress = new ClusterProgress(partitions);
    const start = () =>
      source
        .worker({ concurrency: partitions, commitIntervalMs: 100 })
        .recover({ times: 12, onRetry: ({ error }) => console.warn(group, error.cause) })
        .drainWithin("15s")
        .handle((value, meta) => {
          const complete = () => progress.record(value, meta, loading ? sent : undefined);
          if (!loading || Math.floor((value - batchSize) / partitions) % 100 !== 0)
            return sync(complete);
          return sleep(partitions > 1 && meta.partition === 0 ? 40 : 10).map(complete);
        })
        .start();
    const verify = async (published: number) => {
      const [row] = await admin.fetchOffsets({ groupId: group, topics: [topic] });
      progress.verify(published, row!.partitions);
    };
    return { group, source, start, progress, verify };
  });
  const jobs: ReturnType<(typeof handlers)[number]["start"]>[] = [];
  let count = 0;
  async function publish() {
    await producer.send({
      topic,
      acks: -1,
      messages: Array.from({ length: batchSize }, (_, i) => ({
        partition: i % partitions,
        value: String(count + i),
      })),
    });
    count += batchSize;
  }
  async function caughtUp() {
    for (const handler of handlers) {
      try {
        await eventually(() => handler.verify(count), checks);
      } catch (cause) {
        console.error(
          "Group progress",
          handlers.map(({ group, progress }) => ({
            group,
            processed: progress.processed,
          })),
        );
        throw new Error("Failed checkpoint for " + handler.group, { cause });
      }
    }
    console.log(
      "Both adapters verified",
      count,
      "records through offset",
      count / partitions,
      "per partition",
    );
  }
  try {
    await eventually(async () => {
      await admin.connect();
      assert.equal((await admin.describeCluster()).brokers.length, 3);
    }, checks);
    await admin.createTopics({
      topics: [{ topic, numPartitions: partitions, replicationFactor: 3 }],
      waitForLeaders: true,
    });
    await producer.connect();
    await publish();
    for (const handler of handlers) {
      const job = handler.start();
      jobs.push(job);
      void job.exit.then((exit) => {
        if (exit._tag === "Failure") console.dir({ group: handler.group, exit }, { depth: 10 });
      });
    }
    await caughtUp();
    if (batches) {
      loading = true;
      const started = performance.now();
      const baseline = process.memoryUsage();
      let peakHeap = baseline.heapUsed;
      let peakRss = baseline.rss;
      let throttledMs = 0;
      const saturated = () => handlers.some((h) => count - h.progress.processed >= pendingLimit);
      for (let i = 0; i < batches; i++) {
        sent[i] = performance.now();
        await publish();
        for (const handler of handlers) handler.progress.sample(count, pendingLimit);
        if (i % 100 === 99)
          console.log(
            "Published",
            count,
            "processed",
            handlers.map((h) => h.progress.processed),
          );
        const usage = process.memoryUsage();
        peakHeap = Math.max(peakHeap, usage.heapUsed);
        peakRss = Math.max(peakRss, usage.rss);
        // Bound the publisher window so a slow consumer cannot exhaust the broker.
        if (saturated()) {
          const wait = performance.now();
          await eventually(() => assert.ok(!saturated()), { ...checks, intervalMs: 5 });
          throttledMs += performance.now() - wait;
        }
      }
      await caughtUp();
      loading = false;
      const reports = handlers.map(({ group, progress }) => ({
        group,
        ...progress.report(started, batches * batchSize),
      }));
      for (const report of reports) console.log(JSON.stringify(report));
      console.log(
        JSON.stringify({
          partitions,
          initialHeap: baseline.heapUsed,
          peakHeap,
          initialRss: baseline.rss,
          peakRss,
          throttledMs,
          throughCheckpointMs: performance.now() - started,
        }),
      );
      if (batches === 3000 && partitions === 4) {
        for (const { group, recordsPerSecond, partitionP99Ms } of reports) {
          assert.ok(recordsPerSecond >= 2000, group + " throughput below 2000 records/s");
          for (const [id, ms] of partitionP99Ms.entries())
            assert.ok(ms <= 2000, group + " partition " + id + " p99 exceeded 2 seconds");
        }
        assert.ok(peakHeap - baseline.heapUsed < 384 * 1024 * 1024, "Heap growth exceeded 384 MiB");
        assert.ok(peakRss - baseline.rss < 512 * 1024 * 1024, "RSS growth exceeded 512 MiB");
      }
    }
    for (const name of [topic, "__consumer_offsets"]) {
      await eventually(async () => {
        for (const t of [topic, "__consumer_offsets"])
          assert.ok((await metadata(t)).every((p) => p.isr.length === 3));
      }, checks);
      const leader = await leaderOf(name);
      console.log("Stopping leader", leader, "of", name);
      await offline(leader, async () => {
        await eventually(async () => {
          const next = await leaderOf(name);
          assert.ok(next > 0 && next !== leader);
        }, checks);
        await publish();
        await caughtUp();
      });
    }
    isolate(true);
    const previous = count;
    await publish();
    await new Promise((resolve) => setTimeout(resolve, 3000));
    for (const handler of handlers) await handler.verify(previous);
    isolate(false);
    await caughtUp();
  } finally {
    isolate(false);
    const exits = await Promise.all(jobs.map((job) => job.stop()));
    await Promise.all([
      producer.disconnect(),
      admin.disconnect(),
      ...handlers.map((h) => h.source.disconnect()),
    ]);
    for (const exit of exits) assert.equal(exit._tag, "Success", JSON.stringify(exit));
  }
});
