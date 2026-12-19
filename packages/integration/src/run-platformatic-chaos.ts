import { retainedHeap } from "./retained-heap";
import { Kafka, logLevel } from "kafkajs";
import { SoakStats, soakRounds, RecordHistory } from "./soak";
import assert from "node:assert/strict";
import { run, sleep, type AppHandle } from "@spilne/perfect-core";
import { GroupId, TopicName, KafkaError, kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsTopic } from "@spilne/perfect-kafka-kafkajs";
import { createPlatformaticClient } from "@spilne/perfect-kafka-platformatic";
import { eventually, uniqueName } from "./adapter-suite";

const broker = process.argv[2]!;
const selected = process.env.KAFKA_HANDOFF_PROTOCOL;
if (selected && selected !== "consumer" && selected !== "classic")
  throw new Error("Unknown handoff protocol " + selected);
for (const protocol of ["consumer", "classic"] as const) {
  if (selected && selected !== protocol) continue;
  const group = GroupId(uniqueName("handoff"));
  const topic = TopicName(uniqueName("events"));
  await createKafkajsTopic(broker, topic, 2);
  const orders = kafkaConfig<number>()
    .client(
      createPlatformaticClient({
        bootstrapBrokers: [broker],
        streamBufferCapacity: 2,
        consumerOptions:
          protocol === "consumer" ? { groupProtocol: protocol } : { heartbeatInterval: 500 },
      }),
    )
    .topic(topic)
    .group(group)
    .build();
  const publish = (start: number, n: number) =>
    run(
      orders
        .publishBatch(Array.from({ length: n }, (_, i) => ({ key: String(i), value: start + i })))
        .orDie(),
    );
  const rounds = soakRounds();
  const seen = new RecordHistory(5080 + rounds * 1000);
  const memory = retainedHeap(protocol, 24);
  const delivered = new Set<number>();
  let repeatedByFirstWorker = 0;
  const participants = new Set<number>();
  const workers = new Set<AppHandle<void>>();
  let nextId = 0;
  let fenced = 0;
  const stop = async (worker: AppHandle<void>, replacing = false) => {
    const exit = await worker.stop();
    workers.delete(worker);
    if (
      replacing &&
      exit._tag === "Failure" &&
      exit.cause._tag === "Fail" &&
      exit.cause.error instanceof KafkaError &&
      exit.cause.error.operation === "topic.commit.fenced"
    ) {
      // Only a verified successor can establish that the rejected checkpoint
      // was replayed. All other failures and the final stop remain fatal.
      console.log(protocol, "fenced handoff", ++fenced);
      return true;
    }
    assert.ok(exit._tag === "Success", JSON.stringify(exit));
    return false;
  };
  const stats = new SoakStats();
  const start = () => {
    const workerId = nextId++;
    const job = orders
      .worker({ commitIntervalMs: 150 })
      .parallel(2)
      .monitor({
        intervalMs: 1000,
        onSample: (sample) => {
          stats.observe(workerId, sample);
        },
      })
      .drainWithin("15s")
      .handle((value) =>
        sleep(value % 1000 === 0 ? 250 : 5).map(() => {
          if (workerId === 0 && value < 5040) {
            if (delivered.has(value)) repeatedByFirstWorker++;
            delivered.add(value);
          }
          if (workerId < 2) participants.add(workerId);
          stats.record(seen, value);
        }),
      );
    const handle = job.start();
    workers.add(handle);
    return handle;
  };
  try {
    await publish(0, 40);
    await run(
      orders
        .subscribeAck({ fromBeginning: true })
        .take(40)
        .evalMap((e) => e.ack())
        .drain()
        .orDie(),
      { signal: AbortSignal.timeout(30000) },
    );
    let current = start();
    await publish(40, 5000);
    await eventually(() => assert.ok(seen.size >= 10));
    const second = start();
    await eventually(() => assert.equal(seen.size, 5000), { timeoutMs: 60000 });
    assert.ok(stats.report().rebalances > 0);
    assert.ok(BigInt(stats.report().maxLag) > 0n);
    assert.ok(stats.report().commits > 0);
    assert.equal(participants.size, 2);
    await stop(second);
    await publish(5040, 40);
    await eventually(() => assert.equal(seen.size, 5040), { timeoutMs: 45000 });
    for (let id = 40; id < 5080; id++) assert.ok(seen.has(id));
    if (protocol === "classic")
      assert.equal(repeatedByFirstWorker, 0, "First worker repeated its own backlog");

    for (let round = 0; round < rounds; round++) {
      const before = seen.size;
      await publish(40 + before, 1000);
      await eventually(() => assert.ok(seen.size > before));
      const next = start();
      const lost = await stop(current, true);
      current = next;
      await eventually(() => assert.equal(seen.size, before + 1000), { timeoutMs: 45000 });
      if (lost) {
        await eventually(
          async () => {
            const saved = await orders.getCommittedOffsets({ group });
            assert.equal(Number(saved[0]) + Number(saved[1]), 40 + before + 1000);
          },
          { timeoutMs: 45000 },
        );
      }
      for (let n = 40 + before; n < 1040 + before; n++)
        assert.ok(seen.has(n), "Missing record " + n);
      if (round === 2 || round % 25 === 24 || round === rounds - 1) memory();
      console.log(protocol, "roll", round, seen.size, stats.report());
    }
    await stop(current);
    assert.ok(stats.report().assigned);
    const offsets = await orders.getCommittedOffsets({ group });
    assert.equal(Number(offsets[0]) + Number(offsets[1]), 5080 + rounds * 1000);
    const admin = new Kafka({ brokers: [broker], logLevel: logLevel.NOTHING }).admin();
    await admin.connect();
    try {
      const ends = await admin.fetchTopicOffsets(topic);
      assert.equal(ends.length, 2);
      for (const { partition, high } of ends)
        assert.equal(offsets[partition], high, "Commit mismatch on partition " + partition);
    } finally {
      await admin.disconnect();
    }
    console.log(protocol, "handoff", seen.size, offsets, stats.report());
  } finally {
    await Promise.all([...workers].map((worker) => worker.stop()));
    await orders.disconnect();
  }
}
process.exit(0);
