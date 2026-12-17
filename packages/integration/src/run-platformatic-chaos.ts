import { Kafka, logLevel } from "kafkajs";
import { SoakStats, soakRounds } from "./soak";
import assert from "node:assert/strict";
import { run, sleep, type AppHandle } from "@spilne/perfect-core";
import { GroupId, TopicName, kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsTopic } from "@spilne/perfect-kafka-kafkajs";
import { createPlatformaticClient } from "@spilne/perfect-kafka-platformatic";
import { eventually, uniqueName } from "./adapter-suite";

const broker = process.argv[2]!;
for (const protocol of ["consumer", "classic"] as const) {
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
  const seen = new Set<number>();
  const delivered = new Set<number>();
  let repeatedByFirstWorker = 0;
  const participants = new Set<number>();
  const workers: AppHandle<void>[] = [];
  const stats = new SoakStats();
  const start = () => {
    const workerId = workers.length;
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
          participants.add(workerId);
          stats.record(seen, value);
        }),
      );
    workers.push(job.start());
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
    start();
    await publish(40, 5000);
    await eventually(() => assert.ok(seen.size >= 10));
    start();
    await eventually(() => assert.equal(seen.size, 5000), { timeoutMs: 60000 });
    assert.ok(stats.report().rebalances > 0);
    assert.ok(BigInt(stats.report().maxLag) > 0n);
    assert.ok(stats.report().commits > 0);
    assert.equal(participants.size, 2);
    await workers[1]!.stop();
    await publish(5040, 40);
    await eventually(() => assert.equal(seen.size, 5040), { timeoutMs: 45000 });
    assert.deepEqual(
      [...seen].sort((a, b) => a - b),
      Array.from({ length: 5040 }, (_, n) => n + 40),
    );
    if (protocol === "classic")
      assert.equal(repeatedByFirstWorker, 0, "First worker repeated its own backlog");
    const rounds = soakRounds();

    let current = workers[0]!;
    for (let round = 0; round < rounds; round++) {
      const before = seen.size;
      await publish(40 + before, 1000);
      await eventually(() => assert.ok(seen.size > before));
      start();
      assert.equal((await current.stop())._tag, "Success");
      current = workers.at(-1)!;
      await eventually(() => assert.equal(seen.size, before + 1000), { timeoutMs: 45000 });
      for (let n = 40 + before; n < 1040 + before; n++)
        assert.ok(seen.has(n), "Missing record " + n);
      console.log(protocol, "roll", round, seen.size, stats.report());
    }
    await current.stop();
    for (const worker of workers) {
      const exit = await worker.exit;
      assert.ok(exit._tag === "Success", JSON.stringify(exit));
    }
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
    await Promise.all(workers.map((worker) => worker.stop()));
    await orders.disconnect();
  }
}
process.exit(0);
