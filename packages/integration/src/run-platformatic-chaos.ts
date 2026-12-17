import assert from "node:assert/strict";
import { run, sleep, type AppHandle } from "@spilne/perfect-core";
import { GroupId, TopicName, kafkaConfig, type KafkaHealth } from "@spilne/perfect-kafka";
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
  const participants = new Set<number>();
  const workers: AppHandle<void>[] = [];
  const samples: KafkaHealth[] = [];
  const start = () => {
    const workerId = workers.length;
    const job = orders
      .worker({ commitIntervalMs: 150 })
      .parallel(2)
      .monitor({
        intervalMs: 1000,
        onSample: (sample) => {
          samples.push(sample);
        },
      })
      .drainWithin("15s")
      .handle((value) =>
        sleep(5).map(() => {
          participants.add(workerId);
          seen.add(value);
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
    assert.ok(samples.some((s) => s.rebalances > 0));
    assert.ok(samples.some((s) => s.partitions.some((p) => p.lag !== null && BigInt(p.lag) > 0n)));
    assert.ok(samples.some((s) => s.commits > 0));
    assert.equal(participants.size, 2);
    await workers[1]!.stop();
    await publish(5040, 40);
    await eventually(() => assert.equal(seen.size, 5040), { timeoutMs: 45000 });
    assert.deepEqual(
      [...seen].sort((a, b) => a - b),
      Array.from({ length: 5040 }, (_, n) => n + 40),
    );
    const rounds = Number(process.env.KAFKA_SOAK_ROUNDS ?? 0);
    assert.ok(Number.isSafeInteger(rounds) && rounds >= 0);
    let current = workers[0]!;
    for (let round = 0; round < rounds; round++) {
      const before = seen.size;
      await publish(40 + before, 1000);
      await eventually(() => assert.ok(seen.size > before));
      start();
      assert.equal((await current.stop())._tag, "Success");
      current = workers.at(-1)!;
      await eventually(() => assert.equal(seen.size, before + 1000), { timeoutMs: 45000 });
      console.log(protocol, "roll", round, seen.size);
    }
    await current.stop();
    for (const worker of workers) {
      const exit = await worker.exit;
      assert.ok(exit._tag === "Success", JSON.stringify(exit));
    }
    assert.ok(samples.some((s) => s.recentEvents.some((e) => e.kind === "assigned")));
    const offsets = await orders.getCommittedOffsets({ group });
    assert.equal(Number(offsets[0]) + Number(offsets[1]), 5080 + rounds * 1000);
    console.log(protocol, "handoff", seen.size, offsets);
  } finally {
    await Promise.all(workers.map((worker) => worker.stop()));
    await orders.disconnect();
  }
}
process.exit(0);
