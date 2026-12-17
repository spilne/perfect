import assert from "node:assert/strict";
import { Cause, run, runExit, sleep, type Exit } from "@spilne/perfect-core";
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
  const participants = new Set<AbortController>();
  const workers: Array<{ stop: AbortController; exit: Promise<Exit<unknown, void>> }> = [];
  const samples: KafkaHealth[] = [];
  const start = () => {
    const stop = new AbortController();
    const job = orders
      .worker({ concurrency: 2, commitIntervalMs: 150 })
      .monitor({
        intervalMs: 1000,
        onSample: (sample) => {
          samples.push(sample);
        },
      })
      .handle((value) =>
        sleep(5).map(() => {
          participants.add(stop);
          seen.add(value);
        }),
      );
    workers.push({ stop, exit: runExit(job, { signal: stop.signal }) });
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
    workers[1]!.stop.abort();
    await workers[1]!.exit;
    await publish(5040, 40);
    await eventually(() => assert.equal(seen.size, 5040), { timeoutMs: 45000 });
    assert.deepEqual(
      [...seen].sort((a, b) => a - b),
      Array.from({ length: 5040 }, (_, n) => n + 40),
    );
    workers[0]!.stop.abort();
    for (const worker of workers) {
      const exit = await worker.exit;
      assert.ok(
        exit._tag === "Failure" && Cause.isInterruptedOnly(exit.cause),
        JSON.stringify(exit),
      );
    }
    const offsets = await orders.getCommittedOffsets({ group });
    assert.equal(Number(offsets[0]) + Number(offsets[1]), 5080);
    console.log(protocol, "handoff", seen.size, offsets);
  } finally {
    for (const worker of workers) worker.stop.abort();
    await Promise.all(workers.map((w) => w.exit));
    await orders.disconnect();
  }
}
process.exit(0);
