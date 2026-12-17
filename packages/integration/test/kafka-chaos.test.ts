import { test, expect } from "bun:test";
import { join } from "node:path";
import { rm } from "node:fs/promises";
import { run, sync, runExit } from "@spilne/perfect-core";
import { TopicName, GroupId, kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsTopic, createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";
import { withApacheKafka, withKafka, uniqueName, eventually } from "../src/infra";

if (process.env.KAFKA_CHAOS === "1") {
  const extraMs = Number(process.env.KAFKA_SOAK_ROUNDS ?? 0) * 120000;
  withApacheKafka("Platformatic chaos", (ctx) => {
    test(
      "another group member joins while slow handlers process a backlog",
      async () => {
        const output = join(import.meta.dir, "..", uniqueName(".suite-chaos") + ".mjs");
        try {
          const bundle = Bun.spawn(
            [
              "bun",
              "build",
              join(import.meta.dir, "../src/run-platformatic-chaos.ts"),
              "--target=node",
              "--external=kafkajs",
              "--external=@platformatic/kafka",
              "--outfile=" + output,
            ],
            { stderr: "inherit" },
          );
          expect(await bundle.exited).toBe(0);
          const child = Bun.spawn(
            [join(import.meta.dir, "../node_modules/.bin/node"), output, ctx.broker],
            { stdout: "inherit", stderr: "inherit" },
          );
          const timeout = setTimeout(() => child.kill(9), 240000 + extraMs);
          try {
            expect(await child.exited).toBe(0);
          } finally {
            clearTimeout(timeout);
          }
        } finally {
          await rm(output, { force: true });
        }
      },
      300_000 + extraMs,
    );
  });
  withKafka("KafkaJS chaos", (ctx) => {
    test("worker resumes after a broker restart", async () => {
      const topic = TopicName(uniqueName("restart"));
      const group = GroupId(uniqueName("g"));
      await createKafkajsTopic(ctx.broker, topic, 1);
      const orders = kafkaConfig<number>()
        .client(createKafkajsClient(ctx.broker))
        .topic(topic)
        .group(group)
        .build();
      const stop = new AbortController();
      const seen = new Set<number>();
      await run(orders.publish(0).orDie());
      await run(
        orders
          .subscribeAck({ fromBeginning: true })
          .take(1)
          .evalMap((e) => e.ack())
          .drain()
          .orDie(),
      );
      const exit = runExit(
        orders
          .worker({ concurrency: 1, commitIntervalMs: 200 })
          .recover()
          .drainOn(stop.signal, 15000)
          .handle((n) =>
            sync(() => {
              seen.add(n);
            }),
          ),
      );
      try {
        await run(orders.publish(1).orDie());
        await eventually(async () => expect(await orders.getCommittedOffset({ group })).toBe("2"));
        await ctx.restart();
        await run(orders.publish(2).orDie());
        await eventually(async () => expect(await orders.getCommittedOffset({ group })).toBe("3"), {
          timeoutMs: 60000,
        });
        expect([...seen]).toEqual([1, 2]);
      } finally {
        stop.abort();
        const result = await exit;
        await orders.disconnect();
        expect(result._tag).toBe("Success");
      }
    }, 300_000);
  });
}
