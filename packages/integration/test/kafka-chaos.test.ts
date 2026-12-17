import { retainedHeap } from "../src/retained-heap";
import { logLevel } from "kafkajs";
import { connect, Socket } from "node:net";
import { SoakStats, soakRounds, RecordHistory } from "../src/soak";
import { test, expect } from "bun:test";
import { join } from "node:path";
import { rm } from "node:fs/promises";
import { run, sleep, runExit } from "@spilne/perfect-core";
import { TopicName, GroupId, kafkaConfig, type KafkaHealth } from "@spilne/perfect-kafka";
import { createKafkajsTopic, createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";
import { withApacheKafka, withKafka, uniqueName, eventually } from "../src/infra";

if (process.env.KAFKA_CHAOS === "1") {
  const extraMs = soakRounds() * 120000;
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
            [join(import.meta.dir, "../node_modules/.bin/node"), "--expose-gc", output, ctx.broker],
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
    test("a consumer isolated from a live broker catches up after reconnection", async () => {
      const topic = TopicName(uniqueName("isolation"));
      const group = GroupId(uniqueName("g"));
      await createKafkajsTopic(ctx.broker, topic, 1);
      const producer = kafkaConfig<number>()
        .client(createKafkajsClient(ctx.broker))
        .topic(topic)
        .group(group)
        .build();
      const sockets = new Set<Socket>();
      let isolated = false;
      let refused = 0;
      const client = createKafkajsClient({
        brokers: [ctx.broker],
        logLevel: logLevel.NOTHING,
        socketFactory({ host, port, onConnect }) {
          if (isolated) {
            refused++;
            const socket = new Socket();
            queueMicrotask(() =>
              socket.destroy(Object.assign(new Error("isolated"), { code: "ECONNRESET" })),
            );
            return socket;
          }
          const socket = connect({ host, port }, onConnect);
          sockets.add(socket);
          socket.once("close", () => sockets.delete(socket));
          return socket;
        },
      });
      const consumer = kafkaConfig<number>().client(client).topic(topic).group(group).build();
      const seen = new Set<number>();
      const job = consumer
        .worker({ onMissingOffset: "earliest", commitIntervalMs: 100 })
        .recover()
        .drainWithin("15s")
        .handle((value) =>
          sleep(1).map(() => {
            seen.add(value);
          }),
        )
        .start();
      const offset = () => producer.getCommittedOffset({ group });
      try {
        await producer.publish(0).orDie().run();
        await eventually(async () => expect(await offset()).toBe("1"), { timeoutMs: 30000 });
        isolated = true;
        for (const socket of sockets) socket.destroy();
        await producer
          .publishBatch(Array.from({ length: 100 }, (_, i) => ({ value: i + 1, key: "one" })))
          .orDie()
          .run();
        await eventually(() => expect(refused).toBeGreaterThan(0), { timeoutMs: 20000 });
        expect(await offset()).toBe("1");
        expect([...seen]).toEqual([0]);
        isolated = false;
        await eventually(async () => expect(await offset()).toBe("101"), { timeoutMs: 60000 });
        expect([...seen]).toEqual(Array.from({ length: 101 }, (_, i) => i));
      } finally {
        isolated = false;
        const exit = await job.stop();
        await Promise.all([producer.disconnect(), consumer.disconnect()]);
        expect(exit._tag).toBe("Success");
      }
    }, 130000);
    test(
      "worker resumes after a broker restart",
      async () => {
        const topic = TopicName(uniqueName("restart"));
        const group = GroupId(uniqueName("g"));
        await createKafkajsTopic(ctx.broker, topic, 1);
        const orders = kafkaConfig<number>()
          .client(createKafkajsClient(ctx.broker))
          .topic(topic)
          .group(group)
          .build();
        const stop = new AbortController();
        const rounds = soakRounds();
        const seen = new RecordHistory(3 + 500 * rounds);
        const memory = retainedHeap("KafkaJS", 24);
        await run(orders.publish(0).orDie());
        await run(
          orders
            .subscribeAck({ fromBeginning: true })
            .take(1)
            .evalMap((e) => e.ack())
            .drain()
            .orDie(),
        );
        const stats = new SoakStats();
        let latest: KafkaHealth | undefined;
        let retries = 0;
        const exit = runExit(
          orders
            .worker({ concurrency: 1, commitIntervalMs: 200 })
            .recover({
              onRetry: () => {
                retries++;
              },
            })
            .monitor({
              intervalMs: 500,
              stallAfterMs: 5000,
              onSample: (sample) => {
                latest = sample;
                stats.observe(0, sample);
              },
            })
            .drainOn(stop.signal, 15000)
            .handle((n) =>
              sleep(n % 100 === 0 ? 250 : 2).map(() => {
                if (!seen.has(n)) expect(n).toBe(seen.size + 1);
                stats.record(seen, n);
              }),
            ),
        );
        try {
          await run(orders.publish(1).orDie());
          await eventually(async () =>
            expect(await orders.getCommittedOffset({ group })).toBe("2"),
          );
          await ctx.restart();
          await run(orders.publish(2).orDie());
          await eventually(
            async () => expect(await orders.getCommittedOffset({ group })).toBe("3"),
            {
              timeoutMs: 60000,
            },
          );
          expect(seen.size).toBe(2);
          expect(seen.has(1) && seen.has(2)).toBe(true);
          for (let round = 0; round < rounds; round++) {
            const start = 3 + round * 500;
            const batch = Array.from({ length: 500 }, (_, i) => ({ key: "one", value: start + i }));
            await orders.publishBatch(batch).orDie().run();
            await eventually(async () => expect(seen.has(start)).toBe(true));
            await ctx.restart();
            await eventually(
              async () =>
                expect(await orders.getCommittedOffset({ group })).toBe(String(start + 500)),
              { timeoutMs: 60000 },
            );
            for (const { value } of batch) expect(seen.has(value)).toBe(true);
            if (round === 2 || round % 25 === 24 || round === rounds - 1) memory();
            console.log("KafkaJS restart", round, { ...stats.report(), retries });
          }
        } catch (error) {
          console.error(
            "Restart failed",
            JSON.stringify({ seen: seen.size, retries, stats: stats.report(), latest }),
          );
          throw error;
        } finally {
          stop.abort();
          const result = await exit;
          await orders.disconnect();
          if (result._tag === "Failure") console.error("Worker failed", result.cause);
          expect(result._tag).toBe("Success");
        }
      },
      300_000 + extraMs,
    );
  });
}
