// Bounded input. Run with Bun's CPU profiler to separate queue overhead from driver IO.
import { strict as assert } from "node:assert";
import { sync } from "../../packages/core/src";
import { queueWorker } from "../../packages/core/src/connect";
import { Stream } from "../../packages/core/src/stream";

const check = process.argv.includes("--check");
const rounds = Number(process.env.ROUNDS ?? 5);
const messages = Number(process.env.MESSAGES ?? 100000);
assert(
  Number.isSafeInteger(messages) && messages > 0 && Number.isSafeInteger(rounds) && rounds > 0,
);
const noop = sync(() => {});
for (const concurrency of [1, 8]) {
  for (const batchSize of concurrency === 1 ? [1] : [1, 8]) {
    let baseline = 0;
    for (const monitor of [false, true]) {
      let completed = 0,
        acknowledged = 0,
        reported = 0;
      const handler = sync(() => {
        completed++;
      });
      const ack = sync(() => {
        acknowledged++;
      });
      const batch = Array.from({ length: batchSize }, (_, value) => ({
        value,
        ack: () => ack,
        nack: () => noop,
        metadata: {},
      }));
      const source = Stream.repeat(sync(() => batch))
        .flatMap((entries) => Stream.fromArray(entries))
        .take(messages);
      const worker = queueWorker({ source, concurrency, context: (e) => e.metadata });
      const app = (
        monitor
          ? worker.monitor({
              onSample: (sample) => {
                if (sample.closed) reported = sample.handled;
              },
            })
          : worker
      ).handle(() => handler);
      const rates: number[] = [];
      const heap: number[] = [];
      const durations: number[] = [];
      const allocations: number[] = [];
      for (let r = 0; r <= rounds; r++) {
        acknowledged = completed = reported = 0;
        const before = process.memoryUsage().heapUsed;
        const started = performance.now();
        await app.run();
        const elapsed = performance.now() - started;
        assert.equal(completed, messages);
        assert.equal(acknowledged, messages);
        if (monitor) assert.equal(reported, messages);
        if (r > 0) {
          rates.push(Math.round((messages * 1000) / elapsed));
          durations.push(elapsed);
          allocations.push(Math.round((process.memoryUsage().heapUsed - before) / 1024));
        }
        await Bun.sleep(0);
        Bun.gc(true);
        heap.push(Math.round(process.memoryUsage().heapUsed / 1024));
      }
      rates.sort((a, b) => a - b);
      const median = rates[Math.floor(rounds / 2)]!;
      if (!monitor) baseline = median;
      const retainedKiB = heap.at(-1)! - heap[0]!;
      const p95Ms = durations.sort((a, b) => a - b)[Math.ceil(rounds * 0.95) - 1]!;
      const ratio = median / baseline;
      console.log(
        JSON.stringify({
          concurrency,
          batchSize,
          monitor,
          medianPerSecond: median,
          p95RoundMs: p95Ms,
          throughputRatio: ratio,
          retainedKiB,
          peakHeapDeltaKiB: Math.max(...allocations),
          heapKiB: heap,
        }),
      );
      if (check) {
        assert(median > 50000, "delivery throughput below 50k/s");
        assert(p95Ms < Math.max(500, messages / 20), "worker round slower than 20k/s");
        assert(ratio > 0.1, "monitoring consumed over 90% of throughput");
        assert(retainedKiB < 8192, "retained heap grew by 8 MiB");
      }
    }
  }
}
