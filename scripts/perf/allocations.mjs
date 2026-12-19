import { Session } from "node:inspector/promises";
import assert from "node:assert/strict";
import { eff, Stream, succeed, sync } from "../../packages/core/dist/index.js";
import { kafkaConfig } from "../../packages/kafka/dist/index.js";
import { TestQueue } from "../../packages/core/dist/connect/index.js";

if (!global.gc) throw new Error("Run with node --expose-gc");
const size = 256;
const inputs = Array.from({ length: size }, (_, i) => i);
const generator = eff(function* () {
  let value = 0;
  for (let i = 0; i < size; i++) value = yield* succeed(value + 1);
  return value;
});
const stream = Stream.range(0, size)
  .map((n) => n + 1)
  .filter((n) => n % 2 === 0)
  .toArray();
// Feed prebuilt records through the connector, including decoding and commits.
const records = inputs.map((i) => ({
  topic: "orders",
  partition: 0,
  message: { key: null, value: JSON.stringify({ id: i }), offset: String(i), timestamp: "0" },
}));
let committed;
const client = {
  consumer: () => ({
    async connect() {},
    async subscribe() {},
    async disconnect() {},
    async *stream() {
      yield* records;
    },
    async commitOffsets(rows) {
      committed = rows[0].offset;
    },
  }),
};
const orders = kafkaConfig({ client, topic: "orders", group: "profile" }).worker({
  concurrency: 2,
});
const cases = {
  kafka: async () => {
    committed = undefined;
    let count = 0;
    await orders
      .handle((order) =>
        sync(() => {
          count += order.id;
        }),
      )
      .orDie()
      .run();
    assert.equal(count, (size * (size - 1)) / 2);
    assert.equal(committed, String(size));
  },
  generator: () => assert.equal(generator.runSync(), size),
  stream: () => assert.equal(stream.runSync().length, size / 2),
  worker: async () => {
    let count = 0;
    await new TestQueue(inputs)
      .worker()
      .handle(() => sync(() => ++count))
      .orDie()
      .run();
    assert.equal(count, size);
  },
};

const session = new Session();
session.connect();
try {
  for (const [name, run] of Object.entries(cases)) {
    for (let i = 0; i < 50; i++) await run();
    const rounds = 100;
    const timings = [];
    for (let i = 0; i < 9; i++) {
      const start = performance.now();
      for (let j = 0; j < rounds; j++) await run();
      timings.push(((performance.now() - start) * 1e6) / (size * rounds));
    }
    global.gc();
    const baseline = process.memoryUsage().heapUsed;
    for (let i = 0; i < rounds; i++) await run();
    global.gc();
    const heapDelta = process.memoryUsage().heapUsed - baseline;
    await session.post("HeapProfiler.startSampling", {
      samplingInterval: 4096,
      includeObjectsCollectedByMajorGC: true,
      includeObjectsCollectedByMinorGC: true,
    });
    for (let i = 0; i < rounds; i++) await run();
    const { profile } = await session.post("HeapProfiler.stopSampling");
    const sites = new Map();
    let bytes = 0;
    const visit = ({ callFrame, selfSize, children }) => {
      if (selfSize) {
        const site =
          (callFrame.functionName || "(anonymous)") +
          " " +
          callFrame.url.split("/").at(-1) +
          ":" +
          (callFrame.lineNumber + 1);
        sites.set(site, (sites.get(site) ?? 0) + selfSize);
        bytes += selfSize;
      }
      for (const child of children ?? []) visit(child);
    };
    visit(profile.head);
    global.gc();
    console.log(
      JSON.stringify({
        name,
        medianNsPerItem: Math.round(timings.sort((a, b) => a - b)[4]),
        sampledBytesPerItem: Math.round(bytes / (size * rounds)),
        heapDelta,
        topSites: [...sites].sort((a, b) => b[1] - a[1]).slice(0, 5),
      }),
    );
  }
} finally {
  session.disconnect();
}
