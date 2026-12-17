import { expect, test } from "bun:test";
import { StreamTopology } from "../src";
import type { TestSource } from "../src";
import type { Sinkable } from "@spilne/perfect-core/connect";
function offline(): never {
  throw new Error("real endpoint used");
}
const codec = { encode: offline, decode: offline };
const source: TestSource<number> = { codec, subscribe: offline, subscribeAck: offline };
const sink: Sinkable<number> = { codec, publish: offline };

test("isolates both branches and counts filtered inputs", async () => {
  const other = { ...sink };
  const graph = StreamTopology.source(source)
    .filter((n) => n > 0)
    .map((n) => 2 * n)
    .branch({ sink, when: (n) => n > 2 }, { sink: other });
  const script = graph
    .test(source, sink)
    .publish(0)
    .publish(1)
    .publish(2)
    .expectOutput(4)
    .expectCommitted(3)
    .expectNoPending();
  await script.run();
  await script.run();
  await graph.test(source, other).publish(1).expectOutput(2).run();
});
test("uses real event-time windows without sleeping", async () => {
  const graph = StreamTopology.source(source)
    .keyBy(() => "all")
    .tumbling("1m", { name: "minute" })
    .count()
    .map((row) => row.count)
    .to(sink);
  await graph
    .test(source, sink)
    .publish(1)
    .publish(2)
    .advanceBy("1m")
    .publish(3)
    .expectOutput(2, 1)
    .expectNoPending()
    .run();
});
test("a rejected sink leaves the source pending", async () => {
  const graph = StreamTopology.source(source).to(sink);
  const result = await graph
    .test(source, sink)
    .publish(1)
    .failSink("offline")
    .expectFailure("offline")
    .expectCommitted(0)
    .run();
  expect(result.pending).toEqual([1]);
  await expect(graph.test({ ...source }, sink).run()).rejects.toThrow("Unbound");
  await expect(graph.test(source, { ...sink }).run()).rejects.toThrow("Unbound");
});

test("advancing time expires keyed state independently of input chunking", async () => {
  const graph = StreamTopology.source(source)
    .keyBy(() => "k")
    .process(
      {
        ttlMs: 10,
        init: () => 0,
        process: (count: number) => ({ state: count + 1, emit: count + 1 }),
      },
      { name: "ttl" },
    )
    .to(sink);
  await graph
    .test(source, sink)
    .publish(1)
    .publish(2)
    .advanceBy(11)
    .publish(3)
    .expectOutput(1, 2, 1)
    .run();
});

test("checkpoint recovery skips committed inputs after lost acks and manual replay", async () => {
  const graph = StreamTopology.source(source)
    .keyBy(() => "counter")
    .process(
      {
        init: () => 0,
        process: (n: number, value) => ({ state: n + value, emit: n + value }),
      },
      { name: "total" },
    )
    .to(sink);
  const result = await graph
    .test(source, sink)
    .publish(2)
    .crashBeforeAck()
    .publish(3)
    .crashBeforeAck()
    .advanceBy("2s")
    .publish(4)
    .replayFrom(0)
    .expectOutput(2, 5, 9)
    .expectNoPending()
    .expectCommitted(3)
    .run();
  expect(result.attempts).toBe(4);
  expect(result.checkpoints).toEqual([0, 1]);
});
