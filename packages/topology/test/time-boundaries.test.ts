import { describe, expect, test } from "bun:test";
import { sync } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type { Acknowledgeable, Sinkable, Streamable } from "@spilne/perfect-core/connect";
import { ConsumerGroup, JoinBuffer, StreamTopology, TopologyRunner } from "../src";

interface Item {
  readonly ts: number;
}

const codec = { encode: (v: unknown) => v, decode: (v: unknown) => v };

function listSource(times: number[]) {
  return {
    codec,
    subscribe: () => Stream.empty(),
    subscribeAck: () =>
      Stream.fromIterable(
        times.map((ts, offset) => ({
          value: { ts },
          ack: () => sync(() => {}),
          nack: () => sync(() => {}),
          metadata: { partition: 0, offset: String(offset) },
        })),
      ),
  } as unknown as Streamable<Item> & Acknowledgeable<Item>;
}

function listSink<T>() {
  const items: T[] = [];
  const sink = {
    codec,
    publish: (value: T) => sync(() => void items.push(value)),
  } as Sinkable<T>;
  return { items, sink };
}

describe("time boundaries", () => {
  test("an out-of-order record does not reopen emitted sliding windows", async () => {
    const out = listSink<string>();
    const topology = StreamTopology.source(listSource([2_000, 11_000, 6_000]))
      .keyBy(() => "k")
      .sliding({ windowMs: 10_000, slideMs: 5_000 })
      .count()
      .map((row) => `${row.window.start}:${row.count}`)
      .to(out.sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("sliding") });
    await handle.awaitExit();
    await handle.shutdown();

    expect(out.items).toEqual(["0:1", "5000:2", "10000:1"]);
  });

  test("items exactly one join window apart match in either arrival order", () => {
    const leftFirst = new JoinBuffer<string, string>(1_000);
    leftFirst.addLeft("k", "l", 0);
    const rightFirst = new JoinBuffer<string, string>(1_000);
    rightFirst.addRight("k", "r", 1_000);

    expect(rightFirst.addLeft("k", "l", 0)).toEqual([{ left: "l", right: "r" }]);
    expect(leftFirst.addRight("k", "r", 1_000)).toEqual([{ left: "l", right: "r" }]);
  });

  test("a rate limit below one item per second still emits", async () => {
    const out = listSink<Item>();
    const topology = StreamTopology.source(listSource([1])).to(out.sink);
    const handle = await TopologyRunner.run(topology, {
      group: ConsumerGroup("slow"),
      maxItemsPerSecond: 0.9,
    });

    const exits = await Promise.race([handle.awaitExit(), Bun.sleep(2_000).then(() => "stuck")]);
    await handle.shutdown();

    expect(exits).not.toBe("stuck");
    expect(out.items).toEqual([{ ts: 1 }]);
  });
});
