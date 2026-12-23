import { describe, expect, test } from "bun:test";
import { fail, succeed, suspend, sync } from "../src/constructors.js";
import { BrokerQueue } from "../src/connect/broker-queue.js";
import { canonicalJSON } from "../src/connect/canonicalize.js";
import { JsonCodec } from "../src/connect/codec.js";
import { SourceRecordId, StageId, Partition, TopologyId } from "../src/connect/contracts.js";
import { TopologyInstanceId } from "../src/connect/contracts.js";
import { LosslessJsonCodec } from "../src/connect/lossless-codec.js";
import { InMemoryPartitionedState } from "../src/connect/partitioned-state-backend.js";
import * as Pipes from "../src/stream/pipes.js";
import { Stream } from "../src/stream/index.js";

function flakyOnce<A>() {
  let failed = false;
  return (value: A) =>
    suspend(() => {
      if (failed) return succeed(value);
      failed = true;
      return fail("flaky");
    });
}

function resources() {
  const log = { opened: 0, closed: 0 };
  const make = () =>
    Stream.bracket(
      sync(() => ++log.opened),
      () =>
        sync(() => {
          log.closed++;
        }),
    );
  return { log, make };
}

describe("a retried pull releases what the failed attempt opened", () => {
  test("bracket", async () => {
    const { log, make } = resources();
    await make().evalMap(flakyOnce()).retry({ times: 2, delay: 0 }).drain().runExit();
    expect(log).toEqual({ opened: 2, closed: 2 });
  });

  test("flatMap inner stream", async () => {
    const { log, make } = resources();
    await Stream.fromArray([1])
      .flatMap(() => make())
      .evalMap(flakyOnce())
      .retry({ times: 2, delay: 0 })
      .drain()
      .runExit();
    expect(log).toEqual({ opened: 2, closed: 2 });
  });

  test("retryFrom source", async () => {
    const { log, make } = resources();
    await Stream.retryFrom(make, { times: 0 })
      .evalMap(flakyOnce())
      .retry({ times: 2, delay: 0 })
      .drain()
      .runExit();
    expect(log).toEqual({ opened: 2, closed: 2 });
  });

  test("catch recovery stream", async () => {
    const { log, make } = resources();
    await Stream.fail("boom")
      .catch(() => make())
      .evalMap(flakyOnce())
      .retry({ times: 2, delay: 0 })
      .drain()
      .runExit();
    expect(log.closed).toBe(log.opened);
  });
});

test("fromAsyncIterable keeps the value of a pull that timeout cut off", async () => {
  async function* slow() {
    for (const value of [1, 2, 3]) {
      await Bun.sleep(30);
      yield value;
    }
  }
  const values = await Stream.fromAsyncIterable(slow(), String)
    .timeout(5)
    .retry({ times: 50, delay: 0 })
    .orDie()
    .toArray()
    .run();
  expect(values).toEqual([1, 2, 3]);
});

test("xml accepts '>' inside a quoted attribute, also split across chunks", async () => {
  const expected = [
    { type: "open", tag: "a", attributes: { t: "x>y" } },
    { type: "text", text: "body" },
    { type: "close", tag: "a" },
  ] as const;
  for (const chunks of [['<a t="x>y">body</a>'], ['<a t="x>', 'y">body</a>']]) {
    const events = await Stream.fromArray(chunks).through(Pipes.xml).toArray().run();
    expect(events).toEqual([...expected]);
  }
});

test("Stream.range counts down with a negative step and rejects a zero step", async () => {
  expect(await Stream.range(5, 0, -2).toArray().run()).toEqual([5, 3, 1]);
  expect(await Stream.range(0, 5, -1).take(3).toArray().run()).toEqual([]);
  expect(() => Stream.range(0, 5, 0)).toThrow(RangeError);
});

describe("BrokerQueue returns deliveries it never handed out", () => {
  function broker(bodies: string[], options: { failAck?: string; failQuarantine?: string }) {
    const settled: string[] = [];
    const queue = new BrokerQueue<unknown>({
      name: "test",
      codec: JsonCodec,
      send: async () => {},
      quarantine: async ({ body }) => {
        if (body === options.failQuarantine) throw new Error("quarantine");
      },
      receive: async () =>
        bodies.map((body) => ({
          body,
          metadata: {},
          ack: () => {
            if (body === options.failAck) throw new Error("ack");
            settled.push("ack " + body);
          },
          nack: () => {
            settled.push("nack " + body);
          },
        })),
    });
    return { queue, settled };
  }

  test("an acked poison message is not nacked afterwards", async () => {
    const { queue, settled } = broker(["bad1", "1", "bad2"], { failQuarantine: "bad2" });
    await queue.subscribeAck().drain().runExit();
    expect(settled.sort()).toEqual(["ack bad1", "nack 1", "nack bad2"]);
  });

  test("a failed poison ack returns the messages decoded before it", async () => {
    const { queue, settled } = broker(["1", "bad", "2"], { failAck: "bad" });
    await queue.subscribeAck().drain().runExit();
    expect(settled.sort()).toEqual(["nack 1", "nack 2"]);
  });
});

describe("codecs", () => {
  test("canonicalJSON allows a value shared by two places, but not a cycle", () => {
    const shared = { a: 1 };
    const list = [1];
    expect(canonicalJSON([shared, shared, list, list])).toBe('[{"a":1},{"a":1},[1],[1]]');
    const cycle: Record<string, unknown> = {};
    cycle.self = cycle;
    expect(() => canonicalJSON(cycle)).toThrow(TypeError);
  });

  const roundTrip = (value: unknown) =>
    LosslessJsonCodec.decode(JSON.parse(JSON.stringify(LosslessJsonCodec.encode(value))));

  test("round-trips an invalid Date", () => {
    const decoded = roundTrip(new Date(Number.NaN));
    expect(decoded).toBeInstanceOf(Date);
    expect((decoded as Date).getTime()).toBeNaN();
  });

  test("round-trips an own __proto__ key", () => {
    const value: unknown = JSON.parse('{"__proto__":{"a":1}}');
    expect(JSON.stringify(roundTrip(value))).toBe('{"__proto__":{"a":1}}');
  });
});

test("a partition state commit that cannot be copied changes nothing", async () => {
  const state = new InMemoryPartitionedState<unknown>();
  const lease = (await state.acquire({
    scope: { topologyId: TopologyId("t"), stageId: StageId("s"), partition: Partition(0) },
    ownerId: TopologyInstanceId("i"),
    leaseMs: 60_000,
  }))!;
  const commit = state.commit({
    lease,
    sourceId: SourceRecordId("r1"),
    mutations: [
      { type: "put", key: "a", value: 1 },
      { type: "put", key: "b", value: () => {} },
    ],
  });
  await expect(commit).rejects.toThrow();
  expect((await state.load(lease))!.values.size).toBe(0);
});
