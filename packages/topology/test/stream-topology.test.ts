import { describe, test, expect } from "bun:test";
import { Exit, fail, fromPromise, succeed, sync, type Throws } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type { Streamable, Acknowledgeable, Sinkable, Codec } from "@spilne/perfect-core/connect";
import {
  InMemoryPartitionedState,
  Partition,
  type TransactionalPartitionedStateBackend,
} from "@spilne/perfect-core/connect";
import {
  StreamTopology,
  TopologyRunner,
  type TopologyHandle,
  WindowManager,
  JoinBuffer,
  ConsumerGroup,
  CheckpointName,
  InMemoryState,
  type TimeWindow,
} from "../src";

// ---------------------------------------------------------------------------
// Test helpers — in-memory source/sink that implement the connect contracts
// ---------------------------------------------------------------------------

function createTestSource<T>(items: T[]): Streamable<T> & Acknowledgeable<T> {
  const codec: Codec<T> = {
    encode: (v: T) => JSON.stringify(v),
    decode: (raw: unknown) => JSON.parse(raw as string),
  };
  return {
    codec,
    subscribe: () => Stream.fromIterable(items),
    subscribeAck: () =>
      Stream.fromIterable(
        items.map((value) => ({
          value,
          ack: () => succeed(undefined),
          nack: () => succeed(undefined),
          metadata: {},
        })),
      ),
  };
}

function createTestSink<T>(): Sinkable<T> & { items: T[] } {
  const items: T[] = [];
  return {
    items,
    codec: {
      encode: (v: T) => JSON.stringify(v),
      decode: (raw: unknown) => JSON.parse(raw as string),
    },
    publish: (value: T) => sync(() => void items.push(value)),
  };
}

// ---------------------------------------------------------------------------
// StreamTopology builder — API shape tests
// ---------------------------------------------------------------------------

describe("StreamTopology builder — declarative processing DAG", () => {
  test("preserves typed sink errors in awaitExit", async () => {
    interface RemoteError {
      readonly _tag: "RemoteError";
    }

    const error: RemoteError = { _tag: "RemoteError" };
    const sink: Sinkable<number, Throws<RemoteError>> = {
      codec: { encode: (value) => value, decode: (value) => value as number },
      publish: () => fail(error),
    };

    const topology = StreamTopology.source(createTestSource([1])).to(sink);
    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("typed-failure") });
    try {
      expect(await handle.awaitExit()).toEqual([Exit.fail(error)]);
    } finally {
      await handle.shutdown();
    }
  });

  test("builds a source → map → filter → sink topology", () => {
    const source = createTestSource([1, 2, 3]);
    const sink = createTestSink<number>();

    const topology = StreamTopology.source(source)
      .map((n) => n * 2)
      .filter((n) => n > 2)
      .to(sink);

    expect(topology.compiled.sinks).toHaveLength(1);
  });

  test("builds a keyed topology with tumbling window", () => {
    const source = createTestSource([{ userId: "a", ts: 1000 }]);
    const sink = createTestSink<{
      key: string;
      window: { start: number; end: number };
      count: number;
    }>();

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.userId)
      .tumbling("1m")
      .aggregate({
        init: () => ({ count: 0 }),
        add: (state) => ({ count: state.count + 1 }),
        emit: (key, window, state) => ({ key, window, count: state.count }),
      })
      .to(sink);

    expect(topology.compiled.sinks).toHaveLength(1);
  });

  test("builds a keyed topology with sliding window", () => {
    const source = createTestSource([{ cardId: "x", amount: 100, ts: 1000 }]);

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.cardId)
      .sliding({ windowMs: "10m", slideMs: "1m" })
      .count()
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("builds a keyed topology with session window", () => {
    const source = createTestSource([{ userId: "a", page: "/home", ts: 1000 }]);

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.userId)
      .session("30s")
      .aggregate({
        init: () => ({ pages: [] as string[] }),
        add: (state, pv) => ({ pages: [...state.pages, pv.page] }),
        emit: (key, window, state) => ({ key, window, pageCount: state.pages.length }),
      })
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("builds a keyed topology with stateful process", () => {
    const source = createTestSource([{ sensorId: "s1", temp: 22.5, ts: 1000 }]);

    const topology = StreamTopology.source(source)
      .keyBy((r) => r.sensorId)
      .process({
        init: () => ({ avg: 0 }),
        process: (state, reading) => ({
          state: { avg: state.avg * 0.7 + reading.temp * 0.3 },
          emit: { sensorId: reading.sensorId, movingAvg: state.avg },
        }),
      })
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("builds a join topology", () => {
    const orders = createTestSource([{ customerId: "c1", amount: 100, ts: 1000 }]);
    const customers = createTestSource([{ customerId: "c1", name: "Alice", ts: 900 }]);

    const topology = StreamTopology.source(orders)
      .keyBy((o) => o.customerId)
      .join(
        StreamTopology.source(customers).keyBy((c) => c.customerId),
        { windowMs: 60_000 },
      )
      .map(({ left, right }) => ({
        orderId: left.amount,
        customerName: right.name,
      }))
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("supports keyed dedup", () => {
    const source = createTestSource([
      { id: "1", data: "a" },
      { id: "1", data: "b" },
      { id: "2", data: "c" },
    ]);

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.id)
      .dedupe((e) => e.id)
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("supports mapAsync with concurrency", () => {
    const source = createTestSource([1, 2, 3]);

    const topology = StreamTopology.source(source)
      .mapAsync(5, async (n) => n * 2)
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("windowed count shorthand produces correct aggregate", () => {
    const source = createTestSource([{ region: "US", ts: 1000 }]);

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.region)
      .tumbling(60_000)
      .count()
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });

  test("windowed sum shorthand produces correct aggregate", () => {
    const source = createTestSource([{ region: "US", amount: 100, ts: 1000 }]);

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.region)
      .tumbling(60_000)
      .sum((e) => e.amount)
      .build();

    expect(topology.compiled.nodes).toHaveLength(1);
  });
});

// ---------------------------------------------------------------------------
// TopologyRunner — end-to-end execution tests
// ---------------------------------------------------------------------------

async function finish(handle: TopologyHandle) {
  const exits = await handle.awaitExit();
  await handle.shutdown();
  expect(exits.map((exit) => exit._tag)).toEqual(["Success"]);
}

describe("TopologyRunner — compiles and runs a topology", () => {
  test("restores an assigned partition before delivery and releases it after revocation", async () => {
    const events: string[] = [];
    const state = new InMemoryPartitionedState();
    const acquire = state.acquire.bind(state);
    const load = state.load.bind(state);
    const release = state.release.bind(state);
    state.acquire = async (params) => {
      events.push("acquire");
      return acquire(params);
    };
    state.load = async (lease) => {
      events.push("restore");
      return load(lease);
    };
    state.release = async (lease) => {
      events.push("release");
      return release(lease);
    };
    let lifecycle:
      | {
          assigned(params: { partitions: readonly Partition[] }): Promise<void>;
          revoking(params: { partitions: readonly Partition[] }): Promise<void>;
        }
      | undefined;
    let closed = false;
    const envelope = {
      value: 1,
      ack: () => sync(() => void events.push("ack")),
      nack: () => succeed(undefined),
      metadata: { topic: "managed", partition: 0, offset: "1" },
    };
    const managedSource = {
      ...createTestSource([1]),
      subscribeAck: () => Stream.fromIterable([envelope]),
      subscribeAckManaged: () => ({
        stream: Stream.fromEffect(
          fromPromise(
            async () => {
              await lifecycle!.assigned({ partitions: [Partition(0)] });
              return envelope;
            },
            (error) => error,
          ),
        ),
        setPartitionLifecycle(value: typeof lifecycle) {
          lifecycle = value;
        },
        async close() {
          if (closed) return;
          closed = true;
          await lifecycle!.revoking({ partitions: [Partition(0)] });
        },
      }),
    };
    const sink = createTestSink<number>();
    sink.publish = (value) =>
      sync(() => {
        events.push("publish");
        sink.items.push(value);
      });

    const handle = await TopologyRunner.run(StreamTopology.source(managedSource).to(sink), {
      group: ConsumerGroup("managed-lifecycle"),
      partitionedStateBackend: state,
    });
    await handle.awaitExit();

    expect(events.indexOf("restore")).toBeLessThan(events.indexOf("publish"));
    expect(events.indexOf("ack")).toBeLessThan(events.indexOf("release"));
    await handle.shutdown();
  });

  test("isolates keyed state by source partition", async () => {
    const source = createTestSource([{ id: "same" }, { id: "same" }]);
    source.subscribeAck = () =>
      Stream.fromIterable(
        [0, 1].map((partition) => ({
          value: { id: "same" },
          ack: () => succeed(undefined),
          nack: () => succeed(undefined),
          metadata: { topic: "partitioned", partition, offset: "1" },
        })),
      );
    const sink = createTestSink<number>();
    const topology = StreamTopology.source(source)
      .keyBy((value) => value.id)
      .process<number, number>({
        init: () => 0,
        process: (count) => ({ state: count + 1, emit: count + 1 }),
      })
      .to(sink);

    const handle = await TopologyRunner.run(topology, {
      group: ConsumerGroup("partition-isolation"),
      partitionedStateBackend: new InMemoryPartitionedState(),
    });
    await handle.awaitExit();

    expect(sink.items).toEqual([1, 1]);
    await handle.shutdown();
  });

  test("publishes before committing progress and acknowledging the source", async () => {
    const events: string[] = [];
    const state = new InMemoryPartitionedState();
    const commit = state.commit.bind(state);
    state.commit = async (change) => {
      events.push("state");
      return commit(change);
    };
    const source = createTestSource([1]);
    source.subscribeAck = () =>
      Stream.fromIterable([
        {
          value: 1,
          ack: () => sync(() => void events.push("ack")),
          nack: () => succeed(undefined),
          metadata: { topic: "input", partition: 0, offset: "1" },
        },
      ]);
    const sink = createTestSink<number>();
    sink.publish = (value) =>
      sync(() => {
        events.push("publish");
        sink.items.push(value);
      });

    const handle = await TopologyRunner.run(StreamTopology.source(source).to(sink), {
      group: ConsumerGroup("test-delivery-order"),
      partitionedStateBackend: state,
    });
    await handle.awaitExit();

    expect(events).toEqual(["publish", "state", "ack"]);
    await handle.shutdown();
  });

  test("does not commit progress or acknowledge when publication fails", async () => {
    const events: string[] = [];
    const state = new InMemoryPartitionedState();
    const commit = state.commit.bind(state);
    state.commit = async (change) => {
      events.push("state");
      return commit(change);
    };
    const source = createTestSource([1]);
    source.subscribeAck = () =>
      Stream.fromIterable([
        {
          value: 1,
          ack: () => sync(() => void events.push("ack")),
          nack: () => succeed(undefined),
          metadata: { topic: "input", partition: 0, offset: "1" },
        },
      ]);
    // This sink's publish fails, so its type has to admit an error.
    const sink: Sinkable<number, Throws<Error>> = createTestSink<number>();
    sink.publish = () => fail(new Error("publish failed"));

    const handle = await TopologyRunner.run(StreamTopology.source(source).to(sink), {
      group: ConsumerGroup("test-publication-failure"),
      partitionedStateBackend: state,
    });
    const exits = await handle.awaitExit();

    expect(exits[0]?._tag).toBe("Failure");
    expect(events).toEqual([]);
    await handle.shutdown();
  });

  for (const rejectAudit of [false, true])
    test(
      rejectAudit
        ? "rolls back a failed secondary publication before acknowledgement"
        : "runs both publications, state, and acknowledgement in one transaction domain",
      async () => {
        const events: string[] = [];
        const domain = {};
        const memory = new InMemoryPartitionedState();
        const state: TransactionalPartitionedStateBackend<unknown, object> = {
          transactionDomain: domain,
          acquire: (params) => memory.acquire(params),
          renew: (params) => memory.renew(params),
          load: (lease) => memory.load(lease),
          isProcessed: (params) => memory.isProcessed(params),
          commit: (change) => memory.commit(change),
          release: (lease) => memory.release(lease),
          transaction: async (work) => {
            events.push("begin");
            const value = await work(domain).catch((error) => {
              events.push("rollback");
              throw error;
            });
            events.push("commit");
            return value;
          },
          commitInTransaction: async () => {
            events.push("state");
            return "committed";
          },
        };
        // The non-transactional ack fails, so the source's type has to admit an error.
        const source: Acknowledgeable<number, Throws<Error>> & Streamable<number, Throws<Error>> =
          createTestSource([1]);
        source.subscribeAck = () =>
          Stream.fromIterable([
            {
              value: 1,
              transactionDomain: domain,
              ack: () => fail(new Error("non-transactional ack must not run")),
              ackInTransaction: async () => void events.push("ack"),
              nack: () => succeed(undefined),
              metadata: { topic: "input", partition: 0, offset: "1" },
            },
          ]);
        const sink = {
          ...createTestSink<number>(),
          transactionDomain: domain,
          publish: () => fail(new Error("non-transactional publish must not run")),
          publishInTransaction: async (_transaction: object, value: number) => {
            events.push(`publish:${value}`);
          },
        };

        const audit = {
          ...sink,
          publishInTransaction: async (tx: object, value: number) => {
            expect(tx).toBe(domain);
            events.push(`audit:${value}`);
            if (rejectAudit) throw new Error("unavailable");
          },
        };
        const handle = await TopologyRunner.run(StreamTopology.source(source).to(sink, audit), {
          group: ConsumerGroup("test-exactly-once"),
          partitionedStateBackend: state,
          deliveryGuarantee: "exactly-once",
        });
        const exits = await handle.awaitExit();
        expect(exits[0]?._tag).toBe(rejectAudit ? "Failure" : "Success");

        expect(events).toEqual([
          "begin",
          "state",
          "publish:1",
          "audit:1",
          ...(rejectAudit ? ["rollback"] : ["ack", "commit"]),
        ]);
        await handle.shutdown();
      },
    );

  test("does not republish a known duplicate in exactly-once mode", async () => {
    const events: string[] = [];
    const domain = {};
    const memory = new InMemoryPartitionedState();
    const state: TransactionalPartitionedStateBackend<unknown, object> = {
      transactionDomain: domain,
      acquire: (params) => memory.acquire(params),
      renew: (params) => memory.renew(params),
      load: (lease) => memory.load(lease),
      isProcessed: async () => true,
      commit: (change) => memory.commit(change),
      release: (lease) => memory.release(lease),
      transaction: async (work) => work(domain),
      commitInTransaction: async () => "duplicate",
    };
    // The non-transactional ack fails, so the source's type has to admit an error.
    const source: Acknowledgeable<number, Throws<Error>> & Streamable<number, Throws<Error>> =
      createTestSource([1]);
    source.subscribeAck = () =>
      Stream.fromIterable([
        {
          value: 1,
          transactionDomain: domain,
          ack: () => fail(new Error("non-transactional ack must not run")),
          ackInTransaction: async () => void events.push("ack"),
          nack: () => succeed(undefined),
          metadata: { topic: "input", partition: 0, offset: "1" },
        },
      ]);
    const sink = {
      ...createTestSink<number>(),
      transactionDomain: domain,
      publish: () => fail(new Error("non-transactional publish must not run")),
      publishInTransaction: async () => void events.push("publish"),
    };

    const handle = await TopologyRunner.run(StreamTopology.source(source).to(sink), {
      group: ConsumerGroup("test-exactly-once-duplicate"),
      partitionedStateBackend: state,
      deliveryGuarantee: "exactly-once",
    });
    await handle.awaitExit();

    expect(events).toEqual(["ack"]);
    await handle.shutdown();
  });

  test("rejects exactly-once mode without a shared transactional backend", async () => {
    await expect(
      TopologyRunner.run(
        StreamTopology.source(createTestSource([1])).to(createTestSink<number>()),
        {
          group: ConsumerGroup("test-invalid-exactly-once"),
          deliveryGuarantee: "exactly-once",
        },
      ),
    ).rejects.toThrow("transactional partitionedStateBackend");
  });

  test("reports natural completion through awaitExit", async () => {
    const topology = StreamTopology.source(createTestSource([1])).to(createTestSink<number>());
    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-exit") });

    const exits = await handle.awaitExit();

    expect(exits).toHaveLength(1);
    expect(exits[0]?._tag).toBe("Success");
    expect(handle.isRunning()).toBe(false);
    await handle.shutdown();
  });

  test("reports acknowledgement failures through awaitExit", async () => {
    const source: Streamable<number, Throws<Error>> & Acknowledgeable<number, Throws<Error>> =
      createTestSource([1]);
    source.subscribeAck = () =>
      Stream.fromIterable([
        {
          value: 1,
          ack: () => fail(new Error("ack failed")),
          nack: () => succeed(undefined),
          metadata: {},
        },
      ]);
    const handle = await TopologyRunner.run(
      StreamTopology.source(source).to(createTestSink<number>()),
      { group: ConsumerGroup("test-ack-failure"), ackBatchSize: 1 },
    );

    const exits = await handle.awaitExit();

    expect(exits[0]?._tag).toBe("Failure");
    expect(handle.isRunning()).toBe(false);
    await handle.shutdown();
  });

  test("process refreshes TTL, evicts cold keys across restarts and deletes explicitly", async () => {
    const state = new InMemoryState<string, unknown>();
    const group = ConsumerGroup("sessions");
    const visit = async (now: number, key: string, remove = false) => {
      const sink = createTestSink<number>();
      const topology = StreamTopology.source(createTestSource([{ key, remove }]))
        .keyBy((item) => item.key)
        .process(
          {
            ttlMs: 10,
            init: () => 0,
            process: (count: number, item) =>
              item.remove ? { delete: true, emit: count } : { state: count + 1, emit: count + 1 },
          },
          { name: "sessions" },
        )
        .to(sink);
      await finish(
        await TopologyRunner.run(topology, { group, stateBackend: state, stateClock: () => now }),
      );
      return sink.items;
    };
    expect(await visit(0, "a")).toEqual([1]);
    expect(await visit(1, "b")).toEqual([1]);
    expect(await visit(9, "a")).toEqual([2]);
    expect(await visit(11, "a")).toEqual([3]);
    expect((await state.keys()).filter((key) => key.endsWith(":b"))).toEqual([]);
    expect(await visit(21, "a")).toEqual([1]);
    expect(await visit(22, "a", true)).toEqual([1]);
    expect((await state.keys()).filter((key) => key.endsWith(":a"))).toEqual([]);
    expect(await visit(23, "a")).toEqual([1]);
  });

  test("deleting a migrated key does not resurrect it from the old checkpoint", async () => {
    const group = ConsumerGroup("legacy-delete");
    const state = new InMemoryState<string, unknown>();
    await state.put("process-map:0", [
      ["x", 10],
      ["y", 20],
    ]);
    await state.checkpoint({ name: CheckpointName("topology:" + group) });
    for (const keys of [["x"], ["x", "y"]]) {
      const sink = createTestSink<number>();
      const topology = StreamTopology.source(createTestSource(keys))
        .keyBy((key) => key)
        .process(
          { init: () => 0, process: (n: number) => ({ delete: true, emit: n }) },
          { name: "0" },
        )
        .to(sink);
      await finish(await TopologyRunner.run(topology, { group, stateBackend: state }));
      expect(sink.items).toEqual(keys.length === 1 ? [10] : [0, 20]);
    }
  });

  test("rejects invalid state lifetimes before starting a runner", () => {
    for (const ttlMs of [NaN, 0, -1, Infinity]) {
      expect(() =>
        StreamTopology.source(createTestSource([1]))
          .keyBy(String)
          .process({ ttlMs, init: () => 0, process: (state: number) => ({ state }) }),
      ).toThrow(RangeError);
    }
  });

  test("restores keyed process state before consuming the first item", async () => {
    const group = ConsumerGroup("test-restore-before-run");
    const state = new InMemoryState<string, unknown>();
    await state.put("process-map:0", [["sensor", { count: 41 }]]);
    await state.checkpoint({ name: CheckpointName(`topology:${group}`) });
    const sink = createTestSink<number>();
    const topology = StreamTopology.source(createTestSource([{ id: "sensor" }]))
      .keyBy((event) => event.id)
      .process<{ count: number }, number>({
        init: () => ({ count: 0 }),
        process: (current) => ({
          state: { count: current.count + 1 },
          emit: current.count + 1,
        }),
      })
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group, stateBackend: state });
    await handle.awaitExit();

    expect(sink.items).toEqual([42]);
    await handle.shutdown();
  });

  test("runs source → map → sink", async () => {
    const source = createTestSource([1, 2, 3, 4, 5]);
    const sink = createTestSink<number>();

    const topology = StreamTopology.source(source)
      .map((n) => n * 10)
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-map") });

    // Give the stream time to process
    await finish(handle);

    expect(sink.items).toEqual([10, 20, 30, 40, 50]);
  });

  test("runs source → filter → sink", async () => {
    const source = createTestSource([1, 2, 3, 4, 5, 6]);
    const sink = createTestSink<number>();

    const topology = StreamTopology.source(source)
      .filter((n) => n % 2 === 0)
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-filter") });
    await finish(handle);

    expect(sink.items).toEqual([2, 4, 6]);
  });

  test("runs source → mapAsync → sink", async () => {
    const source = createTestSource([1, 2, 3]);
    const sink = createTestSink<string>();

    const topology = StreamTopology.source(source)
      .mapAsync(2, async (n) => `item-${n}`)
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-async") });
    await finish(handle);

    expect(sink.items).toEqual(["item-1", "item-2", "item-3"]);
  });

  test("runs keyed stateful process", async () => {
    const source = createTestSource([
      { sensorId: "s1", temp: 20, ts: 1000 },
      { sensorId: "s1", temp: 22, ts: 2000 },
      { sensorId: "s2", temp: 30, ts: 1500 },
      { sensorId: "s1", temp: 24, ts: 3000 },
    ]);
    const sink = createTestSink<{ sensorId: string; count: number }>();

    const topology = StreamTopology.source(source)
      .keyBy((r) => r.sensorId)
      .process<{ count: number }, { sensorId: string; count: number }>({
        init: () => ({ count: 0 }),
        process: (state, reading) => ({
          state: { count: state.count + 1 },
          emit: { sensorId: reading.sensorId, count: state.count + 1 },
        }),
      })
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-process") });
    await finish(handle);

    expect(sink.items).toEqual([
      { sensorId: "s1", count: 1 },
      { sensorId: "s1", count: 2 },
      { sensorId: "s2", count: 1 },
      { sensorId: "s1", count: 3 },
    ]);
  });

  test("runs keyed dedup", async () => {
    const source = createTestSource([
      { id: "a", v: 1 },
      { id: "b", v: 2 },
      { id: "a", v: 3 },
      { id: "c", v: 4 },
      { id: "b", v: 5 },
    ]);
    const sink = createTestSink<{ id: string; v: number }>();

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.id)
      .dedupe((e) => e.id)
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-dedup") });
    await finish(handle);

    expect(sink.items).toEqual([
      { id: "a", v: 1 },
      { id: "b", v: 2 },
      { id: "c", v: 4 },
    ]);
  });
});

// ---------------------------------------------------------------------------
// WindowManager — unit tests for windowing logic
// ---------------------------------------------------------------------------

describe("WindowManager — tumbling windows close at boundary", () => {
  test("groups items into correct tumbling windows", () => {
    const manager = new WindowManager(
      { type: "tumbling", windowMs: 1000 },
      {
        init: () => ({ count: 0 }),
        add: (state) => ({ count: state.count + 1 }),
        emit: (key, window, state) => ({ key, windowStart: window.start, count: state.count }),
      },
    );

    // All in window [0, 1000)
    manager.add("user-1", {}, 100);
    manager.add("user-1", {}, 500);
    manager.add("user-1", {}, 900);

    // This triggers flush of window [0, 1000)
    const flushed = manager.flush("user-1", 1100);
    expect(flushed).toEqual([{ key: "user-1", windowStart: 0, count: 3 }]);
  });

  test("separates different keys into independent windows", () => {
    const manager = new WindowManager(
      { type: "tumbling", windowMs: 1000 },
      {
        init: () => ({ count: 0 }),
        add: (state) => ({ count: state.count + 1 }),
        emit: (key, _w, state) => ({ key, count: state.count }),
      },
    );

    manager.add("a", {}, 100);
    manager.add("b", {}, 200);
    manager.add("a", {}, 300);

    const flushedA = manager.flush("a", 1100);
    const flushedB = manager.flush("b", 1100);

    expect(flushedA).toEqual([{ key: "a", count: 2 }]);
    expect(flushedB).toEqual([{ key: "b", count: 1 }]);
  });
});

describe("WindowManager — session windows close after inactivity gap", () => {
  test("emits a session when gap is exceeded", () => {
    const manager = new WindowManager(
      { type: "session", gapMs: 500 },
      {
        init: () => ({ pages: [] as string[] }),
        add: (state, page: string) => ({ pages: [...state.pages, page] }),
        emit: (key, window, state) => ({
          key,
          start: window.start,
          end: window.end,
          pages: state.pages,
        }),
      },
    );

    // Session 1: events at 100, 200, 400 (gaps < 500ms)
    manager.add("u1", "home", 100);
    manager.add("u1", "products", 200);
    manager.add("u1", "cart", 400);

    // Event at 1200 — gap of 800ms > 500ms, so it starts session 2, and the
    // watermark at 1200 closes session 1.
    manager.add("u1", "checkout", 1200);
    const emitted = manager.close(1200);

    expect(emitted).toEqual([
      {
        key: "u1",
        start: 100,
        end: 400,
        pages: ["home", "products", "cart"],
      },
    ]);
  });

  test("extends session when activity is within gap", () => {
    const manager = new WindowManager(
      { type: "session", gapMs: 1000 },
      {
        init: () => ({ count: 0 }),
        add: (state) => ({ count: state.count + 1 }),
        emit: (key, window, state) => ({
          key,
          duration: window.end - window.start,
          count: state.count,
        }),
      },
    );

    manager.add("u1", {}, 100);
    manager.add("u1", {}, 500); // gap 400 < 1000
    manager.add("u1", {}, 900); // gap 400 < 1000

    // No session emitted — still active
    const emitted = manager.flush("u1", 1500); // 1500 - 900 = 600 < 1000
    expect(emitted).toEqual([]);

    // Now flush after gap
    const closed = manager.flush("u1", 2000); // 2000 - 900 = 1100 > 1000
    expect(closed).toEqual([{ key: "u1", duration: 800, count: 3 }]);
  });
});

describe("WindowManager — sliding windows produce overlapping results", () => {
  test("assigns items to multiple overlapping windows", () => {
    const manager = new WindowManager(
      { type: "sliding", windowMs: 1000, slideMs: 500 },
      {
        init: () => ({ count: 0 }),
        add: (state) => ({ count: state.count + 1 }),
        emit: (key, window, state) => ({
          key,
          windowStart: window.start,
          count: state.count,
        }),
      },
    );

    // Item at 750 belongs to windows [0,1000) and [500,1500)
    manager.add("k1", {}, 750);

    // Flush window [0,1000) — it should contain the item
    const flushed = manager.flush("k1", 1100);
    expect(flushed.length).toBeGreaterThanOrEqual(1);
    expect(flushed[0]!.count).toBe(1);
  });
});

// ---------------------------------------------------------------------------
// JoinBuffer — unit tests for stream-stream joins
// ---------------------------------------------------------------------------

describe("JoinBuffer — time-windowed stream-stream join", () => {
  test("matches items from left and right within window", () => {
    const buffer = new JoinBuffer<{ orderId: string }, { name: string }>(5000);

    // Left arrives first
    const m1 = buffer.addLeft("c1", { orderId: "o1" }, 1000);
    expect(m1).toEqual([]); // no right yet

    // Right arrives within window
    const m2 = buffer.addRight("c1", { name: "Alice" }, 3000);
    expect(m2).toEqual([{ left: { orderId: "o1" }, right: { name: "Alice" } }]);
  });

  test("does not match items outside window", () => {
    const buffer = new JoinBuffer<string, string>(1000);

    buffer.addLeft("k1", "left-1", 1000);
    const matches = buffer.addRight("k1", "right-1", 5000); // too far apart
    expect(matches).toEqual([]);
  });

  test("does not match items with different keys", () => {
    const buffer = new JoinBuffer<string, string>(10000);

    buffer.addLeft("k1", "left-1", 1000);
    const matches = buffer.addRight("k2", "right-1", 1000); // different key
    expect(matches).toEqual([]);
  });

  test("matches multiple lefts with one right", () => {
    const buffer = new JoinBuffer<number, string>(5000);

    buffer.addLeft("k1", 1, 1000);
    buffer.addLeft("k1", 2, 2000);

    const matches = buffer.addRight("k1", "A", 3000);
    expect(matches).toEqual([
      { left: 1, right: "A" },
      { left: 2, right: "A" },
    ]);
  });

  test("evicts expired items on new additions", () => {
    const buffer = new JoinBuffer<string, string>(1000);

    buffer.addLeft("k1", "old", 100);

    // Much later — old left should be evicted
    const matches = buffer.addRight("k1", "new", 5000);
    expect(matches).toEqual([]);

    expect(buffer.stats().leftItems).toBe(0);
  });

  test("reports buffer stats", () => {
    const buffer = new JoinBuffer<string, string>(10000);

    buffer.addLeft("k1", "a", 100);
    buffer.addLeft("k2", "b", 200);
    buffer.addRight("k1", "x", 300);

    const stats = buffer.stats();
    expect(stats.leftKeys).toBe(2);
    expect(stats.rightKeys).toBe(1);
    expect(stats.leftItems).toBe(2);
    expect(stats.rightItems).toBe(1);
  });

  test("snapshot and restore preserves buffered state", () => {
    const buffer = new JoinBuffer<string, string>(10000);

    buffer.addLeft("k1", "left-1", 1000);
    buffer.addLeft("k1", "left-2", 2000);
    buffer.addRight("k2", "right-1", 1500);

    const snap = buffer.snapshot();

    // Create a new buffer and restore
    const restored = new JoinBuffer<string, string>(10000);
    restored.restore(snap);

    // The restored buffer should match against new items
    const matches = restored.addRight("k1", "right-match", 2500);
    expect(matches).toEqual([
      { left: "left-1", right: "right-match" },
      { left: "left-2", right: "right-match" },
    ]);
  });
});

// ---------------------------------------------------------------------------
// WindowManager — snapshot / restore (checkpointing)
// ---------------------------------------------------------------------------

describe("WindowManager — checkpoint and restore", () => {
  test("snapshot and restore preserves window state", () => {
    const spec = {
      init: () => ({ count: 0 }),
      add: (state: { count: number }) => ({ count: state.count + 1 }),
      emit: (key: string, _w: TimeWindow, state: { count: number }) => ({
        key,
        count: state.count,
      }),
    };

    const manager = new WindowManager({ type: "tumbling", windowMs: 1000 }, spec);

    manager.add("u1", {}, 100);
    manager.add("u1", {}, 500);

    const snap = manager.snapshot();

    // Create a new manager and restore
    const restored = new WindowManager({ type: "tumbling", windowMs: 1000 }, spec);
    restored.restore(snap);

    // Add one more item and flush — should see all 3
    restored.add("u1", {}, 800);
    const flushed = restored.flush("u1", 1100);
    expect(flushed).toEqual([{ key: "u1", count: 3 }]);
  });
});

// ---------------------------------------------------------------------------
// TopologyRunner — metrics
// ---------------------------------------------------------------------------

describe("TopologyRunner — metrics and backpressure", () => {
  test("reports metrics after processing", async () => {
    const source = createTestSource([1, 2, 3, 4, 5]);
    const sink = createTestSink<number>();

    const topology = StreamTopology.source(source)
      .map((n) => n * 2)
      .to(sink);

    const handle = await TopologyRunner.run(topology, { group: ConsumerGroup("test-metrics") });
    await finish(handle);
    // A sub-millisecond run has no measurable rate until the wall clock ticks.
    if (handle.metrics().itemsPerSecond === 0)
      await new Promise((resolve) => setTimeout(resolve, 1));

    const metrics = handle.metrics();
    expect(metrics.itemsProcessed).toBe(5);
    expect(metrics.itemsPerSecond).toBeGreaterThan(0);
  });

  test("runs with maxBufferSize without errors", async () => {
    const source = createTestSource([1, 2, 3, 4, 5]);
    const sink = createTestSink<number>();

    const topology = StreamTopology.source(source)
      .map((n) => n * 10)
      .to(sink);

    const handle = await TopologyRunner.run(topology, {
      group: ConsumerGroup("test-buffer"),
      maxBufferSize: 2,
    });

    await finish(handle);

    expect(sink.items).toEqual([10, 20, 30, 40, 50]);
  });

  test("dedup respects maxDedupeSize eviction", async () => {
    // Create items where we exceed maxDedupeSize
    const items = Array.from({ length: 20 }, (_, i) => ({ id: `item-${i}`, v: i }));
    // Then repeat the first few — they should have been evicted from the LRU
    const repeated = [...items, { id: "item-0", v: 100 }, { id: "item-1", v: 101 }];
    const source = createTestSource(repeated);
    const sink = createTestSink<{ id: string; v: number }>();

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.id)
      .dedupe((e) => e.id)
      .to(sink);

    const handle = await TopologyRunner.run(topology, {
      group: ConsumerGroup("test-dedupe-evict"),
      maxDedupeSize: 5, // Only keep last 5 keys
    });

    await finish(handle);

    // First 20 items should all pass (unique)
    // item-0 and item-1 should pass again because they were evicted from the LRU (size 5)
    expect(sink.items).toEqual(repeated);
  });
});

test("topology application preserves branch failure and final counters", async () => {
  const graph = StreamTopology.source(createTestSource([1, 2])).to({
    codec: createTestSink<number>().codec,
    publish: (n) => (n === 2 ? fail("sink offline") : succeed(undefined)),
  });
  const handle = TopologyRunner.app(graph, {
    group: ConsumerGroup("observed"),
    ackBatchSize: 1,
  }).start();
  expect(await handle.exit).toMatchObject({ _tag: "Failure", cause: { error: "sink offline" } });
  expect(handle.diagnostics()).toMatchObject({
    state: "failed",
    metrics: { kind: "topology", itemsProcessed: 1 },
  });
});
