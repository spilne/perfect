import { describe, expect, test } from "bun:test";
import { async, succeed, sync } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import {
  InMemoryPartitionedState,
  Partition,
  type PartitionLifecycle,
  type Acknowledgeable,
  type Envelope,
  type Sinkable,
  type Streamable,
} from "@spilne/perfect-core/connect";
import { ConsumerGroup, StreamTopology, TopologyInstanceId, TopologyRunner } from "../src";

interface Order {
  readonly customer: string;
}
type Source = Streamable<Order> & Acknowledgeable<Order>;

const codec = { encode: (v: unknown) => v, decode: (v: unknown) => v };

function envelope(order: Order, offset: number, events: string[]): Envelope<Order> {
  return {
    value: order,
    ack: () => sync(() => void events.push(`ack ${offset}`)),
    nack: () => succeed(undefined),
    metadata: { topic: "orders", partition: 0, offset: String(offset) },
  };
}

function listSource(envelopes: Envelope<Order>[]): Source {
  return {
    codec,
    subscribe: () => Stream.empty(),
    subscribeAck: () => Stream.fromIterable(envelopes),
  } as unknown as Source;
}

function listSink<T>(): Sinkable<T> & { items: T[] } {
  const items: T[] = [];
  return { items, codec, publish: (value: T) => sync(() => void items.push(value)) } as never;
}

// Counts commits (and can make each one slow, like a round trip to Redis).
function countingState(commitDelayMs = 0) {
  const state = new InMemoryPartitionedState<unknown>();
  const commits: number[] = [];
  const events: string[] = [];
  const commit = state.commit.bind(state);
  state.commit = async (params) => {
    if (commitDelayMs > 0) await new Promise((resolve) => setTimeout(resolve, commitDelayMs));
    const ids = (params.sourceIds ?? []).length + (params.sourceId ? 1 : 0);
    if (ids > 0) {
      commits.push(ids);
      events.push(`commit ${ids}`);
    }
    return commit(params);
  };
  return { state, commits, events };
}

const countPerCustomer = (source: Source, sink: Sinkable<number>) =>
  StreamTopology.source(source)
    .keyBy((order) => order.customer)
    .process(
      { init: () => 0, process: (count: number) => ({ state: count + 1, emit: count + 1 }) },
      { name: "orders" },
    )
    .to(sink);

async function runToEnd(
  topology: ReturnType<typeof countPerCustomer>,
  state: InMemoryPartitionedState<unknown>,
  batch: { ackBatchSize?: number; ackMaxWaitMs?: number },
): Promise<void> {
  const runner = await TopologyRunner.run(topology, {
    group: ConsumerGroup("orders"),
    partitionedStateBackend: state,
    instanceId: TopologyInstanceId(`run-${Math.random()}`),
    ...batch,
  });
  await runner.awaitExit();
  await runner.shutdown();
}

describe("batched commits (ackBatchSize)", () => {
  test("records are committed in batches, state comes out the same", async () => {
    const { state, commits, events } = countingState();
    const out = listSink<number>();
    const envelopes = Array.from({ length: 7 }, (_, i) => envelope({ customer: "c1" }, i, events));
    await runToEnd(countPerCustomer(listSource(envelopes), out), state, { ackBatchSize: 3 });

    expect(out.items).toEqual([1, 2, 3, 4, 5, 6, 7]);
    expect(commits).toEqual([3, 3, 1]); // the last one when the input ended
    // Every record of a batch is acked only after the batch is committed.
    expect(events.slice(0, 4)).toEqual(["commit 3", "ack 0", "ack 1", "ack 2"]);
  });

  test("a batch that doesn't fill up is committed after ackMaxWaitMs", async () => {
    const { state, commits } = countingState();
    const events: string[] = [];
    let release!: () => void;
    const held = new Promise<void>((resolve) => (release = resolve));
    async function* slowSource(): AsyncGenerator<Envelope<Order>> {
      yield envelope({ customer: "c1" }, 0, events);
      yield envelope({ customer: "c1" }, 1, events);
      await held; // nothing more for a while
    }
    const source = {
      codec,
      subscribe: () => Stream.empty(),
      subscribeAck: () => Stream.fromAsyncIterable(slowSource(), (error) => error),
    } as unknown as Source;
    const runner = await TopologyRunner.run(countPerCustomer(source, listSink()), {
      group: ConsumerGroup("orders"),
      partitionedStateBackend: state,
      ackBatchSize: 100,
      ackMaxWaitMs: 50,
    });
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(commits).toEqual([2]);
    expect(events).toEqual(["ack 0", "ack 1"]);
    release();
    await runner.awaitExit();
    await runner.shutdown();
  });

  test("a record delivered again inside a batch is counted once", async () => {
    const { state, events } = countingState();
    const out = listSink<number>();
    await runToEnd(
      countPerCustomer(
        listSource([
          envelope({ customer: "c1" }, 0, events),
          envelope({ customer: "c1" }, 0, events), // redelivered before the first copy committed
          envelope({ customer: "c1" }, 1, events),
        ]),
        out,
      ),
      state,
      { ackBatchSize: 10 },
    );
    expect(out.items).toEqual([1, 2]);
    expect(events).toEqual(["commit 2", "ack 0", "ack 0", "ack 1"]);
  });

  test("shutdown commits a batch that is still waiting", async () => {
    const { state, commits } = countingState();
    const events: string[] = [];
    // One record, then the source stays open (until it is interrupted).
    const source = {
      codec,
      subscribe: () => Stream.empty(),
      subscribeAck: () =>
        Stream.of(envelope({ customer: "c1" }, 0, events)).concat(
          Stream.fromEffect(async<Envelope<Order>>(() => {})),
        ),
    } as unknown as Source;
    const runner = await TopologyRunner.run(countPerCustomer(source, listSink()), {
      group: ConsumerGroup("orders"),
      partitionedStateBackend: state,
      ackBatchSize: 100,
      ackMaxWaitMs: 60_000,
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    await runner.shutdown();
    expect(commits).toEqual([1]);
    expect(events).toEqual(["ack 0"]);
  });

  for (const failClose of [false, true])
    test(
      failClose
        ? "managed shutdown reports a failed final commit"
        : "managed shutdown saves the batch before the consumer releases the partition",
      async () => {
        const { state, events } = countingState();
        const published = Promise.withResolvers<void>();
        const assignment = { partitions: [Partition(0)] };
        let hooks: PartitionLifecycle;
        const source = {
          ...listSource([]),
          subscribeAckManaged: () => ({
            setPartitionLifecycle: (value: PartitionLifecycle) => {
              hooks = value;
            },
            stream: Stream.fromAsyncIterable(
              (async function* () {
                await hooks.assigned(assignment);
                yield envelope({ customer: "c1" }, 0, events);
              })(),
              String,
            ).concat(Stream.fromEffect(async<Envelope<Order>>(() => {}))),
            async close() {
              await hooks.revoking(assignment);
              events.push("release");
              if (failClose) throw new Error("final commit failed");
            },
          }),
        };
        const sink = listSink<number>();
        const runner = await TopologyRunner.run(
          countPerCustomer(source, {
            ...sink,
            publish: () => sync(() => published.resolve()),
          }),
          {
            group: ConsumerGroup("orders"),
            partitionedStateBackend: state,
            ackMaxWaitMs: 60_000,
          },
        );
        await published.promise;
        if (failClose) await expect(runner.shutdown()).rejects.toThrow("final commit failed");
        else await runner.shutdown();
        expect(events).toEqual(["commit 1", "ack 0", "release"]);
        expect(runner.metrics().itemsProcessed).toBe(1);
      },
    );

  test("with a slow store, batches are much faster", async () => {
    const timed = async (ackBatchSize: number) => {
      const { state } = countingState(2); // 2 ms per commit
      const envelopes = Array.from({ length: 200 }, (_, i) =>
        envelope({ customer: `c${i % 5}` }, i, []),
      );
      const started = performance.now();
      await runToEnd(countPerCustomer(listSource(envelopes), listSink()), state, { ackBatchSize });
      return performance.now() - started;
    };
    const oneByOne = await timed(1);
    const batched = await timed(50);
    expect(batched * 4).toBeLessThan(oneByOne);
  });
});

test("scoped topology releases managed sources on interruption and propagates close errors", async () => {
  const started = Promise.withResolvers<void>();
  const stop = new AbortController();
  let closed = 0;
  const source = {
    ...listSource([]),
    subscribeAckManaged: () => ({
      setPartitionLifecycle: () => {},
      stream: Stream.fromEffect(async<Envelope<Order>>(() => {})),
      async close() {
        closed++;
        throw new Error("close failed");
      },
    }),
  };
  const app = TopologyRunner.scoped(countPerCustomer(source, listSink()), {
    group: ConsumerGroup("scoped"),
    partitionedStateBackend: countingState().state,
  }).use(() =>
    async<void>(() => {
      started.resolve();
    }),
  );
  const result = app.runExit({ signal: stop.signal });
  await started.promise;
  stop.abort();
  expect((await result)._tag).toBe("Failure");
  expect(closed).toBe(1);
  const failure = await TopologyRunner.scoped(countPerCustomer(source, listSink()), {
    group: ConsumerGroup("scoped"),
    partitionedStateBackend: countingState().state,
  })
    .use(() => succeed(undefined))
    .either()
    .run();
  expect(failure).toMatchObject({
    _tag: "Left",
    left: { _tag: "TopologyLifecycleError", operation: "shutdown" },
  });
  expect(closed).toBe(2);
});

test("branching shares a source and only acknowledges after every emitted output", async () => {
  const events: string[] = [];
  const input = listSource([
    envelope({ customer: "x" }, 0, events),
    envelope({ customer: "x" }, 1, events),
  ]);
  const left = listSink<number>();
  const right = listSink<number>();
  const plan = StreamTopology.source(input)
    .keyBy((order) => order.customer)
    .process(
      { init: () => 0, process: (n: number) => ({ state: n + 1, emitMany: [n, n + 1] }) },
      { name: "pairs" },
    )
    .branch({ sink: left }, { when: (n) => n > 0, sink: right });
  const { state } = countingState();
  await runToEnd(plan, state, {});
  expect(left.items).toEqual([0, 1, 1, 2]);
  expect(right.items).toEqual([1, 1, 2]);
  expect(events).toEqual(["ack 0", "ack 1"]);
});

test("a failing second sink prevents acknowledgement", async () => {
  const events: string[] = [];
  const first = listSink<Order>();
  const second = listSink<Order>();
  second.publish = () =>
    sync(() => {
      throw new Error("offline");
    });
  const plan = StreamTopology.source(listSource([envelope({ customer: "x" }, 0, events)])).to(
    first,
    second,
  );
  const runner = await TopologyRunner.run(plan, { group: ConsumerGroup("outputs") });
  try {
    expect((await runner.awaitExit())[0]?._tag).toBe("Failure");
    expect(first.items.length).toBe(1);
    expect(events).toEqual([]);
  } finally {
    await runner.shutdown();
  }
});

test("restart after a partial fan-out replays only the uncommitted state transition", async () => {
  const { state, events } = countingState();
  const audit = listSink<number>();
  const mirror = listSink<number>();
  const publish = mirror.publish;
  const deliveries = [0, 1].map((i) => envelope({ customer: "a" }, i, events));
  const build = () =>
    StreamTopology.source(listSource(deliveries))
      .keyBy((order) => order.customer)
      .process(
        { init: () => 0, process: (n: number) => ({ state: n + 1, emit: n + 1 }) },
        { name: "count" },
      )
      .to(audit, mirror);
  mirror.publish = (n) => {
    if (n === 2)
      return sync(() => {
        throw new Error("mirror offline");
      });
    return publish(n);
  };
  const first = await TopologyRunner.run(build(), {
    group: ConsumerGroup("orders"),
    partitionedStateBackend: state,
    instanceId: TopologyInstanceId("first"),
    ackBatchSize: 1,
  });
  try {
    expect((await first.awaitExit())[0]?._tag).toBe("Failure");
    expect(events).toEqual(["commit 1", "ack 0"]);
  } finally {
    await first.shutdown();
  }
  mirror.publish = publish;
  await runToEnd(build(), state, { ackBatchSize: 1 });
  expect(audit.items).toEqual([1, 2, 2]);
  expect(mirror.items).toEqual([1, 2]);
  expect(events.filter((e) => e === "ack 1")).toHaveLength(1);
});

test("source timestamps drive windows, allowed lateness and watermark lag", async () => {
  for (const override of [false, true]) {
    const events: string[] = [];
    const input = listSource(
      [100, 350, 105].map((time, index) => {
        const e = envelope({ customer: "x" }, index, events);
        return { ...e, metadata: { ...e.metadata, timestamp: String(time) } };
      }),
    );
    const out = listSink<{ key: string; window: { start: number; end: number }; count: number }>();
    const source = StreamTopology.source(input);
    const plan = (override ? source.eventTime(() => 123) : source)
      .keyBy((o) => o.customer)
      .tumbling(100, { allowedLatenessMs: 10 })
      .count()
      .to(out);
    const runner = await TopologyRunner.run(plan, { group: ConsumerGroup("times") });
    try {
      expect((await runner.awaitExit())[0]?._tag).toBe("Success");
      expect(runner.metrics().watermarkMs).toBe(override ? 113 : 340);
      expect(runner.metrics().watermarkLagMs).toBeGreaterThan(0);
      expect(runner.metrics().lateRecords).toBe(override ? 0 : 1);
      expect(out.items.map((o) => o.count)).toEqual(override ? [3] : [1, 1]);
      expect(events.length).toBe(3);
    } finally {
      await runner.shutdown();
    }
  }
});
