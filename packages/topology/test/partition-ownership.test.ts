import { describe, expect, test } from "bun:test";
import { succeed, sync, tryPromise } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import {
  InMemoryPartitionedState,
  Partition,
  type Acknowledgeable,
  type Envelope,
  type Sinkable,
  type Streamable,
} from "@spilne/perfect-core/connect";
import { ConsumerGroup, StreamTopology, TopologyRunner } from "../src";

interface Item {
  readonly key: string;
  readonly id: string;
  readonly ts: number;
}

interface PartitionEvents {
  assigned(params: { partitions: readonly Partition[] }): Promise<void>;
  revoking(params: { partitions: readonly Partition[] }): Promise<void>;
}

const codec = { encode: (v: unknown) => v, decode: (v: unknown) => v };
const partitions = [Partition(0)];

// Assignment changes are called directly, as a Kafka consumer does: they don't
// wait for the stream to pull the next record.
function managedSource(topic: string) {
  const queue: (Envelope<Item> | "end")[] = [];
  const acked: string[] = [];
  let wake: (() => void) | undefined;
  let events: PartitionEvents | undefined;
  let offset = 0;
  async function* envelopes(): AsyncGenerator<Envelope<Item>> {
    while (true) {
      while (queue.length === 0) await new Promise<void>((resolve) => (wake = resolve));
      const next = queue.shift()!;
      if (next === "end") return;
      yield next;
    }
  }
  const push = (next: Envelope<Item> | "end") => {
    queue.push(next);
    wake?.();
  };
  const source = {
    codec,
    subscribe: () => Stream.empty(),
    subscribeAck: () => Stream.empty(),
    subscribeAckManaged: () => ({
      stream: Stream.fromAsyncIterable(envelopes(), (error) => error),
      setPartitionLifecycle: (value: PartitionEvents) => {
        events = value;
      },
      close: async () => {},
    }),
  };
  return {
    source: source as unknown as Streamable<Item> & Acknowledgeable<Item>,
    acked,
    assign: () => events!.assigned({ partitions }),
    revoke: () => events!.revoking({ partitions }),
    send: (id: string) =>
      push({
        value: { key: "k", id, ts: 1_000 },
        ack: () => sync(() => void acked.push(id)),
        nack: () => succeed(undefined),
        metadata: { topic, partition: 0, offset: String(offset++) },
      }),
    end: () => push("end"),
  };
}

function listSink<T>() {
  const items: T[] = [];
  const sink: Sinkable<T> = {
    codec,
    publish: (value: T) => sync(() => void items.push(value)),
  } as Sinkable<T>;
  return { items, sink };
}

const until = async (condition: () => boolean) => {
  const deadline = Date.now() + 2_000;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("condition never became true");
    await Bun.sleep(2);
  }
};

const group = ConsumerGroup("ownership");

describe("partition ownership", () => {
  test("a partition stays owned while another source of the topology still holds it", async () => {
    const left = managedSource("left");
    const right = managedSource("right");
    const out = listSink<{ left: Item; right: Item }>();
    const topology = StreamTopology.source(left.source)
      .keyBy((item) => item.key)
      .join(
        StreamTopology.source(right.source).keyBy((item) => item.key),
        { windowMs: 10_000 },
      )
      .to(out.sink);
    const handle = await TopologyRunner.run(topology, { group, ackBatchSize: 1 });
    await left.assign();
    await right.assign();
    left.send("l1");
    await until(() => left.acked.length === 1);

    await left.revoke();
    right.send("r1");
    await until(() => right.acked.length === 1);
    left.end();
    right.end();

    expect(out.items.map((pair) => pair.right.id)).toEqual(["r1"]);
    await handle.shutdown();
  });

  test("revocation commits records that finish while it waits for them", async () => {
    const input = managedSource("items");
    const gate = Promise.withResolvers<void>();
    let started = false;
    const topology = StreamTopology.source(input.source)
      .mapAsync(1, async (item) => {
        started = true;
        await gate.promise;
        return item;
      })
      .to(listSink<Item>().sink);
    const handle = await TopologyRunner.run(topology, {
      group,
      ackBatchSize: 10,
      ackMaxWaitMs: 60_000,
      partitionLeaseMs: 300,
    });
    await input.assign();
    input.send("a");
    await until(() => started);

    const revoked = input.revoke();
    gate.resolve();
    await revoked;

    expect(input.acked).toEqual(["a"]);
    input.end();
    await handle.shutdown();
  });

  test("revocation waits for a record still being checked for duplicates", async () => {
    const input = managedSource("items");
    const state = new InMemoryPartitionedState<unknown>();
    const check = Promise.withResolvers<void>();
    let checking = false;
    const isProcessed = state.isProcessed.bind(state);
    state.isProcessed = async (params) => {
      checking = true;
      await check.promise;
      return isProcessed(params);
    };
    const topology = StreamTopology.source(input.source).to(listSink<Item>().sink);
    const handle = await TopologyRunner.run(topology, {
      group,
      ackBatchSize: 1,
      partitionedStateBackend: state,
    });
    await input.assign();
    input.send("a");
    await until(() => checking);

    const revoked = input.revoke();
    await Bun.sleep(20);
    check.resolve();
    await revoked;
    input.end();

    const exits = await handle.awaitExit();
    expect(exits.map((exit) => exit._tag)).toEqual(["Success"]);
    await handle.shutdown();
  });

  for (const operation of ["renew", "checkpoint"] as const) {
    test(`a ${operation} that overlaps a revocation does not stop the topology`, async () => {
      const input = managedSource("items");
      const state = new InMemoryPartitionedState<unknown>();
      const gate = Promise.withResolvers<void>();
      let waiting = false;
      const pause = async () => {
        waiting = true;
        await gate.promise;
      };
      if (operation === "renew") {
        const renew = state.renew.bind(state);
        state.renew = async (params) => {
          await pause();
          return renew(params);
        };
      } else {
        const commit = state.commit.bind(state);
        state.commit = async (params) => {
          if (String(params.checkpointId).includes(":checkpoint:")) await pause();
          return commit(params);
        };
      }
      const topology = StreamTopology.source(input.source).to(listSink<Item>().sink);
      const handle = await TopologyRunner.run(topology, {
        group,
        partitionedStateBackend: state,
        partitionLeaseMs: 600,
        ...(operation === "checkpoint" ? { checkpointIntervalMs: 5 } : {}),
      });
      await input.assign();
      await until(() => waiting);

      await input.revoke();
      gate.resolve();
      await Bun.sleep(20);

      expect(handle.isRunning()).toBe(true);
      input.end();
      await handle.shutdown();
    });
  }
});

describe("committed state", () => {
  test("a commit does not include changes made by later records", async () => {
    const items = ["a", "b"].map((id, offset) => ({
      value: { key: "k", id, ts: 1_000 },
      ack: () => succeed(undefined),
      nack: () => succeed(undefined),
      metadata: { partition: 0, offset: String(offset) },
    }));
    const source = {
      codec,
      subscribe: () => Stream.empty(),
      subscribeAck: () => Stream.fromIterable(items),
    } as unknown as Streamable<Item> & Acknowledgeable<Item>;
    const state = new InMemoryPartitionedState<unknown>();
    const committed: unknown[] = [];
    const commit = state.commit.bind(state);
    state.commit = async (params) => {
      for (const mutation of params.mutations)
        if (mutation.type === "put") committed.push(structuredClone(mutation.value));
      return commit(params);
    };
    let processed = 0;
    const secondProcessed = Promise.withResolvers<void>();
    const out = listSink<number>();
    const topology = StreamTopology.source(source)
      .keyBy((item) => item.key)
      .process({
        init: () => ({ count: 0 }),
        process: (current) => {
          current.count += 1;
          if (++processed === 2) secondProcessed.resolve();
          return { state: current, emit: current.count };
        },
      })
      .mapAsync(2, async (count) => {
        await secondProcessed.promise;
        return count;
      })
      .to(out.sink);

    const handle = await TopologyRunner.run(topology, {
      group,
      ackBatchSize: 1,
      partitionedStateBackend: state,
    });
    await tryPromise(
      () => handle.awaitExit(),
      (error) => error,
    )
      .orDie()
      .run();

    expect(committed).toEqual([{ count: 1 }, { count: 2 }]);
    await handle.shutdown();
  });
});
