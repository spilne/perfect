import { describe, test, expect } from "bun:test";
import { async, Cause, fail, succeed, sync, type Throws } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type {
  Streamable,
  Acknowledgeable,
  Sinkable,
  Codec,
  ShuffleTransport,
} from "@spilne/perfect-core/connect";
import {
  StreamTopology,
  DistributedRunner,
  planStages,
  ConsumerGroup,
  ChannelName,
  type DistributedTopologyConfig,
} from "../src";

function createTestSource<T>(items: T[]): Streamable<T> & Acknowledgeable<T> {
  const codec: Codec<T> = { encode: (v) => v, decode: (v) => v as T };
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
    codec: { encode: (v) => v, decode: (v) => v as T },
    publish: (value: T) => sync(() => void items.push(value)),
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("DistributedRunner", () => {
  test("reports typed backend errors from shuffle publication", async () => {
    interface RemoteError {
      readonly _tag: "RemoteError";
    }

    let closed = false;
    const error: RemoteError = { _tag: "RemoteError" };
    const transport: ShuffleTransport<unknown, Throws<RemoteError>> = {
      async getOrCreateRepartitionChannel({ codec }) {
        return {
          source: {
            codec,
            subscribe: () => Stream.empty(),
            subscribeAck: () =>
              Stream.fromEffect(async<never>(() => {})).onFinalize(
                sync(() => {
                  closed = true;
                }),
              ),
          },
          sink: {
            codec,
            publish: () => fail(error),
          },
        };
      },
    };
    const config: DistributedTopologyConfig = {
      group: ConsumerGroup("typed-transport"),
      shuffleTransport: transport,
    };

    const topology = StreamTopology.source(createTestSource([1]))
      .keyBy(String)
      .shuffle()
      .map((n) => n)
      .to(createTestSink<number>());
    const handle = await DistributedRunner.run(topology, config);
    const exits = await handle.awaitExit();
    await handle.shutdown();
    expect(closed).toBe(true);
    expect(exits.map((exit) => exit._tag)).toEqual(["Failure", "Failure"]);
    const consumer = exits[1]!;
    if (consumer._tag === "Failure") expect(Cause.isInterruptedOnly(consumer.cause)).toBe(true);
    const publisher = exits[0]!;
    if (publisher._tag === "Failure") expect(publisher.cause).toEqual(Cause.fail(error));
  });

  test("single stage (no shuffle) delegates to TopologyRunner", async () => {
    const source = createTestSource([{ v: 1 }, { v: 2 }, { v: 3 }]);
    const sink = createTestSink<number>();

    const topology = StreamTopology.source(source)
      .map((e) => e.v * 2)
      .to(sink);

    const handle = await DistributedRunner.run(topology, {
      group: ConsumerGroup("no-shuffle"),
      shuffleTransport: {
        async getOrCreateRepartitionChannel() {
          throw new Error("unexpected shuffle");
        },
      },
    });

    const exits = await handle.awaitExit();
    await handle.shutdown();

    expect(exits.map((exit) => exit._tag)).toEqual(["Success"]);
    expect(handle.metrics().itemsProcessed).toBe(3);
    expect(handle.isRunning()).toBe(false);
    expect(sink.items).toEqual([2, 4, 6]);
  });

  test("two-stage: planner correctly identifies stages", () => {
    const source = createTestSource([
      { userId: "u1", v: 10 },
      { userId: "u2", v: 20 },
      { userId: "u1", v: 30 },
    ]);

    const topology = StreamTopology.source(source)
      .keyBy((e) => e.userId)
      .shuffle()
      .map((e) => e)
      .to(createTestSink());

    const plan = planStages({ compiled: topology.compiled, group: ConsumerGroup("two-stage") });

    expect(plan.stages).toHaveLength(2);
    expect(plan.repartitionTopics).toEqual([ChannelName("two-stage-repartition-0")]);

    // Stage 0 reads from original, writes to repartition
    expect(plan.stages[0]!.source).toBe("original");
    expect(plan.stages[0]!.sink).toEqual({
      repartitionTopic: ChannelName("two-stage-repartition-0"),
    });
    expect(plan.stages[0]!.keyFn).toBeDefined();

    // Stage 1 reads from repartition, writes to terminal
    expect(plan.stages[1]!.source).toEqual({
      repartitionTopic: ChannelName("two-stage-repartition-0"),
    });
    expect(plan.stages[1]!.sink).toBe("terminal");
  });
});
