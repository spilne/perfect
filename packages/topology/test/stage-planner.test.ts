import { describe, test, expect } from "bun:test";
import { succeed } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type { Streamable, Acknowledgeable, Sinkable, Codec } from "@spilne/perfect-core/connect";
import { StreamTopology, planStages, ConsumerGroup, ChannelName } from "../src";

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

function mockSource<T>(): Streamable<T> & Acknowledgeable<T> {
  const codec: Codec<T> = { encode: (v) => v, decode: (v) => v as T };
  return {
    codec,
    subscribe: () => Stream.fromIterable([]),
    subscribeAck: () => Stream.fromIterable([]),
  };
}

function mockSink<T>(): Sinkable<T> {
  return {
    publish: () => succeed(undefined),
    codec: { encode: (v) => v, decode: (v) => v as T },
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("planStages", () => {
  test("no shuffles → single stage", () => {
    const topology = StreamTopology.source(mockSource<{ v: number }>())
      .map((e) => e.v)
      .to(mockSink());

    const plan = planStages({ compiled: topology.compiled, group: ConsumerGroup("test") });

    expect(plan.stages).toHaveLength(1);
    expect(plan.repartitionTopics).toHaveLength(0);
    expect(plan.stages[0]!.source).toBe("original");
    expect(plan.stages[0]!.sink).toBe("terminal");
  });

  test("one shuffle → two stages with repartition topic", () => {
    const topology = StreamTopology.source(mockSource<{ userId: string; v: number }>())
      .map((e) => ({ ...e, v: e.v * 2 }))
      .keyBy((e) => e.userId)
      .shuffle()
      .tumbling(60_000)
      .count()
      .to(mockSink());

    const plan = planStages({ compiled: topology.compiled, group: ConsumerGroup("counter") });

    expect(plan.stages).toHaveLength(2);
    expect(plan.repartitionTopics).toHaveLength(1);
    expect(plan.repartitionTopics[0]).toBe(ChannelName("counter-repartition-0"));

    // Stage 0: source → map → keyBy → publish to repartition
    const stage0 = plan.stages[0]!;
    expect(stage0.source).toBe("original");
    expect(stage0.sink).toEqual({ repartitionTopic: ChannelName("counter-repartition-0") });
    expect(stage0.keyFn).toBeDefined();

    // Stage 1: repartition → window → aggregate → sink
    const stage1 = plan.stages[1]!;
    expect(stage1.source).toEqual({ repartitionTopic: ChannelName("counter-repartition-0") });
    expect(stage1.sink).toBe("terminal");
    expect(stage1.sinkNodes).toHaveLength(1);
  });

  test("two shuffles → three stages", () => {
    const topology = StreamTopology.source(mockSource<{ userId: string; v: number }>())
      .keyBy((e) => e.userId)
      .shuffle()
      .map((e) => ({ ...e, enriched: true as const }))
      .shuffle()
      .tumbling(60_000)
      .count()
      .to(mockSink());

    const plan = planStages({ compiled: topology.compiled, group: ConsumerGroup("multi") });

    expect(plan.stages).toHaveLength(3);
    expect(plan.repartitionTopics).toHaveLength(2);
    expect(plan.repartitionTopics[0]).toBe(ChannelName("multi-repartition-0"));
    expect(plan.repartitionTopics[1]).toBe(ChannelName("multi-repartition-1"));
  });

  test("user-specified topic name is respected", () => {
    const topology = StreamTopology.source(mockSource<{ userId: string }>())
      .keyBy((e) => e.userId)
      .shuffle({ topicName: ChannelName("my-custom-topic") })
      .tumbling(60_000)
      .count()
      .to(mockSink());

    const plan = planStages({ compiled: topology.compiled, group: ConsumerGroup("custom") });

    expect(plan.repartitionTopics).toEqual([ChannelName("my-custom-topic")]);
  });
});

test("distinct named repartitions feed the same join subscription", () => {
  const input = (topic: string) =>
    StreamTopology.source(mockSource<{ id: string }>())
      .keyBy((row) => row.id)
      .shuffle({ topicName: ChannelName(topic) });
  const topology = input("clicks").join(input("users"), { windowMs: 1000 }).to(mockSink());
  const plan = planStages({ compiled: topology.compiled, group: ConsumerGroup("visits") });
  expect(new Set(plan.repartitionTopics)).toEqual(
    new Set(["clicks", "users", "visits-join-0"].map(ChannelName)),
  );
  const publishers = plan.stages.filter((stage) => stage.joinSide);
  expect(publishers.map((stage) => stage.joinSide)).toEqual(["left", "right"]);
  const shared = { repartitionTopic: ChannelName("visits-join-0") };
  expect(publishers.map((stage) => stage.sink)).toEqual([shared, shared]);
  expect(plan.stages.at(-1)!.source).toEqual(shared);
});
