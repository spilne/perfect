import { deepStrictEqual, strictEqual } from "node:assert";
import { Cause, fail, resolveMs, succeed, sync, type DurationInput } from "@spilne/perfect-core";
import {
  ConsumerGroup,
  type Acknowledgeable,
  type Streamable,
  type Sinkable,
} from "@spilne/perfect-core/connect";
import { Stream } from "@spilne/perfect-core/stream";
import { BuiltTopology } from "./stream-topology.js";
import { TopologyRunner } from "./topology-runner.js";
import type { TopologyNode } from "./types.js";

export type TestSource<T> = Streamable<T, unknown> & Acknowledgeable<T, unknown>;

/** Bind the real endpoints by identity. Only the transformation functions run. */
export class TopologyTest<T, U> {
  private time = 0;
  private readonly records: { value: T; timestamp: number }[] = [];
  private readonly expected: U[] = [];
  private checkOutput = false;
  private committed?: number;
  private noPending = false;
  private failure?: { error: unknown };
  private reject?: { error: unknown };

  constructor(
    private readonly graph: BuiltTopology,
    private readonly source: TestSource<T>,
    private readonly sink: Sinkable<U, unknown>,
  ) {}

  publish(value: T) {
    this.records.push({ value, timestamp: this.time });
    return this;
  }

  /** Timestamp subsequent inputs. Watermarks advance when records arrive. */
  advanceBy(duration: DurationInput) {
    const delta = resolveMs(duration);
    if (delta < 0 || !Number.isSafeInteger(this.time + delta))
      throw new RangeError("Invalid event time advance");
    this.time += delta;
    return this;
  }

  expectOutput(...values: U[]) {
    this.checkOutput = true;
    this.expected.push(...values);
    return this;
  }

  expectCommitted(count: number) {
    this.committed = count;
    return this;
  }
  expectNoPending() {
    this.noPending = true;
    return this;
  }
  failSink(error: unknown) {
    this.reject = { error };
    return this;
  }
  expectFailure(error: unknown) {
    this.failure = { error };
    return this;
  }

  async run() {
    const items = this.records.slice();
    const outputs: U[] = [];
    const acked = new Set<number>();
    const input: TestSource<T> = {
      codec: this.source.codec,
      subscribe: () => Stream.fromArray(items.map((item) => item.value)),
      subscribeAck: () =>
        Stream.fromArray(
          items.map(({ value, timestamp }, index) => ({
            value,
            metadata: { partition: 0, offset: String(index), timestamp },
            ack: () =>
              sync(() => {
                if (acked.has(index)) throw new Error("Duplicate acknowledgement");
                acked.add(index);
              }),
            nack: () => succeed(undefined),
          })),
        ),
    };
    const replace = (node: TopologyNode): TopologyNode => {
      if (node.type === "source") {
        if (node.source !== this.source) throw new Error("Unbound test source");
        return { ...node, source: input };
      }
      if (node.type === "join" || node.type === "sink")
        throw new Error("Topology tests require one input pipeline");
      return { ...node, parent: replace(node.parent) };
    };
    const [terminal] = this.graph.compiled.sinks;
    if (!terminal || this.graph.compiled.sinks.length !== 1)
      throw new Error("Expected one terminal, optionally with branches");
    const targets = terminal.routes ?? [{ sink: terminal.sink }];
    if (!targets.some((route) => route.sink === this.sink)) throw new Error("Unbound test sink");
    const capture = (target: unknown): Sinkable<unknown, unknown> => ({
      codec: this.sink.codec,
      publish: (value) => {
        if (target !== this.sink) return succeed(undefined);
        if (this.reject) return fail(this.reject.error);
        // The original route fixes U, erased by CompiledTopology.
        return sync(() => {
          outputs.push(value as U);
        });
      },
    });
    const parent = replace(terminal.parent);
    const sink = {
      ...terminal,
      parent,
      sink: capture(terminal.sink),
      routes: terminal.routes?.map((route) => ({ ...route, sink: capture(route.sink) })),
    };
    const handle = await TopologyRunner.run(
      new BuiltTopology({ nodes: [parent, sink], sinks: [sink] }),
      {
        group: ConsumerGroup("test"),
        ackBatchSize: 1,
        stateClock: (metadata) => Number(metadata?.timestamp),
      },
    );
    try {
      const exits = await handle.awaitExit();
      const failed = exits.find((exit) => exit._tag === "Failure");
      if (this.failure) {
        if (!failed) throw new Error("Expected topology failure");
        deepStrictEqual(Cause.squash(failed.cause), this.failure.error);
      } else if (failed) throw Cause.squash(failed.cause);
      if (this.checkOutput) deepStrictEqual(outputs, this.expected);
      if (this.committed !== undefined)
        strictEqual(acked.size, this.committed, "Unexpected acknowledgement count");
      const pending = items.filter((_, index) => !acked.has(index)).map((item) => item.value);
      if (this.noPending) deepStrictEqual(pending, []);
      return { outputs, committed: acked.size, pending, metrics: handle.metrics() };
    } finally {
      await handle.shutdown();
    }
  }
}
