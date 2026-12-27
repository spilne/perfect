import { deepStrictEqual, strictEqual } from "node:assert";
import { Cause, fail, resolveMs, succeed, sync, type DurationInput } from "@spilne/perfect-core";
import {
  ConsumerGroup,
  InMemoryPartitionedState,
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
  private readonly crashes = new Set<number>();
  private replay?: number;

  /** Stop after the most recently published record commits, before its source ack. */
  crashBeforeAck() {
    if (!this.records.length) throw new Error("Publish a record before simulating a crash");
    this.crashes.add(this.records.length - 1);
    return this;
  }

  /** Rewind once after processing the script. Offsets remain stable across attempts. */
  replayFrom(index: number) {
    if (!Number.isSafeInteger(index) || index < 0 || index >= this.records.length)
      throw new RangeError("Invalid replay offset");
    this.replay = index;
    return this;
  }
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
    const backend = new InMemoryPartitionedState();
    const crashes = new Set(this.crashes);
    const crash = new Error("Simulated loss of acknowledgement");
    const checkpoints: number[] = [];
    let replay = this.replay;
    let start = 0;
    let attempts = 0;
    const acknowledgedThisRun = new Set<number>();
    const acked = new Set<number>();
    const input: TestSource<T> = {
      codec: this.source.codec,
      subscribe: () => Stream.fromArray(items.map((item) => item.value)),
      subscribeAck: () =>
        Stream.fromArray(
          items.slice(start).map(({ value, timestamp }, relative) => ({
            value,
            metadata: { partition: 0, offset: String(start + relative), timestamp },
            ack: () =>
              sync(() => {
                const index = start + relative;
                if (crashes.delete(index)) throw crash;
                if (acknowledgedThisRun.has(index)) throw new Error("Duplicate acknowledgement");
                acknowledgedThisRun.add(index);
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
    const graph = new BuiltTopology({ nodes: [parent, sink], sinks: [sink] });
    for (;;) {
      attempts++;
      acknowledgedThisRun.clear();
      const handle = await TopologyRunner.run(graph, {
        group: ConsumerGroup("test"),
        partitionedStateBackend: backend,
        ackBatchSize: 1,
        stateClock: (metadata) => Number(metadata?.timestamp),
      });
      try {
        const exits = await handle.awaitExit();
        const failed = exits.find((exit) => exit._tag === "Failure");
        if (failed && Cause.squash(failed.cause) === crash) {
          start = items.findIndex((_, i) => !acked.has(i));
          checkpoints.push(start);
          continue;
        }
        if (!failed && replay !== undefined) {
          start = replay;
          replay = undefined;
          continue;
        }
        if (this.failure) {
          if (!failed) throw new Error("Expected topology failure");
          deepStrictEqual(Cause.squash(failed.cause), this.failure.error);
        } else if (failed) throw Cause.squash(failed.cause);
        if (this.checkOutput) deepStrictEqual(outputs, this.expected);
        if (this.committed !== undefined)
          strictEqual(acked.size, this.committed, "Unexpected acknowledgement count");
        const pending = items.filter((_, index) => !acked.has(index)).map((item) => item.value);
        if (this.noPending) deepStrictEqual(pending, []);
        return {
          outputs,
          committed: acked.size,
          pending,
          metrics: handle.metrics(),
          attempts,
          checkpoints,
        };
      } finally {
        await handle.shutdown();
      }
    }
  }
}
