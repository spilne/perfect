import { TopologyTest, type TestSource } from "./topology-test.js";
import { resolveMs, type DurationInput } from "@spilne/perfect-core";
// ---------------------------------------------------------------------------
// StreamTopology — stateful stream processing with windows, joins, and checkpointing
//
// Stream is for general-purpose data transformation (stateless, finite or infinite).
// StreamTopology is for long-running event processing: keyed state, time windows,
// stream joins, deduplication, and automatic checkpointing for crash recovery.
//
// Runs in a single process. Kafka consumer groups handle partition assignment
// across instances — each instance processes its assigned partitions independently.
//
// Think: Kafka Streams Topology / Flink JobGraph, with our API style.
// ---------------------------------------------------------------------------

import type {
  Streamable,
  Acknowledgeable,
  Sinkable,
  ChannelName,
} from "@spilne/perfect-core/connect";
import type {
  TopologyNode,
  AggregateSpec,
  ProcessSpec,
  JoinConfig,
  CompiledTopology,
  WindowOptions,
  StepOptions,
} from "./types.js";

// ---------------------------------------------------------------------------
// StreamTopology — entry point (unkeyed stream)
// ---------------------------------------------------------------------------

/**
 * Stateful stream processing with windows, joins, and saved state.
 *
 * Build a declarative processing DAG from a message source (Kafka, etc.),
 * apply transformations, partition by key, window, aggregate, and sink results.
 * Each record's state changes are saved before the record is acked, and
 * state is restored after a crash or rebalance.
 *
 * Runs in a single process — Kafka consumer groups handle partition assignment
 * across instances. Use {@link TopologyRunner.run} to execute.
 *
 * @example
 * ```ts
 * const topology = StreamTopology.source(kafkaClickEvents)
 *   .filter(e => e.type !== "bot")
 *   .keyBy(e => e.userId)
 *   .tumbling(60_000)
 *   .count()
 *   .to(outputTopic);
 *
 * const handle = await TopologyRunner.run(topology, {
 *   group: ConsumerGroup("click-counter"),
 * });
 * ```
 *
 * @typeParam T - The item type in the stream
 */
/**
 * A step's function as its node stores it. The node only ever gets the
 * values of the step before it, which the builder has typed as `T`, so
 * widening the parameter to `unknown` loses nothing.
 */
function erase<T, R>(fn: (value: T) => R): (value: unknown) => R {
  return fn as (value: unknown) => R;
}

export interface SinkRoute<T> {
  readonly when?: (value: T) => boolean;
  readonly sink: Sinkable<T, unknown>;
}

export class StreamTopology<T> {
  constructor(readonly node: TopologyNode<T>) {}

  /** Start a topology from any Streamable + Acknowledgeable source. */
  static source<T, S>(source: Streamable<T, S> & Acknowledgeable<T, S>): StreamTopology<T> {
    return new StreamTopology({ type: "source", source });
  }

  /** Transform each item. */
  map<U>(fn: (value: T) => U): StreamTopology<U> {
    return new StreamTopology({ type: "map", parent: this.node, fn: erase(fn) });
  }

  /** Filter items by predicate. */
  filter(fn: (value: T) => boolean): StreamTopology<T> {
    return new StreamTopology({ type: "filter", parent: this.node, fn: erase(fn) });
  }

  /** Async transform with bounded concurrency. */
  mapAsync<U>(concurrency: number, fn: (value: T) => Promise<U>): StreamTopology<U> {
    return new StreamTopology({
      type: "mapAsync",
      parent: this.node,
      concurrency,
      fn: erase(fn),
    });
  }

  /**
   * Set each record's event time: when it happened, in milliseconds since
   * the epoch. Windows and joins after this step use it. The time stays with
   * the record, so a later `map` that drops the field doesn't lose it.
   *
   * Without this step, a valid source timestamp takes precedence over the value's `ts`, `timestamp`
   * or `eventTime` number, or its `createdAt` date string, falling back to
   * the current time.
   */
  eventTime(fn: (value: T) => number): StreamTopology<T> {
    return new StreamTopology({ type: "eventTime", parent: this.node, fn: erase(fn) });
  }

  /** Partition by key — enables stateful per-key processing, windows, and joins. */
  keyBy<K extends string>(fn: (value: T) => K): KeyedTopology<K, T> {
    return new KeyedTopology({ type: "keyBy", parent: this.node, keyFn: erase(fn) });
  }

  /** Sink to any Sinkable. Returns a BuiltTopology ready to run. */
  to<S>(sink: Sinkable<T, S>, ...others: Sinkable<T, unknown>[]): BuiltTopology {
    if (others.length) return this.branch({ sink }, ...others.map((target) => ({ sink: target })));
    const sinkNode = { type: "sink" as const, parent: this.node, sink };
    return new BuiltTopology({ nodes: [this.node, sinkNode], sinks: [sinkNode] });
  }

  /** Send to every matching sink using a single source subscription. */
  branch(...routes: [SinkRoute<T>, ...SinkRoute<T>[]]): BuiltTopology {
    const sinkNode = {
      type: "sink" as const,
      parent: this.node,
      sink: routes[0].sink,
      routes: routes.map(({ when, sink }) => ({ when: when && erase(when), sink })),
    };
    return new BuiltTopology({ nodes: [this.node, sinkNode], sinks: [sinkNode] });
  }

  /** Build without a sink (for testing or collect-style terminals). */
  build(): BuiltTopology {
    return new BuiltTopology({ nodes: [this.node], sinks: [] });
  }
}

// ---------------------------------------------------------------------------
// KeyedTopology — stream partitioned by key
// ---------------------------------------------------------------------------

/**
 * A stream partitioned by key, enabling stateful per-key processing,
 * time windows (tumbling, sliding, session), joins, and deduplication.
 *
 * Created via {@link StreamTopology.keyBy}. Each key is processed independently.
 *
 * @typeParam K - The key type (must extend string)
 * @typeParam T - The item type in the stream
 */
export class KeyedTopology<K extends string, T> {
  constructor(readonly node: TopologyNode<T>) {}

  /**
   * Repartition data by key via an intermediate transport (e.g. Kafka topic).
   * Ensures same-key records land on the same partition, enabling correct
   * stateful processing across multiple instances.
   *
   * In single-process mode (TopologyRunner), shuffle is a no-op passthrough.
   * In distributed mode (DistributedRunner), it creates a stage boundary.
   */
  shuffle(params?: { topicName?: ChannelName }): KeyedTopology<K, T> {
    return new KeyedTopology({
      type: "shuffle",
      parent: this.node,
      topicName: params?.topicName,
    });
  }

  /**
   * Set each record's event time: when it happened, in milliseconds since
   * the epoch. Windows and joins after this step use it. The time stays with
   * the record, so a later `map` that drops the field doesn't lose it.
   *
   * Without this step, a valid source timestamp takes precedence over the value's `ts`, `timestamp`
   * or `eventTime` number, or its `createdAt` date string, falling back to
   * the current time.
   */
  eventTime(fn: (value: T) => number): KeyedTopology<K, T> {
    return new KeyedTopology({ type: "eventTime", parent: this.node, fn: erase(fn) });
  }

  /** Deduplicate by a key derived from each item. */
  dedupe(fn: (value: T) => string, options: StepOptions = {}): KeyedTopology<K, T> {
    return new KeyedTopology({
      type: "dedupe",
      parent: this.node,
      keyFn: erase(fn),
      name: options.name,
    });
  }

  /** Stateful per-key processing. Each key has its own state instance. */
  process<S, U>(spec: ProcessSpec<S, T, U>, options: StepOptions = {}): StreamTopology<U> {
    if (spec.ttlMs !== undefined && (!Number.isSafeInteger(spec.ttlMs) || spec.ttlMs <= 0))
      throw new RangeError("process ttlMs must be a positive safe integer");
    return new StreamTopology({
      type: "process",
      parent: this.node,
      spec: spec as ProcessSpec<unknown, unknown, U>,
      name: options.name,
    });
  }

  /** Tumbling window — fixed-size, non-overlapping. */
  tumbling(windowMs: DurationInput, options: WindowOptions = {}): WindowedTopology<K, T> {
    return new WindowedTopology({
      type: "window",
      parent: this.node,
      windowType: { type: "tumbling", windowMs: resolveMs(windowMs) },
      allowedLatenessMs:
        options.allowedLatenessMs === undefined ? undefined : resolveMs(options.allowedLatenessMs),
      name: options.name,
    });
  }

  /** Sliding window — fixed-size, overlapping. */
  sliding(
    params: { windowMs: DurationInput; slideMs: DurationInput } & WindowOptions,
  ): WindowedTopology<K, T> {
    const { windowMs, slideMs, allowedLatenessMs, name } = params;
    return new WindowedTopology({
      type: "window",
      parent: this.node,
      windowType: { type: "sliding", windowMs: resolveMs(windowMs), slideMs: resolveMs(slideMs) },
      allowedLatenessMs: allowedLatenessMs === undefined ? undefined : resolveMs(allowedLatenessMs),
      name,
    });
  }

  /** Session window — a key's session ends after `gapMs` without records. */
  session(gapMs: DurationInput, options: WindowOptions = {}): WindowedTopology<K, T> {
    return new WindowedTopology({
      type: "window",
      parent: this.node,
      windowType: { type: "session", gapMs: resolveMs(gapMs) },
      allowedLatenessMs:
        options.allowedLatenessMs === undefined ? undefined : resolveMs(options.allowedLatenessMs),
      name: options.name,
    });
  }

  /** Join with another keyed stream by key within a time window. */
  join<U>(other: KeyedTopology<K, U>, config: JoinConfig): KeyedTopology<K, { left: T; right: U }> {
    return new KeyedTopology({
      type: "join",
      left: this.node,
      right: other.node,
      config,
    });
  }

  /** Transform each item (preserves keying). */
  map<U>(fn: (value: T) => U): KeyedTopology<K, U> {
    return new KeyedTopology({ type: "map", parent: this.node, fn: erase(fn) });
  }

  /** Filter items (preserves keying). */
  filter(fn: (value: T) => boolean): KeyedTopology<K, T> {
    return new KeyedTopology({ type: "filter", parent: this.node, fn: erase(fn) });
  }

  /** Sink to any Sinkable. */
  to<S>(sink: Sinkable<T, S>, ...others: Sinkable<T, unknown>[]): BuiltTopology {
    return new StreamTopology<T>(this.node).to(sink, ...others);
  }

  branch(...routes: [SinkRoute<T>, ...SinkRoute<T>[]]): BuiltTopology {
    return new StreamTopology<T>(this.node).branch(...routes);
  }

  /** Build without a sink. */
  build(): BuiltTopology {
    return new BuiltTopology({ nodes: [this.node], sinks: [] });
  }
}

// ---------------------------------------------------------------------------
// WindowedTopology — keyed stream with windowing applied
// ---------------------------------------------------------------------------

/**
 * A keyed stream with a time window applied. Use {@link aggregate}, {@link count},
 * or {@link sum} to reduce items within each window per key.
 *
 * Created via {@link KeyedTopology.tumbling}, {@link KeyedTopology.sliding},
 * or {@link KeyedTopology.session}.
 *
 * @typeParam K - The key type
 * @typeParam T - The item type in the stream
 */
export class WindowedTopology<K extends string, T> {
  constructor(readonly node: TopologyNode<T>) {}

  /** Aggregate items within each window. */
  aggregate<S, U>(spec: AggregateSpec<S, T, U>): StreamTopology<U> {
    return new StreamTopology({
      type: "aggregate",
      parent: this.node,
      spec: spec as AggregateSpec<unknown, unknown, U>,
    });
  }

  /** Count items per key per window. */
  count(): StreamTopology<{ key: K; window: { start: number; end: number }; count: number }> {
    return this.aggregate({
      init: () => ({ count: 0 }),
      add: (state) => ({ count: state.count + 1 }),
      merge: (a, b) => ({ count: a.count + b.count }),
      emit: (key, window, state) => ({ key: key as K, window, count: state.count }),
    });
  }

  /** Sum a numeric field per key per window. */
  sum(
    fn: (value: T) => number,
  ): StreamTopology<{ key: K; window: { start: number; end: number }; sum: number }> {
    return this.aggregate({
      init: () => ({ sum: 0 }),
      add: (state, value) => ({ sum: state.sum + fn(value) }),
      merge: (a, b) => ({ sum: a.sum + b.sum }),
      emit: (key, window, state) => ({ key: key as K, window, sum: state.sum }),
    });
  }
}

// ---------------------------------------------------------------------------
// BuiltTopology — compiled, ready to run
// ---------------------------------------------------------------------------

export class BuiltTopology {
  constructor(readonly compiled: CompiledTopology) {}
  /** Run one source and its routes against isolated, in-memory endpoints. */
  test<T, U>(source: TestSource<T>, sink: Sinkable<U, unknown>) {
    return new TopologyTest(this, source, sink);
  }
}
