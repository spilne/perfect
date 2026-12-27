import { independent, perRun, withStreamRun } from "./run-scope.js";
import { resolveMs, type DurationInput } from "../duration.js";
// Stream<A, S> — lazy, pull-based, chunked, resource-safe
//
// Internally: each step is an Eff that produces either:
//   Emit(chunk, nextStream) — a chunk of values + continuation
//   Done                    — stream exhausted
//
// Consumer drives: upstream only runs when downstream pulls.
// Backpressure is structural — no buffering, no highWaterMark.

import { debugStream, type StreamDebugOptions } from "./debug.js";
import type { Sink } from "./sink.js";
import {
  type Eff,
  type EffectCheck,
  type Throws,
  type ErrorsOf,
  type ExcludeTags,
  Suspend,
  Op,
} from "../eff.js";
import {
  succeed,
  fail,
  failCause,
  die,
  sync,
  suspend,
  async,
  sleep,
  forkDaemon,
  race,
  timeoutOption,
  timeoutFail,
  tryPromise,
  ensuring,
  onExit,
  awaitFiber,
  yieldNow,
  uninterruptible,
  uninterruptibleMask,
  interruptible,
  retry as effRetry,
  type RetryConfig,
} from "../constructors.js";
import { TaggedError } from "../tagged-error.js";
import type { Retry } from "../retry-policy.js";
import { type Queue, Queue as QueueNS, QueueClosed } from "../queue.js";
import { type Deferred, Deferred as DeferredNS } from "../deferred.js";
import { InProcessSemaphore, Semaphore } from "../semaphore.js";
import { Cause } from "../cause.js";
import { clockNow } from "../clock.js";
import { Exit } from "../exit.js";
import type { Either, WithError } from "../either.js";
import type { Fiber } from "../fiber.js";
import type { StateBackend } from "../connect/state-backend.js";

export interface StatefulMapOptions<A, K, V, B, S> {
  readonly stateBackend: StateBackend<K, V>;
  readonly keyBy: (value: A) => K;
  readonly process: (value: A, state: StateBackend<K, V>, key: K) => Eff<B, S>;
}

type BroadcastBranch<A, S> = (stream: Stream<A, S>) => Stream<unknown, unknown>;
type StreamValue<T> = T extends Stream<infer A, unknown> ? A : never;
type StreamEffects<T> = T extends Stream<unknown, infer S> ? S : never;
type DefectClass = abstract new (...args: never[]) => unknown;
type DefectInstances<Classes extends readonly DefectClass[]> =
  Classes[number] extends abstract new (...args: never[]) => infer E ? E : never;

import {
  combineFinalizers,
  driverStream,
  withPullAttempts,
  type DriverRun,
  type Pull,
} from "./driver-lifecycle.js";
import { mergeStreams } from "./merge.js";
import { streamToAsyncIterable } from "./async-iterable.js";
import { parJoinStreams } from "./par-join.js";
import {
  type EmitResult,
  type PushOptions,
  pushOptions,
  pushStream,
  valuesMode,
  chunksMode,
} from "./push-source.js";
import { Chunk } from "./chunk.js";
import { type FusibleOp, compileFused, hasFilterOps, SKIP } from "./fusion.js";

// ── Errors ─────────────────────────────────────────────────────────

/** Typed failure produced by {@link Stream.timeout} when the gap between
 *  element-producing pulls exceeds the limit. */
export class StreamTimeoutError extends TaggedError("StreamTimeoutError")<{
  readonly ms: number;
}>() {}

/** Typed failure produced by {@link Stream.deadline} when the entire stream
 *  remains active beyond its total time budget. */
export class StreamDeadlineError extends TaggedError("StreamDeadlineError")<{
  readonly ms: number;
}>() {}

// ── Step type ──────────────────────────────────────────────────────

export type Step<A> =
  // `next: Stream<A, unknown>`: the continuation's effect union is erased —
  // the driving terminal op re-attaches S at the Stream level.
  | { readonly _tag: "Emit"; readonly chunk: Chunk<A>; readonly next: Stream<A, unknown> }
  | { readonly _tag: "Done" };

const DONE: Step<never> = { _tag: "Done" };

// How many chunks a background producer (groupWithin, debounce) may get
// ahead of its consumer.
const SLOTS_AHEAD = 16;

// Biggest chunk a lazy source (fromIterable, unfold) builds in one step.
const MAX_SOURCE_BATCH = 4096;

// `retry` takes a policy or a config through separate overloads; the stream
// operators accept either and pass it on as is.
type RetryWith = <A, S>(eff: Eff<A, S>, policy: Retry | RetryConfig<ErrorsOf<S>>) => Eff<A, S>;

// Waits until interrupted.
const NEVER: Eff<never, never> = async<never>(() => {}) as Eff<never, never>;

function emit<A>(chunk: Chunk<A>, next: Stream<A, unknown>): Step<A> {
  return { _tag: "Emit", chunk, next };
}

// ── Stream class ───────────────────────────────────────────────────

// ── Fusion helper ──────────────────────────────────────────────────
// Wraps a raw step so every emitted chunk has `compiled` applied. Recursive
// through s.next so continuations inherit the same compilation.
function fuseStep<A, S>(
  rawStep: Eff<Step<A>, S>,
  compiled: (v: unknown) => unknown,
  hasFilter: boolean,
): Eff<Step<A>, S> {
  return rawStep.map((s: Step<A>): Step<A> => {
    if (s._tag === "Done") return DONE;
    let out: Chunk<A>;
    if (hasFilter) {
      // Read straight from the chunk; copying it first (toArray) cost a
      // whole extra pass over every chunk.
      const chunk = s.chunk;
      const len = chunk.length;
      const arr: A[] = [];
      for (let i = 0; i < len; i++) {
        const v = compiled(chunk.get(i));
        if (v !== SKIP) arr.push(v as A);
      }
      out = Chunk.fromArray(arr);
    } else {
      out = s.chunk.map(compiled as (v: A) => A);
    }
    // s.next.step triggers s.next's own flush (if it has _pending).
    // We then wrap its raw step with THIS compilation.
    const nextStream = new Stream<A, unknown>(
      fuseStep(s.next.step, compiled, hasFilter),
      s.next._finalizer,
    );
    return { _tag: "Emit", chunk: out, next: nextStream };
  });
}

export class Stream<A, S = never> {
  // Raw step; `step` getter below flushes pending fusible ops lazily.
  private _rawStep: Eff<Step<A>, S>;
  // Accumulated pure ops (map/filter/filterMap/tap) awaiting compilation.
  private _pending: FusibleOp[] = [];
  _finalizer: Eff<void, unknown> | null;

  constructor(step: Eff<Step<A>, S>, finalizer: Eff<void, unknown> | null = null) {
    this._rawStep = step;
    this._finalizer = finalizer;
  }

  /**
   * The stream's step effect. Flushes any pending fused ops before returning.
   * Pulling it by hand does not run the stream's finalizer, so background
   * fibers of concurrent operators keep running until `_finalizer` runs.
   */
  get step(): Eff<Step<A>, S> {
    if (this._pending.length === 0) return this._rawStep;
    const ops = this._pending;
    const compiled = compileFused(ops);
    const fused = fuseStep<A, S>(this._rawStep, compiled, hasFilterOps(ops));
    // Cache the fused step so subsequent reads are O(1).
    this._rawStep = fused;
    this._pending = [];
    return fused;
  }

  /** Append a pure op to the fusion buffer; returns a new Stream sharing the
   *  raw step but with its own pending list. */
  private _withOp(op: FusibleOp): Stream<unknown, S> {
    const s = new Stream<unknown, S>(this._rawStep, this._finalizer);
    s._pending = this._pending.length === 0 ? [op] : [...this._pending, op];
    return s;
  }

  private _withFinalizer<S2>(finalizer: Eff<void, S2>): Stream<A, S | S2> {
    const combined = combineFinalizers(this._finalizer, finalizer);
    const s = new Stream<A, S | S2>(this._rawStep, combined);
    s._pending = this._pending.slice();
    return s as Stream<A, S | S2>;
  }

  private _finalize<B, S2>(eff: Eff<B, S2>): Eff<B, S2> {
    if (this._finalizer === null) return eff;
    return withStreamRun(new Suspend(Op.Ensuring, eff, this._finalizer) as Eff<B, S2>);
  }

  // ── Constructors ─────────────────────────────────────────────────

  static empty<A = never>(): Stream<A, never> {
    return new Stream(succeed(DONE));
  }

  static succeed<A>(value: A): Stream<A, never> {
    return new Stream(succeed(emit(Chunk.single(value), Stream.empty())));
  }

  static of<A>(...values: A[]): Stream<A, never> {
    if (values.length === 0) return Stream.empty();
    return new Stream(succeed(emit(Chunk.fromArray(values), Stream.empty())));
  }

  static fromChunk<A>(chunk: Chunk<A>): Stream<A, never> {
    if (chunk.isEmpty) return Stream.empty();
    return new Stream(succeed(emit(chunk, Stream.empty())));
  }

  static fromArray<A>(arr: ReadonlyArray<A>): Stream<A, never> {
    return Stream.fromChunk(Chunk.fromArray(arr));
  }

  /**
   * Stream the values of any iterable. Arrays are used as they are. Other
   * iterables (a generator, a custom iterator, ...) are read lazily, a batch at a time,
   * so an infinite generator works, and stopping early calls the
   * iterator's return() so the generator can clean up.
   */
  static fromIterable<A>(iter: Iterable<A>): Stream<A, never> {
    if (Array.isArray(iter)) return Stream.fromArray(iter);
    // A Set or Map is finite and reading it has no side effects, so copying
    // it in one go is safe and faster than reading it in batches.
    if (iter instanceof Set || iter instanceof Map) {
      return Stream.suspend(() => Stream.fromArray(Array.from(iter)));
    }
    return Stream.suspend(() => {
      const iterator = iter[Symbol.iterator]();
      let done = false;
      // Start with small batches so `take(1)` reads one value, then grow,
      // so long iterables still move in big chunks.
      const pull = (batch: number): Stream<A, never> =>
        new Stream(
          sync(() => {
            const values: A[] = [];
            while (values.length < batch) {
              const result = iterator.next();
              if (result.done === true) {
                done = true;
                break;
              }
              values.push(result.value);
            }
            if (values.length === 0) return DONE;
            const next = done ? Stream.empty<A>() : pull(Math.min(batch * 2, MAX_SOURCE_BATCH));
            return emit(Chunk.fromArray(values), next);
          }),
        );
      return pull(1)._withFinalizer(
        sync(() => {
          if (done) return;
          done = true;
          iterator.return?.();
        }),
      );
    });
  }

  static fromAsyncIterable<A, E>(
    iterable: AsyncIterable<A>,
    onError: (error: unknown) => E,
  ): Stream<A, Throws<E>> {
    // perRun, not suspend: a retried first pull must find the same iterator.
    return perRun(() => Stream.fromAsyncIteratorOnce(iterable, onError));
  }

  private static fromAsyncIteratorOnce<A, E>(
    iterable: AsyncIterable<A>,
    onError: (error: unknown) => E,
  ): Stream<A, Throws<E>> {
    let iterator: AsyncIterator<A> | null = null;
    let completed = false;
    // The next() call whose result no pull has taken yet. An interrupted pull
    // leaves it here, so a retry gets that value instead of skipping it.
    let pending: Promise<IteratorResult<A>> | null = null;

    // Ask the iterator for the next value. Errors thrown right away (when
    // getting the iterator, or by next() itself) and rejected promises both
    // go through onError. Calling next() directly here, instead of inside an
    // extra Promise.then, saves one promise hop per value.
    const pullOne = async<IteratorResult<A>, E>((resume) => {
      try {
        iterator ??= iterable[Symbol.asyncIterator]();
        pending ??= Promise.resolve(iterator.next());
      } catch (error) {
        resume(fail(onError(error)));
        return;
      }
      const taken = <S>(effect: Eff<IteratorResult<A>, S>) =>
        suspend(() => {
          pending = null;
          return effect;
        });
      pending.then(
        (result) => resume(taken(succeed(result))),
        (error) => resume(taken(fail(onError(error)))),
      );
    });

    const next = (): Stream<A, Throws<E>> =>
      new Stream(
        pullOne.map((result): Step<A> => {
          if (result.done) {
            completed = true;
            return DONE;
          }
          return emit(Chunk.single(result.value), next());
        }),
      );

    return next().onFinalize(
      suspend(() => {
        if (completed || iterator?.return === undefined) return succeed(undefined);
        completed = true;
        return tryPromise(() => Promise.resolve().then(() => iterator!.return!()), onError).map(
          () => undefined,
        );
      }),
    );
  }

  static fromEffect<A, S>(eff: Eff<A, S>): Stream<A, S> {
    return new Stream(eff.map((a: A) => emit(Chunk.single(a), Stream.empty())));
  }

  static fail<E>(error: E): Stream<never, Throws<E>> {
    return new Stream(fail(error) as Eff<Step<never>, Throws<E>>);
  }

  static suspend<A, S>(f: () => Stream<A, S>): Stream<A, S> {
    return perRun(() => {
      let current: Stream<A, S> | null = null;
      return new Stream(
        suspend(() => {
          current = f();
          return current.step;
        }),
        suspend(() => {
          const finalizer = current?._finalizer;
          current = null;
          return finalizer ?? succeed(undefined);
        }),
      );
    });
  }

  /**
   * Build a stream from a seed: `f(seed)` returns `[value, nextSeed]`, or
   * null to stop.
   *
   * Values are made a batch at a time (1, then 2, 4, ... up to 4096), so a
   * long stream doesn't pay a whole stream step per value. This means `f`
   * can run a few times more than the values you end up taking, so keep it
   * free of side effects (use unfoldEffect for effects).
   */
  static unfold<A, B>(seed: B, f: (b: B) => [A, B] | null): Stream<A, never> {
    function go(s: B, batch: number): Stream<A, never> {
      return new Stream(
        sync(() => {
          const values: A[] = [];
          let state = s;
          while (values.length < batch) {
            const result = f(state);
            if (result === null) {
              return values.length === 0 ? DONE : emit(Chunk.fromArray(values), Stream.empty());
            }
            values.push(result[0]);
            state = result[1];
          }
          return emit(Chunk.fromArray(values), go(state, Math.min(batch * 2, MAX_SOURCE_BATCH)));
        }),
      );
    }
    return go(seed, 1);
  }

  static unfoldEffect<A, B, S>(seed: B, f: (b: B) => Eff<[A, B] | null, S>): Stream<A, S> {
    function go(s: B): Stream<A, S> {
      return new Stream(
        f(s).map((result: [A, B] | null) => {
          if (result === null) return DONE;
          const [value, next] = result;
          return emit(Chunk.single(value), go(next));
        }),
      );
    }
    return go(seed);
  }

  /**
   * Like unfoldEffect, but each step yields a whole batch of values, which
   * stays one chunk of the stream. Good for pulling from a buffer that fills
   * in batches (a socket, a queue), without a step per value. An empty batch
   * emits nothing; `null` ends the stream.
   */
  static unfoldChunkEffect<A, B, S>(
    seed: B,
    f: (b: B) => Eff<readonly [ReadonlyArray<A>, B] | null, S>,
  ): Stream<A, S> {
    function go(s: B): Stream<A, S> {
      return new Stream(
        f(s).flatMap((result: readonly [ReadonlyArray<A>, B] | null) => {
          if (result === null) return succeed(DONE);
          const [values, next] = result;
          // Nothing this time: ask again rather than emit an empty chunk.
          if (values.length === 0) return go(next).step;
          return succeed(emit(Chunk.fromArray(values), go(next)));
        }),
      );
    }
    return go(seed);
  }

  static iterate<A>(seed: A, f: (a: A) => A): Stream<A, never> {
    return Stream.unfold(seed, (s) => [s, f(s)]);
  }

  static range(start: number, end: number, step = 1): Stream<number, never> {
    if (step === 0) throw new RangeError("Stream.range: step must not be 0");
    // Emit in chunks of up to 4096 — avoids one Suspend per element and
    // stays memory-bounded on very large ranges.
    const CHUNK_SIZE = 4096;
    function chunkFrom(from: number): Stream<number, never> {
      return new Stream(
        sync(() => {
          if (step > 0 ? from >= end : from <= end) return DONE;
          const remaining = Math.max(0, Math.ceil((end - from) / step));
          const size = Math.min(remaining, CHUNK_SIZE);
          const arr = new Array<number>(size);
          for (let i = 0; i < size; i++) arr[i] = from + i * step;
          return emit(Chunk.fromArray(arr), chunkFrom(from + size * step));
        }),
      );
    }
    return chunkFrom(start);
  }

  static repeat<A, S>(eff: Eff<A, S>): Stream<A, S> {
    const self: Stream<A, S> = new Stream(eff.map((a: A) => emit(Chunk.single(a), self)));
    return self;
  }

  static repeatValue<A>(value: A): Stream<A, never> {
    return Stream.suspend(() => {
      const chunk = Chunk.single(value);
      return new Stream(succeed(emit(chunk, Stream.repeatValue(value))));
    });
  }

  /**
   * Run the stream produced by `factory` end-to-end `n` times, concatenating
   * the runs.
   *
   * This is a static taking a factory rather than an instance `repeatN`
   * because perfect streams are single-shot pull cursors — once a step chain
   * has been consumed it cannot be rewound, so an instance method would have
   * nothing left to replay. The factory re-creates a fresh stream (lazily,
   * via {@link Stream.suspend}) for each repetition.
   */
  static repeatN<A, S>(factory: () => Stream<A, S>, n: number): Stream<A, S> {
    const count = Math.floor(n);
    if (count <= 0) return Stream.empty<A>();
    const go = (remaining: number): Stream<A, S> =>
      remaining <= 1
        ? Stream.suspend(factory)
        : Stream.suspend(factory).concat(Stream.suspend(() => go(remaining - 1)));
    return go(count);
  }

  /** Repeatedly build and drain a fresh whole stream until downstream stops. */
  static repeatForever<A, S>(factory: () => Stream<A, S>): Stream<A, S> {
    const go = (): Stream<A, S> =>
      Stream.suspend(factory).concat(Stream.suspend(go)) as Stream<A, S>;
    return Stream.suspend(go);
  }

  /** Concurrently merge any number of streams. */
  static mergeAll<const Streams extends readonly Stream<unknown, unknown>[]>(
    ...streams: Streams
  ): Stream<StreamValue<Streams[number]>, StreamEffects<Streams[number]>> {
    type Merged = Stream<StreamValue<Streams[number]>, StreamEffects<Streams[number]>>;
    if (streams.length === 0) return Stream.empty() as Merged;
    return streams
      .slice(1)
      .reduce((acc: Stream<unknown, unknown>, stream) => acc.merge(stream), streams[0]!) as Merged;
  }

  /**
   * Retry a factory-built stream from its source acquisition when it fails.
   * Values emitted before a failure remain emitted, so restarting a source can
   * produce duplicates unless the source resumes from a durable offset.
   *
   * The retry policy resets after the restarted stream emits a chunk. Every
   * failed attempt is finalized before the next source is acquired, and an
   * active attempt is finalized when downstream stops early.
   */
  static retryFrom<A = never, S = never>(
    factory: () => Stream<A, S>,
    policy: Retry | RetryConfig,
  ): Stream<A, S> {
    return perRun(() => {
      let activeFinalizer: Eff<void, unknown> | null = null;

      const releaseActive = (): Eff<void, unknown> =>
        suspend(() => {
          const finalizer = activeFinalizer;
          activeFinalizer = null;
          return finalizer ?? succeed(undefined);
        });

      const acquire = (): Eff<Step<A>, S> =>
        releaseActive().flatMap(() => {
          const source = factory();
          activeFinalizer = source._finalizer;
          return source.step
            .flatMap((step: Step<A>) =>
              step._tag === "Done" ? releaseActive().map((): Step<A> => DONE) : succeed(step),
            )
            .catchAllCause((cause: Cause) => releaseActive().flatMap(() => failCause(cause)));
        }) as Eff<Step<A>, S>;

      const wrapStep = (stepEffect: Eff<Step<A>, S>): Eff<Step<A>, S> =>
        stepEffect.map((step: Step<A>) =>
          step._tag === "Done" ? DONE : emit(step.chunk, follow(step.next as Stream<A, S>)),
        );

      const retryAfter = (cause: Cause): Eff<Step<A>, S> => {
        let first = true;
        const attempt: Eff<Step<A>, S> = suspend((): Eff<Step<A>, unknown> => {
          if (first) {
            first = false;
            return failCause(cause);
          }
          return acquire();
        }) as Eff<Step<A>, S>;
        return wrapStep((effRetry as RetryWith)(attempt, policy));
      };

      function follow(current: Stream<A, S>): Stream<A, S> {
        return new Stream(
          current.step
            .flatMap((step: Step<A>) => {
              if (step._tag === "Done") {
                return releaseActive().map((): Step<A> => DONE);
              }
              return succeed(emit(step.chunk, follow(step.next as Stream<A, S>)));
            })
            .catchAllCause((cause: Cause) =>
              releaseActive().flatMap(() => retryAfter(cause)),
            ) as Eff<Step<A>, S>,
        );
      }

      const initial = suspend(() => wrapStep((effRetry as RetryWith)(acquire(), policy)));
      return new Stream(initial, suspend(releaseActive));
    });
  }

  /** Emit `undefined` every `intervalMs`. The interval must be a finite,
   *  non-negative number; anything else throws `RangeError`. */
  static tick(input: DurationInput): Stream<void, never> {
    const intervalMs = resolveMs(input);
    requireFiniteMs({ operator: "Stream.tick", name: "intervalMs", value: intervalMs });
    function go(): Stream<void, never> {
      return new Stream(sleep(intervalMs).map(() => emit(Chunk.single(undefined as void), go())));
    }
    return go();
  }

  static fromQueue<A, S>(queue: { take(): Eff<A, S> }): Stream<A, ExcludeTags<S, "QueueClosed">> {
    function go(): Stream<A, ExcludeTags<S, "QueueClosed">> {
      return new Stream(
        queue
          .take()
          .map((a: A) => emit(Chunk.single(a), go()))
          .catchTag("QueueClosed", () => succeed(DONE)),
      );
    }
    return go();
  }

  // ── Push-source bridges ──────────────────────────────────────────
  //
  // Wrap a push-style source (callback, EventEmitter) into a pull-based
  // Stream via an internal buffer. When the buffer fills, new emits are
  // dropped silently — pass a bufferSize you're comfortable with, or use
  // fromQueue(Queue.bounded(N)) directly for proper backpressure.

  /**
   * Create a Stream from a push-callback API.
   *
   * @param register called once with `emit(value)` and `close()`; may return
   *   a cleanup function that fires when the stream terminates.
   * @param bufferSize how many queued items to hold before dropping (default: 1024).
   */
  /**
   * Bridge a callback API into a stream. `register` gets `emit` and `close`
   * and may return a cleanup function, which runs when the stream ends.
   *
   * `emit` returns a Promise when the buffer is full (see PushOptions).
   * Await it if you can, so the producer slows down instead of piling up
   * values in memory.
   */
  static fromCallback<A>(
    register: (emit: (value: A) => EmitResult, close: () => void) => (() => void) | void,
    options?: number | PushOptions,
  ): Stream<A, never> {
    return pushStream<A, A, never>({
      mode: valuesMode,
      options: pushOptions(options),
      register: (emit, close) => sync(() => register(emit, close)),
    });
  }

  /**
   * Create a Stream from a Node-style EventEmitter.
   * Listens for `event`; the stream terminates if a `close`/`end`/`finish`/`error`
   * event is observed. On cleanup the listener is removed.
   */
  static fromEventEmitter<A = unknown>(
    // Declared as methods, so their parameters are checked both ways and
    // Node's EventEmitter and typed-listener emitters both fit; returns are
    // ignored.
    emitter: {
      on(event: string, listener: (...args: unknown[]) => void): unknown;
      off?(event: string, listener: (...args: unknown[]) => void): unknown;
      removeListener?(event: string, listener: (...args: unknown[]) => void): unknown;
    },
    event: string,
    options?: number | PushOptions,
  ): Stream<A, never> {
    const removeListener = (ev: string, l: (...args: unknown[]) => void) => {
      if (typeof emitter.off === "function") emitter.off(ev, l);
      else if (typeof emitter.removeListener === "function") emitter.removeListener(ev, l);
    };
    return Stream.fromCallback<A>((emit, close) => {
      const onValue = (...args: unknown[]) => emit((args.length <= 1 ? args[0] : args) as A);
      const onEnd = () => close();
      emitter.on(event, onValue);
      emitter.on("error", onEnd);
      emitter.on("end", onEnd);
      emitter.on("close", onEnd);
      emitter.on("finish", onEnd);
      return () => {
        removeListener(event, onValue);
        removeListener("error", onEnd);
        removeListener("end", onEnd);
        removeListener("close", onEnd);
        removeListener("finish", onEnd);
      };
    }, options);
  }

  /**
   * Like fromCallback, but the registration itself is an effect — useful when
   * setting up the push source requires IO (opening a socket, subscribing).
   * The cleanup function runs when the stream ends. `failStream` fails the
   * stream after the values already buffered.
   */
  static async<A, S>(
    register: (
      emit: (value: A) => EmitResult,
      close: () => void,
      failStream: (error: unknown) => void,
    ) => Eff<(() => void) | void, S>,
    options?: number | PushOptions,
  ): Stream<A, S> {
    return pushStream<A, A, S>({ mode: valuesMode, options: pushOptions(options), register });
  }

  /**
   * Like {@link Stream.async}, but `emit` takes a whole chunk, and each
   * chunk stays one stream step. Good for sources that already deliver
   * batches (a Kafka fetch, a database page). `bufferSize` counts chunks.
   */
  static asyncChunks<A, S>(
    register: (
      emit: (chunk: Chunk<A>) => EmitResult,
      close: () => void,
      failStream: (error: unknown) => void,
    ) => Eff<(() => void) | void, S>,
    options?: number | PushOptions,
  ): Stream<A, S> {
    return pushStream<A, Chunk<A>, S>({
      mode: chunksMode,
      options: pushOptions(options),
      register,
    });
  }

  static bracket<A, S>(acquire: Eff<A, S>, release: (a: A) => Eff<unknown, never>): Stream<A, S> {
    return perRun(() => {
      let activeFinalizer: Eff<unknown, never> | null = null;
      const releaseActive: Eff<void, never> = suspend(() => {
        const finalizer = activeFinalizer;
        activeFinalizer = null;
        // The release's value is never used, so it is fine to treat it as void.
        return (finalizer ?? succeed(undefined)) as Eff<void, never>;
      });
      const open = acquire.map((resource: A) => {
        activeFinalizer = release(resource);
        return emit(Chunk.single(resource), Stream.empty<A>());
      });
      return new Stream(
        // A retried pull acquires again, so release the earlier resource first.
        suspend(() => (activeFinalizer === null ? open : releaseActive.flatMap(() => open))),
        releaseActive,
      );
    });
  }

  // ── Transform operators ──────────────────────────────────────────

  map<B>(f: (a: A) => B): Stream<B, S> {
    return this._withOp({ _tag: "map", fn: f }) as Stream<B, S>;
  }

  /** Like `map` but returning `undefined` means "skip this element". Fused
   *  together with adjacent map/filter/tap ops for a single chunk walk. */
  filterMap<B>(f: (a: A) => B | undefined): Stream<B, S> {
    return this._withOp({ _tag: "filterMap", fn: f }) as Stream<B, S>;
  }

  mapChunks<B>(f: (chunk: Chunk<A>) => Chunk<B>): Stream<B, S> {
    return new Stream(
      this.step.map((s: Step<A>) => {
        if (s._tag === "Done") return DONE;
        return emit(f(s.chunk), s.next.mapChunks(f));
      }),
      this._finalizer,
    );
  }

  /**
   * Keep (or drop) elements matching the predicate.
   * @param p predicate
   * @param action "keep" (default) keeps matches; "drop" inverts.
   */
  filter<B extends A>(p: (a: A) => a is B): Stream<B, S>;
  filter(p: (a: A) => boolean, action?: "keep" | "drop"): Stream<A, S>;
  filter(p: (a: A) => boolean, action: "keep" | "drop" = "keep"): Stream<A, S> {
    const fn: (a: A) => boolean = action === "drop" ? (a) => !p(a) : p;
    return this._withOp({ _tag: "filter", fn }) as Stream<A, S>;
  }

  /** Drop null/undefined values. Fused with adjacent pure ops. */
  unNone(): Stream<NonNullable<A>, S> {
    return this._withOp({ _tag: "filter", fn: (a: unknown) => a != null }) as Stream<
      NonNullable<A>,
      S
    >;
  }

  collect<B>(f: (a: A) => B | undefined): Stream<B, S> {
    return this.filterMap(f);
  }

  flatMap<B, S2>(f: (a: A) => Stream<B, S2>): Stream<B, S | S2> {
    return perRun(() => {
      // Pull one element at a time, drain its inner stream, then move on.
      // Avoids the O(N²) concat-reduce the previous implementation used.
      type OuterS = S;
      const self = this;
      let activeInnerFinalizer: Eff<void, unknown> | null = null;

      const releaseInner = (): Eff<void, unknown> => {
        const finalizer = activeInnerFinalizer;
        activeInnerFinalizer = null;
        return finalizer ?? succeed(undefined);
      };

      const drainInner = (
        inner: Stream<B, S2>,
        outer: Stream<A, OuterS>,
        pending: Chunk<A>,
        idx: number,
      ): Stream<B, OuterS | S2> =>
        new Stream(
          inner.step.flatMap((s: Step<B>) => {
            if (s._tag === "Emit") {
              return succeed(
                emit(s.chunk, drainInner(s.next as Stream<B, S2>, outer, pending, idx + 0)),
              );
            }
            return releaseInner().flatMap(() => nextElement(outer, pending, idx + 1).step);
          }) as Eff<Step<B>, OuterS | S2>,
        );

      const nextElement = (
        outer: Stream<A, OuterS>,
        pending: Chunk<A>,
        idx: number,
      ): Stream<B, OuterS | S2> => {
        if (idx < pending.length) {
          // Still open only when a retried pull is starting this element again.
          if (activeInnerFinalizer !== null) {
            const again = releaseInner().flatMap(() => nextElement(outer, pending, idx).step);
            return new Stream(again as Eff<Step<B>, OuterS | S2>);
          }
          const inner = independent(f(pending.get(idx)));
          activeInnerFinalizer = inner._finalizer;
          return drainInner(inner, outer, pending, idx);
        }
        return new Stream(
          outer.step.flatMap((s: Step<A>) => {
            if (s._tag === "Done") return succeed(DONE);
            return nextElement(s.next as Stream<A, OuterS>, s.chunk, 0).step;
          }),
        );
      };

      const source = nextElement(self, Chunk.empty(), 0);
      return new Stream(
        source.step,
        combineFinalizers(suspend(releaseInner), self._finalizer),
      ) as Stream<B, S | S2>;
    });
  }

  switchMap<B, S2>(f: (value: A) => Stream<B, S2>): Stream<B, S | S2> {
    return this.concurrentFlatMap("switch", f);
  }

  exhaustMap<B, S2>(f: (value: A) => Stream<B, S2>): Stream<B, S | S2> {
    return this.concurrentFlatMap("exhaust", f);
  }

  private concurrentFlatMap<B, S2>(
    mode: "switch" | "exhaust",
    f: (value: A) => Stream<B, S2>,
  ): Stream<B, S | S2> {
    const self = this;
    type Event =
      | { readonly _tag: "outerItem"; readonly value: A; readonly ready: Deferred<void> }
      | { readonly _tag: "outerEnd" }
      | { readonly _tag: "outerFail"; readonly cause: Cause }
      | { readonly _tag: "innerChunk"; readonly generation: number; readonly chunk: Chunk<B> }
      | { readonly _tag: "innerEnd"; readonly generation: number }
      | { readonly _tag: "innerFail"; readonly generation: number; readonly cause: Cause };

    const start = (run: DriverRun<B>): Eff<Pull<B>, unknown> =>
      QueueNS.bounded<Event>(16).flatMap((events: Queue<Event>) => {
        interface Inner {
          fiber: Fiber<unknown> | null;
          readonly generation: number;
          // Set before a switch interrupts the fiber.
          switchedOut: boolean;
          // What failed, beyond the interrupt, while a switch tore it down.
          teardown: Cause | null;
          // Set once a launch fails its pull with `teardown`.
          delivered: boolean;
        }
        let current: Inner | null = null;
        let generation = 0;
        let active = false;
        let outerDone = false;

        const offerOuterChunk = (
          items: A[],
          index: number,
          nextOuter: Stream<A, unknown>,
        ): Eff<unknown, unknown> =>
          index >= items.length
            ? drainOuter(nextOuter)
            : DeferredNS.make<void>().flatMap((ready: Deferred<void>) =>
                events
                  .offer({ _tag: "outerItem", value: items[index]!, ready })
                  .flatMap(() =>
                    ready.await.flatMap(() => offerOuterChunk(items, index + 1, nextOuter)),
                  ),
              );

        const drainOuter = (outer: Stream<A, unknown>): Eff<unknown, unknown> =>
          outer.step.flatMap((step: Step<A>) =>
            step._tag === "Done"
              ? events.offer({ _tag: "outerEnd" })
              : offerOuterChunk(step.chunk.toArray(), 0, step.next),
          );

        const drainInner = (
          inner: Stream<B, unknown>,
          innerGeneration: number,
        ): Eff<void, unknown> =>
          inner.step.flatMap((step: Step<B>) =>
            step._tag === "Done"
              ? succeed(undefined)
              : events
                  .offer({
                    _tag: "innerChunk",
                    generation: innerGeneration,
                    chunk: step.chunk,
                  })
                  .flatMap(() => drainInner(step.next, innerGeneration)),
          );

        // As in `run.reportFailure`, the handler sits in an uninterruptible
        // region so it sees the whole cause of an interrupted inner. A switch
        // interrupts the inner outside the run's stop. The interrupted fiber
        // cannot run an interruptible report, so its teardown failure is noted
        // synchronously for the launch that waits for it.
        const runInner = (inner: Stream<B, unknown>, handle: Inner): Eff<unknown, unknown> =>
          uninterruptibleMask((restore) =>
            restore(
              ensuring(
                drainInner(inner, handle.generation),
                inner._finalizer ?? succeed(undefined),
              ).flatMap(() => events.offer({ _tag: "innerEnd", generation: handle.generation })),
            ).catchAllCause((cause: Cause): Eff<unknown, unknown> => {
              if (run.stopping) return failCause(cause);
              if (handle.switchedOut) {
                handle.teardown = Cause.stripInterrupts(cause);
                return succeed(undefined);
              }
              return restore(
                events.offer({ _tag: "innerFail", generation: handle.generation, cause }),
              );
            }),
          );

        // A launch outlives the pull that starts it. Waiting for the previous
        // inner stream to finalize stays interruptible, so a pull cut by
        // `timeout` resumes the same launch when retried.
        let launching: {
          readonly value: A;
          readonly ready: Deferred<void>;
          readonly previous: Inner | null;
          readonly generation: number;
        } | null = null;

        const launch = (): Eff<void, unknown> =>
          suspend(() => {
            const pending = launching!;
            const previous = pending.previous;
            // A failure while the switch tore the previous inner down fails
            // the stream, as a failing finalizer fails `ensuring`.
            const settled =
              previous === null
                ? succeed(undefined)
                : awaitFiber(previous.fiber!).flatMap(() => {
                    if (previous.teardown === null) return succeed(undefined);
                    previous.delivered = true;
                    return failCause(previous.teardown);
                  });
            return settled
              .flatMap(() =>
                // Forking the inner stream and releasing the outer driver
                // happen together or not at all.
                uninterruptible(
                  suspend(() => {
                    if (launching !== pending) return succeed(undefined);
                    launching = null;
                    const handle: Inner = {
                      fiber: null,
                      generation: pending.generation,
                      switchedOut: false,
                      teardown: null,
                      delivered: false,
                    };
                    return run
                      .fork(withStreamRun(runInner(f(pending.value), handle)))
                      .flatMap((fiber) => {
                        handle.fiber = fiber;
                        current = handle;
                        return pending.ready.succeed(undefined);
                      });
                  }),
                ),
              )
              .flatMap(() => yieldNow);
          });

        const pull = (): Eff<Step<B>, unknown> =>
          launching !== null ? launch().flatMap(() => pull()) : takeEvent();

        const takeEvent = (): Eff<Step<B>, unknown> =>
          events.take().flatMap((event: Event): Eff<Step<B>, unknown> => {
            switch (event._tag) {
              case "outerItem": {
                if (mode === "exhaust" && active) {
                  return uninterruptible(event.ready.succeed(undefined)).flatMap(() => pull());
                }
                const previous = mode === "switch" ? current : null;
                if (previous !== null) {
                  previous.switchedOut = true;
                  previous.fiber!.interrupt();
                }
                active = true;
                current = null;
                launching = {
                  value: event.value,
                  ready: event.ready,
                  previous,
                  generation: ++generation,
                };
                return launch().flatMap(() => pull());
              }
              case "outerEnd":
                outerDone = true;
                return active ? pull() : succeed(DONE);
              case "outerFail":
                return failCause(event.cause);
              case "innerChunk":
                if (!active || event.generation !== generation) return pull();
                return succeed(emit(event.chunk, next));
              case "innerEnd":
                if (event.generation !== generation) return pull();
                active = false;
                current = null;
                return outerDone ? succeed(DONE) : pull();
              case "innerFail":
                return event.generation === generation ? failCause(event.cause) : pull();
            }
          });
        const next = run.continueWith(pull);

        // A teardown failure no launch delivered, because the pull waiting for
        // it was cut before it ran, fails the stop instead of being dropped.
        // The outer driver waits for every launch, so it is still running.
        const undelivered: Eff<void, unknown> = suspend(() => {
          const previous = launching?.previous ?? null;
          return run.stopping && previous?.teardown && !previous.delivered
            ? failCause(previous.teardown)
            : succeed(undefined);
        });

        const outerDriver = run.reportFailure(
          ensuring(drainOuter(self), undelivered),
          (cause: Cause) => events.offer({ _tag: "outerFail", cause }),
        );

        return run.fork(outerDriver).map(() => pull);
      });

    return driverStream<B>({ start, finalizer: self._finalizer }) as Stream<B, S | S2>;
  }

  evalMap<B, S2>(f: (a: A) => Eff<B, S2>): Stream<B, S | S2> {
    return new Stream(
      this.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(DONE);
        return evalMapChunk(s.chunk, f).map((mapped: Chunk<B>) => emit(mapped, s.next.evalMap(f)));
      }),
      this._finalizer,
    );
  }

  evalFilter<S2>(p: (a: A) => Eff<boolean, S2>): Stream<A, S | S2> {
    return this.evalMap<A | typeof FILTER_SENTINEL, S2>((a) =>
      p(a).map((b: boolean) => (b ? a : FILTER_SENTINEL)),
    ).filter((a): a is A => a !== FILTER_SENTINEL);
  }

  take(n: number): Stream<A, S> {
    if (n <= 0) return new Stream(succeed(DONE), this._finalizer);
    return new Stream(
      this.step.map((s: Step<A>) => {
        if (s._tag === "Done") return DONE;
        if (s.chunk.length <= n) {
          return emit(s.chunk, s.next.take(n - s.chunk.length));
        }
        return emit(s.chunk.take(n), Stream.empty());
      }),
      this._finalizer,
    );
  }

  drop(n: number): Stream<A, S> {
    if (n <= 0) return this;
    return new Stream(
      this.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(DONE);
        if (n >= s.chunk.length) return (s.next as Stream<A, S>).drop(n - s.chunk.length).step;
        return succeed(emit(s.chunk.drop(n), s.next));
      }),
      this._finalizer,
    );
  }

  takeWhile(p: (a: A) => boolean): Stream<A, S> {
    return new Stream(
      this.step.map((s: Step<A>) => {
        if (s._tag === "Done") return DONE;
        // Find the first value that fails, and slice the chunk there (no copy).
        const chunk = s.chunk;
        for (let i = 0; i < chunk.length; i++) {
          if (!p(chunk.get(i))) return emit(chunk.take(i), Stream.empty());
        }
        return emit(chunk, s.next.takeWhile(p));
      }),
      this._finalizer,
    );
  }

  /**
   * Emit values until `signal` emits its first value. An empty signal leaves
   * the source unchanged; a failing signal fails the result. Source and signal
   * finalizers are awaited when either side wins or downstream stops.
   */
  takeUntil<S2>(signal: Stream<unknown, S2>): Stream<A, S | S2> {
    signal = independent(signal);
    type SignalEvent =
      | { readonly _tag: "stop" }
      | { readonly _tag: "empty" }
      | { readonly _tag: "failure"; readonly cause: Cause };
    type RaceEvent =
      | { readonly _tag: "source"; readonly step: Step<A> }
      | { readonly _tag: "stop" };

    const self = this;

    const start = (run: DriverRun<A>): Eff<Pull<A>, unknown> =>
      DeferredNS.make<SignalEvent>().flatMap((control: Deferred<SignalEvent>) => {
        let signalFinished = false;
        let signalFinalizer = signal._finalizer;

        const releaseSignal = (): Eff<void, unknown> =>
          suspend(() => {
            const finalizer = signalFinalizer;
            signalFinalizer = null;
            return finalizer ?? succeed(undefined);
          });

        const watchSignal = run
          .reportFailure<SignalEvent>(
            ensuring(
              signal.step.flatMap((step: Step<unknown>) =>
                releaseSignal().map((): SignalEvent =>
                  step._tag === "Done" ? { _tag: "empty" } : { _tag: "stop" },
                ),
              ),
              suspend(releaseSignal),
            ),
            (cause: Cause) => succeed<SignalEvent>({ _tag: "failure", cause }),
          )
          .flatMap((event: SignalEvent) =>
            sync(() => {
              if (event._tag === "empty") signalFinished = true;
            }).flatMap(() => control.succeed(event).map(() => undefined)),
          );

        const pullSource = (
          source: Stream<A, unknown>,
        ): Eff<Extract<RaceEvent, { readonly _tag: "source" }>, unknown> =>
          source.step.map((step: Step<A>) => ({ _tag: "source" as const, step }));

        // Source pulls stay individually retryable, so continuations are
        // plain streams rather than `run.continueWith`.
        const pull = (source: Stream<A, unknown>): Eff<Step<A>, unknown> => {
          if (signalFinished) {
            return pullSource(source).map((event) => {
              const step = event.step;
              return step._tag === "Done"
                ? DONE
                : emit(step.chunk, new Stream(suspend(() => pull(step.next))));
            });
          }

          return race([
            pullSource(source),
            // A failed signal fails its side of the race rather than winning
            // with a marker, so a failure while the cut pull cleans up joins
            // the signal's failure instead of replacing it. A signal that
            // ends empty never wins, so the pull in flight keeps running.
            control.await.flatMap((event: SignalEvent): Eff<RaceEvent, unknown> =>
              event._tag === "failure"
                ? failCause(event.cause)
                : event._tag === "empty"
                  ? NEVER
                  : succeed<RaceEvent>({ _tag: "stop" }),
            ),
          ]).flatMap((winner: RaceEvent): Eff<Step<A>, unknown> => {
            if (winner._tag === "stop") return succeed(DONE);
            const step = winner.step;
            return succeed(
              step._tag === "Done"
                ? DONE
                : emit(step.chunk, new Stream(suspend(() => pull(step.next)))),
            );
          });
        };

        return run.fork(watchSignal).map(() => () => pull(self));
      });

    return driverStream<A>({ start, finalizer: self._finalizer }) as Stream<A, S | S2>;
  }

  dropWhile(p: (a: A) => boolean): Stream<A, S> {
    return new Stream(
      this.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(DONE);
        const chunk = s.chunk;
        let dropCount = 0;
        while (dropCount < chunk.length && p(chunk.get(dropCount))) dropCount++;
        if (dropCount === chunk.length) return (s.next as Stream<A, S>).dropWhile(p).step;
        return succeed(emit(chunk.drop(dropCount), s.next));
      }),
      this._finalizer,
    );
  }

  scan<B>(zero: B, f: (acc: B, a: A) => B): Stream<B, S> {
    function go(acc: B, stream: Stream<A, unknown>): Stream<B, unknown> {
      return new Stream(
        stream.step.map((s: Step<A>) => {
          if (s._tag === "Done") return DONE;
          const chunk = s.chunk;
          const results = new Array<B>(chunk.length);
          let current = acc;
          for (let i = 0; i < chunk.length; i++) {
            current = f(current, chunk.get(i));
            results[i] = current;
          }
          return emit(Chunk.fromArray(results), go(current, s.next));
        }),
        stream._finalizer,
      );
    }
    return new Stream(succeed(emit(Chunk.single(zero), go(zero, this))), this._finalizer) as Stream<
      B,
      S
    >;
  }

  /**
   * Stateful map — thread an accumulator through the stream, emitting the
   * mapped value for each element. `f` returns `[nextState, output]`; the
   * state carries across chunk boundaries. Unlike `scan` the state itself is
   * never emitted.
   */
  /**
   * Effectful {@link scan} — emits the seed, then one accumulator per element.
   * The effects run strictly in element order; the chunk fold is a flatMap
   * chain, which the trampoline keeps stack-safe at any chunk size.
   */
  scanEffect<B, S2>(zero: B, f: (acc: B, a: A) => Eff<B, S2>): Stream<B, S | S2> {
    function go(acc: B, stream: Stream<A, unknown>): Stream<B, unknown> {
      return new Stream(
        stream.step.flatMap((s: Step<A>) => {
          if (s._tag === "Done") return succeed(DONE);
          const items = s.chunk.toArray();
          const out: B[] = [];
          const foldFrom = (index: number, current: B): Eff<B, unknown> =>
            index >= items.length
              ? succeed(current)
              : f(current, items[index] as A).flatMap((next: B) => {
                  out.push(next);
                  return foldFrom(index + 1, next);
                });
          return foldFrom(0, acc).map((last: B) => emit(Chunk.fromArray(out), go(last, s.next)));
        }),
        stream._finalizer,
      );
    }
    return new Stream(succeed(emit(Chunk.single(zero), go(zero, this))), this._finalizer) as Stream<
      B,
      S | S2
    >;
  }

  mapAccumulate<St, B>(initial: St, f: (state: St, a: A) => readonly [St, B]): Stream<B, S> {
    function go(state: St, stream: Stream<A, unknown>): Stream<B, unknown> {
      return new Stream(
        stream.step.map((s: Step<A>) => {
          if (s._tag === "Done") return DONE;
          const chunk = s.chunk;
          const out = new Array<B>(chunk.length);
          let current = state;
          for (let i = 0; i < chunk.length; i++) {
            const pair = f(current, chunk.get(i));
            current = pair[0];
            out[i] = pair[1];
          }
          return emit(Chunk.fromArray(out), go(current, s.next));
        }),
        stream._finalizer,
      );
    }
    return go(initial, this) as Stream<B, S>;
  }

  statefulMap<K, V, B, S2>(options: StatefulMapOptions<A, K, V, B, S2>): Stream<B, S | S2>;
  statefulMap<St, B>(initial: St, f: (state: St, value: A) => readonly [St, B]): Stream<B, S>;
  statefulMap<K, V, B, S2, St>(
    optionsOrInitial: StatefulMapOptions<A, K, V, B, S2> | St,
    accumulate?: (state: St, value: A) => readonly [St, B],
  ): Stream<B, S | S2> {
    if (accumulate) return this.mapAccumulate(optionsOrInitial as St, accumulate);
    const options = optionsOrInitial as StatefulMapOptions<A, K, V, B, S2>;
    return this.evalMap((value) =>
      options.process(value, options.stateBackend, options.keyBy(value)),
    );
  }

  debug(options: StreamDebugOptions): Stream<A, S> {
    return debugStream(this, options);
  }

  tap(f: (a: A) => void): Stream<A, S> {
    return this._withOp({ _tag: "tap", fn: f }) as Stream<A, S>;
  }

  tapEffect<S2>(f: (a: A) => Eff<unknown, S2>): Stream<A, S | S2> {
    return this.evalMap((a) => f(a).map(() => a));
  }

  /** Start a fire-and-forget effect for every value without delaying delivery.
   *  Fork failures are detached; use `observe` when completion and failures must
   *  remain coupled to the stream. */
  tapEffectFork<S2>(f: (a: A) => Eff<unknown, S2>): Stream<A, S | Exclude<S2, Throws<unknown>>> {
    return this.rechunk(1).evalMap((a) => forkDaemon(f(a)).map(() => a));
  }

  zipWithIndex(): Stream<[A, number], S> {
    return Stream.suspend(() => {
      let index = 0;
      return this.map((a) => [a, index++] as [A, number]);
    });
  }

  changes(
    eq: (previous: A, current: A) => boolean = (previous, current) => previous === current,
  ): Stream<A, S> {
    return Stream.suspend(() => {
      let last: A | typeof SENTINEL = SENTINEL;
      return this.filter((a) => {
        if (last !== SENTINEL && eq(last, a)) {
          last = a;
          return false;
        }
        last = a;
        return true;
      });
    });
  }

  /** Pair each element with its predecessor — the first element pairs with
   *  `undefined`: `[undefined, first], [first, second], …`. */
  zipWithPrevious(): Stream<[A | undefined, A], S> {
    return this.mapAccumulate<A | undefined, [A | undefined, A]>(undefined, (prev, curr) => [
      curr,
      [prev, curr] as [A | undefined, A],
    ]);
  }

  /**
   * Global deduplication — drop any element whose key was already seen (first
   * occurrence wins). Keys are compared by Set identity (`SameValueZero`).
   *
   * Unlike {@link changes}, which only suppresses *consecutive* duplicates,
   * this tracks every key seen so far — memory grows with the number of
   * distinct keys, so prefer `changes` for sorted/bursty inputs.
   */
  dedupe(keyFn?: (a: A) => unknown): Stream<A, S> {
    const key = keyFn ?? ((a: A) => a as unknown);
    return Stream.suspend(() => {
      const seen = new Set<unknown>();
      return this.filter((a) => {
        const k = key(a);
        if (seen.has(k)) return false;
        seen.add(k);
        return true;
      });
    });
  }

  // ── Batching ─────────────────────────────────────────────────────

  grouped(size: number): Stream<Chunk<A>, S> {
    if (!Number.isInteger(size) || size < 1)
      throw new RangeError("grouped: size must be a positive integer");
    function go(buffer: A[], stream: Stream<A, unknown>): Stream<Chunk<A>, unknown> {
      return new Stream(
        stream.step.flatMap((s: Step<A>) => {
          if (s._tag === "Done") {
            if (buffer.length === 0) return succeed(DONE);
            return succeed(emit(Chunk.single(Chunk.fromArray(buffer)), Stream.empty()));
          }
          const chunk = s.chunk;
          const groups: Chunk<A>[] = [];
          let current = buffer;
          let i = 0;
          // First finish the group left over from the previous chunk.
          if (current.length > 0) {
            const take = Math.min(size - current.length, chunk.length);
            current = current.concat(chunk.take(take).toArray());
            i = take;
            if (current.length === size) {
              groups.push(Chunk.fromArray(current));
              current = [];
            }
          }
          // Full groups inside this chunk are slices of it, so no copying.
          while (chunk.length - i >= size) {
            groups.push(chunk.drop(i).take(size));
            i += size;
          }
          if (i < chunk.length) current = current.concat(chunk.drop(i).toArray());
          const next = go(current, s.next);
          if (groups.length === 0) return next.step;
          return succeed(emit(Chunk.fromArray(groups), next));
        }),
        stream._finalizer,
      );
    }
    return new Stream(
      suspend(() => go([], this).step),
      this._finalizer,
    ) as Stream<Chunk<A>, S>;
  }

  rechunk(size: number): Stream<A, S> {
    return this.grouped(size).flatMap((chunk) => Stream.fromChunk(chunk));
  }

  /**
   * Sliding windows of `size` elements, advancing by `step` (default 1)
   * between windows. Only full windows are emitted — a stream shorter than
   * `size` emits nothing — and `step > size` skips elements between windows.
   * Both must be positive integers; anything else throws `RangeError`.
   */
  sliding(size: number, step = 1): Stream<Chunk<A>, S> {
    const sz = requireCount({ operator: "sliding", name: "size", value: size });
    const st = requireCount({ operator: "sliding", name: "step", value: step });
    function go(buffer: A[], skip: number, stream: Stream<A, unknown>): Stream<Chunk<A>, unknown> {
      return new Stream(
        stream.step.flatMap((s: Step<A>) => {
          if (s._tag === "Done") return succeed(DONE);
          const windows: Chunk<A>[] = [];
          let buf = buffer.slice();
          let toSkip = skip;
          const chunk = s.chunk;
          for (let i = 0; i < chunk.length; i++) {
            if (toSkip > 0) {
              toSkip--;
              continue;
            }
            buf.push(chunk.get(i));
            if (buf.length === sz) {
              windows.push(Chunk.fromArray(buf));
              if (st >= sz) {
                toSkip = st - sz;
                buf = [];
              } else {
                buf = buf.slice(st);
              }
            }
          }
          const next = go(buf, toSkip, s.next);
          if (windows.length === 0) return next.step;
          return succeed(emit(Chunk.fromArray(windows), next));
        }),
        stream._finalizer,
      );
    }
    return go([], 0, this) as Stream<Chunk<A>, S>;
  }

  // ── Combination ──────────────────────────────────────────────────

  /**
   * Emit everything from this stream, then everything from `that`.
   *
   * When one part ends we clean it up (run its finalizer) right away, before
   * we start the next part. So a.concat(b).concat(c) only ever has one part
   * open at a time.
   *
   * a.concat(b).concat(c) is stored as one flat list [a, b, c], not as
   * concat(concat(a, b), c). That keeps long chains fast.
   */
  concat<S2>(that: Stream<A, S2>): Stream<A, S | S2> {
    // The parts of a stream of A are themselves streams of A.
    type Parts = readonly Stream<A, unknown>[] | undefined;
    return concatSegments<A>([
      ...((CONCAT_SEGMENTS.get(this) as Parts) ?? [this]),
      ...((CONCAT_SEGMENTS.get(that) as Parts) ?? [that]),
    ]) as Stream<A, S | S2>;
  }

  zip<B, S2>(that: Stream<B, S2>): Stream<[A, B], S | S2> {
    return this.zipWith(that, (a, b) => [a, b] as [A, B]);
  }

  zipWith<B, C, S2>(that: Stream<B, S2>, f: (a: A, b: B) => C): Stream<C, S | S2> {
    that = independent(that);
    function go(
      left: Stream<A, unknown>,
      right: Stream<B, unknown>,
      leftBuf: Chunk<A>,
      rightBuf: Chunk<B>,
    ): Stream<C, unknown> {
      // if both buffers have elements, pair them
      if (!leftBuf.isEmpty && !rightBuf.isEmpty) {
        const len = Math.min(leftBuf.length, rightBuf.length);
        const results: C[] = [];
        for (let i = 0; i < len; i++) {
          results.push(f(leftBuf.get(i), rightBuf.get(i)));
        }
        return new Stream(
          succeed(
            emit(Chunk.fromArray(results), go(left, right, leftBuf.drop(len), rightBuf.drop(len))),
          ),
        );
      }

      // need to pull from whichever buffer is empty
      if (leftBuf.isEmpty) {
        return new Stream(
          left.step.flatMap((s: Step<A>) => {
            if (s._tag === "Done") return succeed(DONE);
            return go(s.next, right, s.chunk, rightBuf).step;
          }),
        );
      }

      return new Stream(
        right.step.flatMap((s: Step<B>) => {
          if (s._tag === "Done") return succeed(DONE);
          return go(left, s.next, leftBuf, s.chunk).step;
        }),
      );
    }

    const source = go(this, that, Chunk.empty(), Chunk.empty());
    return new Stream(source.step, combineFinalizers(this._finalizer, that._finalizer)) as Stream<
      C,
      S | S2
    >;
  }

  combineLatest<B, S2>(that: Stream<B, S2>): Stream<[A, B], S | S2> {
    that = independent(that);
    const self = this;
    type Event =
      | { readonly _tag: "left"; readonly chunk: Chunk<A> }
      | { readonly _tag: "right"; readonly chunk: Chunk<B> }
      | { readonly _tag: "leftEnd" }
      | { readonly _tag: "rightEnd" }
      | { readonly _tag: "fail"; readonly cause: Cause };

    const start = (run: DriverRun<[A, B]>): Eff<Pull<[A, B]>, unknown> =>
      QueueNS.bounded<Event>(2).flatMap((events: Queue<Event>) => {
        let hasLeft = false;
        let hasRight = false;
        let latestLeft!: A;
        let latestRight!: B;
        let leftDone = false;
        let rightDone = false;

        const drain = <T>(
          stream: Stream<T, unknown>,
          chunkEvent: (chunk: Chunk<T>) => Event,
          endEvent: Event,
        ): Eff<unknown, unknown> =>
          stream.step.flatMap((step: Step<T>) =>
            step._tag === "Done"
              ? events.offer(endEvent)
              : events
                  .offer(chunkEvent(step.chunk))
                  .flatMap(() => drain(step.next, chunkEvent, endEvent)),
          );

        const guardedDrain = <T>(
          stream: Stream<T, unknown>,
          chunkEvent: (chunk: Chunk<T>) => Event,
          endEvent: Event,
        ) =>
          run.reportFailure(drain(stream, chunkEvent, endEvent), (cause: Cause) =>
            events.offer({ _tag: "fail", cause }),
          );

        const pull = (): Eff<Step<[A, B]>, unknown> =>
          events.take().flatMap((event: Event) => {
            switch (event._tag) {
              case "left": {
                const output: [A, B][] = [];
                for (const value of event.chunk) {
                  latestLeft = value;
                  hasLeft = true;
                  if (hasRight) output.push([value, latestRight]);
                }
                return output.length === 0 ? pull() : succeed(emit(Chunk.fromArray(output), next));
              }
              case "right": {
                const output: [A, B][] = [];
                for (const value of event.chunk) {
                  latestRight = value;
                  hasRight = true;
                  if (hasLeft) output.push([latestLeft, value]);
                }
                return output.length === 0 ? pull() : succeed(emit(Chunk.fromArray(output), next));
              }
              case "leftEnd":
                leftDone = true;
                return !hasLeft || rightDone ? succeed(DONE) : pull();
              case "rightEnd":
                rightDone = true;
                return !hasRight || leftDone ? succeed(DONE) : pull();
              case "fail":
                return failCause(event.cause);
            }
          });
        const next = run.continueWith(pull);

        return run
          .fork(guardedDrain(self, (chunk) => ({ _tag: "left", chunk }), { _tag: "leftEnd" }))
          .flatMap(() =>
            run.fork(
              guardedDrain(that, (chunk) => ({ _tag: "right", chunk }), { _tag: "rightEnd" }),
            ),
          )
          .map(() => pull);
      });

    return driverStream<[A, B]>({
      start,
      finalizer: combineFinalizers(self._finalizer, that._finalizer),
    }) as Stream<[A, B], S | S2>;
  }

  withLatest<B, S2>(that: Stream<B, S2>): Stream<[A, B], S | S2> {
    that = independent(that);
    const self = this;
    type Event =
      | { readonly _tag: "main"; readonly chunk: Chunk<A> }
      | { readonly _tag: "side"; readonly chunk: Chunk<B> }
      | { readonly _tag: "mainEnd" }
      | { readonly _tag: "sideEnd" }
      | { readonly _tag: "fail"; readonly cause: Cause };

    const start = (run: DriverRun<[A, B]>): Eff<Pull<[A, B]>, unknown> =>
      QueueNS.bounded<Event>(2).flatMap((events: Queue<Event>) => {
        let hasLatest = false;
        let latest!: B;

        const drain = <T>(
          stream: Stream<T, unknown>,
          chunkEvent: (chunk: Chunk<T>) => Event,
          endEvent: Event,
        ): Eff<unknown, unknown> =>
          stream.step.flatMap((step: Step<T>) =>
            step._tag === "Done"
              ? events.offer(endEvent)
              : events
                  .offer(chunkEvent(step.chunk))
                  .flatMap(() => drain(step.next, chunkEvent, endEvent)),
          );

        const guardedDrain = <T>(
          stream: Stream<T, unknown>,
          chunkEvent: (chunk: Chunk<T>) => Event,
          endEvent: Event,
        ) =>
          run.reportFailure(drain(stream, chunkEvent, endEvent), (cause: Cause) =>
            events.offer({ _tag: "fail", cause }),
          );

        const pull = (): Eff<Step<[A, B]>, unknown> =>
          events.take().flatMap((event: Event) => {
            switch (event._tag) {
              case "side":
                for (const value of event.chunk) {
                  latest = value;
                  hasLatest = true;
                }
                return pull();
              case "main":
                if (!hasLatest) return pull();
                return succeed(
                  emit(
                    event.chunk.map((value) => [value, latest] as [A, B]),
                    next,
                  ),
                );
              case "mainEnd":
                return succeed(DONE);
              case "sideEnd":
                return pull();
              case "fail":
                return failCause(event.cause);
            }
          });
        const next = run.continueWith(pull);

        return run
          .fork(guardedDrain(that, (chunk) => ({ _tag: "side", chunk }), { _tag: "sideEnd" }))
          .flatMap(() =>
            run.fork(guardedDrain(self, (chunk) => ({ _tag: "main", chunk }), { _tag: "mainEnd" })),
          )
          .map(() => pull);
      });

    return driverStream<[A, B]>({
      start,
      finalizer: combineFinalizers(self._finalizer, that._finalizer),
    }) as Stream<[A, B], S | S2>;
  }

  interleave<S2>(that: Stream<A, S2>): Stream<A, S | S2> {
    return this.zip(that).flatMap(([a, b]) => Stream.of(a, b));
  }

  merge<S2>(that: Stream<A, S2>): Stream<A, S | S2> {
    return mergeStreams({ left: this, right: independent(that) });
  }

  /**
   * Flatten a stream of streams, running at most `maxOpen` inner streams
   * concurrently and emitting their chunks in arrival order. The outer stream
   * is pulled only when a slot is free, and the result completes once the
   * outer stream and every opened inner stream have completed.
   *
   * A failure in the outer stream or any inner stream interrupts all the
   * others. Once already-queued chunks (at most 16) are emitted, the result
   * fails with that failure followed by any failures raised while the join
   * tears down. Each inner finalizer runs when that inner stream ends; the
   * outer finalizer runs last. Use `.map(f).parJoin(n)` for a bounded
   * concurrent `flatMap`. `maxOpen` must be a positive integer or `Infinity`;
   * anything else throws `RangeError`.
   */
  parJoin(
    this: Stream<Stream<unknown, unknown>, S>,
    maxOpen: number,
  ): Stream<StreamValue<A>, S | StreamEffects<A>> {
    const limit = requireCount({
      operator: "parJoin",
      name: "maxOpen",
      value: maxOpen,
      unbounded: true,
    });
    return parJoinStreams({ outer: this, maxOpen: limit }) as Stream<
      StreamValue<A>,
      S | StreamEffects<A>
    >;
  }

  /** {@link Stream.parJoin} without a limit: every inner stream is opened as
   *  soon as the outer stream emits it, so memory grows with the number of
   *  inner streams open at once. */
  parJoinUnbounded(
    this: Stream<Stream<unknown, unknown>, S>,
  ): Stream<StreamValue<A>, S | StreamEffects<A>> {
    return parJoinStreams({ outer: this, maxOpen: Infinity }) as Stream<
      StreamValue<A>,
      S | StreamEffects<A>
    >;
  }

  /**
   * Pull the source once, fan every chunk out to every branch, and merge the
   * branch outputs. Each branch has a one-chunk bounded input queue, so the
   * slowest active branch backpressures the source.
   */
  broadcastThrough(): Stream<A, S>;
  broadcastThrough<
    const Branches extends readonly [BroadcastBranch<A, S>, ...BroadcastBranch<A, S>[]],
  >(
    ...branches: Branches
  ): Stream<
    StreamValue<ReturnType<Branches[number]>>,
    S | StreamEffects<ReturnType<Branches[number]>>
  >;
  broadcastThrough(...branches: readonly BroadcastBranch<A, S>[]): Stream<unknown, unknown> {
    if (branches.length === 0) return this;

    const self = this;
    type InputSlot =
      | { readonly _tag: "chunk"; readonly chunk: Chunk<A> }
      | { readonly _tag: "end" }
      | { readonly _tag: "fail"; readonly cause: Cause };
    type OutputSlot =
      | { readonly _tag: "chunk"; readonly chunk: Chunk<unknown> }
      | { readonly _tag: "end" }
      | { readonly _tag: "fail"; readonly cause: Cause };

    const start = (run: DriverRun<unknown>): Eff<Pull<unknown>, unknown> =>
      branches
        .reduce<Eff<Queue<InputSlot>[], never>>(
          (acc) =>
            acc.flatMap((queues: Queue<InputSlot>[]) =>
              QueueNS.bounded<InputSlot>(1).map((queue) => {
                queues.push(queue);
                return queues;
              }),
            ),
          succeed([]) as Eff<Queue<InputSlot>[], never>,
        )
        .flatMap((inputs: Queue<InputSlot>[]) =>
          QueueNS.bounded<OutputSlot>(branches.length).flatMap((outputs: Queue<OutputSlot>) => {
            const active = branches.map(() => true);
            let open = branches.length;

            const inputStream = (queue: Queue<InputSlot>): Stream<A, S> => {
              const pull = (): Eff<Step<A>, unknown> =>
                queue
                  .take()
                  .flatMap((slot: InputSlot): Eff<Step<A>, unknown> => {
                    if (slot._tag === "fail") return failCause(slot.cause);
                    if (slot._tag === "end") return succeed(DONE);
                    return succeed(emit(slot.chunk, new Stream<A, unknown>(suspend(() => pull()))));
                  })
                  .catch((error: unknown) =>
                    error instanceof QueueClosed ? succeed(DONE) : fail(error),
                  );
              return new Stream(suspend(() => pull())) as Stream<A, S>;
            };

            const closeInput = (index: number): Eff<void, never> =>
              sync(() => {
                active[index] = false;
              }).flatMap(() => inputs[index]!.close());

            const branchDriver = (index: number): Eff<unknown, unknown> => {
              const branch = branches[index]!(inputStream(inputs[index]!));
              // Pass the branch's output on a whole chunk at a time. (It used
              // to go one value at a time, each with its own queue slot.)
              const forward = (stream: Stream<unknown, unknown>): Eff<unknown, unknown> =>
                stream.step.flatMap((step: Step<unknown>) => {
                  if (step._tag === "Done") return succeed(undefined);
                  if (step.chunk.isEmpty) return forward(step.next);
                  return outputs
                    .offer({ _tag: "chunk", chunk: step.chunk })
                    .flatMap(() => forward(step.next));
                });
              const drain = branch._finalize(forward(branch));
              return run.reportFailure(
                ensuring(drain, closeInput(index)).flatMap(() => outputs.offer({ _tag: "end" })),
                (cause: Cause) => outputs.offer({ _tag: "fail", cause }),
              );
            };

            const startBranches = (index: number): Eff<void, never> =>
              index >= branches.length
                ? succeed(undefined)
                : run.fork(branchDriver(index)).flatMap(() => startBranches(index + 1));

            const offerInput = (slot: InputSlot, index = 0): Eff<unknown, unknown> => {
              if (index >= inputs.length) return succeed(undefined);
              if (!active[index]) return offerInput(slot, index + 1);
              return inputs[index]!.offer(slot)
                .catch((error: unknown) =>
                  error instanceof QueueClosed ? succeed(false) : fail(error),
                )
                .flatMap(() => offerInput(slot, index + 1));
            };

            const drainUpstream = (stream: Stream<A, unknown>): Eff<unknown, unknown> =>
              stream.step.flatMap((step: Step<A>) => {
                if (step._tag === "Done") return offerInput({ _tag: "end" });
                return offerInput({ _tag: "chunk", chunk: step.chunk }).flatMap(() =>
                  active.some(Boolean) ? drainUpstream(step.next) : succeed(undefined),
                );
              });

            const upstreamDriver = run.reportFailure(drainUpstream(self), (cause: Cause) =>
              offerInput({ _tag: "fail", cause }),
            );

            const pullOutput = (): Eff<Step<unknown>, unknown> =>
              outputs.take().flatMap((slot: OutputSlot) => {
                if (slot._tag === "fail") return failCause(slot.cause);
                if (slot._tag === "end") {
                  open--;
                  return open === 0 ? succeed(DONE) : pullOutput();
                }
                return succeed(emit(slot.chunk, next));
              });
            const next = run.continueWith(pullOutput);

            return startBranches(0)
              .flatMap(() => run.fork(upstreamDriver))
              .map(() => pullOutput);
          }),
        );

    return driverStream<unknown>({ start, finalizer: self._finalizer });
  }

  /**
   * Run a side pipeline over the same single-pass source while preserving only
   * the source values in the result. The observer is reliable and
   * backpressured: its failure fails the stream, and downstream completion
   * waits for its interruption and finalization.
   */
  observe<B, S2>(observer: (stream: Stream<A, S>) => Stream<B, S2>): Stream<A, S | S2> {
    // Two branches: one passes the source through untouched, the other runs
    // the observer and throws its output away (as empty chunks, which are
    // skipped). No per-value wrapping needed.
    return this.broadcastThrough(
      (stream) => stream,
      (stream) => observer(stream).mapChunks(() => Chunk.empty<never>()),
    ) as Stream<A, S | S2>;
  }

  // ── Concurrency ──────────────────────────────────────────────────
  //
  // Both parEvalMap variants share a shape: a driver fiber pulls the source
  // and forks one worker per item, bounded by a semaphore; results reach the
  // consumer through a bounded queue (backpressure). After the source ends
  // the driver atomically re-acquires every permit — a barrier for in-flight
  // workers — before signalling end. The driver and workers belong to the
  // stream run, whose finalizer interrupts and awaits them, so no work
  // outlives the stream even when its pulls run on short-lived fibers.

  /** Run `f` on up to `concurrency` elements at once and emit results in input
   *  order. `concurrency` must be a positive integer or `Infinity`; anything
   *  else throws `RangeError`. */
  parEvalMap<B, S2>(concurrency: number, f: (a: A) => Eff<B, S2>): Stream<B, S | S2> {
    // ordered: each input claims a queue slot holding a Deferred; workers
    // resolve their Deferred whenever they finish, the consumer awaits slots
    // in input order.
    const self = this;
    const n = requireCount({
      operator: "parEvalMap",
      name: "concurrency",
      value: concurrency,
      unbounded: true,
    });
    // One at a time is just evalMap, without the fibers and the queue.
    if (n === 1) return this.evalMap(f);
    const permits = semaphorePermits(n);
    type Slot =
      | { _tag: "item"; deferred: Deferred<Exit<unknown, B>> }
      | { _tag: "end" }
      | { _tag: "fail"; cause: Cause };

    const start = (run: DriverRun<B>): Eff<Pull<B>, unknown> =>
      QueueNS.bounded<Slot>(n).flatMap((slots: Queue<Slot>) =>
        Semaphore.make(permits).flatMap((sem: Semaphore) => {
          // Deferreds the consumer may still await. A worker settles its own
          // from a finalizer, so an interrupted worker cannot strand the
          // consumer; a failing driver settles the rest with its cause, which
          // also covers workers interrupted before they ever ran.
          const pending = new Set<Deferred<Exit<unknown, B>>>();
          const enqueue = (item: A): Eff<unknown, unknown> =>
            sem.acquire().flatMap(() =>
              DeferredNS.make<Exit<unknown, B>>().flatMap((d: Deferred<Exit<unknown, B>>) =>
                slots.offer({ _tag: "item", deferred: d }).flatMap(() => {
                  pending.add(d);
                  // A worker that fails while its run stops fails with that
                  // cause, which the stop collects into the stream's exit.
                  return run.fork(
                    onExit(suspend(() => f(item)) as Eff<B, unknown>, (exit) =>
                      sync(() => pending.delete(d)).flatMap(() =>
                        d.succeed(exit).map(() => undefined),
                      ),
                    ).ensuring(sem.release()),
                  );
                }),
              ),
            );

          const drainChunk = (
            items: A[],
            i: number,
            next: Stream<A, unknown>,
          ): Eff<unknown, unknown> =>
            i >= items.length
              ? drain(next)
              : enqueue(items[i]!).flatMap(() => drainChunk(items, i + 1, next));

          const drain = (s: Stream<A, unknown>): Eff<unknown, unknown> =>
            s.step.flatMap((step: Step<A>) =>
              step._tag === "Done"
                ? sem
                    .withPermits(permits, succeed(undefined))
                    .flatMap(() => slots.offer({ _tag: "end" }))
                : drainChunk(step.chunk.toArray(), 0, step.next),
            );

          const settlePending = (cause: Cause): Eff<void, never> =>
            suspend(() => {
              let settled: Eff<unknown, never> = succeed(undefined);
              for (const d of pending) {
                settled = settled.flatMap(() => d.succeed(Exit.failure(cause)));
              }
              pending.clear();
              return settled.map(() => undefined);
            });

          const driver = run.reportFailure(drain(self), (cause: Cause) =>
            settlePending(cause).flatMap(() => slots.offer({ _tag: "fail", cause })),
          );

          // A slot stays claimed until its value is delivered, so a pull
          // interrupted while awaiting it resumes with the same slot.
          let claimed: Deferred<Exit<unknown, B>> | null = null;

          const deliver = (deferred: Deferred<Exit<unknown, B>>): Eff<Step<B>, unknown> =>
            deferred.await.flatMap((exit: Exit<unknown, B>) => {
              claimed = null;
              return exit._tag === "Success"
                ? succeed(emit(Chunk.single(exit.value), next))
                : failCause(exit.cause);
            });

          const pull = (): Eff<Step<B>, unknown> =>
            claimed !== null
              ? deliver(claimed)
              : slots.take().flatMap((slot: Slot) => {
                  if (slot._tag === "fail") return failCause(slot.cause);
                  if (slot._tag === "end") return succeed(DONE);
                  claimed = slot.deferred;
                  return deliver(slot.deferred);
                });
          const next = run.continueWith(pull);

          return run.fork(driver).map(() => pull);
        }),
      );

    return driverStream<B>({ start, finalizer: self._finalizer }) as Stream<B, S | S2>;
  }

  /** Run `f` on up to `concurrency` elements at once and emit results as they
   *  complete. `concurrency` must be a positive integer or `Infinity`; anything
   *  else throws `RangeError`. */
  parEvalMapUnordered<B, S2>(concurrency: number, f: (a: A) => Eff<B, S2>): Stream<B, S | S2> {
    // unordered: workers offer results directly as they complete. A worker
    // blocked on offer still holds its permit, so at most `concurrency`
    // results are buffered.
    const self = this;
    const n = requireCount({
      operator: "parEvalMapUnordered",
      name: "concurrency",
      value: concurrency,
      unbounded: true,
    });
    if (n === 1) return this.evalMap(f);
    const permits = semaphorePermits(n);
    type Slot =
      | { _tag: "item"; exit: Exit<unknown, B> }
      | { _tag: "end" }
      | { _tag: "fail"; cause: Cause };

    const start = (run: DriverRun<B>): Eff<Pull<B>, unknown> =>
      QueueNS.bounded<Slot>(n).flatMap((slots: Queue<Slot>) =>
        Semaphore.make(permits).flatMap((sem: Semaphore) => {
          const enqueue = (item: A): Eff<unknown, unknown> =>
            sem.acquire().flatMap(() =>
              run.fork(
                // The handler sits in an uninterruptible region so a worker
                // stopped with its run still sees, and re-raises, a failure
                // from its own cleanup. Workers are interrupted only when the
                // run stops, so the permit needs no release on that path.
                uninterruptible(
                  interruptible(suspend(() => f(item)))
                    .map((value: B): Exit<unknown, B> => Exit.succeed(value))
                    .catchAllCause((cause: Cause) =>
                      run.stopping ? failCause(cause) : succeed(Exit.failure(cause)),
                    ),
                ).flatMap((exit: Exit<unknown, B>) =>
                  slots.offer({ _tag: "item", exit }).flatMap(() => sem.release()),
                ),
              ),
            );

          const drainChunk = (
            items: A[],
            i: number,
            next: Stream<A, unknown>,
          ): Eff<unknown, unknown> =>
            i >= items.length
              ? drain(next)
              : enqueue(items[i]!).flatMap(() => drainChunk(items, i + 1, next));

          const drain = (s: Stream<A, unknown>): Eff<unknown, unknown> =>
            s.step.flatMap((step: Step<A>) =>
              step._tag === "Done"
                ? sem
                    .withPermits(permits, succeed(undefined))
                    .flatMap(() => slots.offer({ _tag: "end" }))
                : drainChunk(step.chunk.toArray(), 0, step.next),
            );

          const driver = run.reportFailure(drain(self), (cause: Cause) =>
            slots.offer({ _tag: "fail", cause }),
          );

          const pull = (): Eff<Step<B>, unknown> =>
            slots.take().flatMap((slot: Slot) => {
              if (slot._tag === "fail") return failCause(slot.cause);
              if (slot._tag === "end") return succeed(DONE);
              return slot.exit._tag === "Success"
                ? succeed(emit(Chunk.single(slot.exit.value), next))
                : failCause(slot.exit.cause);
            });
          const next = run.continueWith(pull);

          return run.fork(driver).map(() => pull);
        }),
      );

    return driverStream<B>({ start, finalizer: self._finalizer }) as Stream<B, S | S2>;
  }

  // ── Time-based operators ─────────────────────────────────────────
  //
  // Timing lives on the consumer side and is Clock-routed (timeoutOption /
  // clockNow), so a TestClock drives these deterministically. A driver
  // fiber pumps the source into a queue; sentinel slots carry end/failure.

  /** Emit groups of up to `maxSize` elements, closing a group early once
   *  `timeoutMs` has passed since its first element. `maxSize` must be a
   *  positive integer or `Infinity` and `timeoutMs` a finite, non-negative
   *  number; anything else throws `RangeError`. */
  groupWithin(maxSize: number, input: DurationInput): Stream<Chunk<A>, S> {
    const timeoutMs = resolveMs(input);
    requireFiniteMs({ operator: "groupWithin", name: "timeoutMs", value: timeoutMs });
    const self = this;
    const cap = requireCount({
      operator: "groupWithin",
      name: "maxSize",
      value: maxSize,
      unbounded: true,
    });
    type Slot =
      | { _tag: "chunk"; chunk: Chunk<A> }
      | { _tag: "end" }
      | { _tag: "fail"; cause: Cause };

    const start = (run: DriverRun<Chunk<A>>): Eff<Pull<Chunk<A>>, unknown> =>
      // The queue holds whole chunks. A few are enough to keep the producer
      // busy while the consumer is filling a group.
      QueueNS.bounded<Slot>(SLOTS_AHEAD).flatMap((slots: Queue<Slot>) => {
        const drain = (s: Stream<A, unknown>): Eff<unknown, unknown> =>
          s.step.flatMap((step: Step<A>) => {
            if (step._tag === "Done") return slots.offer({ _tag: "end" });
            if (step.chunk.isEmpty) return drain(step.next);
            return slots
              .offer({ _tag: "chunk", chunk: step.chunk })
              .flatMap(() => drain(step.next));
          });

        const driver = run.reportFailure(drain(self), (cause: Cause) =>
          slots.offer({ _tag: "fail", cause }),
        );

        // the window opens when the first item of a batch arrives; the batch
        // flushes at maxSize items, window expiry, or end of input. The open
        // batch outlives a pull, so an interrupted pull resumes it.
        let batch: { readonly items: A[]; readonly deadline: number } | null = null;
        // Values already taken from the queue that didn't fit in the last
        // batch. They start the next one.
        let leftover: Chunk<A> | null = null;

        // Move as many values as fit into the open batch; keep the rest.
        const fill = (open: { readonly items: A[] }, chunk: Chunk<A>): void => {
          const room = Math.min(chunk.length, cap - open.items.length);
          for (let i = 0; i < room; i++) open.items.push(chunk.get(i));
          leftover = room < chunk.length ? chunk.drop(room) : null;
        };

        const flush = (continuation: Stream<Chunk<A>, unknown>): Eff<Step<Chunk<A>>, unknown> =>
          sync(() => {
            const items = batch!.items;
            batch = null;
            return emit(Chunk.single(Chunk.fromArray(items)), continuation);
          });

        const collect = (): Eff<Step<Chunk<A>>, unknown> => {
          const open = batch!;
          if (open.items.length >= cap || leftover !== null) return flush(next);
          return clockNow.flatMap((now: number) => {
            const remaining = open.deadline - now;
            if (remaining <= 0) return flush(next);
            return timeoutOption(slots.take(), remaining).flatMap((slot: Slot | undefined) => {
              if (slot === undefined) return flush(next);
              if (slot._tag === "fail") return failCause(slot.cause);
              if (slot._tag === "end") return flush(run.end);
              fill(open, slot.chunk);
              return collect();
            });
          });
        };

        const openBatch = (chunk: Chunk<A>): Eff<Step<Chunk<A>>, unknown> =>
          uninterruptible(
            clockNow.map((now: number) => {
              batch = { items: [], deadline: now + timeoutMs };
              fill(batch, chunk);
            }),
          ).flatMap(collect);

        const pull = (): Eff<Step<Chunk<A>>, unknown> => {
          if (batch !== null) return collect();
          if (leftover !== null) return openBatch(leftover);
          return slots.take().flatMap((slot: Slot) => {
            if (slot._tag === "fail") return failCause(slot.cause);
            if (slot._tag === "end") return succeed(DONE);
            return openBatch(slot.chunk);
          });
        };
        const next = run.continueWith(pull);

        return run.fork(driver).map(() => pull);
      });

    return driverStream<Chunk<A>>({ start, finalizer: self._finalizer }) as Stream<Chunk<A>, S>;
  }

  /** Emit a value once `ms` passes without a newer one. `ms` must be a
   *  finite, non-negative number; anything else throws `RangeError`. */
  debounce(input: DurationInput): Stream<A, S> {
    const ms = resolveMs(input);
    // emit the latest value once `ms` elapses with no newer one.
    requireFiniteMs({ operator: "debounce", name: "ms", value: ms });
    const self = this;
    type Slot = { _tag: "item"; value: A } | { _tag: "end" } | { _tag: "fail"; cause: Cause };

    const start = (run: DriverRun<A>): Eff<Pull<A>, unknown> =>
      // A small bounded queue: memory stays bounded even if the consumer
      // stops pulling for a while (the producer then waits).
      QueueNS.bounded<Slot>(SLOTS_AHEAD).flatMap((slots: Queue<Slot>) => {
        // Values in one chunk arrive together, so only the last one could
        // ever survive the quiet period. We only send that one.
        const drain = (s: Stream<A, unknown>): Eff<unknown, unknown> =>
          s.step.flatMap((step: Step<A>) => {
            if (step._tag === "Done") return slots.offer({ _tag: "end" });
            if (step.chunk.isEmpty) return drain(step.next);
            const latest = step.chunk.get(step.chunk.length - 1);
            return slots.offer({ _tag: "item", value: latest }).flatMap(() => drain(step.next));
          });

        const driver = run.reportFailure(drain(self), (cause: Cause) =>
          slots.offer({ _tag: "fail", cause }),
        );

        // The value waiting for quiet outlives a pull, so an interrupted
        // pull resumes waiting for it.
        let pending: { readonly value: A } | null = null;

        const emitPending = (continuation: Stream<A, unknown>): Eff<Step<A>, unknown> =>
          sync(() => {
            const value = pending!.value;
            pending = null;
            return emit(Chunk.single(value), continuation);
          });

        const settle = (): Eff<Step<A>, unknown> =>
          timeoutOption(slots.take(), ms).flatMap((slot: Slot | undefined) => {
            if (slot === undefined) return emitPending(next);
            if (slot._tag === "fail") return failCause(slot.cause);
            if (slot._tag === "end") return emitPending(run.end);
            pending = { value: slot.value };
            return settle();
          });

        const pull = (): Eff<Step<A>, unknown> =>
          pending !== null
            ? settle()
            : slots.take().flatMap((slot: Slot) => {
                if (slot._tag === "fail") return failCause(slot.cause);
                if (slot._tag === "end") return succeed(DONE);
                pending = { value: slot.value };
                return settle();
              });
        const next = run.continueWith(pull);

        return run.fork(driver).map(() => pull);
      });

    return driverStream<A>({ start, finalizer: self._finalizer }) as Stream<A, S>;
  }

  /** Emit the latest new value once per `intervalMs`. The interval must be a
   *  finite, non-negative number (shorter than 1 ms rounds up to 1 ms);
   *  anything else throws `RangeError`. */
  sample(input: DurationInput): Stream<A, S> {
    const intervalMs = resolveMs(input);
    const self = this;
    const interval = requireWindowMs({ operator: "sample", name: "intervalMs", value: intervalMs });
    type Event = { readonly _tag: "end" } | { readonly _tag: "fail"; readonly cause: Cause };

    const start = (run: DriverRun<A>): Eff<Pull<A>, unknown> =>
      QueueNS.bounded<Event>(1).flatMap((events: Queue<Event>) => {
        let dirty = false;
        let latest!: A;

        const drain = (stream: Stream<A, unknown>): Eff<unknown, unknown> =>
          stream.step.flatMap((step: Step<A>) => {
            if (step._tag === "Done") return events.offer({ _tag: "end" });
            return sync(() => {
              for (const value of step.chunk) {
                latest = value;
                dirty = true;
              }
            }).flatMap(() => drain(step.next));
          });

        const driver = run.reportFailure(drain(self), (cause: Cause) =>
          events.offer({ _tag: "fail", cause }),
        );

        const pull = (): Eff<Step<A>, unknown> =>
          timeoutOption(events.take(), interval).flatMap((event: Event | undefined) => {
            if (event?._tag === "fail") return failCause(event.cause);
            if (event?._tag === "end") return succeed(DONE);
            if (!dirty) return pull();
            return sync(() => {
              const value = latest;
              dirty = false;
              return emit(Chunk.single(value), next);
            });
          });
        const next = run.continueWith(pull);

        return run.fork(driver).map(() => pull);
      });

    return driverStream<A>({ start, finalizer: self._finalizer }) as Stream<A, S>;
  }

  /** Emit the latest value when a window of `ms` opened by the first value
   *  closes. `ms` must be a finite, non-negative number (shorter than 1 ms
   *  rounds up to 1 ms); anything else throws `RangeError`. */
  audit(input: DurationInput): Stream<A, S> {
    const ms = resolveMs(input);
    const self = this;
    const duration = requireWindowMs({ operator: "audit", name: "ms", value: ms });
    type Event =
      | { readonly _tag: "start" }
      | { readonly _tag: "end" }
      | { readonly _tag: "fail"; readonly cause: Cause };

    const start = (run: DriverRun<A>): Eff<Pull<A>, unknown> =>
      QueueNS.unbounded<Event>().flatMap((events: Queue<Event>) => {
        let windowOpen = false;
        let dirty = false;
        let latest!: A;

        const drain = (stream: Stream<A, unknown>): Eff<unknown, unknown> =>
          stream.step.flatMap((step: Step<A>) => {
            if (step._tag === "Done") return events.offer({ _tag: "end" });
            return sync(() => {
              let open = false;
              for (const value of step.chunk) {
                latest = value;
                dirty = true;
                if (!windowOpen) {
                  windowOpen = true;
                  open = true;
                }
              }
              return open;
            }).flatMap((open) =>
              (open ? events.offer({ _tag: "start" }) : succeed(undefined)).flatMap(() =>
                drain(step.next),
              ),
            );
          });

        const driver = run.reportFailure(drain(self), (cause: Cause) =>
          events.offer({ _tag: "fail", cause }),
        );

        const emitLatest = (continuation: Stream<A, unknown>): Eff<Step<A>, unknown> =>
          sync(() => {
            const value = latest;
            dirty = false;
            windowOpen = false;
            return emit(Chunk.single(value), continuation);
          });

        const waitForWindow = (): Eff<Step<A>, unknown> =>
          timeoutOption(events.take(), duration).flatMap((event: Event | undefined) => {
            if (event === undefined) return emitLatest(next);
            if (event._tag === "fail") return failCause(event.cause);
            if (event._tag === "end") {
              return dirty ? emitLatest(run.end) : succeed(DONE);
            }
            return waitForWindow();
          });

        const idle = (): Eff<Step<A>, unknown> =>
          events.take().flatMap((event: Event) => {
            if (event._tag === "fail") return failCause(event.cause);
            if (event._tag === "end") return succeed(DONE);
            return waitForWindow();
          });

        // An open window outlives a pull: a pull interrupted after taking
        // its `start` event resumes by waiting for the window to close.
        const pull = (): Eff<Step<A>, unknown> => (windowOpen ? waitForWindow() : idle());
        const next = run.continueWith(pull);

        return run.fork(driver).map(() => pull);
      });

    return driverStream<A>({ start, finalizer: self._finalizer }) as Stream<A, S>;
  }

  /**
   * Decouple producer from consumer — a driver fiber prefetches up to
   * `capacity` elements ahead into a bounded queue while the consumer is
   * busy. Same driver/sentinel machinery as merge; the consumer drains
   * whatever is buffered per pull, so chunking downstream reflects
   * consumption timing. `capacity` must be a positive integer or `Infinity`;
   * anything else throws `RangeError`.
   */
  /**
   * Run the upstream ahead of the consumer, keeping up to `capacity` values
   * ready. Values move through the buffer as whole chunks; `capacity` still
   * counts values, not chunks.
   */
  buffer(capacity: number): Stream<A, S> {
    const self = this;
    const cap = requireCount({
      operator: "buffer",
      name: "capacity",
      value: capacity,
      unbounded: true,
    });
    type Slot =
      | { _tag: "chunk"; chunk: Chunk<A> }
      | { _tag: "end" }
      | { _tag: "fail"; cause: Cause };

    const start = (run: DriverRun<A>): Eff<Pull<A>, unknown> =>
      QueueNS.unbounded<Slot>().flatMap((slots: Queue<Slot>) => {
        // One permit per buffered value. The producer takes permits before
        // it puts a chunk in the queue, and the consumer gives them back when
        // it takes the chunk out. So at most `cap` values wait at any time.
        const room = cap === Infinity ? null : new InProcessSemaphore(cap);

        const waitForRoom = (values: number): Eff<void, never> =>
          room === null ? succeed(undefined) : room.acquireMany(values);

        const offerChunk = (chunk: Chunk<A>, next: Stream<A, unknown>): Eff<unknown, unknown> => {
          if (chunk.isEmpty) return drain(next);
          // A chunk bigger than the whole buffer could never fit, so it goes
          // in pieces of at most `cap` values. For a normal chunk, `piece` is
          // the whole chunk and `rest` is empty.
          const piece = chunk.take(cap);
          const rest = chunk.drop(cap);
          return waitForRoom(piece.length)
            .flatMap(() => slots.offer({ _tag: "chunk", chunk: piece }))
            .flatMap(() => offerChunk(rest, next));
        };

        const drain = (s: Stream<A, unknown>): Eff<unknown, unknown> =>
          s.step.flatMap((step: Step<A>) =>
            step._tag === "Done" ? slots.offer({ _tag: "end" }) : offerChunk(step.chunk, step.next),
          );

        const driver = run.reportFailure(drain(self), (cause: Cause) =>
          slots.offer({ _tag: "fail", cause }),
        );

        // slot delivered after the values of a batch (driver stops offering
        // after a sentinel, so a sentinel is always last in a drained batch)
        let terminal: Slot | null = null;

        const finish = (): Eff<Step<A>, unknown> =>
          terminal!._tag === "fail"
            ? failCause((terminal as Extract<Slot, { _tag: "fail" }>).cause)
            : succeed(DONE);

        // Take everything that is ready and hand it on as one chunk.
        const pull = (): Eff<Step<A>, unknown> => {
          if (terminal !== null) return suspend(() => finish());
          return slots.take().flatMap((first: Slot) => {
            if (first._tag !== "chunk") {
              terminal = first;
              return finish();
            }
            return slots.takeAll().flatMap((rest: Slot[]) => {
              const chunks = [first.chunk];
              for (const slot of rest) {
                if (slot._tag === "chunk") chunks.push(slot.chunk);
                else terminal = slot;
              }
              const chunk = joinChunks(chunks);
              room?.releaseMany(chunk.length);
              return succeed(emit(chunk, next));
            });
          });
        };
        const next = run.continueWith(pull);

        return run.fork(driver).map(() => pull);
      });

    return driverStream<A>({ start, finalizer: self._finalizer }) as Stream<A, S>;
  }

  /** Pace delivery to at most one element per `ms`. `ms` must be a finite,
   *  non-negative number; anything else throws `RangeError`. */
  throttle(input: DurationInput): Stream<A, S> {
    const ms = resolveMs(input);
    requireFiniteMs({ operator: "throttle", name: "ms", value: ms });
    // Created per run: a second run of the same stream must not inherit the
    // first run's schedule (it delayed the first value of the next run).
    return Stream.suspend(() => {
      let nextAt: number | undefined;
      return this.rechunk(1).evalMap((a) =>
        clockNow.flatMap((now: number) => {
          if (nextAt === undefined) {
            nextAt = now + ms;
            return succeed(a);
          }
          const wait = Math.max(0, nextAt - now);
          nextAt = Math.max(now, nextAt) + ms;
          return wait > 0 ? sleep(wait).map(() => a) : succeed(a);
        }),
      );
    });
  }

  /** Pace delivery to at most one element per interval. */
  metered(input: DurationInput): Stream<A, S> {
    const ms = resolveMs(input);
    return this.throttle(ms);
  }

  /** Delay every element, including the first, by the given interval, which
   *  must be a finite, non-negative number; anything else throws `RangeError`. */
  spaced(input: DurationInput): Stream<A, S> {
    const ms = resolveMs(input);
    requireFiniteMs({ operator: "spaced", name: "ms", value: ms });
    return this.rechunk(1).evalMap((a) => sleep(ms).map(() => a));
  }

  /**
   * Fail with {@link StreamTimeoutError} if any single pull takes longer
   * than `ms` to produce a step — i.e. the gap between emitted chunks (or
   * between subscription and the first chunk) exceeds the limit.
   *
   * Consumer-side and Clock-routed (`timeoutFail`), so a TestClock drives
   * it deterministically; the in-flight pull is interrupted when the timer
   * fires. `ms` must be a finite, non-negative number; anything else throws
   * `RangeError`.
   */
  timeout(input: DurationInput): Stream<A, S | Throws<StreamTimeoutError>> {
    const ms = resolveMs(input);
    requireFiniteMs({ operator: "timeout", name: "ms", value: ms });
    const wrap = (s: Stream<A, unknown>): Stream<A, unknown> =>
      new Stream(
        // The timer fails rather than returning a marker, so a failure while
        // the cut pull cleans up joins the timeout instead of replacing it.
        timeoutFail(s.step, ms, () => new StreamTimeoutError({ ms })).map((step: Step<A>) =>
          step._tag === "Done" ? DONE : emit(step.chunk, wrap(step.next)),
        ),
        s._finalizer,
      );
    return wrap(this) as Stream<A, S | Throws<StreamTimeoutError>>;
  }

  /** Fail if the whole stream is still active `ms` after its first pull.
   *  Unlike {@link Stream.timeout}, successful intermediate pulls do not reset
   *  this deadline. `ms` must be a finite, non-negative number; anything else
   *  throws `RangeError`. */
  deadline(input: DurationInput): Stream<A, S | Throws<StreamDeadlineError>> {
    const ms = resolveMs(input);
    requireFiniteMs({ operator: "deadline", name: "ms", value: ms });
    const self = this;
    const wrap = (expiresAt: number, source: Stream<A, unknown>): Stream<A, unknown> =>
      new Stream(
        clockNow.flatMap((now: number) => {
          const remaining = expiresAt - now;
          if (remaining <= 0) return fail(new StreamDeadlineError({ ms }));
          return timeoutFail(source.step, remaining, () => new StreamDeadlineError({ ms })).map(
            (step: Step<A>) =>
              step._tag === "Done" ? DONE : emit(step.chunk, wrap(expiresAt, step.next)),
          );
        }),
        source._finalizer,
      );

    return new Stream(
      clockNow.flatMap((now: number) => wrap(now + ms, self).step),
      self._finalizer,
    ) as Stream<A, S | Throws<StreamDeadlineError>>;
  }

  /**
   * End the stream gracefully (Done, not a failure) when the AbortSignal
   * aborts — even while a pull is blocked mid-wait. Each pull races the
   * upstream step against an async that resolves on abort; whichever side
   * loses is interrupted, which also removes the abort listener, so nothing
   * leaks after the stream terminates. The race waits for the cut pull's
   * cleanup, and a failure there fails the stream instead.
   */
  interruptOn(signal: AbortSignal): Stream<A, S> {
    const abortStep: Eff<Step<A>, never> = async<Step<A>>((resume) => {
      if (signal.aborted) {
        resume(succeed(DONE));
        return;
      }
      const onAbort = () => resume(succeed(DONE));
      signal.addEventListener("abort", onAbort, { once: true });
      return () => signal.removeEventListener("abort", onAbort);
    });
    const wrap = (s: Stream<A, unknown>): Stream<A, unknown> =>
      new Stream(
        suspend((): Eff<Step<A>, unknown> =>
          signal.aborted
            ? succeed(DONE)
            : race([
                s.step.map((step: Step<A>): Step<A> =>
                  step._tag === "Done" ? DONE : emit(step.chunk, wrap(step.next)),
                ),
                abortStep,
              ]),
        ),
        s._finalizer,
      );
    return wrap(this) as Stream<A, S>;
  }

  /**
   * End the stream gracefully once `ms` milliseconds (Clock time, anchored
   * at the first pull) have elapsed. A pull still blocked when the deadline
   * hits is interrupted and the stream completes with Done rather than
   * failing, unless that pull's cleanup fails. Clock-routed — a TestClock
   * drives it deterministically. `ms` must be a finite, non-negative number;
   * anything else throws `RangeError`.
   */
  interruptAfter(input: DurationInput): Stream<A, S> {
    const ms = resolveMs(input);
    requireFiniteMs({ operator: "interruptAfter", name: "ms", value: ms });
    const self = this;
    const wrap = (deadline: number, s: Stream<A, unknown>): Stream<A, unknown> =>
      new Stream(
        clockNow.flatMap((now: number) => {
          const remaining = deadline - now;
          if (remaining <= 0) return succeed(DONE);
          return timeoutOption(s.step, remaining).map((step: Step<A> | undefined) => {
            if (step === undefined || step._tag === "Done") return DONE;
            return emit(step.chunk, wrap(deadline, step.next));
          });
        }),
        s._finalizer,
      );
    return new Stream(
      clockNow.flatMap((now: number) => wrap(now + ms, self).step),
      self._finalizer,
    ) as Stream<A, S>;
  }

  /** Pause delivery while `state.get` is true, polling through the Clock
   *  service so local and distributed Ref implementations share the API.
   *  `pollMs` must be a finite, non-negative number (shorter than 1 ms rounds
   *  up to 1 ms); anything else throws `RangeError`. */
  pauseWhen<S2>(state: { readonly get: Eff<boolean, S2> }, pollMs = 50): Stream<A, S | S2> {
    const interval = Math.max(
      1,
      requireFiniteMs({ operator: "pauseWhen", name: "pollMs", value: pollMs }),
    );
    const awaitResumed = (): Eff<void, S2> =>
      suspend(() =>
        state.get.flatMap((paused: boolean) =>
          paused ? sleep(interval).flatMap(awaitResumed) : succeed(undefined),
        ),
      ) as Eff<void, S2>;
    return this.rechunk(1).evalMap((value) => awaitResumed().map(() => value));
  }

  // ── Pipe ─────────────────────────────────────────────────────────

  through<B, S2 = never>(pipe: Pipe<A, B, S2>): Stream<B, S | S2> {
    return pipe(this);
  }

  runSink<B, S2>(sink: Sink<A, B, S2>): Eff<B, S | S2> {
    return sink.run(this);
  }

  // ── Error handling ───────────────────────────────────────────────

  catch<B, S2>(
    handler: (error: ErrorsOf<S>) => Stream<B, S2>,
  ): Stream<A | B, Exclude<S, Throws<unknown>> | S2> {
    return perRun(() => {
      const self = this;
      let recoveryFinalizer: Eff<void, unknown> | null = null;

      const releaseRecovery = (): Eff<void, unknown> =>
        suspend(() => {
          const finalizer = recoveryFinalizer;
          recoveryFinalizer = null;
          return finalizer ?? succeed(undefined);
        });

      const wrap = (source: Stream<A, unknown>): Stream<A | B, unknown> =>
        new Stream(
          source.step
            .map((step: Step<A>): Step<A | B> =>
              step._tag === "Done" ? DONE : emit(step.chunk, wrap(step.next as Stream<A, unknown>)),
            )
            .catch((error) =>
              releaseRecovery().flatMap(() => {
                const recovery = independent(handler(error as ErrorsOf<S>));
                recoveryFinalizer = recovery._finalizer;
                return recovery.step;
              }),
            ),
        );

      return new Stream(
        wrap(self).step,
        combineFinalizers(self._finalizer, suspend(releaseRecovery)),
      ) as Stream<A | B, Exclude<S, Throws<unknown>> | S2>;
    });
  }

  catchTag<Tag extends string, B, S2>(
    tag: Tag,
    handler: (error: Extract<ErrorsOf<S>, { readonly _tag: Tag }>) => Stream<B, S2>,
  ): Stream<A | B, ExcludeTags<S, Tag> | S2> {
    return this.catch((error: ErrorsOf<S>): Stream<B, S2 | Throws<ErrorsOf<S>>> => {
      if (
        error !== null &&
        typeof error === "object" &&
        (error as { readonly _tag?: unknown })._tag === tag
      ) {
        return handler(error as Extract<ErrorsOf<S>, { readonly _tag: Tag }>);
      }
      return Stream.fail(error);
    }) as Stream<A | B, ExcludeTags<S, Tag> | S2>;
  }

  catchSome<B, S2>(
    handler: (error: ErrorsOf<S>) => Stream<B, S2> | undefined,
  ): Stream<A | B, S | S2> {
    return this.catch(
      (error: ErrorsOf<S>): Stream<B, S2 | Throws<ErrorsOf<S>>> =>
        handler(error) ?? Stream.fail(error),
    ) as Stream<A | B, S | S2>;
  }

  catchAllCause<B, S2>(
    handler: (cause: Cause<ErrorsOf<S>>) => Stream<B, S2>,
  ): Stream<A | B, Exclude<S, Throws<unknown>> | S2> {
    return perRun(() => {
      const self = this;
      let recoveryFinalizer: Eff<void, unknown> | null = null;

      const releaseRecovery = (): Eff<void, unknown> =>
        suspend(() => {
          const finalizer = recoveryFinalizer;
          recoveryFinalizer = null;
          return finalizer ?? succeed(undefined);
        });

      const wrap = (source: Stream<A, unknown>): Stream<A | B, unknown> =>
        new Stream(
          source.step
            .map((step: Step<A>): Step<A | B> =>
              step._tag === "Done" ? DONE : emit(step.chunk, wrap(step.next as Stream<A, unknown>)),
            )
            .catchAllCause((cause: Cause) =>
              releaseRecovery().flatMap(() => {
                const recovery = independent(handler(cause as Cause<ErrorsOf<S>>));
                recoveryFinalizer = recovery._finalizer;
                return recovery.step;
              }),
            ),
        );

      return new Stream(
        wrap(self).step,
        combineFinalizers(self._finalizer, suspend(releaseRecovery)),
      ) as Stream<A | B, Exclude<S, Throws<unknown>> | S2>;
    });
  }

  mapError<E2>(f: (error: ErrorsOf<S>) => E2): Stream<A, Exclude<S, Throws<unknown>> | Throws<E2>> {
    return this.catch((error) => Stream.fail(f(error))) as Stream<
      A,
      Exclude<S, Throws<unknown>> | Throws<E2>
    >;
  }

  /** Turn typed failures into defects, like `Eff.orDie`, before a runner boundary. */
  orDie(): Stream<A, Exclude<S, Throws<unknown>>> {
    const recovered = this.catchAllCause((cause) => {
      const failure = Cause.firstFail(cause);
      return Stream.fromEffect(failure === null ? failCause(cause) : die(failure.value));
    });
    const finalizer = recovered._finalizer;
    return new Stream(recovered.step, finalizer === null ? null : finalizer.orDie()) as Stream<
      A,
      Exclude<S, Throws<unknown>>
    >;
  }

  tapError<S2>(f: (error: ErrorsOf<S>) => Eff<unknown, S2>): Stream<A, S | S2> {
    return this.catch((error) =>
      Stream.fromEffect(f(error)).flatMap(() => Stream.fail(error)),
    ) as Stream<A, S | S2>;
  }

  tapErrorCause<S2>(f: (cause: Cause<ErrorsOf<S>>) => Eff<unknown, S2>): Stream<A, S | S2> {
    return this.catchAllCause((cause) =>
      Stream.fromEffect(f(cause)).flatMap(() => Stream.fromEffect(failCause(cause))),
    ) as Stream<A, S | S2>;
  }

  /** Observe every typed failure and defect while preserving the full Cause. */
  tapAnyError<S2>(f: (error: unknown) => Eff<unknown, S2>): Stream<A, S | S2> {
    return this.tapErrorCause((cause) => {
      const errors = [...Cause.failures(cause), ...Cause.defects(cause)];
      return errors.reduce<Eff<void, S2>>(
        (effect, error) => effect.flatMap(() => f(error).map(() => undefined)),
        succeed(undefined) as Eff<void, S2>,
      );
    });
  }

  /** Move matching defects into the typed error channel. */
  trapError<const Classes extends readonly DefectClass[]>(
    ...classes: Classes
  ): Stream<A, S | Throws<DefectInstances<Classes>>> {
    return this.catchAllCause((cause) =>
      Stream.fromEffect(failCause(trapDefects(cause, classes))),
    ) as Stream<A, S | Throws<DefectInstances<Classes>>>;
  }

  either(): Stream<Either<ErrorsOf<S>, A>, Exclude<S, Throws<unknown>>> {
    return this.map<Either<ErrorsOf<S>, A>>((value) => ({ _tag: "Right", right: value })).catch(
      (error) => Stream.succeed({ _tag: "Left", left: error } as Either<ErrorsOf<S>, A>),
    ) as Stream<Either<ErrorsOf<S>, A>, Exclude<S, Throws<unknown>>>;
  }

  attempt(): Stream<Either<ErrorsOf<S>, A>, Exclude<S, Throws<unknown>>> {
    return this.either();
  }

  exit(): Stream<Exit<ErrorsOf<S>, A>, Exclude<S, Throws<unknown>>> {
    return this.map<Exit<ErrorsOf<S>, A>>((value) => Exit.succeed(value)).catchAllCause((cause) =>
      Stream.succeed(Exit.failure(cause)),
    ) as Stream<Exit<ErrorsOf<S>, A>, Exclude<S, Throws<unknown>>>;
  }

  attemptCause(): Stream<Exit<ErrorsOf<S>, A>, Exclude<S, Throws<unknown>>> {
    return this.exit();
  }

  /**
   * Inverse of `either()` / `exit()`: emit the values up to
   * the first Left or Failure, then fail with it. A Failure keeps its whole
   * cause, defects and interrupts included.
   */
  rethrow<E, B>(this: Stream<Either<E, B>, S>): Stream<B, WithError<S, E>>;
  rethrow<E, B>(this: Stream<Exit<E, B>, S>): Stream<B, WithError<S, E>>;
  rethrow(): Stream<unknown, unknown> {
    const self = this as Stream<Either<unknown, unknown> | Exit<unknown, unknown>, S>;
    return new Stream(
      self.step.flatMap((s: Step<Either<unknown, unknown> | Exit<unknown, unknown>>) => {
        if (s._tag === "Done") return succeed(DONE);
        const chunk = s.chunk;
        const length = chunk.length;
        const values = new Array(length);
        for (let i = 0; i < length; i++) {
          const item = chunk.get(i);
          switch (item._tag) {
            case "Right":
              values[i] = item.right;
              continue;
            case "Success":
              values[i] = item.value;
              continue;
          }
          const failed = item._tag === "Left" ? fail(item.left) : failCause(item.cause);
          if (i === 0) return failed;
          values.length = i;
          return succeed(emit(Chunk.fromArray(values), new Stream(failed)));
        }
        // Either or Exit items: the implementation handles both.
        return succeed(
          emit(
            Chunk.fromArray(values),
            (s.next as Stream<Exit<unknown, unknown>, unknown>).rethrow(),
          ),
        );
      }),
      self._finalizer,
    );
  }

  /**
   * If this stream fails, switch to the fallback stream. Elements emitted
   * before the failure are preserved; the failure itself is replaced by
   * whatever the (lazily built) fallback produces.
   */
  orElse<B, S2>(that: () => Stream<B, S2>): Stream<A | B, Exclude<S, Throws<unknown>> | S2> {
    return this.catch(() => that());
  }

  onFinalize<S2>(finalizer: Eff<unknown, S2>): Stream<A, S | S2> {
    // The finalizer's value is never used, so it is fine to treat it as void.
    return this._withFinalizer(finalizer as Eff<void, S2>);
  }

  /**
   * Retry each pull according to the given policy. If a step fails, retry it
   * up to the policy's limit. Once a chunk emits, retry resets — failures in
   * the next pull are retried independently.
   *
   * Operators with background fibers (merge, parEvalMap, switchMap, …)
   * resume a retried pull that was interrupted, and fail a retried pull again
   * once one of their failures has been delivered, since that work ran in a
   * background fiber.
   *
   * Use {@link Stream.retryFrom} when failure must reacquire and restart the
   * whole source rather than retrying only its current pull.
   */
  retry(policy: Retry | RetryConfig): Stream<A, S> {
    const wrap = (s: Stream<A, S>): Stream<A, S> =>
      new Stream(
        withPullAttempts((attempt) => (effRetry as RetryWith)(attempt(s.step), policy)).map(
          (step: Step<A>) => {
            if (step._tag === "Done") return DONE;
            return emit(step.chunk, wrap(step.next as Stream<A, S>));
          },
        ),
        s._finalizer,
      );
    return wrap(this);
  }

  private mapContinuation(f: (next: Stream<A, unknown>) => Stream<A, unknown>): Stream<A, S> {
    return new Stream(
      this.step.map((s: Step<A>) => {
        if (s._tag === "Done") return DONE;
        return emit(s.chunk, f(s.next));
      }),
      this._finalizer,
    );
  }

  // ── Terminal operators ────────────────────────────────────────────
  // Each materializes the stream into an `Eff`. Execute the result with
  // `.run()` / `.runSync()` — e.g. `stream.map(f).toArray().run()`.

  fold<B>(zero: B, f: (acc: B, a: A) => B): Eff<B, S> {
    function go(acc: B, stream: Stream<A, unknown>): Eff<B, unknown> {
      return stream.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(acc);
        const next = s.chunk.reduce(acc, f);
        return go(next, s.next);
      });
    }
    return this._finalize(go(zero, this) as Eff<B, S>);
  }

  // Only internal reducers may interleave with tap. User folds still see a
  // complete transformed chunk before the first reducer callback runs.
  private consumeFused<B>(zero: B, reduce: (acc: B, value: A) => B): Eff<B, S> {
    const transform = compileFused(this._pending);
    function go(acc: B, step: Eff<Step<A>, unknown>): Eff<B, unknown> {
      return step.flatMap((s) => {
        if (s._tag === "Done") return succeed(acc);
        let next = acc;
        for (let i = 0; i < s.chunk.length; i++) {
          const value = transform(s.chunk.get(i));
          if (value !== SKIP) next = reduce(next, value as A);
        }
        return go(next, s.next.step);
      });
    }
    return this._finalize(go(zero, this._rawStep) as Eff<B, S>);
  }

  toArray(): Eff<A[], S> {
    const append = (acc: A[], value: A) => {
      acc.push(value);
      return acc;
    };
    return suspend(() =>
      this._pending.length ? this.consumeFused([], append) : this.fold([], append),
    );
  }

  drain(): Eff<void, S> {
    if (this._pending.length) return this.consumeFused(undefined, () => undefined);
    function go(stream: Stream<unknown, unknown>): Eff<void, unknown> {
      return stream.step.flatMap((s: Step<unknown>) => {
        if (s._tag === "Done") return succeed(undefined);
        return go(s.next);
      });
    }
    return this._finalize(go(this) as Eff<void, S>);
  }

  /** Run one effect per nonempty source chunk, waiting before pulling again. */
  forEachChunk<S2>(f: (chunk: Chunk<A>) => Eff<void, S2>): Eff<void, S | S2> {
    function go(stream: Stream<A, unknown>): Eff<void, unknown> {
      return stream.step.flatMap((step: Step<A>) => {
        if (step._tag === "Done") return succeed(undefined);
        if (step.chunk.isEmpty) return go(step.next);
        return f(step.chunk).flatMap(() => go(step.next));
      });
    }
    return this._finalize(go(this) as Eff<void, S | S2>);
  }

  forEach<S2>(f: (a: A) => Eff<void, S2>): Eff<void, S | S2> {
    function go(stream: Stream<A, unknown>): Eff<void, unknown> {
      return stream.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(undefined);
        return runChunkForEach(s.chunk, f, () => go(s.next));
      });
    }
    return this._finalize(go(this) as Eff<void, S | S2>);
  }

  /**
   * Run `f` on each value until it returns false. After that we stop
   * reading the stream and run its cleanup (finalizers).
   */
  forEachWhile<S2>(f: (a: A) => Eff<boolean, S2>): Eff<void, S | S2> {
    function go(stream: Stream<A, unknown>): Eff<void, unknown> {
      return stream.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(undefined);
        return runChunkWhile(s.chunk, f, () => go(s.next));
      });
    }
    return this._finalize(go(this) as Eff<void, S | S2>);
  }

  head(): Eff<A | undefined, S> {
    // Chunk-level operators (filter, mapChunks, …) can emit empty chunks, so
    // keep pulling until a chunk has an element or the stream ends.
    function go(stream: Stream<A, unknown>): Eff<A | undefined, unknown> {
      return stream.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(undefined);
        if (s.chunk.isEmpty) return go(s.next);
        return succeed(s.chunk.head());
      });
    }
    return this._finalize(go(this) as Eff<A | undefined, S>);
  }

  /** Consume through the first matching element and return it. */
  collectFirst(predicate: (value: A) => boolean): Eff<A | undefined, S> {
    return this.filter(predicate).head();
  }

  /** Consume values while the predicate remains true. */
  collectWhile(predicate: (value: A) => boolean): Eff<A[], S> {
    return this.takeWhile(predicate).toArray();
  }

  last(): Eff<A | undefined, S> {
    if (this._pending.length)
      return this.consumeFused<A | undefined>(undefined, (_, value) => value);
    function go(lastSeen: A | undefined, stream: Stream<A, unknown>): Eff<A | undefined, unknown> {
      return stream.step.flatMap((s: Step<A>) => {
        if (s._tag === "Done") return succeed(lastSeen);
        return go(s.chunk.isEmpty ? lastSeen : s.chunk.last(), s.next);
      });
    }
    return this._finalize(go(undefined, this) as Eff<A | undefined, S>);
  }

  count(): Eff<number, S> {
    if (this._pending.length) return this.consumeFused(0, (n) => n + 1);
    return this.fold(0, (n, _) => n + 1);
  }

  /**
   * Consume the stream with `for await`. Each iterator runs the stream on its
   * own fiber and pulls a chunk only after the previous one has been consumed.
   * Leaving the loop early stops the stream and runs its finalizers, which
   * also stop its operators' fibers. Failures reject `next()` with
   * `Cause.squash`, as in `run()`.
   *
   * Stream does not implement `Symbol.asyncIterator` because TypeScript ignores
   * `this` constraints in `for await` and `AsyncIterable` assignability, which
   * would bypass the service and error checks.
   */
  toAsyncIterable(this: Stream<A, S> & EffectCheck<S>): AsyncIterable<A> {
    return streamToAsyncIterable(this as Stream<A, unknown>);
  }
}

// For each stream made by concat, the list of parts it plays in order. When
// you concat that stream again, we add to this list instead of wrapping it
// in one more layer (more layers = every chunk passes through more code).
const CONCAT_SEGMENTS = new WeakMap<
  Stream<unknown, unknown>,
  readonly Stream<unknown, unknown>[]
>();

function concatSegments<A>(segments: readonly Stream<A, unknown>[]): Stream<A, unknown> {
  const stream = Stream.suspend(() => {
    // Cleanup for the part we are reading right now. We clear it before
    // running it, so it can never run twice.
    let active: Eff<void, unknown> | null = null;
    const release = (): Eff<void, unknown> => {
      const finalizer = active;
      active = null;
      return finalizer === null ? succeed(undefined) : uninterruptible(finalizer);
    };
    const drain = (current: Stream<A, unknown>, index: number): Stream<A, unknown> =>
      new Stream(
        current.step.flatMap((s: Step<A>) =>
          s._tag === "Done"
            ? release().flatMap(() => segment(index + 1).step)
            : succeed(emit(s.chunk, drain(s.next, index))),
        ),
      );
    const segment = (index: number): Stream<A, unknown> => {
      if (index >= segments.length) return Stream.empty();
      const current = segments[index]!;
      active = current._finalizer;
      return drain(current, index);
    };
    return new Stream(segment(0).step, suspend(release));
  });
  CONCAT_SEGMENTS.set(stream, segments);
  return stream;
}

// Join several chunks into one, copying each value once. (Calling concat in
// a loop would copy the growing result again and again.)
function joinChunks<A>(chunks: readonly Chunk<A>[]): Chunk<A> {
  if (chunks.length === 1) return chunks[0]!;
  let total = 0;
  for (const chunk of chunks) total += chunk.length;
  const values = new Array<A>(total);
  let offset = 0;
  for (const chunk of chunks) {
    for (let i = 0; i < chunk.length; i++) values[offset++] = chunk.get(i);
  }
  return Chunk.fromArray(values);
}

// ── Pipe type ──────────────────────────────────────────────────────

// Polymorphic in the input's effect union: a pipe THREADS the upstream S
// through to its output (adding its own S2, e.g. a parse error) instead of
// erasing it. `.through()` therefore preserves requirements end to end.
export type Pipe<I, O, S2 = never> = (<S>(input: Stream<I, S>) => Stream<O, S | S2>) & {
  readonly "~perfect/PipeOutput"?: O;
  readonly "~perfect/PipeEffects"?: S2;
};

/**
 * Constructors for ad-hoc pipes. The `Pipes` module ships the concrete ones
 * (utf8, lines, csv, …); these build a reusable stage out of a plain
 * function, so `.through()` can be used without hand-writing the Pipe type.
 *
 *   const evens = Pipe.filter<number>((n) => n % 2 === 0);
 *   stream.through(evens).through(Pipe.map(String));
 */
export const Pipe = {
  map:
    <I, O>(f: (value: I) => O): Pipe<I, O> =>
    <S>(input: Stream<I, S>) =>
      input.map(f),

  filter:
    <I>(predicate: (value: I) => boolean): Pipe<I, I> =>
    <S>(input: Stream<I, S>) =>
      input.filter(predicate),

  /** Drops elements for which `f` returns undefined. */
  filterMap:
    <I, O>(f: (value: I) => O | undefined): Pipe<I, O> =>
    <S>(input: Stream<I, S>) =>
      input.filterMap(f),

  scan:
    <I, O>(zero: O, f: (acc: O, value: I) => O): Pipe<I, O> =>
    <S>(input: Stream<I, S>) =>
      input.scan(zero, f),

  /** Effectful stage — the pipe's own effects surface as the Pipe's `S2`. */
  evalMap:
    <I, O, S2 = never>(f: (value: I) => Eff<O, S2>): Pipe<I, O, S2> =>
    <S>(input: Stream<I, S>) =>
      input.evalMap(f),
} as const;

// ── Helpers ────────────────────────────────────────────────────────

const SENTINEL = Symbol("sentinel");
const FILTER_SENTINEL = Symbol("filter-sentinel");

/** A count argument: a positive integer, or `Infinity` where `unbounded`. */
function requireCount(params: {
  readonly operator: string;
  readonly name: string;
  readonly value: number;
  readonly unbounded?: boolean;
}): number {
  const { operator, name, value, unbounded = false } = params;
  if ((Number.isInteger(value) && value >= 1) || (unbounded && value === Infinity)) return value;
  throw new RangeError(
    `${operator}: ${name} must be a positive integer${unbounded ? " or Infinity" : ""}, got ${String(value)}`,
  );
}

/** A duration argument: a finite, non-negative number of milliseconds. */
function requireFiniteMs(params: {
  readonly operator: string;
  readonly name: string;
  readonly value: number;
}): number {
  const { operator, name, value } = params;
  if (Number.isFinite(value) && value >= 0) return value;
  throw new RangeError(
    `${operator}: ${name} must be a finite, non-negative number of milliseconds, got ${String(value)}`,
  );
}

/** A timer window: a valid duration, whole milliseconds, at least 1 ms. */
function requireWindowMs(params: {
  readonly operator: string;
  readonly name: string;
  readonly value: number;
}): number {
  return Math.max(1, Math.floor(requireFiniteMs(params)));
}

// A semaphore with Infinity permits (or any count past 2^53) never drains, so
// a barrier that re-acquires every permit would not wait for in-flight work.
function semaphorePermits(count: number): number {
  return Math.min(count, Number.MAX_SAFE_INTEGER);
}

function trapDefects<E>(cause: Cause<E>, classes: readonly DefectClass[]): Cause<E | unknown> {
  switch (cause._tag) {
    case "Fail":
    case "Interrupt":
      return cause;
    case "Die":
      return classes.some((errorClass) => cause.defect instanceof errorClass)
        ? Cause.fail(cause.defect)
        : cause;
    case "Both":
      return Cause.both(trapDefects(cause.left, classes), trapDefects(cause.right, classes));
    case "Then":
      return Cause.then(trapDefects(cause.left, classes), trapDefects(cause.right, classes));
  }
}

// These helpers run `f` on every item of a chunk with a plain loop.
//
// The old version built one big chain of flatMaps for the whole chunk
// before running anything, which was slow and used a lot of memory. Now, if
// `f` returns an effect that is already done (like succeed(x)), we just take
// the value and move on. Only effects that really need to run get a flatMap.
//
// We copy the chunk first, because the chunk can share its array with user
// code, and `f` might change that array while we loop.
function evalMapChunk<A, B, S>(chunk: Chunk<A>, f: (a: A) => Eff<B, S>): Eff<Chunk<B>, S> {
  const length = chunk.length;
  if (length === 0) return succeed(Chunk.empty<B>());
  // We reuse the copy for the results: we always read item i before we
  // write result i, so nothing gets overwritten too early.
  const items = chunk.toArray() as unknown[];
  const loop = (from: number): Eff<Chunk<B>, S> => {
    for (let i = from; i < length; i++) {
      const eff = f(items[i] as A);
      if (eff.op === Op.Succeed) {
        items[i] = eff.a;
        continue;
      }
      return new Suspend(Op.FlatMap, eff, (b: B) => {
        items[i] = b;
        return loop(i + 1);
      }) as Eff<Chunk<B>, S>;
    }
    return succeed(Chunk.fromArray(items as B[]));
  };
  return loop(0);
}

function runChunkForEach<A, S>(
  chunk: Chunk<A>,
  f: (a: A) => Eff<void, S>,
  then: () => Eff<void, unknown>,
): Eff<void, unknown> {
  const length = chunk.length;
  const items = chunk.toArray();
  const loop = (from: number): Eff<void, unknown> => {
    for (let i = from; i < length; i++) {
      const eff = f(items[i]!);
      if (eff.op === Op.Succeed) continue;
      return new Suspend(Op.FlatMap, eff, () => loop(i + 1)) as Eff<void, unknown>;
    }
    return then();
  };
  return loop(0);
}

function runChunkWhile<A, S>(
  chunk: Chunk<A>,
  f: (a: A) => Eff<boolean, S>,
  then: () => Eff<void, unknown>,
): Eff<void, unknown> {
  const length = chunk.length;
  const items = chunk.toArray();
  const loop = (from: number): Eff<void, unknown> => {
    for (let i = from; i < length; i++) {
      const eff = f(items[i]!);
      if (eff.op === Op.Succeed) {
        if (eff.a === false) return succeed(undefined);
        continue;
      }
      return new Suspend(Op.FlatMap, eff, (keepGoing: boolean) =>
        keepGoing === false ? succeed(undefined) : loop(i + 1),
      ) as Eff<void, unknown>;
    }
    return then();
  };
  return loop(0);
}
