import { setField } from "./internal/record.js";
import {
  type Eff,
  type ErrorsOf,
  type InferValue,
  type InferEffects,
  type Throws,
  Suspend,
  Op,
} from "./eff.js";
import type { Exit } from "./exit.js";

type Task = Eff<unknown, unknown>;
type Values<T> = { [K in keyof T]: InferValue<T[K]> };
type Outcomes<T> = {
  -readonly [K in keyof T]: Exit<ErrorsOf<InferEffects<T[K]>>, InferValue<T[K]>>;
};
type Remaining<T> = Exclude<InferEffects<T>, Throws<unknown>>;

/** Run all tasks in parallel. A failure interrupts siblings and waits for their cleanup. */
export function all<const T extends readonly Task[]>(
  effects: T,
): Eff<Values<T>, InferEffects<T[number]>>;
export function all<T extends Record<keyof T, Task>>(
  effects: T,
): Eff<Values<T>, InferEffects<T[keyof T]>>;
export function all(effects: readonly Task[] | Record<PropertyKey, Task>): Suspend {
  return collect(effects, Op.All);
}

/** Run every task and collect its Exit by position or key. Dependencies and commit markers remain. */
export function allSettled<const T extends readonly Task[]>(
  effects: T,
): Eff<Outcomes<T>, Remaining<T[number]>>;
export function allSettled<T extends Record<keyof T, Task>>(
  effects: T,
): Eff<Outcomes<T>, Remaining<T[keyof T]>>;
export function allSettled<A, S>(
  effects: readonly Eff<A, S>[],
): Eff<Exit<ErrorsOf<S>, A>[], Exclude<S, Throws<unknown>>>;
export function allSettled(effects: readonly Task[] | Record<PropertyKey, Task>): Suspend {
  return collect(effects, Op.AllSettled);
}

/** @deprecated Use allSettled. */
export const raceAll: typeof allSettled = allSettled;

function collect(
  effects: readonly Task[] | Record<PropertyKey, Task>,
  op: Op.All | Op.AllSettled,
): Suspend {
  if (Array.isArray(effects)) {
    return new Suspend(op, op === Op.All ? effects : effects.slice(), null);
  }
  const record = effects as Record<PropertyKey, Task>;
  const keys = Reflect.ownKeys(record);
  const tasks = keys.map((key) => record[key]);
  return new Suspend(Op.FlatMap, new Suspend(op, tasks, null), (results: unknown[]) => {
    const out: Record<PropertyKey, unknown> = {};
    for (let i = 0; i < keys.length; i++) {
      setField(out, keys[i]!, results[i]);
    }
    return new Suspend(Op.Succeed, out, null);
  });
}

export interface ForEachParOptions {
  /**
   * Maximum number of effects in flight at once: a positive integer, or
   * `"unbounded"` (the default) to start every effect immediately like `all`.
   * `1` runs the items sequentially.
   */
  readonly concurrency?: number | "unbounded";
}

/**
 * Map each item to an effect and run them in parallel, at most
 * `concurrency` at a time, collecting results in input order.
 *
 * `items` is read when the effect runs, and the next item is pulled and passed
 * to `f` only when a slot frees up. The results array grows with the number
 * of completed items. Use forEachParDiscard for side effects alone.
 * A one-shot iterable (a generator object) is used up by the first run; pass
 * an array or a re-iterable object to run the effect more than once.
 *
 * The first failure — a typed error, a defect, `f` throwing, or the iterator
 * throwing — interrupts the in-flight effects, closes the iterator, and starts
 * nothing new. The combined effect fails once every in-flight effect has
 * settled, with that first cause plus (via `Cause.both`) any non-interrupt
 * failures raised while the others were torn down. Interrupting the combined
 * effect also waits for the in-flight effects to settle, so their finalizers
 * finish before any finalizer around the traversal runs.
 *
 * @example
 *   forEachPar(userIds, (id) => fetchUser(id), { concurrency: 8 })
 *   // → Eff<User[], Throws<HttpError>>
 */
export function forEachPar<A, R extends Eff<unknown, unknown>>(
  items: Iterable<A>,
  f: (item: A, index: number) => R,
  options?: ForEachParOptions,
): Eff<InferValue<R>[], InferEffects<R>> {
  return traversal(items, f, options, false) as Eff<InferValue<R>[], InferEffects<R>>;
}

/**
 * Like forEachPar, but release each result immediately. With a finite concurrency
 * limit the traversal needs no output array, even for a long-running iterable.
 */
export function forEachParDiscard<A, R extends Task>(
  items: Iterable<A>,
  f: (item: A, index: number) => R,
  options?: ForEachParOptions,
): Eff<void, InferEffects<R>> {
  return traversal(items, f, options, true) as Eff<void, InferEffects<R>>;
}

function traversal<A>(
  items: Iterable<A>,
  f: (item: A, index: number) => Task,
  options: ForEachParOptions | undefined,
  discard: boolean,
): Suspend {
  const concurrency = options?.concurrency ?? "unbounded";
  if (
    concurrency !== "unbounded" &&
    !(concurrency >= 1 && (Number.isInteger(concurrency) || concurrency === Infinity))
  ) {
    throw new RangeError(
      `forEachPar: concurrency must be a positive integer or "unbounded", got ${String(concurrency)}`,
    );
  }
  const limit = concurrency === "unbounded" ? Infinity : concurrency;
  return new Suspend(Op.ForEachPar, items, { f, limit, discard });
}
