// ── Brand ──────────────────────────────────────────────────────────
const EFF_TAG: unique symbol = Symbol.for("spilne/eff");
type EFF_TAG = typeof EFF_TAG;

// ── Effect tags (phantom) ──────────────────────────────────────────
export interface Throws<E> {
  readonly _throws: E;
}
export interface Needs<D, Name extends string = string> {
  readonly _needs: D;
  readonly _service: Name;
}
/** The effect commits a transaction on resource K. run() ignores it. */
export interface Commits<K extends string = string> {
  readonly _commits: K;
}

// ── Op codes ───────────────────────────────────────────────────────
export const enum Op {
  Succeed = 0,
  Sync = 1,
  Fail = 2,
  FlatMap = 3,
  Catch = 4,
  Async = 5,
  Provide = 6,
  GetCtx = 7,
  All = 8,
  Fork = 9,
  Race = 10,
  Ensuring = 11,
  CatchAll = 12,
  AcqRel = 13,
  GetScope = 14,
  Scoped = 15,
  SetInterruptible = 16,
  YieldNow = 17,
  ForkDaemon = 18,
  ForEachPar = 19,
  AllSettled = 22,
  Retry = 23,
  Generator = 24,
  // Continuation frames (only ever appear on the Cont stack, not as Suspend nodes):
  EnsuringFrame = 20,
  ScopeFrame = 21,
}

// ── Continuation cell (singly-linked stack) ────────────────────────
export class Cont {
  constructor(
    public readonly op:
      | Op.FlatMap
      | Op.Catch
      | Op.Provide
      | Op.CatchAll
      | Op.Retry
      | Op.Generator
      | Op.SetInterruptible
      | Op.EnsuringFrame
      | Op.ScopeFrame,
    // unknown, not any: the frame payload is genuinely erased — the
    // interpreter casts at the use site.
    public readonly fn: unknown,
    public next: Cont | null,
  ) {}
}

// ── Suspend node (the runtime representation of an effect) ─────────
export class Suspend {
  // The brand lives on the prototype (set below), not on each node: one
  // field less on every effect the program allocates.
  declare readonly [EFF_TAG]: true;
  // NOTE: no phantom fields here. Declaring `_A: never` on the class made
  // the Eff intersection compute `never & A = never` for every A — all
  // Eff<A, S> types collapsed to one structural type and any Eff was
  // assignable to any other. The phantoms live only on the Eff alias.

  constructor(
    public readonly op: Op,
    // unknown, not any: operand types are genuinely erased per-op — the
    // interpreter casts at the use site. Keeps `.a`/`.b` from leaking `any`
    // to consumers through the public Eff type.
    public readonly a: unknown,
    public readonly b: unknown,
  ) {}
}

(Suspend.prototype as { [EFF_TAG]: true })[EFF_TAG] = true;

// ── The Eff type ───────────────────────────────────────────────────
// At the type level: Eff<A, S> is a Suspend node plus phantom readonly
// markers, which make Eff properly covariant in A (a produced value can
// widen) and S (a requirement set can grow). Runtime values never carry
// these fields — constructors cast at the boundary.
// At runtime: succeed(v) produces a Suspend(Op.Succeed, v) node too —
// keeping one hidden class. The interpreter special-cases Op.Succeed.
export type Eff<A, S = never> = Suspend & { readonly _A: A; readonly _S: S };

// ── Type-level helpers ─────────────────────────────────────────────
export type InferValue<T> = T extends Eff<infer A, unknown> ? A : never;
export type InferEffects<T> = T extends Eff<unknown, infer S> ? S : never;

// ── Error-channel type helpers ─────────────────────────────────────
// These power the catch-family signatures: infer S WHOLE and compute, never
// split `S | Throws<E>` across two inference variables — TS cannot divide a
// union that way, so E inferred as never and stripping silently failed
// (invisible while Eff assignability was degenerate).

/** Union of typed error payloads in S. */
export type ErrorsOf<S> = S extends Throws<infer E> ? E : never;
// Preserve unknown when a caller has already erased the effect union.
export type ExitErrors<S> = unknown extends S ? unknown : ErrorsOf<S>;

/** S plus a typed failure E, leaving S untouched when E is never. */
export type WithError<S, E> = [E] extends [never] ? S : S | Throws<E>;

/**
 * S with the given error tags removed. Distributes over S so the union
 * shape is preserved; a Throws whose payload empties collapses to never.
 */
export type ExcludeTags<S, Tags extends string> =
  S extends Throws<infer E>
    ? [Exclude<E, { readonly _tag: Tags }>] extends [never]
      ? never
      : Throws<Exclude<E, { readonly _tag: Tags }>>
    : S;

// ── Compile-time effect diagnostics ────────────────────────────────
// Extract specific effect categories from the union
type ExtractErrors<S> = ErrorsOf<S>;
type ExtractServices<S> =
  S extends Needs<infer D, infer Name> ? (string extends Name ? D : Name) : never;
type ExtractOther<S> = Exclude<S, Throws<unknown> | Needs<unknown> | Commits>;

// Produce a readable error object when effects aren't fully handled
export type EffectCheck<S> = [S] extends [never]
  ? unknown // all handled — no constraint
  : [ExtractErrors<S>] extends [never]
    ? [ExtractServices<S>] extends [never]
      ? [ExtractOther<S>] extends [never]
        ? unknown // only Throws<never> left, e.g. a Deferred that can't fail
        : { "Unhandled effects — resolve before calling run()": ExtractOther<S> }
      : { "Missing services — use provide() to supply": ExtractServices<S> }
    : [ExtractServices<S>] extends [never]
      ? { "Unhandled errors — use .catch(), .catchTag() or .runExit()": ExtractErrors<S> }
      : {
          "Unhandled errors — use .catch(), .catchTag() or .runExit()": ExtractErrors<S>;
          "Missing services — use provide() to supply": ExtractServices<S>;
        };

export type ExitCheck<S> = EffectCheck<Exclude<S, Throws<unknown>>>;

// ── Runtime check ──────────────────────────────────────────────────
export function isSuspend(v: unknown): v is Suspend {
  return v !== null && typeof v === "object" && (v as { [EFF_TAG]?: unknown })[EFF_TAG] === true;
}
