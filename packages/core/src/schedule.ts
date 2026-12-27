import { resolveMs, type DurationInput } from "./duration.js";
import { type Eff, Suspend, Op } from "./eff.js";
import { Cause } from "./cause.js";
import { succeed, sleep, suspend } from "./constructors.js";
import { currentClock } from "./clock.js";
import { Cron, type CronOptions } from "./cron.js";

// A Schedule<In, Out> decides whether to continue and what delay to use.
// Each step receives the input and returns either a delay + output, or done.
//
// The state type is existential: each schedule picks its own (number,
// [number, number], nested records) and it never escapes the step/initial
// pair, so outside a schedule it is `unknown`. `step` is declared through a
// method so its `state` parameter is checked bivariantly: a step that
// annotates its own state type (`state: number`) still fits.
type ScheduleStep<In, Out> = {
  step(input: In, state: unknown, now?: number): ScheduleDecision<Out>;
}["step"];

export interface Schedule<In = unknown, Out = unknown> {
  /**
   * Decide what happens next. `now` is the current time (ms) by the Clock in
   * use; schedules that depend on the time of day, like `cron`, use it.
   */
  readonly step: ScheduleStep<In, Out>;
  readonly initial: unknown;
}

export type ScheduleDecision<Out> =
  | {
      readonly _tag: "Continue";
      readonly delay: number;
      readonly output: Out;
      readonly state: unknown;
    }
  | { readonly _tag: "Done"; readonly output: Out };

// Counting schedule — forever-running, state counts attempts from 0, delay
// computed from the current state. Basis for spaced/exponential/linear/forever.
function counting(delay: (state: number) => number): Schedule<unknown, number> {
  return {
    initial: 0,
    step: (_input, state: number) => ({
      _tag: "Continue",
      delay: delay(state),
      output: state,
      state: state + 1,
    }),
  };
}

export const Schedule = {
  // ── Constructors ───────────────────────────────────────────────

  forever: counting(() => 0) satisfies Schedule<unknown, number>,

  recurs(n: number): Schedule<unknown, number> {
    return {
      initial: 0,
      step: (_input, state: number) => {
        if (state >= n) return { _tag: "Done", output: state };
        return { _tag: "Continue", delay: 0, output: state, state: state + 1 };
      },
    };
  },

  once: {
    initial: false,
    step: (_input: unknown, state: boolean) => {
      if (state) return { _tag: "Done" as const, output: undefined };
      return { _tag: "Continue" as const, delay: 0, output: undefined, state: true };
    },
  } satisfies Schedule<unknown, undefined>,

  spaced(input: DurationInput): Schedule<unknown, number> {
    const ms = resolveMs(input);
    return counting(() => ms);
  },

  exponential(input: DurationInput, factor = 2): Schedule<unknown, number> {
    const base = resolveMs(input);
    return counting((state) => base * Math.pow(factor, state));
  },

  fixed(input: DurationInput): Schedule<unknown, number> {
    const ms = resolveMs(input);
    return Schedule.spaced(ms);
  },

  linear(input: DurationInput): Schedule<unknown, number> {
    const base = resolveMs(input);
    return counting((state) => base * (state + 1));
  },

  /**
   * Continue at each time a cron expression matches (see `Cron`). The output
   * is the time of the next run, in ms. With `repeat`, the effect runs once
   * right away; use `Cron.parse(...).untilNext` to wait for the first time.
   */
  cron(expression: string | Cron, options?: CronOptions): Schedule<unknown, number> {
    const cron = typeof expression === "string" ? Cron.parse(expression, options) : expression;
    return {
      initial: undefined,
      // The state is the last scheduled time: a timer that fires a little
      // early must not get the same time again.
      step: (_input, last: number | undefined, now = Date.now()) => {
        const at = cron.next(Math.max(now, last ?? now));
        return { _tag: "Continue", delay: at - now, output: at, state: at };
      },
    };
  },

  // ── Combinators ────────────────────────────────────────────────

  intersect<In, Out1, Out2>(
    s1: Schedule<In, Out1>,
    s2: Schedule<In, Out2>,
  ): Schedule<In, [Out1, Out2]> {
    return {
      initial: [s1.initial, s2.initial],
      step: (input, [state1, state2]: [unknown, unknown], now) => {
        const d1 = s1.step(input, state1, now);
        const d2 = s2.step(input, state2, now);
        if (d1._tag === "Done" || d2._tag === "Done") {
          return { _tag: "Done", output: [d1.output, d2.output] as [Out1, Out2] };
        }
        return {
          _tag: "Continue",
          delay: Math.max(d1.delay, d2.delay),
          output: [d1.output, d2.output] as [Out1, Out2],
          state: [d1.state, d2.state],
        };
      },
    };
  },

  union<In, Out1, Out2>(
    s1: Schedule<In, Out1>,
    s2: Schedule<In, Out2>,
  ): Schedule<In, [Out1, Out2]> {
    return {
      initial: [s1.initial, s2.initial],
      step: (input, [state1, state2]: [unknown, unknown], now) => {
        const d1 = s1.step(input, state1, now);
        const d2 = s2.step(input, state2, now);
        if (d1._tag === "Done" && d2._tag === "Done") {
          return { _tag: "Done", output: [d1.output, d2.output] as [Out1, Out2] };
        }
        const delay1 = d1._tag === "Continue" ? d1.delay : Infinity;
        const delay2 = d2._tag === "Continue" ? d2.delay : Infinity;
        return {
          _tag: "Continue",
          delay: Math.min(delay1, delay2),
          output: [d1.output, d2.output] as [Out1, Out2],
          state: [
            d1._tag === "Continue" ? d1.state : state1,
            d2._tag === "Continue" ? d2.state : state2,
          ],
        };
      },
    };
  },

  jittered<In, Out>(schedule: Schedule<In, Out>, min = 0.8, max = 1.2): Schedule<In, Out> {
    return {
      initial: schedule.initial,
      step: (input, state, now) => {
        const decision = schedule.step(input, state, now);
        if (decision._tag === "Done") return decision;
        const jitter = min + Math.random() * (max - min);
        return { ...decision, delay: Math.round(decision.delay * jitter) };
      },
    };
  },

  map<In, Out, Out2>(schedule: Schedule<In, Out>, f: (out: Out) => Out2): Schedule<In, Out2> {
    return {
      initial: schedule.initial,
      step: (input, state, now) => {
        const decision = schedule.step(input, state, now);
        return { ...decision, output: f(decision.output) };
      },
    };
  },

  whileInput<In, Out>(
    schedule: Schedule<In, Out>,
    pred: (input: In) => boolean,
  ): Schedule<In, Out> {
    return {
      initial: schedule.initial,
      step: (input, state, now) => {
        if (!pred(input)) return { _tag: "Done", output: schedule.step(input, state, now).output };
        return schedule.step(input, state, now);
      },
    };
  },

  whileOutput<In, Out>(
    schedule: Schedule<In, Out>,
    pred: (output: Out) => boolean,
  ): Schedule<In, Out> {
    return {
      initial: schedule.initial,
      step: (input, state, now) => {
        const decision = schedule.step(input, state, now);
        if (!pred(decision.output)) return { _tag: "Done", output: decision.output };
        return decision;
      },
    };
  },

  maxDelay<In, Out>(schedule: Schedule<In, Out>, input: DurationInput): Schedule<In, Out> {
    const max = resolveMs(input);
    return {
      initial: schedule.initial,
      step: (input, state, now) => {
        const decision = schedule.step(input, state, now);
        if (decision._tag === "Done") return decision;
        return { ...decision, delay: Math.min(decision.delay, max) };
      },
    };
  },

  // Fibonacci backoff — delays are base * fib(attempt).
  // Smoother than exponential in practice (1, 1, 2, 3, 5, 8, 13, ...).
  fibonacci(input: DurationInput): Schedule<unknown, number> {
    const base = resolveMs(input);
    return {
      initial: [0, 1] as [number, number],
      step: (_input, state: [number, number]) => {
        const [prev, curr] = state;
        return {
          _tag: "Continue",
          delay: base * curr,
          output: curr,
          state: [curr, prev + curr] as [number, number],
        };
      },
    };
  },

  // Full jitter: each delay is random in [0, scheduled_delay].
  // Better anti-thundering-herd profile than equal jitter (±factor).
  // Reference: AWS Architecture Blog on retries with jitter.
  fullJitter<In, Out>(schedule: Schedule<In, Out>): Schedule<In, Out> {
    return {
      initial: schedule.initial,
      step: (input, state, now) => {
        const decision = schedule.step(input, state, now);
        if (decision._tag === "Done") return decision;
        return { ...decision, delay: Math.round(Math.random() * decision.delay) };
      },
    };
  },

  // Transform the schedule's output to be the cumulative delay so far.
  // Useful to compose with whileOutput: `whileOutput(cumulativeDelay(s), ms => ms < budget)`
  // gives you a time-bounded schedule.
  cumulativeDelay<In, Out>(schedule: Schedule<In, Out>): Schedule<In, number> {
    return {
      initial: { inner: schedule.initial, total: 0 },
      step: (input, state: { inner: unknown; total: number }, now) => {
        const decision = schedule.step(input, state.inner, now);
        if (decision._tag === "Done") return { _tag: "Done", output: state.total };
        const total = state.total + decision.delay;
        return {
          _tag: "Continue",
          delay: decision.delay,
          output: total,
          state: { inner: decision.state, total },
        };
      },
    };
  },
};

// ── retry / repeat using Schedule ──────────────────────────────────

export interface RetryDetails<In = unknown, Out = unknown> {
  readonly attempts: number;
  readonly upcomingDelayMs: number;
  readonly input: In;
  readonly output: Out;
  readonly givingUp: boolean;
}

/**
 * Run `eff` again when it fails, as long as `schedule` says to continue.
 *
 * Unlike `retry`, this also retries defects (a throw inside `sync`). It
 * never retries an interrupt. Use `while` to retry only some errors: it
 * gets the typed error, or the thrown value for a defect.
 */
export function retryWith<A, S, In, Out = unknown>(
  eff: Eff<A, S>,
  schedule: Schedule<In, Out>,
  opts: {
    toInput?: (cause: Cause) => In;
    while?: (error: unknown) => boolean;
    onRetry?: (details: RetryDetails<In, Out>) => Eff<void, unknown>;
  } = {},
): Eff<A, S> {
  const { toInput, onRetry } = opts;
  const shouldRetry = opts.while;
  function loop(state: unknown, attempts: number): Eff<A, S> {
    return new Suspend(Op.Retry, eff, (cause: Cause): Eff<A, S> => {
      if (Cause.isInterruptedOnly(cause)) {
        return new Suspend(Op.Fail, cause, null) as Eff<never, S>;
      }
      const error = Cause.firstFail(cause)?.value ?? Cause.firstDie(cause)?.value ?? cause;
      if (shouldRetry !== undefined && !shouldRetry(error)) {
        return new Suspend(Op.Fail, cause, null) as Eff<never, S>;
      }
      const input = toInput ? toInput(cause) : (error as In);
      return currentClock.flatMap((clock) => {
        const decision = schedule.step(input, state, clock.now());
        if (decision._tag === "Done") {
          if (onRetry) {
            const details: RetryDetails<In, Out> = {
              attempts: attempts + 1,
              upcomingDelayMs: 0,
              input,
              output: decision.output,
              givingUp: true,
            };
            return (onRetry(details) as Eff<void, never>).flatMap(
              () => new Suspend(Op.Fail, cause, null) as Eff<never, S>,
            );
          }
          return new Suspend(Op.Fail, cause, null) as Eff<never, S>;
        }
        const next = () => {
          const wait: Eff<void, never> =
            decision.delay > 0 ? sleep(decision.delay) : succeed(undefined);
          return wait.flatMap(() => loop(decision.state, attempts + 1));
        };
        if (onRetry) {
          const details: RetryDetails<In, Out> = {
            attempts: attempts + 1,
            upcomingDelayMs: decision.delay,
            input,
            output: decision.output,
            givingUp: false,
          };
          return (onRetry(details) as Eff<void, never>).flatMap(next);
        }
        return next();
      });
    }) as Eff<A, S>;
  }
  return loop(schedule.initial, 0);
}

export function repeat<A, S>(eff: Eff<A, S>, schedule: Schedule<A, unknown>): Eff<A, S> {
  function loop(state: unknown): Eff<A, S> {
    return eff.flatMap((value: A) =>
      currentClock.flatMap((clock) => {
        const decision = schedule.step(value, state, clock.now());
        if (decision._tag === "Done") return succeed(value);
        if (decision.delay > 0) {
          return sleep(decision.delay).flatMap(() => loop(decision.state));
        }
        return suspend(() => loop(decision.state));
      }),
    );
  }
  return loop(schedule.initial);
}
