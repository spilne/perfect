import { resolveMs, type DurationInput } from "../duration.js";
import { RetryPolicy } from "../retry-policy.js";
import { workerInteger, workerInterval } from "./worker-settings.js";
import { async, succeed, suspend, sync, type RetryConfig } from "../constructors.js";
import type { Eff, ErrorsOf, Throws } from "../eff.js";

export class HandlerTimeout extends Error {
  readonly _tag = "HandlerTimeout";
  constructor(readonly timeoutMs: number) {
    super(`Handler exceeded ${timeoutMs}ms`);
  }
}

export class DrainTimeout extends Error {
  readonly _tag = "DrainTimeout";
  constructor(readonly timeoutMs: number) {
    super(`Worker still busy after ${timeoutMs}ms`);
  }
}

type Handler<T, C, S> = (value: T, context: C) => Eff<unknown, S>;
type Policy<S> = {
  onRetry?: (details: { attempt: number; delayMs: number }) => void;
  retry?: RetryConfig<ErrorsOf<S> | HandlerTimeout> | RetryPolicy;
  timeoutMs?: DurationInput;
};
type DeadLetter<T, C, S, D> = (record: {
  value: T;
  context: C;
  error: ErrorsOf<S> | HandlerTimeout;
}) => Eff<unknown, D>;

export function withWorkerPolicy<T, C, S, D>(
  handler: Handler<T, C, S>,
  policy: Policy<S> & { deadLetter: DeadLetter<T, C, S, D> },
): Handler<T, C, Exclude<S, Throws<unknown>> | D>;
export function withWorkerPolicy<T, C, S>(
  handler: Handler<T, C, S>,
  policy: Policy<S> & { timeoutMs?: never },
): Handler<T, C, S>;
export function withWorkerPolicy<T, C, S>(
  handler: Handler<T, C, S>,
  policy: Policy<S>,
): Handler<T, C, S | Throws<HandlerTimeout>>;
export function withWorkerPolicy<T, C, S, D>(
  handler: Handler<T, C, S>,
  policy: Policy<S> & { deadLetter?: DeadLetter<T, C, S, D> },
): Handler<T, C, S | D | Throws<HandlerTimeout>> {
  const { retry, deadLetter } = policy;
  const timeoutMs = policy.timeoutMs === undefined ? undefined : resolveMs(policy.timeoutMs);
  if (timeoutMs !== undefined) workerInterval("timeoutMs", timeoutMs);
  let schedule: RetryPolicy | undefined;
  if (retry instanceof RetryPolicy) schedule = retry;
  else if (retry) {
    workerInteger("retry.times", retry.times, { min: 0 });
    workerInterval("retry.delay", resolveMs(retry.delay ?? 0), 0);
    workerInterval("retry.maxDelay", resolveMs(retry.maxDelay ?? 30000), 0);
    if (retry.timeBudgetMs !== undefined)
      workerInteger("retry.timeBudgetMs", resolveMs(retry.timeBudgetMs), { min: 0 });
    schedule = RetryPolicy.fromConfig(retry);
  }
  const onRetry = policy.onRetry;
  if (schedule && onRetry)
    schedule = schedule.onRetry((details) =>
      sync(() => {
        if (!details.givingUp)
          onRetry({ attempt: details.attempts, delayMs: details.upcomingDelayMs });
      }),
    );
  return (value, context) => {
    const attempt = suspend(() => handler(value, context));
    const timed: Eff<unknown, S | Throws<HandlerTimeout>> =
      timeoutMs === undefined
        ? attempt
        : attempt.timeoutFail(timeoutMs, () => new HandlerTimeout(timeoutMs));
    const work = schedule ? timed.retry(schedule) : timed;
    return deadLetter ? work.catch((error) => deadLetter({ value, context, error })) : work;
  };
}

export interface DrainingWorker<T, S, C> {
  handle<H>(handler: Handler<T, C, H>): Eff<void, S | H | Throws<DrainTimeout>>;
}

/** A fresh admission gate per run. Include acknowledgement in the tracked effect. */
export class WorkerDrain {
  private active = 0;
  private drained?: () => void;
  private constructor(private readonly signal: AbortSignal) {}

  get stopping(): boolean {
    return this.signal.aborted;
  }

  admit<A, S>(work: () => Eff<A, S>): Eff<A, S> {
    return suspend(() => {
      if (this.signal.aborted) return async<never>(() => {});
      this.active++;
      return suspend(work)
        .onExit((exit) =>
          sync(() => {
            this.active--;
            if (!this.active && exit._tag === "Success") this.drained?.();
          }),
        )
        .flatMap((value) => (this.stopping ? async<never>(() => {}) : succeed(value)));
    });
  }

  static run<S>(
    signal: AbortSignal,
    timeoutMs: number,
    start: (gate: WorkerDrain) => Eff<void, S>,
  ): Eff<void, S | Throws<DrainTimeout>> {
    workerInterval("timeoutMs", timeoutMs);
    return suspend(() => {
      if (signal.aborted) return succeed(undefined);
      const gate = new WorkerDrain(signal);
      const stop = async<void>((resume) => {
        const wake = () => resume(succeed(undefined));
        if (signal.aborted) return wake();
        signal.addEventListener("abort", wake, { once: true });
        return () => signal.removeEventListener("abort", wake);
      }).flatMap(() =>
        async<void>((resume) => {
          if (!gate.active) return resume(succeed(undefined));
          gate.drained = () => resume(succeed(undefined));
          return () => {
            gate.drained = undefined;
          };
        }).timeoutFail(timeoutMs, () => new DrainTimeout(timeoutMs)),
      );
      return start(gate).race(stop);
    });
  }
}
