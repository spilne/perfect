import { App, type RegisterMetrics } from "../app.js";
import { resolveMs, type DurationInput } from "../duration.js";
import type { Eff, Throws } from "../eff.js";
import type { RetryPolicy } from "../retry-policy.js";
import { workerInterval } from "./worker-settings.js";
import {
  withWorkerPolicy,
  type HandlerTimeout,
  type DrainingWorker,
  type DrainTimeout,
} from "./worker-policy.js";

type Handler<T, C, H> = (value: T, context: C) => Eff<unknown, H>;
interface Target<T, S, C> {
  handle<H>(handler: Handler<T, C, H>): Eff<void, S | H>;
  drainOn(
    signal: AbortSignal,
    timeout: DurationInput,
    register?: RegisterMetrics,
  ): DrainingWorker<T, S, C>;
}

export interface WorkerAppBuilder<T, S, C> {
  handle<H>(handler: Handler<T, C, H>): App<void, S | H | Throws<DrainTimeout>>;
}

/** Handler policies run before acknowledgement. Set transport options first. */
export class WorkerPlan<T, S, C> implements Target<T, S, C> {
  static from<T, S, C>(target: Target<T, S, C>): WorkerPlan<T, S, C> {
    return new WorkerPlan<T, S, C>(target, (handler, policy) =>
      policy ? withWorkerPolicy(handler, { retry: policy }) : handler,
    );
  }
  private constructor(
    private readonly target: Target<T, S, C>,
    private readonly applyPolicy: <H>(
      handler: Handler<T, C, H>,
      policy?: RetryPolicy,
    ) => Handler<T, C, H | S>,
    private readonly policy?: RetryPolicy,
  ) {}

  /** Retry the current delivery. The handler can run more than once. */
  retry(policy: RetryPolicy): WorkerPlan<T, S, C> {
    return new WorkerPlan(this.target, this.applyPolicy, policy);
  }

  /** Give each attempt its own time limit, including retries. */
  timeout(input: DurationInput): WorkerPlan<T, S | Throws<HandlerTimeout>, C> {
    const timeoutMs = workerInterval("timeoutMs", resolveMs(input));
    return new WorkerPlan<T, S | Throws<HandlerTimeout>, C>(
      this.target,
      (handler, retry) => withWorkerPolicy(handler, { retry, timeoutMs }),
      this.policy,
    );
  }

  /** Stop admitting deliveries on shutdown and wait for active acknowledgements. */
  drainWithin(input: DurationInput): WorkerAppBuilder<T, S, C> {
    const ms = workerInterval("drainWithin", resolveMs(input));
    return {
      handle: (handler) =>
        App.draining((signal, register) => this.drainOn(signal, ms, register).handle(handler)),
    };
  }

  drainOn(
    signal: AbortSignal,
    input: DurationInput,
    register?: RegisterMetrics,
  ): DrainingWorker<T, S, C> {
    const worker = this.target.drainOn(signal, input, register);
    return { handle: (handler) => worker.handle(this.applyPolicy(handler, this.policy)) };
  }

  handle<H>(handler: Handler<T, C, H>): Eff<void, S | H> {
    return this.target.handle(this.applyPolicy(handler, this.policy));
  }
}
