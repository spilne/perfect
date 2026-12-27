import { App, type RegisterMetrics } from "../app.js";
import { resolveMs, type DurationInput } from "../duration.js";
import type { Eff, Throws } from "../eff.js";
import type { AdaptiveConcurrency } from "./adaptive-concurrency.js";
import type { Sinkable } from "./contracts.js";
import type { Retry } from "../retry-policy.js";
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
export class WorkerPlan<
  T,
  S,
  C,
  PolicyError extends Throws<HandlerTimeout> = never,
> implements Target<T, S | PolicyError, C> {
  static from<T, S, C>(
    target: Target<T, S, C>,
    controller?: AdaptiveConcurrency,
  ): WorkerPlan<T, S, C> {
    return new WorkerPlan<T, S, C>(
      target,
      (handler, policy) => (policy ? withWorkerPolicy(handler, { retry: policy }) : handler),
      undefined,
      controller,
    );
  }
  private constructor(
    private readonly target: Target<T, S, C>,
    private readonly applyPolicy: <H>(
      handler: Handler<T, C, H>,
      policy?: Retry,
    ) => Handler<T, C, H | PolicyError>,
    private readonly policy?: Retry,
    private readonly controller?: AdaptiveConcurrency,
  ) {}

  /** Retry the current delivery. The handler can run more than once. */
  retry(policy: Retry): WorkerPlan<T, S, C, PolicyError> {
    return new WorkerPlan(this.target, this.applyPolicy, policy, this.controller);
  }

  /** Give each attempt its own time limit, including retries. */
  timeout(input: DurationInput): WorkerPlan<T, S, C, Throws<HandlerTimeout>> {
    const timeoutMs = workerInterval("timeoutMs", resolveMs(input));
    return new WorkerPlan<T, S, C, Throws<HandlerTimeout>>(
      this.target,
      (handler, retry) => withWorkerPolicy(handler, { retry, timeoutMs }),
      this.policy,
      this.controller,
    );
  }

  private prepare<H>(handler: Handler<T, C, H>) {
    const run = this.applyPolicy(handler, this.policy);
    return this.controller?.wrap(run) ?? run;
  }

  /** Publish exhausted typed failures before allowing the original delivery to be acknowledged. */
  deadLetter<D>(sink: Pick<Sinkable<T, D>, "publish">) {
    const recover = <H>(handler: Handler<T, C, H>) => {
      const run = this.prepare(handler);
      return (value: T, context: C) => run(value, context).catch(() => sink.publish(value));
    };
    return {
      handle: <H>(handler: Handler<T, C, H>) => this.target.handle(recover(handler)),
      drainOn: (signal: AbortSignal, input: DurationInput) => {
        const target = this.target.drainOn(signal, input);
        return { handle: <H>(handler: Handler<T, C, H>) => target.handle(recover(handler)) };
      },
      drainWithin: (input: DurationInput) => {
        const ms = workerInterval("drainWithin", resolveMs(input));
        return {
          handle: <H>(handler: Handler<T, C, H>) =>
            App.draining((signal, register) =>
              this.target.drainOn(signal, ms, register).handle(recover(handler)),
            ),
        };
      },
    };
  }

  /** Stop admitting deliveries on shutdown and wait for active acknowledgements. */
  drainWithin(input: DurationInput): WorkerAppBuilder<T, S | PolicyError, C> {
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
  ): DrainingWorker<T, S | PolicyError, C> {
    const worker = this.target.drainOn(signal, input, register);
    return { handle: (handler) => worker.handle(this.prepare(handler)) };
  }

  handle<H>(handler: Handler<T, C, H>): Eff<void, S | H | PolicyError> {
    return this.target.handle(this.prepare(handler));
  }
}
