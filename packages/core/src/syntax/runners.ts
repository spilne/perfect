import { App } from "../app.js";
import {
  type Eff,
  type EffectCheck,
  type ExitCheck,
  type ErrorsOf,
  type ExitErrors,
  Suspend,
} from "../eff.js";
import { run, runSync, runExitUnchecked, runFiber, type RunOptions } from "../runtime.js";
import type { Scheduler } from "../scheduler.js";
import type { Fiber } from "../fiber.js";
import type { Exit } from "../exit.js";

declare module "../eff.js" {
  interface Suspend {
    /** Create a reusable application with start, stop and observable lifecycle state. */
    app<A, S>(this: Eff<A, S>): App<A, S>;
    /** Execute after providing services and handling typed errors. Use runExit to inspect failures. */
    run<A, S>(this: Eff<A, S> & EffectCheck<S>, options?: Scheduler | RunOptions): Promise<A>;
    runSync<A, S>(this: Eff<A, S> & EffectCheck<S>): A;
    runExit<A, S>(
      this: Eff<A, S> & ExitCheck<S>,
      options?: Scheduler | RunOptions,
    ): Promise<Exit<ExitErrors<S>, A>>;
    runFiber<A, S>(this: Eff<A, S> & EffectCheck<S>, scheduler?: Scheduler): Fiber<A, ErrorsOf<S>>;
  }
}

Suspend.prototype.app = function <A, S>(this: Eff<A, S>) {
  return App.from(this);
};
Suspend.prototype.run = function (options?: Scheduler | RunOptions) {
  return run(this, options);
};

Suspend.prototype.runSync = function () {
  return runSync(this);
};

Suspend.prototype.runExit = function <A, S>(
  this: Eff<A, S> & ExitCheck<S>,
  options?: Scheduler | RunOptions,
) {
  return runExitUnchecked(this, options);
};

Suspend.prototype.runFiber = function (scheduler?: Scheduler) {
  return runFiber(this, scheduler);
};
