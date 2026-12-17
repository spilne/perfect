import { currentClock } from "../clock.js";
import { suspend, sync } from "../constructors.js";
import { Exit } from "../exit.js";
import type { Eff } from "../eff.js";
import { InProcessSemaphore } from "../semaphore.js";
import { workerInteger, workerInterval } from "./worker-settings.js";

export interface AdaptiveOptions {
  readonly min: number;
  readonly max: number;
  readonly targetMs: number;
  readonly samples?: number;
}

/** Share one controller across calls to the same downstream resource. */
export class AdaptiveConcurrency {
  private readonly permits: InProcessSemaphore;
  private readonly min: number;
  private readonly max: number;
  private readonly target: number;
  private readonly samples: number;
  private capacity: number;
  private active = 0;
  private count = 0;
  private slow = 0;
  private saturated = false;

  constructor(options: AdaptiveOptions) {
    this.min = workerInteger("adaptive.min", options.min);
    this.max = workerInteger("adaptive.max", options.max, { min: this.min });
    this.capacity = this.min;
    this.target = workerInterval("adaptive.targetMs", options.targetMs);
    this.samples = workerInteger("adaptive.samples", options.samples ?? 32);
    this.permits = new InProcessSemaphore(this.min);
  }

  get limit(): number {
    return this.capacity;
  }
  get inFlight(): number {
    return this.active;
  }

  wrap<Args extends unknown[], A, S>(
    handler: (...args: Args) => Eff<A, S>,
  ): (...args: Args) => Eff<A, S> {
    return (...args) =>
      this.permits.withPermit(
        currentClock.flatMap((clock) => {
          const start = clock.now();
          this.active++;
          this.saturated ||= this.active >= this.capacity;
          return suspend(() => handler(...args)).onExit((exit) =>
            sync(() => {
              this.active--;
              if (!Exit.isInterrupted(exit))
                this.observe(exit._tag === "Failure" || clock.now() - start > this.target);
            }),
          );
        }),
      );
  }

  private observe(slow: boolean) {
    if (slow) this.slow++;
    if (++this.count < this.samples) return;
    const previous = this.capacity;
    if (this.slow * 5 >= this.count) this.capacity = Math.max(this.min, Math.floor(previous / 2));
    else if (this.saturated && this.slow === 0) this.capacity = Math.min(this.max, previous + 1);
    // A reduction incurs a permit debt. Running calls finish before more waiters enter.
    if (previous !== this.capacity) this.permits.releaseMany(this.capacity - previous);
    this.count = this.slow = 0;
    this.saturated = false;
  }
}
