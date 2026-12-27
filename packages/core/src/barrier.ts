// Barrier — N parties block until all N have arrived, then all release
// simultaneously. Single-shot (matches promin's design — start with the
// simpler one-shot model; cyclic mode can be added later if needed).
//
// Use cases: coordinated worker startup, multi-phase tests, lock-step
// simulation.
//
// API mirrors promin: `await` does both "arrive" and "block until all
// arrived" — there's no separate arrive step.
//
// Eff-typed contract; in-process by default. Distributed backends fit the
// same interface.

import { type Eff } from "./eff.js";
import { uninterruptibleMask } from "./constructors.js";
import { type Deferred, Deferred as DeferredNS } from "./deferred.js";
import { Ref } from "./ref.js";

export interface Barrier<S = never> {
  /** Arrive at the barrier and block until all `parties` have arrived. */
  readonly await: Eff<void, S>;
  /** Number of parties that have arrived so far. */
  readonly arrived: Eff<number, S>;
}

class InProcessBarrier implements Barrier {
  constructor(
    private readonly parties: number,
    private readonly count: import("./ref.js").Ref<number>,
    private readonly deferred: Deferred<void, never>,
  ) {}

  get await(): Eff<void, never> {
    // The last party must not be counted without opening the barrier.
    return uninterruptibleMask((restore) =>
      this.count
        .updateAndGet((n) => n + 1)
        .flatMap((n) =>
          n >= this.parties
            ? (this.deferred.succeed(undefined).map(() => undefined) as Eff<void, never>)
            : restore(this.deferred.await as Eff<void, never>),
        ),
    ) as Eff<void, never>;
  }

  get arrived(): Eff<number, never> {
    return this.count.get;
  }
}

export const Barrier = {
  make(opts: { parties: number }): Eff<Barrier, never> {
    if (opts.parties < 1) throw new Error("Barrier.make: parties must be >= 1");
    return Ref.make(0).flatMap((count) =>
      DeferredNS.make<void, never>().map(
        (deferred) => new InProcessBarrier(opts.parties, count, deferred) as Barrier,
      ),
    );
  },
} as const;
