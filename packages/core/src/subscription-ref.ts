// SubscriptionRef<A> — a Ref<A> that also exposes a Stream<A> of changes.
//
// Useful for:
//   - Config hot-reload (subscribe to live config changes)
//   - UI state (reactive cells)
//   - Event-sourced state machines
//
// `changes` emits the current value first, then every set/update.
//
// Built atop Ref<A> + PubSub<A>. Eff-typed contract; in-process by default.

import { type Eff } from "./eff.js";
import { uninterruptible } from "./constructors.js";
import { InProcessSemaphore } from "./semaphore.js";
import { type Ref, Ref as RefNS } from "./ref.js";
import { type PubSub, PubSub as PubSubNS } from "./pubsub.js";
import { Stream } from "./stream/index.js";

export interface SubscriptionRef<A, S = never> {
  /** Read the current value. */
  readonly get: Eff<A, S>;
  /** Set a new value — notifies all subscribers. */
  set(value: A): Eff<void, S>;
  /** Update with a function — notifies all subscribers. */
  update(f: (a: A) => A): Eff<void, S>;
  /**
   * Stream of changes. Emits the current value as the first element,
   * then every subsequent set/update.
   */
  readonly changes: Eff<Stream<A, S>, S>;
}

class InProcessSubscriptionRef<A> implements SubscriptionRef<A> {
  // Keeps storing and publishing a value one step, also as seen by a
  // subscription being made.
  private readonly lock = new InProcessSemaphore(1);

  constructor(
    private readonly ref: Ref<A>,
    private readonly pubsub: PubSub<A>,
  ) {}

  get get(): Eff<A, never> {
    return this.ref.get;
  }

  set(value: A): Eff<void, never> {
    return this.change(this.ref.set(value).map(() => value));
  }

  update(f: (a: A) => A): Eff<void, never> {
    return this.change(this.ref.updateAndGet(f));
  }

  get changes(): Eff<Stream<A, never>, never> {
    return this.lock.withPermit(
      this.ref.get.flatMap((current: A) =>
        this.pubsub.subscribe.map((subscribed: Stream<A, never>) =>
          Stream.of(current).concat(subscribed),
        ),
      ),
    );
  }

  private change(store: Eff<A, never>): Eff<void, never> {
    return this.lock.withPermit(
      uninterruptible(store.flatMap((value: A) => this.pubsub.publish(value).map(() => undefined))),
    ) as Eff<void, never>;
  }
}

export const SubscriptionRef = {
  make<A>(initial: A): Eff<SubscriptionRef<A>, never> {
    return RefNS.make(initial).flatMap((ref) =>
      PubSubNS.unbounded<A>().map(
        (pubsub) => new InProcessSubscriptionRef(ref, pubsub) as SubscriptionRef<A>,
      ),
    );
  },
} as const;
