// Concurrency primitives: CircuitBreaker, Singleflight, RateLimiter,
// Latch, Barrier, PubSub, SubscriptionRef, Pool.
//
// Run: bun packages/core/examples/14-primitives.ts

import {
  eff,
  succeed,
  sync,
  sleep,
  fork,
  join,
  all,
  CircuitBreaker,
  Bulkhead,
  Deferred,
  Singleflight,
  RateLimiter,
  Latch,
  Barrier,
  PubSub,
  SubscriptionRef,
  Pool,
  type Eff,
  type Throws,
} from "../src";
import { assertEq } from "./_assert";

// >>> example: circuit-breaker
// 3-state breaker — Closed → Open after `failureThreshold` failures.
// While Open, calls reject fast with typed `CircuitOpen` error.
const cb = CircuitBreaker.make<string>({
  failureThreshold: 3,
  resetTimeoutMs: 1000,
});

// Wrap any effect with .protect()
const safeCall = (n: number): Eff<number, Throws<string | { _tag: "CircuitOpen" }>> =>
  cb.protect(succeed(n * 2));

assertEq(await safeCall(21).orDie().run(), 42);
// <<< example

// >>> example: bulkhead
// At most 2 calls run at once and 1 may wait; the next one is turned away
// at once with a typed BulkheadFull instead of piling up.
const payments = Bulkhead.make({ maxConcurrent: 2, maxQueued: 1 });
const outcomes = await eff(function* () {
  const slow = yield* Deferred.make<void>();
  const charge = (id: number) => payments.protect(slow.await.map(() => `charged ${id}`));
  const busy = yield* fork(all([charge(1), charge(2), charge(3)])); // 2 run, 1 waits
  yield* sleep(5);
  const turnedAway = yield* charge(4).either();
  yield* slow.succeed(undefined);
  return { charged: yield* join(busy), turnedAway: turnedAway._tag };
})
  .orDie()
  .run();
assertEq(outcomes, { charged: ["charged 1", "charged 2", "charged 3"], turnedAway: "Left" });
// <<< example

// >>> example: singleflight
// Deduplicate concurrent calls with the same key — leader runs the work
// once, followers wait and receive the same result.
const sf = Singleflight.make();
let fetchCount = 0;
const fetchUser = (id: number) =>
  sf.do(
    `user:${id}`,
    eff(function* () {
      yield* sleep(10);
      fetchCount++;
      return { id, name: `user-${id}` };
    }),
  );

// Five concurrent fetches for the same user → one execution
const users = await all([fetchUser(7), fetchUser(7), fetchUser(7), fetchUser(7), fetchUser(7)])
  .orDie()
  .run();
assertEq(fetchCount, 1);
assertEq(users[0]!.id, 7);
// <<< example

// >>> example: rate-limiter
// Three strategies. tryAcquire returns boolean; acquireWaiting blocks.
const rl = await RateLimiter.tokenBucket({ limit: 5, windowMs: 1000 }).orDie().run();

// Try 10 acquires — first 5 succeed, rest get false
const attempts = await eff(function* () {
  const results: boolean[] = [];
  for (let i = 0; i < 10; i++) results.push(yield* rl.tryAcquire);
  return results;
})
  .orDie()
  .run();
assertEq(attempts.filter(Boolean).length, 5);
// <<< example

// >>> example: latch
// CountDownLatch — N parties decrement, awaiters release when count hits 0.
const events: string[] = [];
await eff(function* () {
  const ready = yield* Latch.make({ count: 3 });

  // Awaiter blocks until the 3 parties have arrived
  const watcher = yield* fork(
    ready.await.flatMap(() =>
      sync(() => {
        events.push("released");
      }),
    ),
  );

  // Three workers count down at different times
  yield* fork(sleep(10).flatMap(() => ready.countDown));
  yield* fork(sleep(20).flatMap(() => ready.countDown));
  yield* fork(sleep(30).flatMap(() => ready.countDown));

  yield* join(watcher);
})
  .orDie()
  .run();
assertEq(events, ["released"]);
// <<< example

// >>> example: barrier
// CyclicBarrier — N parties block until all have arrived, then all proceed.
const arrived: number[] = [];
await eff(function* () {
  const barrier = yield* Barrier.make({ parties: 3 });
  const party = (n: number) =>
    eff(function* () {
      yield* sleep(n * 5); // each party arrives at different times
      yield* barrier.await; // blocks until all 3 are here
      arrived.push(n);
    });
  const f1 = yield* fork(party(1));
  const f2 = yield* fork(party(2));
  const f3 = yield* fork(party(3));
  yield* join(f1);
  yield* join(f2);
  yield* join(f3);
})
  .orDie()
  .run();
assertEq(arrived.sort(), [1, 2, 3]);
// <<< example

// >>> example: pubsub
const [audit, latest] = await eff(function* () {
  const events = yield* PubSub.bounded<string>(2);
  const history = yield* events.subscribe;
  const dashboard = yield* events.subscribe;

  yield* events.publish("created");
  yield* events.publish("paid");
  yield* events.shutdown();
  return yield* all([history.toArray(), dashboard.last()]);
}).run();
assertEq(audit, ["created", "paid"]);
assertEq(latest, "paid");
// <<< example

// >>> example: subscription-ref
const observed = await eff(function* () {
  const config = yield* SubscriptionRef.make("v1");
  const changes = yield* config.changes;
  yield* config.set("v2");
  yield* config.update((v) => `${v}-patched`);
  return yield* changes.take(3).toArray();
}).run();
assertEq(observed, ["v1", "v2", "v2-patched"]);
// <<< example

// >>> example: pool
// Resource pool with reuse. Acquire blocks at capacity, hands off to
// waiters on release.
let connId = 0;
const conns: number[] = [];
await eff(function* () {
  const pool = yield* Pool.make({
    acquire: sync(() => ({ id: ++connId })),
    release: () => sync(() => undefined),
    size: 2,
  });

  // Use the pool 5 times sequentially — each call reuses the same conn
  for (let i = 0; i < 5; i++) {
    yield* pool.use((c) =>
      sync(() => {
        conns.push(c.id);
      }),
    );
  }
})
  .orDie()
  .run();
// All 5 ops used conn id=1 (reuse)
assertEq(conns, [1, 1, 1, 1, 1]);
// <<< example
