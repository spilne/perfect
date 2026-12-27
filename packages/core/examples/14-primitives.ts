// Concurrency primitives: CircuitBreaker, Singleflight, RateLimiter,
// Latch, Barrier, PubSub, SubscriptionRef, Pool.
//
// Run: bun packages/core/examples/14-primitives.ts

import {
  eff,
  fail,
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
} from "../src";
import { assertEq } from "./_assert";

// >>> example: circuit-breaker
const breaker = CircuitBreaker.make<string>({ failureThreshold: 2, resetTimeoutMs: 30_000 });
let requests = 0;
const shipping = sync(() => ++requests).flatMap(() => fail("Carrier offline"));
const quote = breaker
  .protect(shipping)
  .catch((error) => sync(() => (typeof error === "string" ? error : "Try again later")));

assertEq(await quote.run(), "Carrier offline");
assertEq(await quote.run(), "Carrier offline");
assertEq(await quote.run(), "Try again later");
assertEq(requests, 2);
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
    sleep(10).map(() => {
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
const emails = await RateLimiter.tokenBucket({ limit: 5, windowMs: 60_000 }).orDie().run();
const attempts = await all(Array.from({ length: 10 }, () => emails.tryAcquire))
  .orDie()
  .run();
assertEq(attempts.filter(Boolean).length, 5);
// <<< example

// >>> example: latch
const ready = await Latch.make({ count: 2 }).run();
const launch = ready.await.map(() => "Store open").run();
await ready.countDown.run();
await ready.countDown.run();
assertEq(await launch, "Store open");
// <<< example

// >>> example: barrier
const workers = ["east", "west", "central"];
const barrier = await Barrier.make({ parties: workers.length }).run();
const start = (name: string) => barrier.await.map(() => name);
const started = await all(workers.map(start)).run();
assertEq(started, ["east", "west", "central"]);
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
