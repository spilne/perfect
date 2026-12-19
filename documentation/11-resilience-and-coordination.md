# Resilience + Coordination Primitives

Choose a primitive by deciding what must be limited or shared. For example,
a catalog can receive ten simultaneous requests for the same SKU and still
need to respect a provider-wide request budget. Those are separate problems.

| Symptom | Tool | What changes |
| --- | --- | --- |
| Ten callers fetch the same SKU at once | [Singleflight](#singleflight) | Callers share one in-flight lookup for that key. |
| A page needs prices for many different SKUs | [RequestResolver](#requestresolver) | Batch independent requests into a backend call. |
| Too many requests per second | [RateLimiter](#ratelimiter) | Control admission over time. |
| Too many requests in flight | [Semaphore](#semaphore) | Limit concurrent work with permits. |
| A producer outruns its consumer | [Queue](#queue) | Wait for space before accepting the next item. |
| The waiting line itself needs a cap | [Bulkhead](#bulkhead) | Bound active and waiting work. |
| A dependency repeatedly fails | [CircuitBreaker](#circuitbreaker) | Stop sending ordinary traffic while the circuit is open. |

Core implementations coordinate callers in one process. For a limit shared
by several replicas, see the [distributed backends](./17-distributed-backends.md).

## Queue

A printer has room for two waiting jobs. What happens when a third file
arrives? With a bounded queue, the third submission waits for space.
The printer can keep working while the sender waits. Watch the queue
size before and after the printer takes the invoice. Both times it holds
two files, but the second time the receipt has taken the invoice’s place.

<!-- @embed packages/core/examples/16-basic-primitives.ts#queue -->

```ts
import { Stream, Queue } from "@spilne/perfect-core";

const printer = await Queue.bounded<string>(2).run();
await printer.offerAll(["invoice.pdf", "label.pdf"]).orDie().run();

const receiptQueued = printer.offer("receipt.pdf").orDie().run();
console.log(await printer.size.run()); // → 2

const first = await printer.take().orDie().run();
console.log(first); // → "invoice.pdf"

await receiptQueued;
console.log(await printer.size.run()); // → 2
await printer.close().run();
const remaining = await Stream.fromQueue(printer).toArray().run();
console.log(remaining); // → ["label.pdf", "receipt.pdf"]
```

<!-- @end -->

Calling `.run()` starts the receipt submission. Waiting for it immediately would leave this example stuck
because nothing could take the invoice. Once the printer takes that job,
the receipt fits. Closing the queue lets the stream finish after the last
file without anyone counting jobs.

Here we control when the queue closes, so an unexpected `QueueClosed`
would be a bug. `.orDie()` makes that bug reject the promise.

Use this for work inside one process. Pending jobs disappear on restart.

| API | What it does |
| --- | --- |
| `Queue.bounded<A>(n)` / `Queue.unbounded<A>()` | create a queue |
| `q.offer(a)` / `q.offerAll(as)` | add values, waiting for room |
| `q.take()` | remove one value, waiting for one to arrive |
| `q.takeAll()` | remove everything that is there now, without waiting |
| `q.close()` | no more values: waiting `offer`s fail, and `take` fails with `QueueClosed` once the queue is empty |
| `q.size` / `q.isClosed` / `q.awaitClose` | inspect the queue, or wait until it is closed |

`Stream.fromQueue(q)` turns a queue into a stream that ends when the queue
is closed.

## Semaphore

For one list of files, [limit the uploads directly](./06-concurrency.md#bounded-parallel-traversal-—-foreachpar).
When separate batches share one connection pool, give each batch the
same semaphore. Each upload holds a permit until it finishes, fails or
gets cancelled.

<!-- @embed packages/core/examples/16-basic-primitives.ts#semaphore -->

```ts
import { sync, sleep, all, Semaphore } from "@spilne/perfect-core";

// At most 2 tasks run at the same time; the others wait for a permit.
let running = 0;
let mostAtOnce = 0;
const task = (ms: number) =>
  sync(() => {
    running++;
    mostAtOnce = Math.max(mostAtOnce, running);
  })
    .flatMap(() => sleep(ms))
    .flatMap(() => sync(() => void running--));

const permits = await Semaphore.make(2).run();
const batch = (files: number[]) => all(files.map((ms) => permits.withPermit(task(ms))));
await all([batch([10, 20]), batch([15, 10])]).run();
console.log(mostAtOnce); // → 2
```

<!-- @end -->

| API | What it does |
| --- | --- |
| `Semaphore.make(n)` | `n` permits |
| `s.withPermit(eff)` | take a permit, run `eff`, give it back |
| `s.withPermits(k, eff)` | the same with `k` permits, for heavier tasks |
| `s.acquire()` / `s.release()` | manual control; prefer `withPermit` |
| `s.available` | permits free right now |

## Ref

A `Ref` holds one value that many fibers can read and change. Each update
happens as one step, so concurrent updates don't get lost.

<!-- @embed packages/core/examples/16-basic-primitives.ts#ref -->

```ts
import { all, Ref } from "@spilne/perfect-core";

const bytes = await Ref.make(0).run();
const chunks = [512, 256, 128];
await all(chunks.map((size) => bytes.update((total) => total + size))).run();
const uploaded = await bytes.get.run();
console.log(uploaded); // → 896
```

<!-- @end -->

| API | What it does |
| --- | --- |
| `Ref.make(initial)` | create |
| `ref.get` / `ref.set(a)` | read / replace |
| `ref.update(f)` | change the value with `f` |
| `ref.modify(f)` | `f` returns `[result, newValue]`: change the value and get a result in one step |
| `ref.getAndSet(a)` / `ref.getAndUpdate(f)` / `ref.updateAndGet(f)` | change it and get the old or new value |

## Atomic updates across references

Use `Ref.modify` for one value. When two pieces of in-memory state must
change together, use `TRef` and software transactional memory (STM).
Here a transfer decreases warehouse inventory and increases store
inventory in a single commit.

<!-- @embed packages/core/examples/19-debugging-and-stm.ts#stock-transfer -->

```ts
import { STM, TRef } from "@spilne/perfect-core";

const warehouse = await TRef.make(3).run();
const store = await TRef.make(0).run();

const transfer = (quantity: number) =>
  STM.gen(function* () {
    if (!Number.isSafeInteger(quantity) || quantity <= 0)
      return yield* STM.fail("InvalidQuantity" as const);
    const available = yield* warehouse.get;
    yield* STM.check(available >= quantity);
    yield* warehouse.set(available - quantity);
    yield* store.update((n) => n + quantity);
    return yield* store.get;
  });

const inStore = await transfer(2).commit().orDie().run();
console.log(inStore); // → 2
console.log(await warehouse.get.commit().run()); // → 1
```

<!-- @end -->

`TRef.make` is an effect. Its `get`, `set`, `update` and `modify` operations
build transactions. Combine them with `STM.gen`, `.map` or `.flatMap`
before calling `.commit()` or `STM.atomically(transaction)` once.

- **Invalid order.** `STM.fail(error)` discards the writes. The resulting
  effect has a typed failure you can handle with `.catch`. A thrown defect
  also discards the writes.
- **Temporary shortage.** `STM.check(false)` or `yield* STM.retry` discards
  pending writes, waits for a reference read by this attempt to change,
  and replays the transaction. Read a reference first. Use a timeout on
  the committed effect if the caller cannot wait indefinitely.
- **Successful order.** Reads see earlier writes in the same transaction.
  All changes become visible together before waiting fibers resume.

Keep transaction bodies synchronous and pure. Replace immutable values
instead of mutating objects in place. Perform logging and network calls
after commit because the body may run repeatedly. Transactions run within
one JavaScript process and should be short. For durable writes, use
[PostgreSQL transactions](./17-distributed-backends.md#postgresql-transactions).

## Deferred

A `Deferred` is a value that is set once, later. Fibers that `await` it wait
until it is set. Use it to signal "this is ready" from one fiber to another.

<!-- @embed packages/core/examples/16-basic-primitives.ts#deferred -->

```ts
import { Deferred } from "@spilne/perfect-core";

const ready = await Deferred.make<string>().run();
const download = ready.await.run();
await ready.succeed("report.csv").run();
const file = await download;
console.log(file); // → "report.csv"
```

<!-- @end -->

| API | What it does |
| --- | --- |
| `Deferred.make<A, E>()` | create, empty |
| `d.succeed(a)` / `d.fail(e)` | set it; returns `false` if it was already set |
| `d.await` | wait for the value (or fail with `e`) |
| `d.isDone` | has it been set? |

## CircuitBreaker

The carrier is offline. After two failed shipping quotes, the third
shopper gets an immediate fallback. Check the request count to see how
many calls reached the carrier.

::: details How the breaker opens and recovers

- `"closed"`: calls run normally. After `failureThreshold` failures in a
  row, the breaker opens.
- `"open"`: calls fail right away with a typed `CircuitOpen` error, without
  running the protected effect.
- `"half-open"`: after `resetTimeoutMs` the breaker lets **one** trial call
  through. If it succeeds, the breaker is `"closed"` again; if it fails, it
  goes back to `"open"` and the timer starts over. Other calls made during the trial fail with
  `CircuitOpen`.

:::

<!-- @embed packages/core/examples/14-primitives.ts#circuit-breaker -->

```ts
import { fail, sync, CircuitBreaker } from "@spilne/perfect-core";

const breaker = CircuitBreaker.make<string>({ failureThreshold: 2, resetTimeoutMs: 30_000 });
let requests = 0;
const shipping = sync(() => ++requests).flatMap(() => fail("Carrier offline"));
const quote = breaker
  .protect(shipping)
  .catch((error) => sync(() => (typeof error === "string" ? error : "Try again later")));

console.log(await quote.run()); // → "Carrier offline"
console.log(await quote.run()); // → "Carrier offline"
console.log(await quote.run()); // → "Try again later"
console.log(requests); // → 2
```

<!-- @end -->

|                                                                         |                             |
| ----------------------------------------------------------------------- | --------------------------- |
| `CircuitBreaker.make({ failureThreshold, resetTimeoutMs, isFailure? })` | construct                   |
| `cb.protect(eff)`                                                       | wrap with breaker semantics |
| `cb.state` / `cb.failures`                                              | effectful inspection        |
| `cb.reset()`                                                            | force back to Closed        |

**Defects don't trip the breaker** — only typed `Throws<E>` failures do.
Pass `isFailure` to filter further (e.g. only count 5xx, not 4xx).

## Bulkhead

A bulkhead limits how many calls to something run at the same time, and how
many may wait for their turn. When the waiting line is full, a call fails
right away with a typed `BulkheadFull`. One slow dependency then can't tie
up every fiber and fill memory with waiting calls.

<!-- @embed packages/core/examples/14-primitives.ts#bulkhead -->

```ts
import { eff, sleep, fork, join, all, Bulkhead, Deferred } from "@spilne/perfect-core";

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
console.log(outcomes); // → { charged: ["charged 1", "charged 2", "charged 3"], turnedAway: "Left" }
```

<!-- @end -->

|                                                             |                                      |
| ----------------------------------------------------------- | ------------------------------------ |
| `Bulkhead.make({ maxConcurrent, maxQueued?, maxWaitMs? })` | construct; `maxQueued` defaults to 0 |
| `bulkhead.protect(eff)`                                     | run when there is room, or fail fast |
| `bulkhead.running` / `bulkhead.queued`                      | effectful inspection                 |

Waiting calls get their turn in arrival order. With `maxWaitMs`, a call
that waited that long fails with `BulkheadFull` (`reason: "waited too
long"`), by the Clock, so a `TestClock` drives it. A call interrupted while
waiting leaves the line. Unlike a `Semaphore`, which makes callers wait
however long the line gets, a bulkhead turns them away. Combine it with a
`CircuitBreaker` to also stop calling a dependency that keeps failing.

## Singleflight

Concurrent calls with the same key share **one** execution. Useful for
cache-stampede protection ("ten requests hit a cold cache, only one
should query the DB").

<!-- @embed packages/core/examples/14-primitives.ts#singleflight -->

```ts
import { sleep, all, Singleflight } from "@spilne/perfect-core";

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
console.log(fetchCount); // → 1
console.log(users[0]!.id); // → 7
```

<!-- @end -->

|                       |               |
| --------------------- | ------------- |
| `Singleflight.make()` | construct     |
| `sf.do(key, eff)`     | dedupe by key |

**No caching** — once the eff settles, the key is cleared so the next
call re-runs. For caching, use [`cached` / `cachedBy`](./12-utilities.md#cached-and-cachedby).

## RequestResolver

Code that looks things up one at a time (a customer for each order) makes
one query per item. `RequestResolver` collects the `get` calls that happen
together, such as the fibers of one `all`, and runs a single `load` for all
their keys, each key once:

<!-- @embed packages/core/examples/16-basic-primitives.ts#request-resolver -->

```ts
import { sync, all, RequestResolver } from "@spilne/perfect-core";

// Lookups made together become one load: here three orders need their
// customers, and the load runs once, for the two distinct ids.
const queries: string[][] = [];
const CustomerById = RequestResolver.make({
  load: (ids: readonly string[]) =>
    sync(() => {
      queries.push([...ids]); // e.g. select * from customers where id = any($1)
      return new Map(ids.map((id) => [id, { id, name: `customer ${id}` }] as const));
    }),
});

const orders = [{ customer: "c1" }, { customer: "c2" }, { customer: "c1" }];
const customers = await all(orders.map((order) => CustomerById.get(order.customer))).run();
console.log(customers.map((customer) => customer?.name)); // → ["customer c1", "customer c2", "customer c1"]
console.log(queries); // → [["c1", "c2"]]
```

<!-- @end -->

- `load(keys)` returns a `Map` from key to value; a key it leaves out gives
  `undefined`.
- If `load` fails, every caller in that batch fails with the same error,
  which stays in the type.
- `windowMs` also waits that long for more calls, which helps when requests
  arrive a little apart. `maxBatchSize` caps the keys per load.
- The load runs with the services of the caller that started the batch, and
  keeps going if that caller is interrupted.

`Singleflight` shares one run of the *same* request; `RequestResolver` turns
*different* requests into one load. They combine well with `cachedBy`.

## RateLimiter

Ten emails are ready to send. The bucket starts with five tokens, so
only five can go out immediately. Use `tryAcquire` to decide which ones
to defer, or `acquireWaiting` to wait for a token.

<!-- @embed packages/core/examples/14-primitives.ts#rate-limiter -->

```ts
import { all, RateLimiter } from "@spilne/perfect-core";

const emails = await RateLimiter.tokenBucket({ limit: 5, windowMs: 60_000 }).orDie().run();
const attempts = await all(Array.from({ length: 10 }, () => emails.tryAcquire))
  .orDie()
  .run();
console.log(attempts.filter(Boolean).length); // → 5
```

<!-- @end -->

| Strategy        | When to use                                    |
| --------------- | ---------------------------------------------- |
| `slidingWindow` | most accurate; true rate over a moving window  |
| `fixedWindow`   | simpler, allows bursts at window boundaries    |
| `tokenBucket`   | smooth rate with a configurable burst capacity |

|                                                  |                                                            |
| ------------------------------------------------ | ---------------------------------------------------------- |
| `rl.tryAcquire`                                  | non-blocking, returns boolean                              |
| `rl.acquire`                                     | fails with typed `RateLimitExceeded` (with `retryAfterMs`) |
| `rl.acquireWaiting`                              | blocks until a slot opens                                  |
| `rl.withLimit(eff)` / `rl.withLimitWaiting(eff)` | wrap an effect                                             |
| `rl.remaining` / `rl.resetAt` / `rl.nextSlotIn`  | inspection                                                 |

`Throttle` is an alias for "always-blocking RateLimiter" — see
`Throttle.make({ permits, windowMs })`.

## Latch

Open the store once both the catalog and checkout are ready. Each
service calls `countDown` once. The launch waits for the second signal.

<!-- @embed packages/core/examples/14-primitives.ts#latch -->

```ts
import { Latch } from "@spilne/perfect-core";

const ready = await Latch.make({ count: 2 }).run();
const launch = ready.await.map(() => "Store open").run();
await ready.countDown.run();
await ready.countDown.run();
console.log(await launch); // → "Store open"
```

<!-- @end -->

|                                            |                       |
| ------------------------------------------ | --------------------- |
| `Latch.make({ count })`                    | construct             |
| `latch.countDown` / `latch.countDownBy(n)` | decrement             |
| `latch.await`                              | block until count = 0 |
| `latch.remaining`                          | inspection            |

## Barrier

`CyclicBarrier` — N parties block until all have arrived, then all
proceed simultaneously. Useful for coordinated worker startup or
multi-phase tests.

<!-- @embed packages/core/examples/14-primitives.ts#barrier -->

```ts
import { all, Barrier } from "@spilne/perfect-core";

const workers = ["east", "west", "central"];
const barrier = await Barrier.make({ parties: workers.length }).run();
const start = (name: string) => barrier.await.map(() => name);
const started = await all(workers.map(start)).run();
console.log(started); // → ["east", "west", "central"]
```

<!-- @end -->

|                             |                                                 |
| --------------------------- | ----------------------------------------------- |
| `Barrier.make({ parties })` | construct                                       |
| `barrier.await`             | arrive AND block until all parties have arrived |
| `barrier.arrived`           | how many have arrived so far                    |

## PubSub

Broadcast channel. Every subscriber sees every message via its own queue.

<!-- @embed packages/core/examples/14-primitives.ts#pubsub -->

```ts
import { eff, all, PubSub } from "@spilne/perfect-core";

const [audit, latest] = await eff(function* () {
  const events = yield* PubSub.bounded<string>(2);
  const history = yield* events.subscribe;
  const dashboard = yield* events.subscribe;

  yield* events.publish("created");
  yield* events.publish("paid");
  yield* events.shutdown();
  return yield* all([history.toArray(), dashboard.last()]);
}).run();
console.log(audit); // → ["created", "paid"]
console.log(latest); // → "paid"
```

<!-- @end -->

|                                                   |                                                       |
| ------------------------------------------------- | ----------------------------------------------------- |
| `PubSub.bounded(capacity)` / `PubSub.unbounded()` | construct                                             |
| `ps.publish(value)`                               | broadcast                                             |
| `ps.subscribe`                                    | effect that allocates a subscription and returns its stream |
| `ps.shutdown()`                                   | close all subscriber streams                          |
| `ps.subscriberCount`                              | inspection                                            |

Use a queue to divide jobs among workers. Use `PubSub` when every active
subscriber needs its own copy of each event. A bounded subscription slows
publishers when its queue fills. After shutdown, new in-process subscriptions
return an empty stream.

## SubscriptionRef

A `Ref<A>` that also exposes a change `Stream<A>`. The stream emits the
**current value** first, then every subsequent set/update.

<!-- @embed packages/core/examples/14-primitives.ts#subscription-ref -->

```ts
import { eff, SubscriptionRef } from "@spilne/perfect-core";

const observed = await eff(function* () {
  const config = yield* SubscriptionRef.make("v1");
  const changes = yield* config.changes;
  yield* config.set("v2");
  yield* config.update((v) => `${v}-patched`);
  return yield* changes.take(3).toArray();
}).run();
console.log(observed); // → ["v1", "v2", "v2-patched"]
```

<!-- @end -->

|                                            |                                        |
| ------------------------------------------ | -------------------------------------- |
| `SubscriptionRef.make(initial)`            | construct                              |
| `ref.get` / `ref.set(v)` / `ref.update(f)` | normal Ref ops                         |
| `ref.changes`                              | get a `Stream<A>` of state transitions |

## Pool

Generic resource pool with bounded capacity, reuse, and blocking
acquires. The pool reuses a previously-released resource if available;
otherwise creates a new one (up to `size`). At capacity, acquires block
until a release frees a slot.

<!-- @embed packages/core/examples/14-primitives.ts#pool -->

```ts
import { eff, sync, Pool } from "@spilne/perfect-core";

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
console.log(conns); // → [1, 1, 1, 1, 1]
```

<!-- @end -->

|                                                    |                                                        |
| -------------------------------------------------- | ------------------------------------------------------ |
| `Pool.make({ acquire, release, size, validate? })` | construct                                              |
| `pool.use(fn)`                                     | acquire → run → auto-release (LIFO release ordering)   |
| `pool.shutdown()`                                  | release idle, reject pending waiters with `PoolClosed` |
| `pool.inUse` / `pool.idle` / `pool.size`           | inspection                                             |

`validate?: (r) => Eff<boolean, never>` runs before handing a reused
resource to a caller — failed validation discards it (calls `release`)
and acquires fresh. Resources are returned on success, failure and interrupt,
also when a use is interrupted while validating or while releasing a rejected
resource.

`acquire` runs interruptibly, so an interrupted use can cancel a slow connect.
The pool cannot tell a cancellable create from one that goes on producing a
resource, such as a promise that resolves anyway: a resource that `acquire`
produces just as its use is interrupted never reaches the pool and is not
released. Keeping it would mean running every create to completion, holding a
slot for connects nobody waits for.

## Pitfalls

- **Defects don't retry / don't trip CircuitBreaker.** Use `fail()` for
  expected failures, not `throw`.
- **Singleflight followers suspend until the leader settles.** If the
  leader hangs, all followers hang. Combine with `timeout` / `race` to
  cap.
- **PubSub's slow-consumer policy is "block".** A slow subscriber blocks
  publishers when its queue fills (bounded). Use `unbounded` for
  fire-and-forget at the cost of memory.
- **Pool's `validate` runs ONLY on reuse.** A fresh `acquire` is trusted.
- **All primitives are interface-first** — their backend effect parameter defaults to
  `never`, while distributed implementations retain typed failures. `@spilne/perfect-redis`
  provides Redis-backed implementations with `Throws<RedisError>`.

## Distributed implementations

| Shared capability | Redis | PostgreSQL |
| --- | --- | --- |
| `Ref` | `RedisRef` / `RedisSubscriptionRef` | `PgRef` |
| `Queue` | `RedisQueue` | `PgQueue`, `PgmqQueue` |
| `PubSub` | `RedisPubSub`, `RedisChannel` | `PgChangeStream` (LISTEN/NOTIFY + polling) |
| `Semaphore`, `Latch`, `Barrier`, `Deferred` | Redis implementations | — |
| `RateLimiter`, `Throttle`, `Singleflight` | Redis implementations | PostgreSQL implementations |
| `CircuitBreaker`, `CacheStore` | Redis implementations | — |
| `StateBackend` / partitioned topology state | Redis implementations | PostgreSQL implementations |
| Leader election | — | `PgLeaderElection` |

Use [`@spilne/perfect-redis`](./17-distributed-backends.md#redis) for the broadest
distributed primitive set. Use
[`@spilne/perfect-postgres`](./17-distributed-backends.md#postgresql) when state,
queue acknowledgement, and sink publication need one PostgreSQL transaction.

## Next

- [Utilities — Duration, CacheStore](./12-utilities.md)
- [Resources and scopes](./07-resources-and-scopes.md)
- [Distributed backends](./17-distributed-backends.md)
