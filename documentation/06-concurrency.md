<script setup>
import ProfileDemo from "./.vitepress/theme/ProfileDemo.vue"
</script>

# Concurrency

The profile service returns Ada’s name. The posts service returns 503.
Should the whole page fail, or should Ada still see her profile?

## Try a service outage

Choose a response below. Both versions run in your browser with
[`MockHttpClient`](./13-http.md#testing-—-mockhttpclient). No server or API key required.

<ProfileDemo />

## When is Promise.all enough?

Use `Promise.all` when you need every result and the remaining work can
finish independently. It rejects as soon as one input rejects. The other
requests can keep using connections and bandwidth.

With Perfect’s `all`, one failure interrupts the other effects and waits
for their cleanup. For example, if the profile is private, the HTTP client
aborts a pending posts request that is still waiting for headers. You can
do this with promises too, by sharing an `AbortController`, passing its
signal to each request and waiting for cleanup yourself.

Cancellation depends on the operation. With raw `fetch`, [pass the signal
through `tryPromise`](./02-effects.md#constructors). Cancelling a request
cannot undo a write the server already committed. The mock above shows
the page result. A [separate test](https://github.com/spilne/perfect/blob/main/packages/http/test/profile-page.test.ts)
checks that the pending connection closes.

## Parallel collection — `all`

Use `all` when a post count is required. Recover from a private profile
with a message, and leave other HTTP failures for the caller.

<!-- @embed packages/http/examples/_profile-page.ts#profile-page -->

```ts
import { z } from "zod";
import { all, fail, succeed } from "@spilne/perfect-core";
import { type HttpClient } from "@spilne/perfect-http";

const User = z.object({ name: z.string() });
const Posts = z.array(z.object({ title: z.string() }));

export function profilePage(api: HttpClient, id: number) {
  return all({
    user: api.get(`/users/${id}`, User),
    posts: api.get(`/users/${id}/posts`, Posts),
  })
    .map(({ user, posts }) => `${user.name} · ${posts.length} posts`)
    .catchTag("HttpStatusError", (error) =>
      error.status === 403 ? succeed("Private profile") : fail(error),
    );
}
```

<!-- @end -->

### Show partial results with `allSettled`

If posts are optional, wait for both outcomes and handle each separately.
The user’s name stays visible even when the posts service fails.

<!-- @embed packages/http/examples/_profile-page.ts#optional-posts -->

```ts
import { allSettled } from "@spilne/perfect-core";
import { type HttpClient } from "@spilne/perfect-http";

export function optionalPosts(api: HttpClient, id: number) {
  return allSettled({
    user: api.get(`/users/${id}`, User),
    posts: api.get(`/users/${id}/posts`, Posts),
  }).map(({ user, posts }) => {
    if (user._tag === "Failure") return "Profile unavailable";
    const count = posts._tag === "Success" ? `${posts.value.length} posts` : "Posts unavailable";
    return `${user.value.name} · ${count}`;
  });
}
```

<!-- @end -->

Each field has its own `Exit`. Check `_tag` before reading `value` or
`cause`. A failed child leaves its siblings running.

::: details Run both versions with mock data

Install the packages, then paste both functions above and the following
mock into `profile.ts`. Keep just one `HttpClient` import. Run it with `bun profile.ts`.

```bash
bun add @spilne/perfect-core @spilne/perfect-http zod
```

<!-- @embed packages/http/examples/_profile-page.ts#mock-profile -->

```ts
import { fail } from "@spilne/perfect-core";
import { MockHttpClient } from "@spilne/perfect-http";

export const api = new MockHttpClient()
  .on("GET", "/users/7", { name: "Ada" })
  .on("GET", "/users/7/posts", [{ title: "Streams" }, { title: "Fibers" }])
  .on("GET", "/users/8", MockHttpClient.fail(403))
  .on("GET", "/users/8/posts", MockHttpClient.fail(403))
  .on("GET", "/users/9", { name: "Ada" })
  .on("GET", "/users/9/posts", MockHttpClient.fail(503));
```

<!-- @end -->

Call `await profilePage(api, 9).runExit()` to inspect the failure or
`await optionalPosts(api, 9).run()` to get `"Ada · Posts unavailable"`.
See the [executable assertions](../packages/http/examples/08-profile-page.ts)
for all three cases.

:::

## Choose how to run tasks

| Goal | Choose |
| --- | --- |
| Collect a fixed set of independent results | `all` with a record or tuple |
| Show partial results when an independent lookup fails | `allSettled({ profile, alerts })` |
| Refresh a cache without collecting results | `forEachParDiscard(ids, refresh, { concurrency: 8 })` |
| Bound the number of active lookups | `forEachPar(items, lookup, { concurrency: 8 })` |
| Accept the first successful replica response | `raceSuccess` |
| Start work now and decide later when to wait or cancel | `fork`, then `join` or `interrupt` |

Child fibers are tied to their parent by default. Interrupting the parent
also interrupts its children. Keep operations sharing a single
[transaction handle](./02-effects.md#transactions) sequential.

### Keep results in input order

Shipping takes longer to calculate than the subtotal. The amounts below
are in cents. Even though the subtotal finishes first, shipping stays in
the first slot.

<!-- @embed packages/core/examples/07-concurrency.ts#all-parallel -->

```ts
import { sleep, all } from "@spilne/perfect-core";

const shipping = sleep(20).map(() => 800);
const subtotal = sleep(5).map(() => 2400);
const [delivery, items] = await all([shipping, subtotal]).run();
console.log(delivery); // → 800
console.log(items); // → 2400
```

<!-- @end -->

For a large collection, use `forEachPar(ids, id => lookup(id).exit(), { concurrency: 8 })`
to collect individual outcomes with a limit on active lookups.

## Fork and join

<!-- @embed packages/core/examples/07-concurrency.ts#fork-join -->

```ts
import { succeed, sleep, join } from "@spilne/perfect-core";

// .fork() spawns a fiber. join() awaits its result.
const forkExample = sleep(10)
  .flatMap(() => succeed(42))
  .fork()
  .flatMap((fiber) => join(fiber));

console.log(await forkExample.orDie().run()); // → 42
```

<!-- @end -->

`fork` starts a child fiber and gives you a handle. The parent supplies
the services the child needs. Call `join(fiber)` to get its result or
propagate its failure. Use `awaitFiber(fiber)` to inspect its `Exit` instead.

## Race

A slow stock check can hold up the product page. Give it a deadline
and show a fallback if the deadline wins. Swap the delays to see what
happens when inventory responds in time.

`race` takes the first success or failure, interrupts the other work and
waits for cleanup.

<!-- @embed packages/core/examples/07-concurrency.ts#race-method -->

```ts
import { sleep, race } from "@spilne/perfect-core";

const inventory = sleep(50).map(() => "In stock");
const deadline = sleep(10).map(() => "Check availability at checkout");
console.log(await inventory.race(deadline).run()); // → "Check availability at checkout"
```

<!-- @end -->

For 3+ effects, use the variadic form:

<!-- @embed packages/core/examples/07-concurrency.ts#race-variadic -->

```ts
import { sleep, race } from "@spilne/perfect-core";

const mirror = (region: string, latency: number) => sleep(latency).map(() => region);
const winner = await race([mirror("east", 30), mirror("west", 10), mirror("central", 20)]).run();
console.log(winner); // → "west"
```

<!-- @end -->

A failure that settles first wins too:
`race([sleep(1).flatMap(() => fail("E")), sleep(5).map(() => "ok")])` fails
with `"E"`. A failure raised while a loser is torn down, such as a finalizer
that fails, fails the race even when the winner succeeded (see
[Structured teardown](#structured-teardown)).

`raceSuccess(effects[])` is the variant where a failure doesn't end the race:
the first effect to **succeed** wins, and it fails only when every effect has
failed. `hedged` is built on it.

## Bounded parallel traversal — `forEachPar`

`forEachPar(items, f, { concurrency })` maps each item to an effect and runs
them with at most `concurrency` in flight, collecting results in input order.
`f` receives `(item, index)` and is called as slots free up, so traversing
100k items with `concurrency: 8` holds only 8 fibers at a time.

<!-- @embed packages/core/examples/07-concurrency.ts#for-each-par -->

```ts
import { succeed, sleep, forEachPar } from "@spilne/perfect-core";

// forEachPar() maps items to effects with at most `concurrency` in flight.
const fetchUser = (id: number) => sleep(10).flatMap(() => succeed({ id, name: `user-${id}` }));

const users = await forEachPar([1, 2, 3, 4, 5], (id) => fetchUser(id), { concurrency: 2 }).run();

const names = users.map((u) => u.name);
console.log(names); // → ["user-1", "user-2", "user-3", "user-4", "user-5"]
```

<!-- @end -->

- `concurrency: 1` runs the items one after another. Omit it, or pass
  `"unbounded"`, to start every item at once like `all`.
- Any iterable works, and an empty one succeeds with `[]`. `items` is read
  each time the effect runs, and the next item is pulled only when a slot
  frees up, so an infinite iterable is fine under a `timeout`. A
  generator object is one-shot: a second run sees it empty. Pass an array or an
  object with a `[Symbol.iterator]` method to run the effect more than once.
- The first failure — a typed error, a defect, `f` throwing, or the iterator
  throwing — interrupts the in-flight effects, closes the iterator, and calls
  `f` for nothing else. Like `all`, the traversal then waits for the
  interrupted effects and fails as described in
  [Structured teardown](#structured-teardown), with the first failure and any
  non-interrupt failure raised during their teardown.
- Interrupting the combined effect — directly or through `timeout` / `race` —
  also closes the iterator, and waits for the in-flight effects the same way.
- `succeed(x)` results are collected without starting a fiber, and other
  children start without a scheduler hop. Children that suspend still pay a
  scheduler turn per refill round, so a small `concurrency` over many
  suspending items costs more per item than `all`.

To cap a list of effects you already have, map with the identity function:
`forEachPar(effects, (e) => e, { concurrency: 4 })`.

### Run a batch for its side effects

Use `forEachParDiscard` when the work is complete as soon as every item
has been processed. It returns `void` and skips allocating an array of
results. Calling `.asVoid()` after `forEachPar` would still build that array.

<!-- @embed packages/core/examples/07-concurrency.ts#discard-results -->

```ts
import { sleep, forEachParDiscard } from "@spilne/perfect-core";

const cache = new Map<number, string>();
const refresh = (id: number) => sleep(1).map(() => cache.set(id, `user-${id}`));

await forEachParDiscard([1, 2, 3, 4], refresh, { concurrency: 2 }).run();
console.log(cache.size); // → 4
```

<!-- @end -->

Both traversal functions default to unbounded concurrency. For a long
or infinite source, pass a finite limit and a lazy iterable. A failure
still stops new work and waits for in-flight cleanup. Writes that already
succeeded remain visible.

## CPU-heavy work — `WorkerPool`

Fibers share one JavaScript thread. That is fine for I/O, but a long
calculation blocks every other fiber. `WorkerPool` runs functions on worker
threads instead, so they use other CPU cores.

<!-- @embed packages/core/examples/17-runtime-utilities.ts#worker-pool -->

```ts
import { eff, WorkerPool } from "@spilne/perfect-core";

// The function is sent to the worker as source text, so it can only use its
// argument: no variables or imports from outside the function.
const fib = (n: number): number => {
  let [a, b] = [0, 1];
  for (let i = 0; i < n; i++) [a, b] = [b, a + b];
  return a;
};

const results = await eff(function* () {
  const pool = yield* WorkerPool.make(2); // omit the size to use one worker per CPU
  try {
    return yield* pool.parMap([10, 20, 30], fib);
  } finally {
    yield* pool.shutdown();
  }
})
  .orDie()
  .run();
console.log(results); // → [55, 6765, 832040]
```

<!-- @end -->

| API | What it does |
| --- | --- |
| `WorkerPool.make(size?, { tasksPerWorker? })` | start `size` workers (default: one per CPU) |
| `pool.execute(fn, arg)` | run `fn(arg)` on a worker |
| `pool.parMap(items, fn)` | run `fn` on every item, spread over the workers |
| `pool.shutdown()` | stop the workers; waiting tasks fail with `WorkerError` |

Things to know:

- **The function must stand alone.** It is sent as source text, so it can't
  use variables or imports from outside itself. Pass what it needs as the
  argument; the argument and result must be copyable to another thread
  (plain data, no functions or class instances).
- **A failing task fails with `WorkerError`.** If a worker thread crashes,
  the pool fails every later task instead of handing work to a dead worker.
- **Shut the pool down** when you're done, or the workers keep the process
  running.
- `tasksPerWorker` (default 2) is how many tasks one worker holds at a time.
  Raise it for many tiny tasks, where sending each task costs more than
  running it.

## Structured teardown

A failing `all`, `forEachPar`, or `forEachParDiscard` interrupts its remaining
children. A winning `race` interrupts the losers. `allSettled` collects child
failures and lets the other children finish. Interrupting the parent cancels
outstanding work in all these cases.

Each combinator waits for its children to finish cleanup before returning.
In the following example the parent releases its resources last.

```ts
import { all, ensuring, sync } from "@spilne/perfect-core";

// Interrupted, this logs "parent released" only after releaseA and releaseB
// have finished, even if they are asynchronous.
const program = ensuring(
  all([ensuring(taskA, releaseA), ensuring(taskB, releaseB)]),
  sync(() => console.log("parent released")),
);
```

The combinator's outcome:

| What happened | Outcome |
|---|---|
| every `all` or `forEachPar` child succeeded | the results, in input order |
| an `all` or `forEachPar` child failed (for `forEachPar` also `f` or the iterator throwing) | that failure |
| a `race` child settled first | its value or failure |
| the combinator was interrupted | the interrupt, joined with `Cause.both` to a child failure that had already stopped it, also if that failure was returned but not yet run |
| a child torn down in any of these cases failed with more than the interrupt (a finalizer died, say) | that failure is joined with `Cause.both` after the above |

A failure raised while a race loser is torn down fails the race even when its
winner succeeded, the same way a failing finalizer fails `ensuring`.

Waiting is the trade-off, as in ZIO and Effect: an uninterruptible child holds
up its combinator. `timeoutOption(uninterruptible(slow), 100)` returns only
once `slow` has finished, and a race loser blocked uninterruptibly on
something only the caller would provide never lets the race return. Keep
uninterruptible regions short, and move work that must outlive the
combinator into `forkDaemon`.

`fork` does not wait: a forked fiber is interrupted when its parent
completes, but the parent does not wait for it to finish.

## Daemons

`fork(eff)` ties the fiber to the parent scope — when the parent ends, the
fiber is interrupted. Use `forkDaemon(eff)` for long-running background work
that should outlive its spawning context.

```ts
import { forkDaemon, sleep, sync } from "@spilne/perfect-core";

// Background job — keeps running after the parent returns.
// sync(() => ...) logs when the effect runs; succeed(console.log(...))
// would log right away, while the effect is being built.
const fiber = await forkDaemon(
  sleep(60_000).flatMap(() => sync(() => console.log("tick"))),
).run();

// later: fiber.interrupt() to stop it
```

## Interruption

Fibers are interruptible by default. `uninterruptible(eff)` marks a region as
non-cancellable (use sparingly — only for cleanup that must complete).

```ts
import { uninterruptible } from "@spilne/perfect-core";

// This block runs to completion even if interrupted
const safe = uninterruptible(criticalCleanup);
```

Code that must wait interruptibly while the effect around it stays masked —
acquiring a lock, a permit, a connection — uses `uninterruptibleMask`.
`restore(eff)` gives `eff` back the interruptibility in effect where the mask
was entered: interruptible for an ordinary caller, still uninterruptible when
the same code runs from a finalizer. `interruptible(eff)` would force it
interruptible, and inside cleanup of an interrupted fiber that fails at once.

```ts
import { acquireRelease, uninterruptibleMask } from "@spilne/perfect-core";

// The wait can be cancelled; once the permit is granted, its release is
// registered before an interrupt can land.
const permit = uninterruptibleMask((restore) =>
  acquireRelease(restore(waitForPermit), () => releasePermit),
);
```

Interruption is cooperative. A fiber observes it when it is running in an
interruptible region, resumes from an async boundary, or walks its
continuation stack. Finalizers registered by `ensuring` / `scoped` still run
during interruption, error handlers do not (an interrupted fiber cannot
recover; see [Interruption and error handlers](./05-error-handling.md#interruption-and-error-handlers)),
and async waiters unregister their interrupt handles.
A callback that could not be unregistered — a promise that settles late, a
child that finishes after its parent was interrupted — is ignored, so it
cannot resume a cancelled fiber or cut its finalizers short.

A busy fiber pauses every 2048 steps (`DEFAULT_BUDGET`) to let other fibers
run. Even passing a value on to the next `.map` or `.flatMap` counts as a
step. If an interrupt arrives during that pause, the fiber sees it at its
next effect. If the fiber had already produced its final value, it simply
finishes: the interrupt came too late.

### Handoff to waiting fibers

`Queue`, `Semaphore` and `Pool` give an item, a permit or a resource straight
to the oldest fiber waiting for one. That fiber may be interrupted before it
gets to run, for example because its `take` just lost a race against a timer.
The runtime then hands the value back instead of dropping it:

| Primitive | Where a value given back goes |
|---|---|
| `Queue` (and `PubSub`, `SubscriptionRef`, `Stream.fromQueue`) | the next waiting taker, or the head of the queue |
| `Semaphore` | the semaphore, which serves its next waiter |
| `Pool` | the next waiter, or the idle list; after `shutdown()` it is released |
| `Stream.fromCallback` / `Stream.async` / `Stream.asyncChunks` | the next pull, or the head of the push buffer |

Every value is received once or given back once, never both. This also holds
when the waiter is uninterruptible (it keeps the value and sees the interrupt
afterwards) and when `scheduler.shutdown()` dropped its queued run (the value
is given back when the fiber is interrupted).

The guarantee ends where the waiting effect returns the value. An interrupt
that arrives after `take()` returned, before your code has used the value,
drops it like any other result. Use the value in the same step, as in
`queue.take().map(record)`, or inside `uninterruptible`. `Semaphore.withPermit`
and `Pool.use` already register their release in the step that receives the
permit or resource.

Three details follow from giving values back:

- Values given back to a queue go ahead of values never handed out, in the
  order they were first handed out, so the queue stays FIFO whatever order
  the takers are interrupted in.
- A value given back to a bounded queue goes in even when the queue is full,
  so `size` can briefly exceed the capacity, by at most the number of takers
  interrupted before they ran. Blocked offers wait until it is below the
  capacity again.
- A blocked `offer` is admitted when a `take` makes room. If that offer is
  interrupted before it runs, its value stays in the queue although the offer
  fails with the interrupt.

Your own `async` primitives get the same behavior by passing a second argument
to `resume`. `onDiscard` runs exactly once if the fiber does not run the value:

```ts
import { async, succeed } from "@spilne/perfect-core";

const takeSlot = async<number>((resume) => {
  const slot = slots.pop()!;
  resume(succeed(slot), () => slots.push(slot));
});
```

## Fiber status and supervision

### Find a blocked worker

When a batch stalls, start a monitor **before** starting the work. The
snapshot below shows a parent waiting on `all` and two children waiting
on the same signal.

<!-- @embed packages/core/examples/19-debugging-and-stm.ts#inspect-waits -->

```ts
import { all, FiberDiagnostics, Deferred, awaitFiber } from "@spilne/perfect-core";

const signal = await Deferred.make<void>().run();
const monitor = FiberDiagnostics.start();
const worker = all([signal.await, signal.await]).runFiber();
try {
  await new Promise((resolve) => setTimeout(resolve, 0));
  const blocked = monitor.snapshot().filter((row) => row.wait === "Deferred.await");
  console.log(blocked.length); // → 2
  console.log(monitor.dump().includes("on Deferred.await")); // → true
} finally {
  await signal.succeed(undefined).run();
  await awaitFiber(worker).run();
  monitor.stop();
}
```

<!-- @end -->

`dump()` prints a tree. `snapshot()` returns rows with stable IDs for this
monitor, `parentId`, `status`, `childCount`, `ageMs`, `wait`, `waitMs`,
`interrupted` and `interruptible`. Times use the process monotonic clock.
A `masked` fiber is currently running with interruption disabled.
`scopeFinalizers` counts pending releases in the innermost active scope.
A count that grows on a long-lived worker can point to resources held
longer than intended. Check whether each iteration needs its own scope.

The monitor sees fibers started through the runtime's supervision hooks
across the process. Completed fibers disappear. Detached workers appear as
roots. A long wait can be intentional, so compare snapshots over time.
Built-in waits name operations such as `Queue.take`, `sleep`, `join` and
`STM.retry`. Label your own waits with `async(register, "inventory reply")`.
Use a short label without customer data.

Call `.stop()` in a `finally` block or use `using monitor = FiberDiagnostics.start()`
in environments with explicit resource management. Stopping the monitor
releases its references without interrupting the work.

### Observe individual lifecycle events

```ts
import { addFiberSupervisor, sleep } from "@spilne/perfect-core";

const stop = addFiberSupervisor({
  onStart: (fiber) => console.log("start", fiber.status),
  onFork: (_parent, child) => console.log("fork", child.snapshot()),
  onInterrupt: (fiber) => console.log("interrupt", fiber.childCount),
  onEnd: (fiber, result) => console.log("end", fiber.status, result.ok),
});

const fiber = await sleep(1_000).forkDaemon().run();
console.log(fiber.snapshot());
fiber.interrupt();
stop();
```

Available fiber diagnostics:

| API / concept | Behavior |
|---|---|
| `fiber.status` | `"ready"`, `"running"`, `"suspended"`, or `"done"` |
| `fiber.interrupted` | before completion: an interrupt is pending or has been delivered; once done: the result's cause contains an `Interrupt` (`Exit.isInterrupted` is stricter: every leaf must be one) |
| `fiber.childCount` | number of structured children currently owned |
| `fiber.snapshot()` | stable `{ status, interrupted, childCount }` object |
| `fiber.childrenSnapshot()` | copy of currently owned child fibers |
| `addFiberSupervisor(hooks)` | observe fiber start/fork/interrupt/end events |

## Actors

An actor owns its state on a fiber of its own, and changes it only by
handling messages, one at a time. Many fibers can send to it at once, and
the state needs no locks. `tell` drops a message in the mailbox; `ask`
sends one carrying a `reply` and waits for the answer.

<!-- @embed packages/core/examples/07-concurrency.ts#actor -->

```ts
import { succeed, all, eff, fail, Actor, type Eff, type Reply, type Throws } from "@spilne/perfect-core";

// An account as an actor: its balance belongs to one fiber and changes only
// through messages, handled one at a time, so it needs no locks.
type AccountMessage =
  | { readonly type: "deposit"; readonly amount: number }
  | { readonly type: "withdraw"; readonly amount: number; readonly reply: Reply<number> }
  | { readonly type: "balance"; readonly reply: Reply<number> };

const account = {
  initial: 0,
  receive: (balance: number, message: AccountMessage): Eff<number, Throws<string>> => {
    switch (message.type) {
      case "deposit":
        return succeed(balance + message.amount);
      case "withdraw":
        // A failure leaves the balance as it was and fails this ask.
        return message.amount > balance
          ? fail("insufficient funds")
          : message.reply(balance - message.amount).map(() => balance - message.amount);
      case "balance":
        return message.reply(balance).map(() => balance);
    }
  },
};

const outcome = await eff(function* () {
  const acme = yield* Actor.make(account);
  // A hundred deposits at the same time: none of them is lost.
  yield* all(Array.from({ length: 100 }, () => acme.tell({ type: "deposit", amount: 1 })));
  const left = yield* acme.ask<number>((reply) => ({ type: "withdraw", amount: 30, reply }));
  const refused = yield* acme
    .ask<number>((reply) => ({ type: "withdraw", amount: 500, reply }))
    .either();
  return { left, refused: refused._tag };
})
  .orDie()
  .run();
console.log(outcome); // → { left: 70, refused: "Left" }
```

<!-- @end -->

- **Failures:** when handling a message fails with a typed error, the state
  stays as it was, an `ask` for that message fails with the error, and the
  actor goes on. A defect (a bug) stops the actor; its `ask`, the messages
  still waiting and later ones fail with `ActorStopped`.
- **Lifetime:** an actor stops when the scope that made it ends (the end of
  the program, unless you end it sooner), or with `actor.stop`.
- **Mailbox:** unbounded unless `mailboxSize`; with it, `tell` waits while
  the mailbox is full.

`Entities` runs one actor per key: made on its first message, stopped after
`idleMs` without messages (its state goes with it). Each key's messages are
handled in order, and different keys at the same time.

<!-- @embed packages/core/examples/07-concurrency.ts#entities -->

```ts
import { eff, Entities, type Reply } from "@spilne/perfect-core";

// One actor per key, made on its first message: each account's messages are
// handled in order, different accounts at the same time.
const balances = await eff(function* () {
  const accounts = yield* Entities.make({ behavior: () => account, idleMs: 60_000 });
  yield* accounts.tell("ann", { type: "deposit", amount: 50 });
  yield* accounts.tell("bob", { type: "deposit", amount: 20 });
  return {
    ann: yield* accounts.ask("ann", (reply: Reply<number>) => ({ type: "balance", reply })),
    bob: yield* accounts.ask("bob", (reply: Reply<number>) => ({ type: "balance", reply })),
  };
})
  .orDie()
  .run();
console.log(balances); // → { ann: 50, bob: 20 }
```

<!-- @end -->

An entity is made when its first message comes, so its behavior can't
need services; provide them inside `receive`.

## API summary

| API / concept | Behavior |
|---|---|
| `fork(eff)` | spawn a fiber, scoped to parent |
| `forkDaemon(eff)` | spawn an unscoped fiber |
| `join(fiber)` | await fiber result; re-raises its failure as it was |
| `interrupt(fiber)` | cancel a fiber |
| `awaitFiber(fiber)` | await Exit (never throws) |
| `race(effects[])` / `a.race(b)` | first to settle wins, success or failure; losers are interrupted and awaited |
| `raceSuccess(effects[])` | first to **succeed** wins; fails only when all fail |
| `allSettled(tasks)` | collect a typed `Exit` per tuple position or record key |
| `raceEither([a, b])` / `a.raceEither(b)` | returns `Either<A, B>` |
| `all(effects[])` | parallel + collect tuple |
| `all({ a, b })` | parallel + collect record |
| `forEachPar(items, f, { concurrency })` | map items to effects, at most N in flight, results in order |
| `forEachParDiscard(items, f, { concurrency })` | run the same traversal without storing results |
| `a.zip(b)` / `a.zipWith(b, f)` | run `a` then `b`, and pair (or combine) the results |
| `a.parZip(b)` / `a.parZipWith(b, f)` | the same, but `a` and `b` run at the same time |
| `validate(effects[])` | like `all`, but runs every effect to the end and fails with all the errors, not just the first |
| `hedged(eff, { replicas, staggerMs })` | start `eff`, and another copy every `staggerMs` if none has succeeded yet; the first success wins and the rest are interrupted |
| `timeout(eff, ms, () => err)` / `eff.timeout(ms, () => err)` | fail with your typed `err` if `eff` takes longer than `ms` (`timeoutFail` is the same) |
| `timeoutOption(eff, ms)` | `undefined` instead of failing when time runs out |
| `uninterruptible(eff)` | block interruption |
| `uninterruptibleMask((restore) => eff)` | block interruption; `restore` reinstates the caller's interruptibility |
| `interruptible(eff)` | restore interruptibility |
| `yieldNow` | give other fibers a turn |
| `addFiberSupervisor(hooks)` | attach diagnostic fiber lifecycle hooks |
| `WorkerPool.make(size?)` | run CPU-heavy functions on worker threads (see above) |

## Pitfalls

- **`fork` doesn't auto-`join`.** If you want the value, you have to join.
- **`race` takes an array** — `race([a, b])`, not `race(a, b)`.
- **`forEachPar` is unbounded by default.** Pass `concurrency` when the
  mapper hits a shared resource (a database pool, a rate-limited API).
- **Daemons leak if you don't track them.** Hold onto the `Fiber` if you
  might need to cancel it.
- **Supervisors are diagnostic hooks.** They should not contain application
  logic; exceptions thrown by hooks are ignored so supervision cannot perturb
  runtime semantics.

## Next

- [Resources and scopes](./07-resources-and-scopes.md)
- [Streams](./09-streams.md)
