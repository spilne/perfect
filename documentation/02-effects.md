# Effects

If you already have a promise, awaiting it twice gives you the same
outcome. A retry needs a way to start the work again. With plain promises,
that means calling a function that creates a new promise.

An effect describes work. Building it leaves the work pending. Calling
`.run()` starts it. Run the same effect twice and the work happens twice.

```ts
import { sync } from "@spilne/perfect-core";

let visits = 0;
const visit = sync(() => ++visits);

console.log(visits);           // 0
console.log(await visit.run()); // 1
console.log(await visit.run()); // 2
```

## The shape

Hover over an effect in your editor. In `Eff<A, S>`, `A` is the result on
success. `S` tracks what remains, including possible failures and required services.

- `Eff<number, never>` — produces a number with no typed failures or service requirements; it may still perform side effects or encounter defects
- `Eff<User, Throws<NotFound>>` — produces a User, may fail with NotFound
- `Eff<Db, Needs<Config, "Config">>` — needs the named Config service to produce a Db

## Constructors

| API / concept | Behavior |
|---|---|
| `succeed(a)` | wrap a pure value as `Eff<A, never>` |
| `sync(() => a)` | run a synchronous side-effect |
| `fail(e)` | typed failure, `Eff<never, Throws<E>>` |
| `die(e)` | unrecoverable defect (a bug); not in the typed channel |
| `async(register)` | bridge a callback-based async API |
| `tryPromise(() => p, (e) => err)` | bridge a Promise; `onReject` turns the rejection into your typed error |
| `tryPromise((signal) => p, (e) => err)` | the same, and `signal` aborts when the effect is interrupted |
| `sleep(ms)` | suspend for `ms` according to the Clock service |

```ts
import { succeed, fail, sync, tryPromise } from "@spilne/perfect-core";

const a = succeed(42);                              // Eff<number, never>
const b = sync(() => Date.now());                   // Eff<number, never>
const c = fail("nope");                             // Eff<never, Throws<string>>
const d = tryPromise(() => fetch("/api/users"), (e) => e); // Eff<Response, Throws<unknown>>

// Interrupting e (a timeout, a lost race) cancels the request.
const e = tryPromise((signal) => fetch("/api/users", { signal }), (e) => e);
```

## Running

| Runner | When to use |
|---|---|
| `app.runSync()` | synchronous-only programs (throws if the effect suspends) |
| `app.run()` | returns `Promise<A>`, rejects with squashed cause on failure |
| `app.runExit()` | returns `Promise<Exit<unknown, A>>` — preserves the full failure cause; you switch on the exit |
| `app.runFiber()` | returns a `Fiber` you can join, interrupt, race externally |

Use `app.runExit()` when you need to inspect the failure structure (typed error,
defect, interrupt) instead of catching squashed exceptions.

`app.run()` and `app.runExit()` take `{ signal }`: aborting the signal interrupts the
effect, and its finalizers run. `run` then rejects with an `Error`
"Interrupted", and `runExit` returns a failure whose cause is `Interrupt`.
This connects an effect to whatever already cancels work with an
AbortSignal, such as a request handler:

```ts
// Stop the work when the client goes away.
const report = await buildReport(id).run({ signal: request.signal });
```

## Effect tags

The `S` channel is a union of opaque marker types — Perfect peels them off as
you handle them.

```ts
import { fail, provide, service, succeed } from "@spilne/perfect-core";

interface User { name: string }
interface Db { user: User }
type NotFound = { _tag: "NotFound" };
const Db = service<Db>()("Db");

const fetchUser = (id: number) => Db.get.flatMap((db) =>
  id === 1 ? succeed(db.user) : fail<NotFound>({ _tag: "NotFound" }),
);

// Handle the typed failure; Needs<Db, "Db"> remains.
const safe = fetchUser(1).catch(() => succeed({ name: "anonymous" }));
// Supply the named dependency; the result is Eff<User, never>.
const wired = provide(safe, Db, { user: { name: "Ada" } });
await wired.run();
```

Calling `run` on an effect that still has unhandled `Throws` or `Needs`
shows a TypeScript error pointing at the unhandled tags.

## Transactions

A shopper orders a mug and some tea. The mug is available, but the tea is
sold out. The first reservation must roll back when the second fails.
Use `Transactor.memory()` to exercise that rule without a database.

This example uses a JavaScript generator to keep the reservations in
order. Read `yield* reserve("mug")` as “reserve the mug before moving on”.
If either step fails, the transaction rolls back. See the
[syntax guide](./03-syntax.md) for the equivalent way to chain steps.

<!-- @embed packages/core/examples/18-storefront.ts#reserve-stock -->

```ts
import { eff, fail, succeed, Transactor } from "@spilne/perfect-core";

const { transactor, table } = Transactor.memory();
const stock = table<number>("stock");
await transactor.transact(stock.set("mug", 5)).run();

const reserve = (sku: string) =>
  eff(function* () {
    const available = (yield* stock.get(sku)) ?? 0;
    if (available === 0) return yield* fail({ _tag: "SoldOut" as const, sku });
    yield* stock.set(sku, available - 1);
  });

const checkout = transactor.transact(function* () {
  yield* reserve("mug");
  yield* reserve("tea");
  return "confirmed";
});

const message = await checkout.catchTag("SoldOut", ({ sku }) => succeed(`Sold out: ${sku}`)).run();
console.log(message); // → "Sold out: tea"
console.log(stock.snapshot().get("mug")); // → 5
```

<!-- @end -->

The final count is still five. The placement of `.catchTag` matters here.
The failure leaves the transaction before the handler turns it into a
message. Recovering **inside** the transaction would let the body succeed
and commit the mug reservation.

| Expression | What TypeScript tracks |
| --- | --- |
| `stock.get("mug")` | `Tx<"memory", MemoryTxHandle>` requires an open transaction. |
| `reserve("mug")` | The same transaction requirement plus a possible `SoldOut` failure. |
| `transactor.transact(...)` | Supplies the handle, preserves typed errors and records `Commits<"memory">`. |
| `checkout.catchTag("SoldOut", ...)` | Only the commit marker remains. `.run()` accepts it. |

Use a distinct `kind` for each independent resource. The commit marker lets
TypeScript reject a transaction that tries to commit a different resource,
even when the inner call already supplied its own handle. Nesting the same
transactor joins the open transaction without creating a savepoint.

Only writes through the transaction participate in rollback. For email or
other external work, [enqueue an event in the same PostgreSQL transaction](./17-distributed-backends.md#postgresql-transactions)
and let a worker deliver it after commit.

## Pure values, side effects, and laziness

`succeed(v)` stores an already-evaluated value: `succeed(doWork())` calls
`doWork()` immediately. Use `sync(() => doWork())` to defer that work.
`sync(() => v)` runs the lambda each
time the effect is executed. The runtime guarantees the lambda fires inside
the fiber, so any thrown exception becomes a defect (`Cause.Die`).

```ts
import { sync } from "@spilne/perfect-core";

const lazy = sync(() => Math.random());

// Two runs → two different values
lazy.runSync(); // e.g. 0.42
lazy.runSync(); // e.g. 0.91
```

## Pitfalls

- **Don't `await` a Promise inside `sync`.** Use `tryPromise` to bridge.
- **`runSync` requires synchronous completion.** Use `run` for programs that
  wait on timers, I/O, or asynchronous callbacks.
- **Throwing inside a `sync` body is a defect, not a typed failure.** Use
  `fail()` for expected, recoverable errors. See [error handling](./05-error-handling.md).

## Next

- [Syntax — three styles compared](./03-syntax.md)
- [Services and Layers](./04-services-and-layers.md)
