# Resources and Scopes

An upload opens a file, then the connection fails. Who closes the file?

For one operation, a `try/finally` block works well. When several steps
open resources, register each cleanup as soon as its resource is ready.
If any later step fails, the scope releases what you already opened.

## acquireRelease

The mock records the file’s lifetime. Change `fail("Connection refused")`
to `succeed("Uploaded")`. The status changes and the file still closes.

<!-- @embed packages/core/examples/08-resources.ts#acquire-release -->

```ts
import { succeed, fail, sync, acquireRelease, scoped } from "@spilne/perfect-core";

const events: string[] = [];
const openFile = sync(() => {
  events.push("File opened");
  return { close: () => events.push("File closed") };
});

const upload = openFile
  .acquireRelease((file) => sync(() => file.close()))
  .flatMap(() => fail("Connection refused"))
  .scoped();

const status = await upload.catch((reason) => succeed(reason)).run();
console.log(status); // → "Connection refused"
console.log(events); // → ["File opened", "File closed"]
```

<!-- @end -->

`scoped(eff)` defines the scope boundary. When the scope ends,
the most recently opened resource closes first. For a single resource,
`.use(...)` combines the work and the scope in one call.

## When you need a scope, and `use`

Every fiber has a scope of its own, which ends with the fiber. A program
run with `run` doesn't need a `scoped(...)` around it: what it acquires is
released, in reverse order, before `run` returns, also when it fails. A
connection handler or any forked fiber is the same: its resources go when
the fiber does.

You need a scope only to release something **sooner**, before the fiber
ends: a connection per request, a file per job. `resource.use(f)` is the
short form: it acquires the resource, runs `f` with it, and releases it as
soon as `f` is done.

```ts
import { Tcp } from "@spilne/perfect-net";

// Each report gets its own connection, closed as soon as it is sent.
const send = (report: Report) =>
  Tcp.connect(address, { codec }).use((connection) => connection.send(report));
```

`resource.use(f)` is `scoped(resource.flatMap(f))`; a function form,
`use(resource, f)`, is exported too.

## Release on failure

The upload above recovers outside the scope. By the time its `.catch()`
handler runs, the file is already closed. If the recovery needs to read
the file, put it inside the scope. The [complete example](../packages/core/examples/08-resources.ts)
also shows how to express cleanup with a generator.

## ensuring — try/finally for effects

When you don't have an acquire/release pair, just want a finalizer:

<!-- @embed packages/core/examples/08-resources.ts#ensuring -->

```ts
import { succeed, sync } from "@spilne/perfect-core";

// .ensuring(finalizer) — fluent try/finally for any effect.
let cleanedUp = false;
const tracked = succeed("done").ensuring(
  sync(() => {
    cleanedUp = true;
  }),
);

console.log(await tracked.run()); // → "done"
console.log(cleanedUp); // → true
```

<!-- @end -->

## Nesting

A report opens a file and then a connection. Close the connection
first so it can finish sending before the file goes away.

```ts
import { sync } from "@spilne/perfect-core";

const closed: string[] = [];
const open = (name: string) =>
  sync(() => name).acquireRelease(resource => sync(() => { closed.push(resource); }));

await open("file").zip(open("connection")).scoped().run();
console.log(closed); // ["connection", "file"]
```

## Finalizer failures

Finalizer failures are not swallowed. Perfect preserves them in the `Cause`
tree so diagnostics are deterministic:

| body result | finalizer result | final outcome |
|---|---|---|
| success | success | original success |
| success | failure/defect | finalizer failure |
| failure | success | original failure |
| failure | failure/defect | `Cause.Then(bodyCause, finalizerCause)` |

That means `runExit` can distinguish "the program failed" from "the program
failed, then cleanup also failed":

```ts
import { Cause, die, fail, runExit } from "@spilne/perfect-core";

const exit = await fail("body")
  .ensuring(die("release"))
  .runExit();

if (exit._tag === "Failure") {
  console.log(Cause.pretty(exit.cause));
  // → (Fail(body) ; Die(release))
}
```

`scoped(acquireRelease(...))` follows the same rule when a scope closes, and so
does a release registered without `scoped`, which runs when the fiber
completes.

Parallel children release first. `all`, `race`, `forEachPar`, `timeoutOption`
and the other combinators built on them wait for their children's finalizers before they
return, so a finalizer or scope around them runs after those finalizers have
finished. A child's finalizer failure joins the combinator's outcome with
`Cause.both` (see
[Structured teardown](./06-concurrency.md#structured-teardown)).

An interrupt adds `Interrupt` to the outcome. An interrupt that arrives while
a finalizer runs waits for it: interrupting `succeed(1).ensuring(release)`
while `release` fails with `e` ends as `(Fail(e) ; Interrupt)`, and while
`release` succeeds as `Interrupt`. A release in `scoped` or in the fiber's own
scope ends the same way. Error handlers
around an interrupted effect don't run (see
[Interruption and error handlers](./05-error-handling.md#interruption-and-error-handlers)),
so they can neither swallow the interrupt nor hide the finalizer failure.

## Scoped layers

Layers can register finalizers via `acquireRelease` — they fire when the
program built with `.with(layer)` ends. See
[Services and Layers](./04-services-and-layers.md#resources).

## `using` and `await using`

Resources and TypeScript's `using` declarations work together both ways.

`runDisposable(eff)` runs a scoped effect and keeps its scope open until
the result is disposed. In plain async code, `await using` releases its
resources when the block ends:

```ts
import { runDisposable } from "@spilne/perfect-core";

await using db = await runDisposable(openDatabase); // an acquireRelease
await db.value.query("select 1");
// released here, also when the block throws
```

It rejects, with nothing left open, if the effect fails. Disposing rejects
if a release fails. Like `run`, it takes `{ signal }`: aborting closes the
scope early.

`acquireDisposable(eff)` goes the other way. It takes an object that has
`[Symbol.asyncDispose]` or `[Symbol.dispose]` (a file handle, a
`DisposableStack`, a library client) and makes it a resource of the
surrounding scope:

```ts
import { open } from "node:fs/promises";
import { acquireDisposable, tryPromise } from "@spilne/perfect-core";

const file = acquireDisposable(tryPromise(() => open("package.json"), String));
const size = file.use(handle => tryPromise(() => handle.stat(), String));
console.log((await size.orDie().run()).size);
```

## API summary

| API / concept | Behavior |
|---|---|
| `acquireRelease(acquire, release)` | pair acquire effect + release function |
| `scoped(eff)` | define scope boundary; finalizers fire on exit |
| `resource.use(f)` | acquire, run `f`, release right after (`scoped(resource.flatMap(f))`) |
| `ensuring(eff, finalizer)` | always-run finalizer (no acquire pair) |
| `onExit(eff, handler)` | finalizer that receives the Exit; the original outcome propagates |
| `runDisposable(eff)` | run a scoped effect, keep it open until disposed (`await using`) |
| `acquireDisposable(eff)` | a `Disposable` / `AsyncDisposable` as a resource of the scope |

## Pitfalls

- **Use `scoped` to choose the release boundary.** Without an explicit scope,
  the runtime registers release in a fiber-level scope and runs it when that
  fiber completes. An explicit scope can release resources earlier.
- **An acquire that waits needs `uninterruptibleMask`.** Wrap it so the wait
  can be cancelled with `restore(...)` while the release is still registered
  atomically once the resource is granted; `interruptible(...)` would fail at
  once when the acquire runs from cleanup of an interrupted fiber.
- **Release runs are uninterruptible.** If your release effect is slow, it
  will block scope exit. Make releases fast.
- **Release failures are visible.** Inspect them with `runExit` or `onExit`
  when cleanup failure is operationally meaningful. An interrupted fiber skips
  error handlers, so a plain `.catchAllCause` never sees the release failure of
  an interrupted fiber. `onExit` does, and so does a handler inside an
  uninterruptible region:
  `uninterruptibleMask((restore) => restore(eff).catchAllCause(handler))`. See
  [Interruption and error handlers](./05-error-handling.md#interruption-and-error-handlers).
- **`ensuring` doesn't acquire — just finalizes.** Use `acquireRelease` if
  you need acquire-then-release semantics.
- **Permits and pooled resources come back on interrupt.** `Semaphore.withPermit`
  and `Pool.use` return what they hold on success, failure and interrupt, also
  when the interrupt lands between the grant and the start of the body. See
  [Handoff to waiting fibers](./06-concurrency.md#handoff-to-waiting-fibers).
- **Cleanup belongs in finalizers, not error handlers.** An interrupted fiber
  skips `.catchAllCause`, `.tapErrorCause` and every other handler; `ensuring`,
  `acquireRelease` and `onExit` still run.

## Next

- [Retry and Schedule](./08-retry-and-schedule.md)
- [Streams](./09-streams.md)
