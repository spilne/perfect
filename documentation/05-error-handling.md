# Error handling

A missing shipping rate can produce a message for the customer. A broken
invariant needs investigation. A disconnected client may no longer need
the quote. Give each case a different path.

| Situation | How it appears | What to do |
| --- | --- | --- |
| Expected business outcome | `fail(error)` adds `Throws<E>` | Recover from one case with `.catchTag`. Let other typed failures reach the caller. |
| Unexpected exception | A throw inside `sync` becomes `Cause.Die` | Inspect the cause with `.runExit()` and fix the underlying defect. |
| Work was cancelled | `Cause.Interrupt` | Let scoped cleanup run. Ordinary `.catch` leaves cancellation intact. |

A missing profile and a private profile both prevent a lookup. The page
needs a different message for each.

## Tagged errors with `.catchTag`

A rejected promise can carry any value. Here the return type lists the
two expected failures. Try deleting the `Forbidden` handler. The compiler
flags the calls to `runSync()` until you handle the missing case.
Inside the `NotFound` handler, TypeScript knows the error has an `id`.

<!-- @embed packages/core/examples/06-error-handling.ts#catch-tag -->

```ts
import { succeed, fail, type Eff, type Throws } from "@spilne/perfect-core";

type LookupError = { _tag: "NotFound"; id: number } | { _tag: "Forbidden" };

function lookup(id: number): Eff<string, Throws<LookupError>> {
  if (id === 1) return succeed("Alice");
  if (id === 2) return fail({ _tag: "Forbidden" });
  return fail({ _tag: "NotFound", id });
}

const displayName = (id: number) =>
  lookup(id)
    .catchTag("NotFound", (error) => succeed(`Missing user ${error.id}`))
    .catchTag("Forbidden", () => succeed("Private profile"));

console.log(displayName(1).runSync()); // → "Alice"
console.log(displayName(2).runSync()); // → "Private profile"
console.log(displayName(99).runSync()); // → "Missing user 99"
```

<!-- @end -->

After all error tags are handled, the error requirement is removed. Other
requirements, such as named services, remain. This does not rule out defects
or interruption.

### Declaring errors with `TaggedError`

Writing `{ _tag: "NotFound", id }` by hand works, but `TaggedError` gives you
a real `Error` class (with a message and a stack trace) that already has the
`_tag`. Note the extra `()` at the end of the class line.

```ts
import { TaggedError, fail, succeed, type Eff, type Throws } from "@spilne/perfect-core";

class NotFound extends TaggedError("NotFound")<{ id: number }>() {}
class Forbidden extends TaggedError("Forbidden")() {}

const lookup = (id: number): Eff<string, Throws<NotFound | Forbidden>> =>
  id === 1 ? succeed("alice") : id === 2 ? fail(new Forbidden({})) : fail(new NotFound({ id }));

// .catchTags handles several tags at once, like chaining .catchTag calls.
const safe = lookup(99).catchTags({
  NotFound: (e) => succeed(`(missing ${e.id})`),
  Forbidden: () => succeed("(no access)"),
});

console.log(safe.runSync()); // → "(missing 99)"
```

## Typed failures with `.catch`

Use `.catch` when every typed failure has the same recovery.
If a document has no title, show “Untitled”. Once you supply that fallback,
the effect can return a string without asking its caller to handle the failure.

<!-- @embed packages/core/examples/06-error-handling.ts#catch-typed -->

```ts
import { succeed, fail } from "@spilne/perfect-core";

const title = fail("Missing title").catch(() => succeed("Untitled"));

console.log(title.runSync()); // → "Untitled"
```

<!-- @end -->

## Full causes with `.catchAllCause`

If you need to see defects too, use `.catchAllCause`. It also sees an
`Interrupt` that reaches this fiber as a failure from elsewhere — a child fiber
that was cancelled, say — but not this fiber's own interruption: an
interrupted fiber skips it (see
[Interruption and error handlers](#interruption-and-error-handlers)). Use
`onExit` to observe that:

<!-- @embed packages/core/examples/06-error-handling.ts#catch-cause -->

```ts
import { succeed, fail } from "@spilne/perfect-core";

// .catchAllCause — see the full Cause (Fail | Die | Interrupt | composites).
const wild = fail("boom").catchAllCause((cause) => succeed(`cause: ${cause._tag}`));

console.log(wild.runSync()); // → "cause: Fail"
```

<!-- @end -->

`Cause` is one of:

| API / concept | Behavior |
|---|---|
| `Cause.Fail` | typed failure (`fail(e)`) |
| `Cause.Die` | defect (uncaught throw, `die(e)`) |
| `Cause.Interrupt` | fiber was cancelled |
| `Cause.Both` | parallel branches both failed |
| `Cause.Then` | sequential failure: error then finalizer error |

## Observe without handling

`.tapError(f)` runs a side-effect on failure but re-fails:

<!-- @embed packages/core/examples/06-error-handling.ts#tap-error -->

```ts
import { succeed, fail, sync } from "@spilne/perfect-core";

// .tapError — observe a typed failure without handling it (re-fails).
let observedError: string | null = null;
const observed = fail("bad")
  .tapError((e) =>
    sync(() => {
      observedError = e;
    }),
  )
  .catch(() => succeed("ok"));

console.log(observed.runSync()); // → "ok"
console.log(observedError); // → "bad"
```

<!-- @end -->

## Fallback with `.orElse`

<!-- @embed packages/core/examples/06-error-handling.ts#orelse -->

```ts
import { succeed, fail } from "@spilne/perfect-core";

// .orElse — if this effect fails, run another.
const fallback = fail("first").orElse(() => succeed("second"));
console.log(await fallback.run()); // → "second"
```

<!-- @end -->

## Interruption and error handlers

Once a fiber is interrupted it cannot recover. Every error handler above the
interruption point is bypassed — `.catch`, `.catchTag`, `.orElse`, `.either`,
`.option`, `.mapError`, `.tapError`, `.catchAllCause`, `.tapErrorCause`,
`.exit()`, `.orDie()` and `retry` alike — so no handler can swallow the
interrupt and resume normal work. Finalizers still run: `ensuring`,
`acquireRelease` releases and `onExit` handlers. Handlers inside an
uninterruptible region, which includes code running inside a finalizer, work
as usual, but the interrupt is raised again when the region ends.

What the final `Cause` keeps:

| situation | cause |
|---|---|
| interrupted while running | `Interrupt` |
| a typed failure or defect is raised before the interrupt lands, and no handler above it is bypassed | the failure, then the interrupt, e.g. `(Fail(e) ; Interrupt)` |
| interrupted, then a finalizer fails with `e` | the interrupt, then the finalizer failure: `(Interrupt ; Fail(e))` |
| interruption skips a retry | no new attempt runs and any cleanup failure stays in the cause |
| a handler that would have consumed or mapped a typed failure is bypassed | the typed failure is dropped; defects stay |

Some details that matter when you read a cause:

- **A failure counts once it is on its way.** If an async callback already
  resumed the fiber with a failure and the interrupt lands right after, the
  failure is kept: `(Die(d) ; Interrupt)`.
- **`all` and `race` give the same answer either way.** When they already
  returned a child's failure, the cause is `(Interrupt & Die(d))` whether the
  interrupt lands before or after (see
  [Structured teardown](./06-concurrency.md#structured-teardown)).
- **A typed failure is dropped only when a handler was skipped.** If the
  interrupt skipped a handler that would have caught or changed the failure,
  the failure is dropped. That way an interrupted effect never surfaces an
  error that its type says was already handled.
- **What you see when it is kept:** `run()` rejects with it
  (`Cause.squash` picks typed failures first, then defects, then
  interruption), and `runSafe` returns it as `error`. `Exit.isInterrupted`
  is `false` for a cause that holds anything besides interrupts.

Put cleanup that must also run on interruption in `ensuring`, `acquireRelease`
or `onExit`, not in `.catchAllCause`.

## Choose a runner

Provide services before running the program. Use `.run()` or `.runSync()`
after handling typed failures. Use `.runExit()` when you need the cause
tree, including defects and interruption. To return typed failures as
data at an application boundary, let `runSafe` infer the error.

```ts
import { fail, runSafe, succeed } from "@spilne/perfect-core";

const parse = (id: string) => id ? succeed(id) : fail("missing-id" as const);
const result = await runSafe(parse(""));
// result.error has type "missing-id" | null
```

By default defects and interrupts reject the promise. Passing
`{ catchDefects: true }` widens the error to `unknown`.

## Defects vs failures — when to use `fail` vs `throw`

| Use `fail(e)` when… | Use `throw` (defect) when… |
|---|---|
| The error is a normal outcome (network down, not found) | The error indicates a bug |
| You want callers to handle it via `.catch` | You want it to surface as a crash |
| You want `retry` to retry it | You don't want `retry` to retry it |

`retry` only retries `Throws<E>` failures by default. Defects don't retry —
use `.retryAllBy(...)` or a `Retry.recurs(3).whenCause(...)` policy to opt in.

## API summary

| API / concept | Behavior |
|---|---|
| `.catch(f)` | handle any typed failure |
| `.catchTag(tag, f)` | handle one discriminated variant |
| `.catchAllCause(f)` | handle the full Cause |
| `.orElse(() => alt)` | run an alternative on any typed failure |
| `.tapError(f)` | observe failure, re-fail |
| `.option()` | turn `Eff<A, Throws<E>>` into `Eff<A | undefined, never>` |
| `.either()` | turn `Eff<A, Throws<E>>` into `Eff<Either<E, A>, never>` |
| `.rethrow()` | inverse of `.either()` / `.exit()`: a `Left` or `Failure` becomes the error again |
| `.mapError(f)` | transform the error type |
| `.catchTags({ Tag: f, ... })` | handle several tagged variants at once |
| `.matchTag(tag, onMatch, onElse)` | one handler for the tag, another for every other error |
| `.catchSome(f)` | handle some errors: return `undefined` from `f` to keep the error |
| `.redeem(onError, onSuccess)` | turn both outcomes into a plain value |
| `.redeemWith(onError, onSuccess)` | same, but both functions return effects |
| `.tapBoth(onError, onSuccess)` | observe either outcome without changing it |
| `.tapDefect(f)` | observe defects only (thrown bugs), then re-raise |
| `.mapErrorCause(f)` | rewrite the whole `Cause`, not just typed errors |
| `.orDie()` | turn typed failures into defects, removing them from the type |
| `.exit()` | turn any outcome into an `Exit` value that never fails |
| `failCause(cause)` | fail with a full `Cause` you built yourself |

## Pitfalls

- **`throw` in a `sync` body becomes a defect.** It's not catchable with
  `.catch`. Use `fail()` for expected errors.
- **Squashed errors lose structure.** When `run()` rejects, the rejection is
  a single value (the squashed cause). Use `runExit()` if you need the
  full `Cause` tree.

## Next

- [Concurrency](./06-concurrency.md)
- [Retry and schedule](./08-retry-and-schedule.md)
