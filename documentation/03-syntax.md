# Syntax — three styles, same machinery

For a single lookup followed by formatting, chain `.map`. For a checkout
that reads a cart, checks stock and builds an order from both results,
use `eff(function* () { ... })` and name each value with `yield*`. You can
call a chained effect from a generator and return either style from a service.

Each native bind resumes on the current fiber. Long synchronous chains
still yield to the scheduler so another fiber can request cancellation.
Use `yield* fail(error)` for expected failures. Throwing a new exception
from the generator body produces a defect. A `finally` block can yield
cleanup effects before the original failure propagates.

If generator overhead shows up in a profile, compare the same path with
`.flatMap` or the compiler plugin. See the
[`bench/await-vs-flatmap-vs-dollar.md`](../packages/core/bench/await-vs-flatmap-vs-dollar.md).

| Style | Build step? | Relative cost | Best for |
|---|---|---|---|
| Composed `.flatMap` | none | lowest | hot loops |
| `eff(function*)` (recommended) | none | generator dispatch per bind | most code |
| `eff(($) => ...)` (rewriter) | SWC/Bun plugin | compiles to method chains | readability without generator dispatch |

## Composed `.flatMap`

The lowest-level surface — chained method calls.

<!-- @embed packages/core/examples/01-hello.ts#hello-flatmap -->

```ts
import { succeed } from "@spilne/perfect-core";

// The composed-flatMap form — fastest, but reads bottom-up for long chains.
const composed = succeed(21)
  .flatMap((a) => succeed(a * 2))
  .map((b) => b + 0);

console.log(composed.runSync()); // → 42
```

<!-- @end -->

Pros: fastest, no magic. Cons: nests for long chains, reads bottom-up.

## Generator — `eff(function*)`

The recommended default. Uses `yield*` to extract values from effects.

<!-- @embed packages/core/examples/03-generator-syntax.ts#gen-basic -->

```ts
import { eff, succeed, sync } from "@spilne/perfect-core";

// Use yield* to extract values from effects. Looks like async/await.
const program = eff(function* () {
  const a = yield* succeed(10);
  const b = yield* succeed(20);
  const c = yield* sync(() => a + b);
  return c * 2;
});

console.log(program.runSync()); // → 60
```

<!-- @end -->

`try/catch` works at runtime — failures get routed back through `gen.throw`.
An interrupt is not: when the fiber is interrupted, the generator's `finally`
blocks run (including effects they `yield*`), but its `catch` blocks do not.
Those `finally` blocks run uninterruptibly, like any finalizer, so an
`interruptible(...)` region inside one fails at once. Code that must wait there
and also runs outside cleanup should use `uninterruptibleMask` (see
[Interruption](./06-concurrency.md#interruption)).
TypeScript still includes the yielded failure in the generator's effect type;
use `.catch(...)` or `.catchTag(...)` to discharge it statically. The example
below uses `.orDie()` at the runner boundary for any remaining failure:

<!-- @embed packages/core/examples/03-generator-syntax.ts#gen-trycatch -->

```ts
import { eff, fail, type Eff, type Throws } from "@spilne/perfect-core";

// try/catch inside the generator catches typed failures (and defects).
const safe = eff(function* () {
  try {
    yield* fail("boom") as Eff<never, Throws<string>>;
    return "unreachable";
  } catch (e) {
    return `caught: ${e}`;
  }
});

console.log(await safe.orDie().run()); // → "caught: boom"
```

<!-- @end -->

Pros: looks like async/await, no build step, native `try/catch`. Cons: generator
dispatch costs more than a direct `.flatMap` chain; use the benchmark linked
above when the difference matters.

## `eff($)` rewriter

The cleanest source syntax — but requires a transform. The canonical compiler
is the AST-based `@spilne/perfect-swc-plugin`; `@spilne/perfect-transform` supplies the Bun
preload/source-text fallback.

```ts
import { eff, succeed } from "@spilne/perfect-core";

const program = eff(($) => {
  const a = $(succeed(21));
  const b = $(succeed(2));
  return a * b;
});
```

The compiler transforms this at build time into a composed `.flatMap` chain,
so runtime cost matches the generated methods. The SWC plugin supports binds,
object/array destructuring, expression bodies, and `if`/`else` branches that
contain `$()`. Unsupported placements are build diagnostics rather than code
containing a dangling `$`.

### Types

`tsc` checks the source before the plugin rewrites it, and it can't see which
effects the `$(...)` calls bind. So `$` accepts effects whose failures you
declared up front. Effects that can't fail need nothing; for ones that can,
pass the value and effect types:

```ts
const user = eff<User, Throws<NotFound>>(($) => {
  const id = $(parseId(input)); // can't fail
  return $(findUser(id)); // Eff<User, Throws<NotFound>>
});
```

Binding an effect whose failure isn't declared is a type error, so a failure
can't disappear from the type.

The Bun source-text rewriter intentionally supports a narrower subset and
directs unsupported control flow to the SWC plugin.

## Scala-style `for` comprehensions

Use `@spilne/perfect-transform` for literal `<-` binds. In `src/order.peff` write

```text
import { succeed } from "@spilne/perfect-core";

export const order = for {
  quantity <- succeed(2)
  price <- succeed(21)
} yield { total: quantity * price };
```

Run `npx perfectc src/order.peff` before `tsc`, or add `--watch` during
development. Import `order` from `./order.peff.js` under NodeNext.
The compiler emits `src/order.peff.ts` with ordinary `.flatMap` and `.map`
calls. The TypeScript language service checks that generated module
and its consumers. Raw `for { ... } yield` syntax in a `.ts` file still
causes parser errors in editors, even when Bun can run it.

## Mixing styles

All three produce `Eff<A, S>` values, so they compose freely:

```ts
const one = succeed(1).flatMap((a) => succeed(a + 1));
const two = eff(function* () { return (yield* one) * 10; });
two.runSync(); // 20
```

## Pitfalls

- **Don't `await effect` in a hot loop** (with the opt-in
  `@spilne/perfect-core/thenable`) — every `await` pays a microtask. See the
  `await eff per step` row in the bench.
- **`yield*` not `yield`** — `yield effect` yields the effect to the driver,
  but you usually want the value, which requires `yield*`. (`yield*` calls
  the effect's `[Symbol.iterator]`, threads the value back through.)
- **`eff($)` needs the plugin.** Without it, `eff(($) => …)` throws a
  `TypeError` that says so. If you can't add the plugin, use
  `eff(function* () { … })`.

## Next

- [Services and Layers](./04-services-and-layers.md)
- [Error handling](./05-error-handling.md)
