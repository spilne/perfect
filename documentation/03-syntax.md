# Syntax

For a single lookup followed by formatting, chain `.map`. For a checkout
that reads a cart, checks stock and builds an order from both results,
use `eff(function* () { ... })` and name each value with `yield*`. You can
call a chained effect from a generator and return either style from a service.

Start with method chains. Both chains and generators work in plain
TypeScript. The optional `eff($)` shorthand needs a compiler plugin.

## Composed `.flatMap`

Use `.flatMap` when the next step returns another effect. Here the subtotal
depends on two values. The inner `.map` multiplies them.

<!-- @embed packages/core/examples/01-hello.ts#hello-flatmap -->

```ts
import { succeed } from "@spilne/perfect-core";

const price = succeed(14);
const quantity = succeed(3);

const subtotal = price.flatMap((amount) => quantity.map((count) => amount * count));

console.log(subtotal.runSync()); // → 42
```

<!-- @end -->

With several dependent steps, a generator can make the order easier to read.

## Generator — `eff(function*)`

JavaScript uses `function*` to declare a generator. Perfect drives it
one step at a time. In `const a = yield* succeed(10)`, the step produces
`10` and assigns it to `a`. You can keep using method chains if you prefer.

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

Use `.catchTag()` for an expected failure. JavaScript `try/catch` can
catch the failure at runtime, but TypeScript still tracks it in the effect
type. The example below uses `.orDie()` to turn any remaining failure into
a defect.

::: details What happens on interruption?

When a fiber is interrupted, the generator skips `catch` and runs its
`finally` blocks, including cleanup effects passed to `yield*`. Cleanup
runs with interruption masked. See [Interruption](./06-concurrency.md#interruption)
before using `interruptible` inside a finalizer.

:::

<!-- @embed packages/core/examples/03-generator-syntax.ts#gen-trycatch -->

```ts
import { eff, fail } from "@spilne/perfect-core";

// try/catch inside the generator catches typed failures (and defects).
const safe = eff(function* () {
  try {
    yield* fail("boom");
    return "unreachable";
  } catch (e) {
    return `caught: ${e}`;
  }
});

console.log(await safe.orDie().run()); // → "caught: boom"
```

<!-- @end -->

## `eff($)` rewriter

This syntax requires a compiler plugin. Use `@spilne/perfect-swc-plugin`
for SWC builds or `@spilne/perfect-transform` for Bun.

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

## Execution and performance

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
| `eff(function*)` | none | generator dispatch per bind | several dependent steps |
| `eff(($) => ...)` (rewriter) | SWC/Bun plugin | compiles to method chains | readability without generator dispatch |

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
