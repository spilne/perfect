# Getting Started

Build a shipping quote that returns a price for a supported country and a
helpful message everywhere else. The core package and plain TypeScript are
enough for this example.

## Install

```bash
bun add @spilne/perfect-core
```

## Your first program

Save this as `quote.ts` and run `bun quote.ts`. Prices are in cents.

<!-- @embed packages/core/examples/18-storefront.ts#shipping -->

```ts
import { fail, succeed } from "@spilne/perfect-core";

const shipping = (country: string) =>
  country === "CA" ? succeed(800) : fail({ _tag: "NoRate" as const, country });

const quote = (country: string) =>
  shipping(country)
    .map((cents) => `Shipping: $${(cents / 100).toFixed(2)}`)
    .catchTag("NoRate", ({ country }) => succeed(`Contact us for shipping to ${country}`));

console.log(await quote("CA").run()); // → "Shipping: $8.00"
console.log(await quote("NZ").run()); // → "Contact us for shipping to NZ"
```

<!-- @end -->

`shipping` describes two outcomes. On success, `.map` formats the number.
On failure, `.catchTag` narrows the error to `NoRate` and gives the handler
its `country` field. Both paths now produce a string, so `.run()` returns
a `Promise<string>`.

Try removing `.catchTag(...)`. TypeScript will flag the calls to `.run()`
because `NoRate` can still reach the caller. In a larger application you
can return the effect and let a page or request handler pick the fallback.

## Run synchronous work

<!-- @embed packages/core/examples/01-hello.ts#hello-sync -->

```ts
import { succeed } from "@spilne/perfect-core";

// runSync — for programs that complete synchronously.
const greet = succeed("hello, perfect");
console.log(greet.runSync()); // → "hello, perfect"
```

<!-- @end -->

`runSync` requires the program to complete synchronously. For timers, I/O,
or other work that waits asynchronously, use `run`, which returns a `Promise`.

## Playground and repository examples

To run the examples in this guide, clone the repository:

```bash
git clone https://github.com/spilne/perfect.git
cd perfect
bun install
bun packages/core/examples/18-storefront.ts
```

To read the guide locally, run `bun run documentation:dev` and open the URL
printed by VitePress.

The [built-in playground](./playground.md) has editable examples for typed
errors, concurrency, retry, state, cancellation, and observation. Programs run
in an isolated worker directly inside this guide. You can also
[open it in StackBlitz](https://stackblitz.com/fork/github/spilne/perfect/tree/main/templates/stackblitz?title=Perfect%20Playground),
which installs the published npm package.

## Three syntactic styles

Use `.map` for a pure transformation and `.flatMap` when the next step
returns an effect. Switch to a generator when later steps need several
earlier values. The following examples compute the same result.

### Generator (recommended — no build step)

<!-- @embed packages/core/examples/01-hello.ts#hello-generator -->

```ts
import { eff, succeed } from "@spilne/perfect-core";

// The recommended syntax: write effects in generator form, use yield* to
// extract values. No build step required.
const program = eff(function* () {
  const a = yield* succeed(21);
  const b = yield* succeed(2);
  return a * b;
});

console.log(await program.run()); // → 42
```

<!-- @end -->

### Composed `.flatMap` (fastest)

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

### `eff($)` source syntax (requires a compiler plugin)

```ts
const program = eff(($) => {
  const a = $(succeed(21));
  const b = $(succeed(2));
  return a * b;
});
```

Optional packages:

```bash
bun add @spilne/perfect-swc-plugin   # SWC WASM plugin — compiles eff(($) => …) in Next.js/Vite/SWC builds
bun add @spilne/perfect-transform    # Bun-plugin rewriter — eff(($) => …) and for { x <- e } yield under Bun
```

This form is rewritten at build time into the composed `.flatMap` chain. Use
the canonical [`@spilne/perfect-swc-plugin`](../packages/swc-plugin/) in SWC-based
builds, or [`@spilne/perfect-transform`](../packages/transform/) for Bun preload and
the experimental `for { ... } yield` syntax.

## Running

| Function        | When to use                                                   |
| --------------- | ------------------------------------------------------------- |
| `runSync(eff)`  | Sync only — throws if the effect suspends.                    |
| `run(eff)`      | Returns `Promise<A>`, rejects with squashed cause on failure. |
| `runExit(eff)`  | Returns `Promise<Exit<unknown, A>>` — preserves the full failure cause.                 |
| `runFiber(eff)` | Returns a `Fiber` you can join, interrupt, race.               |

Each runner is also available as a fluent method, so a chain can close on
itself instead of wrapping in a call:

```ts
const value = await succeed(21)
  .map((x) => x * 2)
  .run(); // → 42
```

`eff.run()`, `.runSync()`, `.runExit()`, and `.runFiber()` are exactly equivalent
to the free functions — pick whichever reads better at the call site.

### `await` on an effect (opt-in)

An effect is not a promise: `await succeed(1)` gives you back the effect
itself, not `1`. If you want `await eff` to run it, opt in once:

```ts
import "@spilne/perfect-core/thenable";

const value = await succeed(21).map((x) => x * 2); // → 42
```

It is off by default because it makes effects easy to run by accident —
returning one from an `async` function, or passing it to `Promise.resolve` or
`Promise.all`, runs it too, and it skips `run`'s check that every error is
handled.

## Next

- [Effects](./02-effects.md) — `succeed`, `fail`, `sync`, `async`, `Throws`, `Needs`
- [Syntax](./03-syntax.md) — generator, dollar, and flatMap compared
- [Services + Layers](./04-services-and-layers.md) — dependency injection done right
