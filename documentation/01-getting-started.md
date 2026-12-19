# Getting Started

Build a shipping quote that returns a price for a supported country and a
helpful message everywhere else. The core package and plain TypeScript are
enough for this example.

## Install

In a TypeScript project with Bun, install the core package. To try the library
in your browser first, open the [playground](./playground.md).

```bash
bun add @spilne/perfect-core
```

## Your first program

Save this as `quote.ts` and run `bun quote.ts`. The store has a shipping
rate for Canada. For New Zealand, it asks the customer to get in touch.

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

## Choose how to run it

For a single request, use `.run()` once you have supplied its services and
handled its errors. Use `.runExit()` to inspect success, failure or interruption.
When another part of the program needs to stop the work, keep a handle.

```ts
import { sleep } from "@spilne/perfect-core";

const refresh = sleep("30s").map(() => "ready").app();
const handle = refresh.start();
console.log(handle.state); // running
await handle.stop();
console.log(handle.state); // interrupted
```

Every start has its own signal. Repeated calls to `stop()` return the same
`handle.exit` promise. A running handle describes the lifecycle. For backlog,
stalled partitions and commit failures, use [worker monitoring](./16-messaging.md).
For a worker that must finish active writes, use `.drainWithin("15s")`.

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

const total = eff(function* () {
  const price = yield* succeed(14);
  const quantity = yield* succeed(3);
  return price * quantity;
});

console.log(total.runSync()); // → 42
```

<!-- @end -->

### Chaining with `.flatMap`

<!-- @embed packages/core/examples/01-hello.ts#hello-flatmap -->

```ts
import { succeed } from "@spilne/perfect-core";

const price = succeed(14);
const quantity = succeed(3);

const subtotal = price.flatMap((amount) => quantity.map((count) => amount * count));

console.log(subtotal.runSync()); // → 42
```

<!-- @end -->

### `eff($)` source syntax (requires a compiler plugin)

```ts
const program = eff(($) => {
  const price = $(succeed(14));
  const quantity = $(succeed(3));
  return price * quantity;
});
```

::: details Set up the optional compiler

```bash
bun add @spilne/perfect-swc-plugin   # SWC WASM plugin — compiles eff(($) => …) in Next.js/Vite/SWC builds
bun add @spilne/perfect-transform    # Bun-plugin rewriter — eff(($) => …) and for { x <- e } yield under Bun
```

This form is rewritten at build time into the composed `.flatMap` chain. Use
the canonical [`@spilne/perfect-swc-plugin`](../packages/swc-plugin/) in SWC-based
builds, or [`@spilne/perfect-transform`](../packages/transform/) for Bun preload and
the experimental `for { ... } yield` syntax.

:::

## Running

| Function        | When to use                                                   |
| --------------- | ------------------------------------------------------------- |
| `app.runSync()`  | Sync only — throws if the effect suspends.                    |
| `app.run()`      | Returns `Promise<A>`, rejects with squashed cause on failure. |
| `app.runExit()`  | Returns `Promise<Exit<unknown, A>>` — preserves the full failure cause.                 |
| `app.runFiber()` | Returns a `Fiber` you can join, interrupt, race.               |

Finish a chain with the runner that fits the application boundary.

```ts
const value = await succeed(21)
  .map((x) => x * 2)
  .run(); // → 42
```

`app.run(options)` delegates to the standalone helper `run(app, options)`.
Use `app.run({ signal })` to interrupt work when a request or process stops.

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

## Start from a checkout

To try the order worker, run these commands in the cloned repository.
Choose a new directory under an existing parent. The generator leaves
existing directories untouched.

```bash
bun install
bun run create:app ../orders --template worker
cd ../orders
bun install
bun run typecheck
bun test
bun start
```

Run `bun main.ts --fail-ack` to inject one acknowledgement failure. The
command exits with code 1. Look for an order in both `processed` and
`pending`, then open `main.test.ts` to see that order replayed in the same
process. Each CLI invocation starts with a fresh queue. The in-memory set
shows how to deduplicate by order ID. A real worker needs durable idempotency
across restarts.

For the smaller shipping example, run `bun run create:app ../quote` from
the repository, install dependencies in that directory and try
`bun main.ts NZ`. Both starters depend on the included `core.tgz`. Keep it
with the project until you switch to a compatible registry release.

To experiment in the browser, select **Recover one record** in the
[playground](./playground.md). Raise the minimum quantity to 3 and see
which orders still succeed.

## Next

- [Streams](./09-streams.md) — run the homepage example and change the order data
- [Effects](./02-effects.md) — `succeed`, `fail`, `sync`, `async`, `Throws`, `Needs`
- [Syntax](./03-syntax.md) — generator, dollar, and flatMap compared
- [Services + Layers](./04-services-and-layers.md) — provide a service and swap it for a test implementation
