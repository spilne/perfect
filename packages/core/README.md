# @spilne/perfect-core

Perfect tracks the errors and services your TypeScript code still needs to
handle. This package includes effects, streams, fibers and resource scopes.

[Getting started](https://spilne.github.io/perfect/01-getting-started) ·
[Interactive demo](https://spilne.github.io/perfect/#stream-title) ·
[API guides](https://spilne.github.io/perfect/#guide)

## Install

```bash
bun add @spilne/perfect-core
```

## Collect the first two paid orders

```ts
import { Stream } from "@spilne/perfect-core/stream";

const orders = [
  { id: 101, paid: true },
  { id: 102, paid: false },
  { id: 103, paid: true },
  { id: 104, paid: true },
  { id: 105, paid: false },
  { id: 106, paid: true },
];

const ids = await Stream.fromArray(orders)
  .filter((order) => order.paid)
  .map((order) => order.id)
  .take(2)
  .toArray()
  .run();

console.log(ids); // [101, 103]
```

Order 102 is unpaid, so it never counts toward the limit. Change `.take(2)`
to `.take(3)` and order 104 joins the result.

[Edit this example](https://spilne.github.io/perfect/playground) ·
[Explore streams](https://spilne.github.io/perfect/09-streams)

## Which API should I use?

| Goal                       | Start here                                   | When to use another form                                                            |
| -------------------------- | -------------------------------------------- | ----------------------------------------------------------------------------------- |
| Execute an effect          | `effect.run()`                               | Use `.runExit()` to inspect failures or `run(effect, options)` in a generic runner. |
| Retry a failed operation   | `Retry.exponential("100ms").limit(3)`        | Use `Schedule` for recurrence.                                                      |
| Repeat a finite stream     | `Stream.repeatN(factory, n)`                 | `Stream.repeat(effect)` runs an effect indefinitely.                                |
| Process queue deliveries   | `queue.worker().parallel(4).handle(save)`    | Use `.worker({ concurrency: 4 })` when passing configuration. The default is one.   |
| Decide when to acknowledge | `queue.records().evalMap(...)`               | Generic connectors use `subscribeAck()` through `Acknowledgeable`.                  |
| Import runtime types       | `import type { Cause, Exit, Either, Layer }` | Use a regular import to access constructors too.                                    |

## Handle a missing user

```ts
import { eff, succeed, fail, type Eff, type Throws } from "@spilne/perfect-core";

type Err = { _tag: "NotFound"; id: number };

const lookup = (id: number): Eff<string, Throws<Err>> =>
  id === 1 ? succeed("alice") : fail<Err>({ _tag: "NotFound", id });

const program = eff(function* () {
  const name = yield* lookup(1).catchTag("NotFound", (e) => succeed(`missing ${e.id}`));
  return `hello, ${name}`;
});

console.log(await program.run()); // → "hello, alice"
```

Handling an error removes it from the type: after `.catchTag("NotFound", …)`
the `Throws<Err>` requirement is gone. Defects and interruption remain possible;
`never` in the effect channel does not mean an operation is infallible.

Services work the same way — a dependency is an effect tag until you provide it:

```ts
import { eff, succeed, service, provide, type Eff } from "@spilne/perfect-core";

interface Greeter {
  greet(name: string): Eff<string, never>;
}
const Greeter = service<Greeter>()("Greeter");

const app = eff(function* () {
  const greeter = yield* Greeter.get;
  return yield* greeter.greet("world");
});

const wired = provide(app, Greeter, { greet: (name) => succeed(`hello, ${name}`) });
console.log(wired.runSync()); // → "hello, world"
```

## Three syntactic styles

All compile to the same fiber walk — pick by readability:

```ts
// Generator (recommended — no build step)
const a = eff(function* () {
  return (yield* succeed(21)) * 2;
});

// Composed .flatMap (fastest)
const b = succeed(21).flatMap((x) => succeed(x * 2));

// eff($) sugar (cleanest — needs @spilne/perfect-swc-plugin or @spilne/perfect-transform)
const c = eff(($) => {
  const x = $(succeed(21));
  return x * 2;
});
```

## Running

| Function         | When to use                                                                                  |
| ---------------- | -------------------------------------------------------------------------------------------- |
| `app.runSync()`  | Sync only — throws if the effect suspends.                                                   |
| `app.run()`      | Returns `Promise<A>`, rejects with squashed cause on failure.                                |
| `app.runExit()`  | Infers typed failures from the program and preserves the full cause. Provide services first. |
| `app.runFiber()` | Returns a `Fiber` you can join, interrupt, race.                                             |

The standalone runners remain available. `app.run(options)` calls `run(app, options)` with the same type checks.

## What's in the box

- **Constructors** — `succeed`, `fail`, `die`, `sync`, `suspend`, `async`,
  `tryPromise`
- **Errors** — `Throws<E>`, `.catch` / `.catchTag`, `Cause` (Fail | Die |
  Interrupt | composites), `Exit`, `TaggedError`
- **Services + Layers** — `service`, `provide`, `Layer` for memoized,
  dependency-ordered wiring
- **Concurrency** — `fork` / `forkDaemon`, `join`, `race` / `raceSuccess` /
  `all`, per-task outcomes with `allSettled`, bounded `forEachPar` and
  `forEachParDiscard`, `timeout`, structured interruption with
  `uninterruptible` / `uninterruptibleMask`, `Fiber` supervision and live wait trees with `FiberDiagnostics`
- **Resources** — `acquireRelease`, `scoped`, `ensuring`, `onExit`,
  `createGracefulShutdown`
- **Retry + schedule** — `retry`, `Retry`, `Schedule`, `repeat`,
  `repeatUntilWithBackoff`, `hedged`
- **Streams** — `Stream` / `Chunk` / `Sink` / `Pipes`: fused, lazy,
  effect-typed; lazy `fromAsyncIterable`, backpressured `toAsyncIterable`,
  `mapAccumulate`, backend-powered `statefulMap`, ordered/unordered
  `parEvalMap`, `switchMap`, `exhaustMap`, bounded/unbounded `parJoin`,
  `combineLatest`, `withLatest`, single-pass `broadcastThrough`, reliable
  `observe`/`takeUntil`, typed stream recovery, source-reacquiring `retryFrom`,
  per-stage pull timings with `.debug()`, Clock-driven time operators, and CSV/base64/binary pipes
- **Transactions** — `Transactor`, `Tx<K>`, `Commits<K>`: one resource per
  transaction, mixing refused at compile time; in-memory backend
  (`Transactor.memory()`), Postgres in `@spilne/perfect-postgres`
- **In-memory transactions** — compose `TRef` updates with `STM.gen`, wait for a condition with `STM.check`, and commit atomically
- **Coordination** — `Ref`, `Deferred`, `Queue`, `Semaphore`, `Latch`,
  `Barrier`, `PubSub`, `SubscriptionRef`, `Pool`, `WorkerPool`
- **Resilience** — `CircuitBreaker`, `RateLimiter`, `Throttle`,
  `Singleflight`, `cached` / `CacheStore`
- **Observability** — `Logger`, `Tracer` / `withSpan`, `Metrics` (`Counter`,
  `Gauge`, `Histogram`) — bridge to OpenTelemetry via `@spilne/perfect-otel`
- **Testing** — `TestClock`, `TestRandom`, `TestConsole`, `TestLogger`,
  `TestTracer`, property testing, seeded replay and counterexample shrinking with `Gen` / `forAll`
- **Utilities** — `Duration`, typeclasses (`Eq`, `Ord`, `Show`, `Monoid`)

## Subpath exports

| Import                          | Contents                                                                                                                                 |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `@spilne/perfect-core`          | Everything above                                                                                                                         |
| `@spilne/perfect-core/stream`   | `Stream`, `Chunk`, `Sink`, `Pipes` (also re-exported from root)                                                                          |
| `@spilne/perfect-core/retry`    | `Retry`, `Schedule`, `retryWith`, and scheduled repetition                                                                               |
| `@spilne/perfect-core/connect`  | Queue contracts, workers and [SQS, NATS JetStream and RabbitMQ adapters](../../documentation/16-messaging.md#sqs-jetstream-and-rabbitmq) |
| `@spilne/perfect-core/syntax`   | The `eff` comprehension entry point                                                                                                      |
| `@spilne/perfect-core/worker`   | `WorkerPool`                                                                                                                             |
| `@spilne/perfect-core/thenable` | Import once to make `await eff` run the effect. Off by default: without it, use `app.run()`                                              |

## Links

- Repo: https://github.com/spilne/perfect
- Full guide: [`documentation/`](../../documentation/) — core, HTTP,
  observability, messaging, distributed backends, and topologies; embedded
  tutorial snippets are extracted from executable files in [`examples/`](./examples/)
- Syntax bench: [`bench/await-vs-flatmap-vs-dollar.md`](./bench/await-vs-flatmap-vs-dollar.md)
