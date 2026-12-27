<img src="./documentation/public/pearl.svg" width="184" align="right" alt="" />

# Perfect

Perfect is a TypeScript effect runtime. Track errors and dependencies in your
types, run tasks in parallel and process streams one item at a time.

[Guide](https://spilne.github.io/perfect/) ·
[Playground](https://spilne.github.io/perfect/playground) ·
[Packages](https://spilne.github.io/perfect/19-packages)

## Install

```bash
npm install @spilne/perfect-core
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

## Handle a missing user

A profile page can fall back to an anonymous user when a lookup
returns `NotFound`. The lookup depends on a database, so you can run the same
program with a small in-memory implementation in a test.

```ts
import {
  TaggedError,
  eff,
  fail,
  service,
  succeed,
  type Eff,
  type Throws,
} from "@spilne/perfect-core";

interface User {
  name: string;
}

class NotFound extends TaggedError("NotFound")<{ id: string }>() {}

interface Db {
  findUser(id: string): Eff<User, Throws<NotFound>>;
}
const Db = service<Db>()("Db");

const testDb: Db = {
  findUser: (id) => (id === "u1" ? succeed({ name: "Ada" }) : fail(new NotFound({ id }))),
};

const program = eff(function* () {
  const db = yield* Db.get;
  const user = yield* db.findUser("u1");
  return user.name;
}).catchTag("NotFound", () => succeed("anonymous"));

console.log(await program.provide(Db, testDb).run()); // Ada
```

## Process messages

A message worker uses the same fluent style across Kafka, PGMQ, PostgreSQL
queues and Redis Streams. With a configured source and an effectful handler,

```ts
import { Retry } from "@spilne/perfect-core";

const app = orders
  .worker()
  .parallel(4)
  .retry(Retry.exponential("100ms").limit(2))
  .timeout("3s")
  .drainWithin("15s")
  .handle(saveOrder);

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await app.orDie().run({ signal: stop.signal });
```

Use an idempotent write for `saveOrder`. Each delivery gets up to three
attempts. On shutdown the worker stops taking new work and allows up to
15 seconds for active deliveries to finish before interrupting them.

See [worker delivery semantics](./documentation/16-messaging.md#choose-a-worker)
and the [PGMQ order worker](./documentation/17-distributed-backends.md#pgmq).

For an end-to-end example, run the [order service](./packages/integration/src/orders/README.md)
with a local broker and PostgreSQL. The walkthrough covers duplicate delivery,
transaction rollback, publishing from an outbox and graceful shutdown.

See the [getting started guide](https://spilne.github.io/perfect/01-getting-started)
for setup and the [release notes](https://github.com/spilne/perfect/releases)
for published versions.

Try the [playground built into the guide](https://spilne.github.io/perfect/playground), or
[open its project in StackBlitz](https://stackblitz.com/fork/github/spilne/perfect/tree/main/templates/stackblitz?title=Perfect%20Playground).
The standalone starter installs the published npm package and is checked against
the monorepo in CI.

## Core ideas

- **`Eff<A, S>`** — an effect returning `A` with a flat union `S` of effect
  tags. `Throws<E>` marks a typed error (removed by `.catch()` /
  `.catchTag()`); `Needs<D>` marks a dependency (removed by `provide()`).
- **Method chains** — `.flatMap()`, `.map()`, `.catch()`, `.retry()`,
  `.timeout()` as methods. Three authoring styles: method chains, generators
  (`eff(function* () { yield* e })`), and compile-time `eff(($) => { … })`
  sugar via the SWC plugin.
- **[Transactions](./documentation/02-effects.md#transactions)** — reserve
  several items together or [write an order and enqueue its event](./documentation/17-distributed-backends.md#postgresql-transactions).
  TypeScript flags a missing transaction and prevents mixing resource kinds.
- **Structured concurrency** — fibers with parent/child lifecycles, scopes
  with cleanup on exit and cooperative interruption.
- **Deterministic core time** — core sleep, retry, stream timing, and rate
  limiting use the `Clock` service. `TestClock` advances these without real
  delays; network clients and distributed backends can still use real timers.
- **Pull-based streams** — chunked, resource-safe, with structural
  backpressure and a full concurrency/time operator set.

## Packages

| Package                                                                                                | What it is                                                                                                                                                                                                                                                                                                         |
| ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [@spilne/perfect-core](https://www.npmjs.com/package/@spilne/perfect-core)                             | The runtime: `Eff`, fibers, scheduler, `Stream`, concurrency primitives (Queue, Semaphore, CircuitBreaker, Bulkhead, RateLimiter, Pool, PubSub, …), cron schedules, Layer DI, Clock/Random/Console/Logger/Tracer/Metrics services and a one-call `TestRuntime`, and the `connect` contracts for messaging backends |
| [@spilne/perfect-http](https://www.npmjs.com/package/@spilne/perfect-http)                             | HTTP client: typed errors, retry, streaming (SSE/NDJSON), mock client, schema-library-agnostic validation                                                                                                                                                                                                          |
| [@spilne/perfect-kafka](https://www.npmjs.com/package/@spilne/perfect-kafka)                           | Driver-neutral Kafka backend for the `connect` contracts — typed failures, offset-safe parallel commits, and a config builder                                                                                                                                                                                      |
| [@spilne/perfect-kafka-kafkajs](https://www.npmjs.com/package/@spilne/perfect-kafka-kafkajs)           | KafkaJS adapter for `@spilne/perfect-kafka` (Bun and Node.js)                                                                                                                                                                                                                                                      |
| [@spilne/perfect-kafka-platformatic](https://www.npmjs.com/package/@spilne/perfect-kafka-platformatic) | Platformatic Kafka adapter for `@spilne/perfect-kafka` (Node.js)                                                                                                                                                                                                                                                   |
| [@spilne/perfect-postgres](https://www.npmjs.com/package/@spilne/perfect-postgres)                     | Postgres transactions, coordination, LISTEN/NOTIFY streams, durable state, and PGMQ queues with optional FIFO message groups                                                                                                                                                                                       |
| [@spilne/perfect-redis](https://www.npmjs.com/package/@spilne/perfect-redis)                           | Redis-backed concurrency primitives, durable state, Redis Streams, and bounded Pub/Sub connectors                                                                                                                                                                                                                  |
| [@spilne/perfect-net](https://www.npmjs.com/package/@spilne/perfect-net)                               | Typed TCP, Unix-socket, TLS and WebSocket connections, channels over one connection, reconnecting connections, cluster membership by gossip, consistent hashing, discovery, and a network simulator for tests                                                                                                      |
| [@spilne/perfect-ledger](https://www.npmjs.com/package/@spilne/perfect-ledger) | Tamper-evident ledger building blocks: canonical encoding, RFC 9162 Merkle log with proofs, signed checkpoints (pure, no dependencies) |
| [@spilne/perfect-topology](https://www.npmjs.com/package/@spilne/perfect-topology)                     | Flink-style stream topology engine: windows, joins, stage planning, distributed runs over a shuffle transport                                                                                                                                                                                                      |
| [@spilne/perfect-otel](https://www.npmjs.com/package/@spilne/perfect-otel)                             | OpenTelemetry bridge for the core `Tracer` and `Metrics` services                                                                                                                                                                                                                                                  |
| [@spilne/perfect-http-otel](https://www.npmjs.com/package/@spilne/perfect-http-otel)                   | HTTP-specific tracing middleware + W3C trace propagation for `@spilne/perfect-http`                                                                                                                                                                                                                                |
| [@spilne/perfect-transform](https://www.npmjs.com/package/@spilne/perfect-transform)                   | Compile Scala-style `.peff` files to TypeScript with `perfectc`, or use the Bun preload for `eff(($) => …)`                                                                                                                                                                                                        |
| [@spilne/perfect-swc-plugin](https://www.npmjs.com/package/@spilne/perfect-swc-plugin)                 | SWC WASM plugin — the canonical `eff(($) => …)` compiler for Next.js/Vite/anything SWC                                                                                                                                                                                                                             |

## Development

```bash
bun install
make ci          # fmt-check, lint, typecheck, tests, build, smoke, docs, perf gate
bun test --recursive packages/
```

### Start a local app

From this checkout, run `bun run create:app ../quote` for a typed shipping
quote or `bun run create:app ../orders --template worker` to try queue replay.
Each starter includes a snapshot of the local core build and a test. In the
new directory run `bun install`, `bun test` and `bun start`. See the
[starter guide](documentation/01-getting-started.md#start-from-a-checkout)
for the acknowledgement failure exercise.

### Node runtime test lane

Use this to validate Bun/TypeScript behavior on Node's `node:test` runner:

```bash
bun run test:node      # curated default set (known Node-incompatible cases are excluded)
bun run test:node:all  # run the full curated list, including known problematic tests
bun run test:node -- --list  # print exact files selected by the Node runner
bun run test:node:coverage  # run Node suite and print a basic function coverage summary
bun run test:node:coverage -- --coverage-dir=coverage/node-all # store V8 coverage JSON in a custom directory
bun run test:coverage     # run full Bun suite with coverage (lcov report in coverage/bun)
```

The `node-runtime` CI job runs this script in a Node matrix (`22.x`, `24.x`) on
macOS for manual/dispatch runs.

Rust toolchain needed only for `bun run build:swc` (the SWC WASM plugin).
The [full guide](https://spilne.github.io/perfect/) covers the core runtime, HTTP,
observability, connector contracts, Kafka, Redis/PostgreSQL backends,
stateful topologies, and networking. The [package map](https://spilne.github.io/perfect/19-packages) tracks
every public adapter, compiler integration, subpath export, and the private
real-service test workspace.
Package versioning and publication are documented in the [release guide](https://github.com/spilne/perfect/blob/main/RELEASING.md).

## Status

Pre-1.0, developed in the open. The runtime core is extensively tested
(covered by unit tests and local benchmarks) and the API surface is
stabilizing; expect breaking changes before version 1.0.0.

## License

[MIT](https://github.com/spilne/perfect/blob/main/LICENSE)
