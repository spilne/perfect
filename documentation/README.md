---
layout: home
title: Perfect for TypeScript services
hero:
  name: Perfect
  text: Effects for TypeScript
  tagline: Track errors and dependencies in your types. Run tasks in parallel and clean up resources when a request is cancelled.
  image:
    src: /perfect-paths.svg
    alt: ""
  actions:
    - theme: brand
      text: Get started
      link: /01-getting-started
    - theme: alt
      text: Try the playground
      link: /playground
---

## Start with a task

A shipping quote can fail because a country has no rate or because the carrier
is offline. Use `.catchTag` to offer a fallback for the first case. TypeScript
still tracks the second until you decide how to handle it.

| I want to… | Start here |
| --- | --- |
| Show a fallback price or message | [Handle a missing shipping rate](./01-getting-started.md#your-first-program) with `.catchTag` |
| Reserve every item or leave stock unchanged | [Try a transaction in memory](./02-effects.md#transactions) |
| Save an order and queue its event together | [Use PostgreSQL and PGMQ](./17-distributed-backends.md#postgresql-transactions) |
| Load independent parts of a dashboard | [Run named effects with `all`](./06-concurrency.md) |
| Stop work when a client disconnects | [Pass an abort signal to the runner](./02-effects.md#running) and [scope resources](./07-resources-and-scopes.md) |
| Call a flaky API | [Handle HTTP failures](./13-http.md) and [retry transient errors](./08-retry-and-schedule.md) |
| Import a large file with limited parallelism | [Process a stream](./09-streams.md) with `parEvalMap` |
| Check a discount rule across hundreds of carts | [Generate reproducible inputs](./10-testing.md#test-a-discount-rule) |
| Move inventory between in-memory stores atomically | [Compose `TRef` updates](./11-resilience-and-coordination.md#atomic-updates-across-references) |
| Find workers that stopped making progress | [Inspect live fiber waits](./06-concurrency.md#find-a-blocked-worker) |
| Distinguish a slow source from a busy consumer | [Measure stream demand](./09-streams.md#diagnose-slow-streams) |
| Process events across restarts | [Choose a delivery guarantee](./18-topologies.md#delivery-guarantees) |

## Guide

1. [Getting started](./01-getting-started.md) — install, first program, three syntaxes
2. [Effects](./02-effects.md) — `Eff<A, S>`, `Throws<E>`, `Needs<D>`, transactions
3. [Syntax](./03-syntax.md) — generator vs `.flatMap` vs `eff($)` rewriter
4. [Services and Layers](./04-services-and-layers.md) — typed dependency injection
5. [Error handling](./05-error-handling.md) — `.catch`, `.catchTag`, `Cause`, defects vs failures
6. [Concurrency](./06-concurrency.md) — fork, race, all, forEachPar, fibers, supervision, actors
7. [Resources and scopes](./07-resources-and-scopes.md) — `acquireRelease`, `scoped`, finalizer causes
8. [Retry and schedule](./08-retry-and-schedule.md) — `Retry`, `Schedule`, cron
9. [Streams](./09-streams.md) — fused, lazy, effect-typed streams, pipes, sinks
10. [Testing](./10-testing.md) — `TestRuntime`, `TestClock`, `TestRandom`, `TestConsole`
11. [Resilience + Coordination Primitives](./11-resilience-and-coordination.md) — `CircuitBreaker`, `Bulkhead`, `Singleflight`, `RateLimiter`, `Latch`, `Barrier`, `PubSub`, `SubscriptionRef`, `Pool`
12. [Utilities](./12-utilities.md) — `Duration`, `CacheStore`
13. [HTTP](./13-http.md) — typed-effect HTTP client, retry, streaming, mock
14. [HTTP — OpenTelemetry](./14-http-otel.md) — tracing middleware + W3C `traceparent` injection
15. [Observability](./15-observability.md) — structured logging, spans, metrics, general OTel bridge
16. [Messaging contracts and Kafka](./16-messaging.md) — connector capabilities, codecs, acknowledgements, drivers
17. [Redis and PostgreSQL backends](./17-distributed-backends.md) — distributed primitives, Redis Streams, PostgreSQL transactions, PGMQ
18. [Stateful topologies](./18-topologies.md) — keyed state, windows, shuffle stages, delivery guarantees
19. [Package map](./19-packages.md) — every public package, adapter, internal validation workspace, and subpath export
20. [Networking](./20-networking.md) — typed TCP and WebSocket connections, channels, reconnecting, gossip clusters, hash rings, a network simulator

## Reference

- [Comparison vs effect-ts / RxJS / plain Promise](./comparison.md)
- [Bench: which syntax to pick](../packages/core/bench/await-vs-flatmap-vs-dollar.md)

## Examples

The core tutorial examples embedded between `@embed` markers are extracted
from real, executable files in
[`packages/core/examples/`](../packages/core/examples/). To run one:

```bash
bun packages/core/examples/01-hello.ts
```

To typecheck the examples and run their assertions:

```bash
bun run typecheck:examples
bun test packages/core/test/examples.test.ts
```

## How these docs work

Embedded code blocks in `.md` files are generated from `examples/` via
`bun documentation/build.ts`. CI runs `bun documentation/build.ts --check` —
if anyone edits an embedded example without rebuilding, the docs go red.
The example test runs standalone TypeScript examples across the workspace.
Embedded blocks are excerpts: some use shared fixtures from their source file,
such as `StubTransport`, `UserSchema`, or `tick`. Run the full example file for
that setup. Connector snippets require the stated external services; the
unit example test does not start Redis, PostgreSQL, or Kafka.

Some examples end with `.orDie().run()`: this explicitly converts any remaining
typed failure to a defect, causing the returned Promise to reject. In an
application, prefer `.catchTag(...)` for recovery or `.runExit()` for inspecting
the full outcome. Retrying an operation does not remove its failure type.

The documentation build also checks the [package map](./19-packages.md)
against every workspace manifest and requires every package to carry its own
README.

If you're contributing: edit the `examples/` file, run `bun documentation:build`,
commit both.
