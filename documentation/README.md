---
layout: home
title: Perfect for TypeScript services
description: Learn typed error handling, concurrency and streams with Perfect. Try a running TypeScript stream in your browser.
---

<script setup>
import PerfectHome from "./.vitepress/theme/PerfectHome.vue"
</script>

<PerfectHome>

<<< @/.vitepress/theme/paid-orders.ts#pipeline

</PerfectHome>

## Start with a task

<div class="task-index">
<div>

### Build a checkout

- [Handle a missing shipping rate](./01-getting-started.md#your-first-program)
- [Reserve every item or roll back](./02-effects.md#transactions)
- [Test discounts across many carts](./10-testing.md#test-a-discount-rule)
- [Save an order and queue an event](./17-distributed-backends.md#postgresql-transactions)

</div>
<div>

### Serve a request

- [Compare cancellation with Promise.all](./06-concurrency.md#when-is-promise-all-enough)
- [Keep a profile visible during an outage](./06-concurrency.md#try-a-service-outage)
- [Handle HTTP failures](./13-http.md)
- [Retry a temporary failure](./08-retry-and-schedule.md)
- [Release resources on cancellation](./07-resources-and-scopes.md)

</div>
<div>

### Process a stream

- [Limit simultaneous uploads](./06-concurrency.md#bounded-parallel-traversal-—-foreachpar)
- [Find a blocked worker](./06-concurrency.md#find-a-blocked-worker)
- [Diagnose a slow stream](./09-streams.md#diagnose-slow-streams)
- [Choose a delivery guarantee](./18-topologies.md#delivery-guarantees)

</div>
</div>

## Guide

::: details Browse all 20 chapters

1. [Getting started](./01-getting-started.md) — install, first program and handling a missing rate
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

:::

## Reference

- [Compare Perfect with Effect, RxJS and promises](./comparison.md)
- [Compare the cost of each syntax](../packages/core/bench/await-vs-flatmap-vs-dollar.md)

## Examples

Try an editable example in the [playground](./playground.md), or run a
[complete program](../packages/core/examples/) from the repository root.

```bash
bun packages/core/examples/01-hello.ts
```

## How these docs work

::: details Run the checks and contribute an example

Edit the source file in `examples/` and regenerate the guide. Commit both
files together. From the repository root, run these commands.

```bash
bun run documentation:build
bun run documentation:check
bun test packages/core/test/examples.test.ts
```

The checks compile the examples, verify the [package map](./19-packages.md)
and catch stale snippets. Some excerpts use fixtures from the full file,
such as `StubTransport` or `UserSchema`. Connector examples may require
external services.

:::
