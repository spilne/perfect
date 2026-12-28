## 0.13.0 (2026-12-28)

### 🚀 Features

- **ledger:** Merkle log, canonical encoding and signed checkpoints ([4f05a71](https://github.com/spilne/perfect/commit/4f05a71))
- **net:** Ed25519 identities, authenticated connections, richer simulator faults ([8bc5b7f](https://github.com/spilne/perfect/commit/8bc5b7f))

### 🩹 Fixes

- **net:** harden framing, multiplexer, gossip and resource cleanup ([71ec820](https://github.com/spilne/perfect/commit/71ec820))

### 📦 Dependencies

- bump postgres from 3.4.9 to 4.3.0 ([20c1328](https://github.com/spilne/perfect/commit/20c1328))
- bump swc_core from 82.0.0 to 87.0.1 in /crates/swc-plugin-perfect in the swc group across 1 directory ([f4ec5f1](https://github.com/spilne/perfect/commit/f4ec5f1))
- bump serde from 1.0.229 to 1.0.230 in /crates/swc-plugin-perfect ([41cc6ab](https://github.com/spilne/perfect/commit/41cc6ab))
- bump the dev-minor-patch group across 1 directory with 18 updates ([b22c4af](https://github.com/spilne/perfect/commit/b22c4af))
- bump nx and @nx/js from 23.2.1 to 24.0.4 ([ff46e5d](https://github.com/spilne/perfect/commit/ff46e5d))

### Upgrade steps

- **Multiplexer:** upgrade both ends of every multiplexed connection to 0.13.0 together. This includes peers that use `ShardedEntities`. The wire format changed, and 0.12 and 0.13 can't talk to each other: a new client waits forever on an old server, and an old client gets no reply from a new server. Rolling upgrades don't work here, whichever side goes first.
- Gossip itself is not affected. Members on 0.12 and 0.13 can share a cluster.
- `@spilne/perfect-postgres` now uses version 4 of the `postgres` driver. If you also depend on `postgres` directly, move to version 4.

### Behavior changes

- `Multiplexer`: at most 1024 channels may be open on a connection. Past that, `open` fails with `ChannelLimitExceeded`, and channels the other side opens are refused. Set `maxChannels` to change it.
- `Multiplexer`: a malformed frame from the other side, such as a credit frame that is cut short, now stops the multiplexer and closes the connection.

## 0.12.0 (2026-12-23)

### 🩹 Fixes

- bugs found in a codebase-wide review ([17e1b11](https://github.com/spilne/perfect/commit/17e1b11))

### Upgrade steps

- Run `installTrigger()` again for Postgres change-stream triggers that are already installed.
- `PgSingleflight` adds an `expires_at` column to its table, so its database role needs `ALTER` rights. The new `ttlMs` option defaults to 30 seconds.
- Early `return` inside `if` or a loop in `eff` blocks is now a compile error.
- `catchAllCause` and `orElse` keep `Needs<>` in the type. Code that is missing a service no longer type-checks.

### Behavior changes

- `catchTag`, `catchTags`, `catchSome`, `tapError` and `mapError` keep finalizer defects instead of dropping them.
- `runSync` interrupts an effect that suspends before throwing.
- Blank config values are no longer read as `0`.
- `Stream.range` counts down with a negative step. A step of 0 throws.
- An actor entity stopped by a defect is replaced on the next message.
- HTTP requests that die with a defect fire `onInterrupt`.
- Topology state is always cloned, so non-cloneable state now fails at batch size 1 too.
- `RedisRef` gains `setAndPublish` and `modifyAndPublish`.

## 0.11.0 (2026-12-19)

### 🚀 Features

- **docs:** compare profile outage recovery and show queue backpressure with async/await ([a083ba9](https://github.com/spilne/perfect/commit/a083ba9))
- **playground:** make the homepage stream editable in the guide and StackBlitz ([7999000](https://github.com/spilne/perfect/commit/7999000))

### Documentation and examples

- [Try a service outage](https://spilne.github.io/perfect/06-concurrency#try-a-service-outage) and compare a page that requires every result with one that displays partial data.
- [Edit the homepage stream](https://spilne.github.io/perfect/playground) and see how filtering changes which orders count toward a limit.
- Run the same example from the GitHub and npm quickstarts. The revised guides cover typed errors, services, retries and HTTP validation with shorter examples.
- The runtime API is unchanged from 0.10.0.

## 0.10.0 (2026-12-19)

### 🚀 Features

- ⚠️  simplify public APIs and harden Kafka recovery ([db092dc](https://github.com/spilne/perfect/commit/db092dc))
- add versioned codecs, Postgres leases and the Perfect compiler ([94d2ce5](https://github.com/spilne/perfect/commit/94d2ce5))

### ⚠️  Breaking Changes

- simplify public APIs and harden Kafka recovery  ([db092dc](https://github.com/spilne/perfect/commit/db092dc))

### Messaging, coordination and streams

- Use `versionedCodec(...).upgrade(...)` to decode and migrate historical messages while writing the latest payload type.
- `PgLeasePool` provides renewable leader and semaphore slots with per-slot fencing tokens and guarded transactions.
- Pending pure stream transforms feed `toArray`, `count`, `last` and `drain` directly.

### Comprehensions

- Compile Scala-style `.peff` files to TypeScript with `perfectc`, watch edits with `--watch`, and check committed output with `--check`.
- The Bun rewriter now recognizes typed `eff` calls and preserves record, string and template yields. The VS Code extension recognizes `.peff` and includes a `foryield` snippet.

### Runtime and worker diagnostics

- Native generators resume directly on the fiber. Typed failures survive yielding cleanup.
- `FiberDiagnostics.start({ onIssue })` reports blocked producers, pool waits, slow cleanup, long waits and growing scopes.
- Kafka and queue workers support `.deadLetter(sink).drainOn(signal, timeout).handle(handler)`.

### Breaking changes

- Keep the builder returned by Kafka `.monitor()` and `.recover()`. The original worker stays unchanged.
- Supply dependencies before `.runExit()` or `runSafe()` and handle failures before `runSync()`. Let `runSafe` infer the error.
- A new exception thrown in a generator is a defect. Use `yield* fail(error)` to signal a typed failure.

- Use `Retry.exponential("100ms").limit(3)`, `Retry.spaced`, and `retryHttp`. Removed `RetryPolicy`, `.withMaxRetries`, `.constant`, and the duplicate HTTP retry namespace. HTTP outcomes use `RetryAttempt.error` and `.isError`.
- Replace `fromPromise` with `tryPromise`, `raceFirst` with `race`, `raceAll` with `allSettled`, `.handleErrorWith` with `.catch`, and effect `.parMap` with `.parZipWith`.
- Use `Stream.repeatN`, `.dedupe`, and `.deadline` in place of `repeatWith`, `distinctBy`, and `timeoutTotal`.
- Use `QueueClosed`, `.close()`, `.isClosed`, and `.awaitClose` on queues. Use `AsyncScheduler`, `RedisSubscriptionRef`, and the types `Cause`, `Exit`, `Either`, and `Layer` without the trailing T.
- Kafka consumers use `rebalanceTimeout`. Removed the unused topology `onBackpressure` hook, `BackpressureStats`, and `bufferStats`.

### Reliability

- Cancelling a retry now preserves failures from the interrupted attempt's cleanup. A worker using `.recover()` reports a failed final commit when draining.

- Kafka workers discard offsets after a rejected consumer generation. A running worker with `.recover()` rejoins with a fresh consumer. Shutdown still reports the failed checkpoint.
- Kafka workers rotate bootstrap addresses on recovery and retry nested Platformatic responses only when every cause is transient.
- Pool shutdown attempts every release. Cancelled transaction checkouts roll back when the driver grants them. Redis drops broken subscriber connections and fences stale callbacks.
- Worker diagnostics flag sustained saturation and Kafka rebalance storms.

## 0.9.0 (2026-12-17)

### 🚀 Features

- unify queue workers and harden Kafka, topology and runtime lifecycles ([216b89e](https://github.com/spilne/perfect/commit/216b89e))
- add typed app lifecycles and fluent workers, harden delivery and topology recovery ([2e44a51](https://github.com/spilne/perfect/commit/2e44a51))
- harden delivery, add application telemetry and topology tests, and ship an order service example ([fd1c5b6](https://github.com/spilne/perfect/commit/fd1c5b6))

### 🩹 Fixes

- **connect:** preserve transport errors and remove recovered timeouts from worker types ([c6fe214](https://github.com/spilne/perfect/commit/c6fe214))
- **kafka:** suppress overlapping classic refetches on continuously owned Platformatic partitions ([dd1b86b](https://github.com/spilne/perfect/commit/dd1b86b))
- **kafka:** verify KafkaJS commits, fence lost assignments and coordinate worker recovery ([c040474](https://github.com/spilne/perfect/commit/c040474))
- **kafka:** propagate Platformatic rejoin errors without crashing the process ([24525fc](https://github.com/spilne/perfect/commit/24525fc))
- **stream:** isolate resource ownership across concurrent consumers and nested branches ([19f343a](https://github.com/spilne/perfect/commit/19f343a))

## 0.8.0 (2026-12-15)

### 🚀 Features

- **core:** add STM, fiber diagnostics, stream debugging, shrinking and parallel collections ([a30023b](https://github.com/spilne/perfect/commit/a30023b))

## 0.7.1 (2026-12-15)

This was a version bump only, there were no code changes.

## 0.7.0 (2026-12-15)

### 🚀 Features

- add transactions as effects ([3cf42a9](https://github.com/spilne/perfect/commit/3cf42a9))

### 🩹 Fixes

- **core:** type Random dependencies and streamline property testing ([f8406e5](https://github.com/spilne/perfect/commit/f8406e5))

## 0.6.1 (2026-11-08)

### 🚀 Features

- **net:** add service cluster facade ([#130](https://github.com/spilne/perfect/pull/130))

### 📦 Dependencies

- bump swc_core in /crates/swc-plugin-perfect in the swc group ([#122](https://github.com/spilne/perfect/pull/122))
- bump msgpackr from 1.12.1 to 2.1.0 ([#125](https://github.com/spilne/perfect/pull/125))
- bump the prod-minor-patch group across 1 directory with 2 updates ([#127](https://github.com/spilne/perfect/pull/127))
- bump the dev-minor-patch group across 1 directory with 13 updates ([#129](https://github.com/spilne/perfect/pull/129))

## 0.6.0 (2026-10-12)

### 🚀 Features

- **core:** resource.use(f) releases as soon as f is done ([fa67a7d](https://github.com/spilne/perfect/commit/fa67a7d))
- **core:** actors and keyed entities ([cc67548](https://github.com/spilne/perfect/commit/cc67548))
- **net:** WebSocket client connections ([0aefcb3](https://github.com/spilne/perfect/commit/0aefcb3))

### 🔥 Performance

- **net:** a networking perf suite, combined writes and chunked reads ([c18523e](https://github.com/spilne/perfect/commit/c18523e))

## 0.5.0 (2026-10-11)

### 🚀 Features

- **core:** make eff(($) => ...) type-check under tsc ([325f28d](https://github.com/spilne/perfect/commit/325f28d))
- **core:** read settings as typed effects with Config ([00847ee](https://github.com/spilne/perfect/commit/00847ee))
- **core:** carry request-scoped values with FiberLocal ([15c9543](https://github.com/spilne/perfect/commit/15c9543))
- **core:** batch lookups made together with RequestResolver ([4486e97](https://github.com/spilne/perfect/commit/4486e97))
- **core:** read the Clock and Random in use with currentClock and currentRandom ([f4b14b2](https://github.com/spilne/perfect/commit/f4b14b2))
- **core:** cancel with an AbortSignal, and hand one to tryPromise ([87bd49c](https://github.com/spilne/perfect/commit/87bd49c))
- **core:** resources and using declarations, both ways ([4559e82](https://github.com/spilne/perfect/commit/4559e82))
- **core:** Bulkhead, bounded concurrency with a bounded waiting line ([fb66b94](https://github.com/spilne/perfect/commit/fb66b94))
- **core:** cron schedules ([0f6a3d5](https://github.com/spilne/perfect/commit/0f6a3d5))
- **core:** TestRuntime, every test service in one call ([e09fd9e](https://github.com/spilne/perfect/commit/e09fd9e))
- **net:** add @spilne/perfect-net with typed connections and a network simulator ([fc47579](https://github.com/spilne/perfect/commit/fc47579))
- **net:** run channels over one connection and reconnect by themselves ([f75425b](https://github.com/spilne/perfect/commit/f75425b))
- **net:** cluster membership by gossip, consistent hashing and discovery ([17dd5b0](https://github.com/spilne/perfect/commit/17dd5b0))
- **net:** record a conversation and replay it in tests ([3ee84e1](https://github.com/spilne/perfect/commit/3ee84e1))
- **topology:** set records a step fails on aside with deadLetter ([6cf548d](https://github.com/spilne/perfect/commit/6cf548d))

### 🩹 Fixes

- **net:** drop needless type casts, test the failure paths, document the API ([fa3ba17](https://github.com/spilne/perfect/commit/fa3ba17))
- **topology:** don't run join key functions on skipped records ([2661110](https://github.com/spilne/perfect/commit/2661110))
- **topology:** a partition waiting for its lease no longer holds up the others; analyzer checks joins ([b00254c](https://github.com/spilne/perfect/commit/b00254c))

### 📦 Dependencies

- bump the dev-minor-patch group with 2 updates ([4d853a6](https://github.com/spilne/perfect/commit/4d853a6))

## 0.4.0 (2026-10-05)

### 🚀 Features

- **topology:** set event time explicitly with eventTime() ([b56400c](https://github.com/spilne/perfect/commit/b56400c))
- ⚠️  **topology:** close windows by watermark, drop late records ([b240b8d](https://github.com/spilne/perfect/commit/b240b8d))
- **topology:** name stateful steps so their state survives changes ([d0d599e](https://github.com/spilne/perfect/commit/d0d599e))

### 🩹 Fixes

- **core:** fix runSink, cached() and Layer.build typings ([0d604f7](https://github.com/spilne/perfect/commit/0d604f7))
- **core:** let Pipes.xml read tags split across pieces ([9d5b93e](https://github.com/spilne/perfect/commit/9d5b93e))
- **core:** fix typing gaps that the tests ran into ([4383d07](https://github.com/spilne/perfect/commit/4383d07))
- **http:** make MockHttpClient.getResponse decode like the real client ([4d68df4](https://github.com/spilne/perfect/commit/4d68df4))
- **release:** list dependency updates in the changelog ([89d3074](https://github.com/spilne/perfect/commit/89d3074))
- **topology:** start fresh when a partition comes back after a rebalance ([026f4e0](https://github.com/spilne/perfect/commit/026f4e0))
- **topology:** don't hang on shutdown waiting for interrupted work ([7f9b341](https://github.com/spilne/perfect/commit/7f9b341))
- **topology:** count each source record once ([882b960](https://github.com/spilne/perfect/commit/882b960))
- **topology:** run windows, process and dedupe after shuffle() ([cb10d61](https://github.com/spilne/perfect/commit/cb10d61))
- **topology:** be honest about options and how windows behave ([db6ad15](https://github.com/spilne/perfect/commit/db6ad15))

### 🔥 Performance

- **topology:** save join state per key ([928d2bc](https://github.com/spilne/perfect/commit/928d2bc))
- **topology:** commit and ack records in batches with ackBatchSize ([6f3a8ec](https://github.com/spilne/perfect/commit/6f3a8ec))
- **topology:** batch commits by default (ackBatchSize 100) ([973f714](https://github.com/spilne/perfect/commit/973f714))

### 📦 Dependencies

- bump effect to 4, swc_core to 81 and testcontainers ([6a6e5fc](https://github.com/spilne/perfect/commit/6a6e5fc))

### ⚠️  Breaking Changes

- **topology:** close windows by watermark, drop late records  ([b240b8d](https://github.com/spilne/perfect/commit/b240b8d))
  windows close on the partition's watermark instead of
  per key, finite sources emit their open windows at the end, late records
  are dropped, and WindowManager.add no longer returns closed sessions
  (use close(watermark) or flush()).
  * style(topology): format"
  M	documentation/18-topologies.md
  M	packages/topology/src/distributed-runner.ts
  M	packages/topology/src/index.ts
  M	packages/topology/src/stream-topology.ts
  M	packages/topology/src/topology-runner.ts
  M	packages/topology/src/types.ts
  M	packages/topology/src/window-manager.ts
  M	packages/topology/test/distributed-stateful.test.ts
  M	packages/topology/test/event-time.test.ts
  M	packages/topology/test/rebalance.test.ts
  M	packages/topology/test/stream-topology.test.ts
  A	packages/topology/test/watermarks.test.ts
  M	packages/topology/test/window-and-join-state.test.ts

## 0.3.1 (2026-10-04)

### 📦 Dependencies

- bump dependencies, actions and swc_core ([b897e94](https://github.com/spilne/perfect/commit/b897e94))

## 0.3.0 (2026-10-03)

### 🚀 Features

- **core:** add rethrow, the inverse of either/exit ([011c775](https://github.com/spilne/perfect/commit/011c775))
- ⚠️  **core:** make awaiting an effect opt-in ([761968c](https://github.com/spilne/perfect/commit/761968c))
- ⚠️  **core:** give fibers an error type and make join re-raise failures as they were ([7387bbe](https://github.com/spilne/perfect/commit/7387bbe))

### 🩹 Fixes

- **core:** create stream and sink state per run, not per description ([3dd3c3b](https://github.com/spilne/perfect/commit/3dd3c3b))
- **core:** remove waiters that give up from Queue, Semaphore and Pool ([b00f8ca](https://github.com/spilne/perfect/commit/b00f8ca))
- **core:** close each side of concat as soon as it ends ([a8a91d1](https://github.com/spilne/perfect/commit/a8a91d1))
- **core:** stop push streams from silently dropping values ([c7e79c2](https://github.com/spilne/perfect/commit/c7e79c2))
- **core:** correct hedged, retryWith, join, the circuit breaker and caches ([e006561](https://github.com/spilne/perfect/commit/e006561))
- **core:** per-run throttle state, collision-free metric keys, no stale offsets ([b62219e](https://github.com/spilne/perfect/commit/b62219e))
- **http:** don't cut off long-lived streams, and add an idle timeout ([cd69195](https://github.com/spilne/perfect/commit/cd69195))
- **http-otel:** propagate the request's own client span to downstream services ([2fe9091](https://github.com/spilne/perfect/commit/2fe9091))
- **kafka:** commit and read offsets for every partition, and stop leaking clients ([7bd31b7](https://github.com/spilne/perfect/commit/7bd31b7))
- **kafka:** share one assignment tracker that survives a failing listener ([1a813cf](https://github.com/spilne/perfect/commit/1a813cf))
- **otel:** export exact histogram values and reuse instruments ([ef2945c](https://github.com/spilne/perfect/commit/ef2945c))
- **postgres:** redeliver, dead-letter and parameterize PgQueue ([5a55060](https://github.com/spilne/perfect/commit/5a55060))
- **postgres:** make PgRateLimiter hold its limit under concurrency ([1d05777](https://github.com/spilne/perfect/commit/1d05777))
- **postgres:** stop PgChangeStream skipping rows and growing forever ([795f40c](https://github.com/spilne/perfect/commit/795f40c))
- **topology:** store windows per key and stop join state growing forever ([d245069](https://github.com/spilne/perfect/commit/d245069))
- **topology:** let processed-record dedupe expire everywhere ([50c8b71](https://github.com/spilne/perfect/commit/50c8b71))
- **transform:** one plugin for every entry point, and a linear-time rewriter ([2778021](https://github.com/spilne/perfect/commit/2778021))

### 🔥 Performance

- **core:** drain the scheduler on microtasks ([8acf511](https://github.com/spilne/perfect/commit/8acf511))
- **core:** make Pipes.lines and lengthPrefixed linear ([b41d33e](https://github.com/spilne/perfect/commit/b41d33e))
- **core:** move whole chunks through buffer, observe, groupWithin, debounce ([e904fb2](https://github.com/spilne/perfect/commit/e904fb2))
- **core:** cut allocations in the fiber runtime ([e06fcbc](https://github.com/spilne/perfect/commit/e06fcbc))
- **core:** faster chunk loops and lazier sources ([b1db2d1](https://github.com/spilne/perfect/commit/b1db2d1))
- **core:** let WorkerPool hand tasks to workers as they free up ([3852f0f](https://github.com/spilne/perfect/commit/3852f0f))
- **http:** parse SSE and NDJSON without a stream per line ([6d10477](https://github.com/spilne/perfect/commit/6d10477))
- **postgres:** send pgmq batches in one call and stop building a stream per message ([b6dc0e3](https://github.com/spilne/perfect/commit/b6dc0e3))
- **redis:** reuse connections for blocking commands ([ed6528a](https://github.com/spilne/perfect/commit/ed6528a))
- **redis:** stop recreating the stream group and batch recovery calls ([7339d17](https://github.com/spilne/perfect/commit/7339d17))
- **redis:** share one subscriber connection across RedisPubSub subscriptions ([e212532](https://github.com/spilne/perfect/commit/e212532))

### ⚠️  Breaking Changes

- **core:** give fibers an error type and make join re-raise failures as they were  ([7387bbe](https://github.com/spilne/perfect/commit/7387bbe))
  join no longer fails with Throws<Cause>. A child's
  typed error arrives as itself, and defects and interrupts are no
  longer catchable typed errors."
  M	documentation/06-concurrency.md
  M	packages/core/src/constructors.ts
  M	packages/core/src/fiber.ts
  M	packages/core/src/runtime.ts
  M	packages/core/src/syntax/fiber.ts
  M	packages/core/test/type-errors.ts
  A	packages/core/test/typed-join.test.ts
- **core:** make awaiting an effect opt-in  ([761968c](https://github.com/spilne/perfect/commit/761968c))
  `await eff` no longer runs the effect unless
  "@spilne/perfect-core/thenable" has been imported."
  M	documentation/01-getting-started.md
  M	documentation/03-syntax.md
  M	packages/core/package.json
  M	packages/core/src/syntax/index.ts
  A	packages/core/src/thenable.ts
  M	packages/core/test/thenable.test.ts
  M	packages/integration/src/adapter-suite.ts
  M	packages/integration/test/kafka.test.ts
  M	packages/kafka/test/kafka-topic.test.ts
  M	packages/postgres/test/integration.test.ts
  M	packages/postgres/test/pg-queue.test.ts
  M	packages/postgres/test/pgmq-queue.test.ts
  M	packages/redis/test/integration.test.ts
  M	packages/redis/test/redis-channel.test.ts
  M	packages/redis/test/redis-stream.test.ts
  M	scripts/smoke-package-exports.ts

## 0.2.0 (2026-09-18)

### 🚀 Features

- **core:** add Stream.toAsyncIterable ([99fbfd0](https://github.com/spilne/perfect/commit/99fbfd0))
- **core:** add bounded-concurrency forEachPar ([c3479f4](https://github.com/spilne/perfect/commit/c3479f4))
- **core:** add concurrent stream flattening ([d3be6cc](https://github.com/spilne/perfect/commit/d3be6cc))
- **core:** add uninterruptibleMask ([20294f7](https://github.com/spilne/perfect/commit/20294f7))

### 🩹 Fixes

- **build:** emit explicit .js extensions in published JS and declarations ([eacf9ca](https://github.com/spilne/perfect/commit/eacf9ca))
- **ci:** stabilize Redis tests and restore Node test spies ([2206436](https://github.com/spilne/perfect/commit/2206436))
- **core:** ignore repeated interrupt() until the queued one is delivered ([992c3b2](https://github.com/spilne/perfect/commit/992c3b2))
- **core:** address toAsyncIterable review feedback ([472264c](https://github.com/spilne/perfect/commit/472264c))
- **core:** make forEachPar lazy, drain-aware, and cheaper per item ([1068fc5](https://github.com/spilne/perfect/commit/1068fc5))
- **core:** keep finalizers when a pending interrupt meets a finalizer boundary ([47117ba](https://github.com/spilne/perfect/commit/47117ba))
- **core:** ignore callbacks from a wait the fiber has already left ([7eb3580](https://github.com/spilne/perfect/commit/7eb3580))
- **core:** interrupt a queued or running fiber without a second loop run ([cb09d64](https://github.com/spilne/perfect/commit/cb09d64))
- **core:** harden parJoin retry, validation, and finalizer failures ([df1523b](https://github.com/spilne/perfect/commit/df1523b))
- **core:** keep stream operator fibers alive across racing pulls ([67a7188](https://github.com/spilne/perfect/commit/67a7188))
- **core:** look past empty chunks in head, collectFirst and last ([6b865ac](https://github.com/spilne/perfect/commit/6b865ac))
- **core:** reject invalid stream counts and windows instead of clamping ([1b3b0da](https://github.com/spilne/perfect/commit/1b3b0da))
- **core:** keep an interrupted fiber from recovering through error handlers ([e829772](https://github.com/spilne/perfect/commit/e829772))
- **core:** close interrupt() edge cases around dropped runs and cancelers ([4aefb4b](https://github.com/spilne/perfect/commit/4aefb4b))
- **core:** keep stream run fibers owned until they have stopped ([124b6f4](https://github.com/spilne/perfect/commit/124b6f4))
- **core:** resume only retried stream pulls and keep delivered failures ([81e7a9b](https://github.com/spilne/perfect/commit/81e7a9b))
- **core:** validate the remaining stream durations ([d280bae](https://github.com/spilne/perfect/commit/d280bae))
- **core:** keep forEachPar waiting for children under sticky interruption ([4c06bd4](https://github.com/spilne/perfect/commit/4c06bd4))
- **core:** give back a value handed to a waiter interrupted before it runs ([495a1d9](https://github.com/spilne/perfect/commit/495a1d9))
- **core:** return from all() and race() only after their children finish ([72b076a](https://github.com/spilne/perfect/commit/72b076a))
- **core:** keep a Ready fiber's pending failure when it is interrupted ([d370b4b](https://github.com/spilne/perfect/commit/d370b4b))
- **core:** settle ordered parEvalMap slots when a worker is interrupted ([e7bac55](https://github.com/spilne/perfect/commit/e7bac55))
- **core:** install cleanup before singleflight and generators start work ([71a3e90](https://github.com/spilne/perfect/commit/71a3e90))
- **core:** keep stream run bookkeeping working under sticky interruption ([b2dd423](https://github.com/spilne/perfect/commit/b2dd423))
- **core:** count every step against the op budget again ([bdda6c0](https://github.com/spilne/perfect/commit/bdda6c0))
- **core:** keep a queue FIFO when several takers give items back ([7dff8bd](https://github.com/spilne/perfect/commit/7dff8bd))
- **core:** keep a Pool slot counted until a rejected resource is replaced ([5cc6e5f](https://github.com/spilne/perfect/commit/5cc6e5f))
- **core:** guard a throwing onDiscard and settle all()/race() causes the same way ([b10879d](https://github.com/spilne/perfect/commit/b10879d))
- **core:** enable the handoff tie tests and join cut-pull cleanup failures ([7142253](https://github.com/spilne/perfect/commit/7142253))
- **core:** run forEachPar on ChildGroup ([b736594](https://github.com/spilne/perfect/commit/b736594))
- **core:** keep a failing takeUntil signal when the cut pull's cleanup fails ([88593cd](https://github.com/spilne/perfect/commit/88593cd))
- **core:** fail switchMap when a switched-out inner fails to clean up ([216f42f](https://github.com/spilne/perfect/commit/216f42f))
- **core:** fail stream operators when a source interrupts itself ([ee4742a](https://github.com/spilne/perfect/commit/ee4742a))
- **core:** keep interrupting a fiber whose canceler throws ([54e0faa](https://github.com/spilne/perfect/commit/54e0faa))
- **core:** raise an interrupt that arrives during the fiber scope close ([01ed644](https://github.com/spilne/perfect/commit/01ed644))
- **core:** fail retried pulls again when a delivered cause holds an interrupt ([6803edf](https://github.com/spilne/perfect/commit/6803edf))
- **core:** keep a throwing canceler's defect when the fiber completes early ([289f45d](https://github.com/spilne/perfect/commit/289f45d))
- **core:** let a takeUntil signal that ends empty leave the source pull alone ([b30439e](https://github.com/spilne/perfect/commit/b30439e))
- **core:** make every read of a forEachPar item a defect when it throws ([edbb9b1](https://github.com/spilne/perfect/commit/edbb9b1))
- **core:** settle a stopped ChildGroup only once its stop hook has run ([0c71da2](https://github.com/spilne/perfect/commit/0c71da2))
- **core:** keep a throwing onDiscard's defect when it interrupts its fiber ([7372722](https://github.com/spilne/perfect/commit/7372722))
- **core:** export the public types the root barrel was hiding ([d3ff124](https://github.com/spilne/perfect/commit/d3ff124))
- **core:** spawn the worker executor from a path the published package ships ([ba085ea](https://github.com/spilne/perfect/commit/ba085ea))
- **http:** report interrupted requests to middleware ([f595839](https://github.com/spilne/perfect/commit/f595839))
- **perf:** warm the stream traversal benchmark past its settle ([ff0bf90](https://github.com/spilne/perfect/commit/ff0bf90))
- **perf:** confirm a flagged regression before failing the build ([9f5bd39](https://github.com/spilne/perfect/commit/9f5bd39))
- **postgres:** unlisten when a change stream subscriber is interrupted as LISTEN completes ([63797e6](https://github.com/spilne/perfect/commit/63797e6))
- **redis:** push back an item or token popped for an interrupted waiter ([2826cab](https://github.com/spilne/perfect/commit/2826cab))
- **redis:** keep locks, permits and breaker probes safe under interruption ([a9e04b8](https://github.com/spilne/perfect/commit/a9e04b8))
- **redis:** decode a RedisQueue item in the step that receives it ([095d824](https://github.com/spilne/perfect/commit/095d824))

### 🔥 Performance

- **core:** avoid temporary arrays in stream chunk traversal ([a55b92d](https://github.com/spilne/perfect/commit/a55b92d))
- **core:** close eff() generators without tracking their state ([823fa89](https://github.com/spilne/perfect/commit/823fa89))
- **core:** count only effects, not values, against the op budget ([3cd466a](https://github.com/spilne/perfect/commit/3cd466a))
- **core:** mark a pause on a value without adding a Fiber field ([30e2785](https://github.com/spilne/perfect/commit/30e2785))
- **core:** trim ChildGroup bookkeeping for all() and race() ([2a55a41](https://github.com/spilne/perfect/commit/2a55a41))
- **core:** skip the TaggedError payload serialisation when props carry a message ([4987587](https://github.com/spilne/perfect/commit/4987587))

## 0.1.0 (2026-09-11)

### 🚀 Features

- **core:** add Promin stream conveniences and retry API refinements ([6bee020](https://github.com/spilne/perfect/commit/6bee020))
- **core:** add Stream.scanEffect and Pipe constructors ([e503177](https://github.com/spilne/perfect/commit/e503177))
- **core:** add RawStream escape hatch ([c98be73](https://github.com/spilne/perfect/commit/c98be73))
- **core:** add Layer.build auto-wiring with cycle detection ([3ab0c5f](https://github.com/spilne/perfect/commit/3ab0c5f))
- **core:** add FileSystem service and Console.readLine ([81d7081](https://github.com/spilne/perfect/commit/81d7081))
- **docs:** add Stream playground template and docs integration ([0dec88c](https://github.com/spilne/perfect/commit/0dec88c))
- **http:** add retryHttp docs and Retry namespace examples ([4ec61f9](https://github.com/spilne/perfect/commit/4ec61f9))
- **release:** use shared Nx versions and tag-triggered publishing ([0bc5aca](https://github.com/spilne/perfect/commit/0bc5aca))

### 🩹 Fixes

- **ci:** repair the three failures in the first real CI run ([1111610](https://github.com/spilne/perfect/commit/1111610))
- **ci:** upload hidden .perf artifact, and de-flake the Redis breaker test ([4b3a1fd](https://github.com/spilne/perfect/commit/4b3a1fd))
- **core:** repair the three standing typecheck errors ([da72c9c](https://github.com/spilne/perfect/commit/da72c9c))
- **http:** keep the response body readable after the fetch effect ([3f2277b](https://github.com/spilne/perfect/commit/3f2277b))
- **perf:** stop gating on benchmarks below the runner's timing floor ([0dc2138](https://github.com/spilne/perfect/commit/0dc2138))
- **playground:** use retry config object in source retry scenario ([19af0dd](https://github.com/spilne/perfect/commit/19af0dd))
- **release:** pin the Rust toolchain and stop pinning a stale Bun ([7413132](https://github.com/spilne/perfect/commit/7413132))
- **release:** pass npm credentials through Bun token variable ([7877758](https://github.com/spilne/perfect/commit/7877758))
- **zed:** stop the extension hijacking every TypeScript file ([0ccf3c0](https://github.com/spilne/perfect/commit/0ccf3c0))

### 🔥 Performance

- replace the absolute gate with a same-run baseline comparison ([c0e805b](https://github.com/spilne/perfect/commit/c0e805b))
- **gate:** tighten thresholds from 4-233x headroom to 4-13x ([f703e12](https://github.com/spilne/perfect/commit/f703e12))

## Pre-release development

Add typed stream recovery, source-reacquiring `retryFrom`, effect-preserving
queue bridges, `takeUntil`, and reliable single-pass `observe`/
`broadcastThrough` with structured finalization. Harden CSV parsing across
chunk boundaries and make base64 pipes binary-safe with UTF-8 text helpers.

Initialize fluent effect syntax when consumers import `@spilne/perfect-core/stream`
directly, cover the standalone subpath with the package export smoke test, and
complete the Promin-compatible stream convenience surface: custom equality for
`changes`, pacing and pausing, factory repetition, multi-stream merge, detached
taps, full-Cause helpers, terminal collection helpers, and typed whole-stream
deadlines. `RetryPolicy.exponential` now accepts object options and the builder
includes equal jitter; retry primitives are also available from the focused
`@spilne/perfect-core/retry` subpath.
