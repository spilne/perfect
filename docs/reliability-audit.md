# Reliability and API review

This review follows a job from acquisition through processing, acknowledgement,
cancellation and restart. The main risk is a mismatch between the point where
an application considers work finished and the point where its connector
records progress. Library tests can reproduce those failure modes. Identifying
the cause of a particular production incident also requires that deployment's
logs, group changes and committed offsets.

## Operating a worker

Build the effect once, return the full write effect in the handler, and run it
at the application boundary. The [worker guide](../documentation/16-messaging.md#choose-a-worker)
compares all four connectors. The [PGMQ example](../packages/postgres/examples/01-pgmq-worker.ts)
also closes the SQL client on exit.

- Use `app.run({ signal })` after resolving errors and dependencies. Use
  `app.runExit({ signal })` to distinguish interruption from a failed commit.
  The fluent runner delegates to the same implementation as the standalone helper.
- Use an idempotency key from the source record. A completed write can replay if
  the process stops before acknowledgement. The general worker API makes no
  atomicity guarantee across a database, a broker and an external service.
- For a Kafka incident, line up handler duration, heartbeat gaps, assignments,
  revocations, commit failures and process restarts by group and instance.
  A shutdown during connection setup could cause a late join. Repeated
  restarts could amplify that into membership churn. Steady assignments with
  a growing gap between delivered and committed records point toward slow
  processing or a commit failure. Confirm with handler and broker logs.
- For PostgreSQL and Redis queues, size visibility or minimum idle time above
  the observed tail latency of work plus acknowledgement. A long handler can
  overlap a redelivery. PGMQ supports manual extensions and opt-in automatic renewal. Redis recovery must
  be configured for abandoned entries.

## Results by module

| Module | Behavior checked or changed | Remaining boundary |
| --- | --- | --- |
| Core effects and scheduling | Reentrant shutdown shares one promise. Barrier tests prove overlapping work without a wall-clock speed requirement. Worker tests coordinate using shared memory. | Graceful shutdown waits for all closers and intentionally absorbs failures. Await the resource's own close when the caller needs its failure. |
| Core streams and connect | Queue workers reuse stream finalization and bounded parallel traversal. Each handler finishes before its acknowledgement. The next batch waits for the current one. | One slow job can delay the next batch. This favors bounded lease exposure over speculative reads. |
| Kafka | Guarded connect, subscribe and seek against closing during startup. Checked per-partition order, failure watermarks, replay and shutdown sampling. | A subscription handle owns a single consumer. Use a fresh handle for another run. |
| KafkaJS | Redpanda and Apache Kafka conformance covered callback consumption, seek, batch emission and commits. A broker restart drill checked resumed progress. | Rebalance timeout controls group rejoin. Set processing deadlines separately. |
| Platformatic | A Node subprocess exercised Apache Kafka with both classic and consumer protocols while another member joined a backlog. Five replacements under load brought each protocol to 10,040 distinct records with final committed offsets 5,073 and 5,007 including 40 warmup records. | Native streaming has no callback fetch batches. The batch emission test is intentionally skipped. Classic timing overrides do not apply to the consumer protocol. |
| Topology | Managed shutdown propagates subscription close failures after draining. A regression test checks the commit, acknowledgement and release sequence. | Exactly-once delivery requires a shared transaction domain. Inspect branch exits as well as shutdown. |
| PostgreSQL | Real queue tests cover failed work becoming visible again. Change stream matching pairs one notification with one equal poll row, preserving repeated inserts. | Payload matching cannot prove event identity. Commits behind the polling cursor can escape replay. Prefer an outbox or queue for durable work. |
| PGMQ | Tested actual visibility expiry, ordered group reads, parallel handlers, failed acknowledgements, typed decode errors, and missed visibility extensions. Unsafe numeric delivery IDs fail before acknowledgement. | The public ID type is still numeric. A full bigint API needs a migration. An acknowledgement by ID cannot fence an expired lease. |
| Redis | Recovery follows empty claim pages, advances the legacy pending cursor precisely, and allocates reader state per subscription. The worker acknowledges successful handlers individually. | Plain subscription acknowledges a batch before downstream handling. Use the worker or manual acknowledgement for durable effects. |
| Networking | Concurrent reconnects share a single attempt. Reusing the effect creates independent lifetimes. Closing an inbox wakes every reader. WebSocket overflow closes with code 4009 after the configured unread limit. | Reconnection cannot restore missed application messages. Resend requires idempotency. |
| HTTP | SSE parsing ignores control-only blocks, preserves blank data lines and validates retry and ID fields. | A final pending event is still flushed at EOF. Applications own reconnect and replay policy. |
| HTTP OpenTelemetry | Failed requests no longer copy the full error message into span status or exceptions. Default URL fields omit credentials, fragments and query strings. | Paths, route labels and caller-supplied span names still require care. |
| OpenTelemetry | Registry resets invalidate the exported counter baseline even when a recreated counter has the same value. | Close the exporter to unregister histogram forwarding. |
| TypeScript transform | Regression coverage for regex character classes, braces, statement separators and ordinary division. | Slash recognition is heuristic. Generator syntax remains the portable choice for complex control flow. |
| Integration and tooling | Kafka chaos tests have explicit time budgets. Node fixtures cover ESM main-module detection and execute a Node-targeted bundle under Node. Checked package exports, examples, playground scenarios and documentation embeds. | The VS Code and Zed extensions received static review only. SWC implementation work remains deferred. |

## API follow-up

The [worker guide](../documentation/16-messaging.md) covers explicit replay,
schema inference and common monitoring. The [database guide](../documentation/17-distributed-backends.md)
uses the typed ioredis adapter and shows opt-in PGMQ renewal. The
[topology guide](../documentation/18-topologies.md#scoped-execution) covers
scoped execution. Monitoring adds work on each message and sampling adds
driver queries. Measure both with the same handler and traffic mix before
choosing a production interval.

## Reproducing checks

```sh
bun run typecheck
bun run lint
bun run fmt:check
bun run documentation:check
bun run documentation:build:html
bun run build:packages
bun run smoke:packages
bun test --coverage --recursive packages/
bun run test:node
PERFECT_INTEGRATION=1 KAFKA_FULL=1 KAFKA_CHAOS=1 bun test packages/integration
```

Use a local Docker daemon for the database and broker tests and the repository's
Node version for the compatibility suite. The failure drills use test containers.
No production group or production database is needed.

## Rolling deployments and shutdown

Run the live handoff test with extra replacements under load.

```sh
KAFKA_CHAOS=1 PERFECT_INTEGRATION=1 KAFKA_SOAK_ROUNDS=5 bun test packages/integration/test/kafka-chaos.test.ts
```

Each round publishes another 1,000 records and replaces the active consumer
during processing. The test checks distinct values and the two final committed
offsets. Duplicates remain possible. A separate KafkaJS test restarts the
broker. These short container runs cannot establish an incident's root cause
or predict production latency. Node's negative timeout warning in the handoff
fixture was traced to KafkaJS 2.2.4 request scheduling during topic setup.

The [worker guide](../documentation/16-messaging.md#finish-active-work-on-shutdown)
explains how to allow active handlers to acknowledge before disconnect.
Use the [transactional inbox and outbox](../documentation/17-distributed-backends.md#deduplicate-an-order-and-publish-through-an-outbox)
when replaying a database write could create duplicate events.

## Worker load profile

A local Bun 1.4.4 CPU profile put 17.2% of self time in the fiber loop and
12.8% in effect node construction. A parallel queue worker was creating a
batch wrapper and scheduling parallel traversal even for a single message.
The worker now consumes native chunks and processes a singleton directly.
With eight slots and single-message reads, a five-round profile measured
1.31 million deliveries/s before and 2.54 million after the change. For
eight-message reads the same short run measured 4.31 million before and
3.87 million after. These are single-machine observations with profiling
enabled, so they cannot establish a general speedup.

A separate unprofiled run used 16 measured rounds of 250,000 messages per
configuration plus one warmup. It verified 25.5 million handler completions
and acknowledgements across six configurations. The final post-GC heap
reading in every configuration was within 50 KiB of its first reading.

| Slots | Read size | Median deliveries/s | With monitoring |
| --- | --- | --- | --- |
| 1 | 1 | 2,429,298 | 1,543,386 |
| 8 | 1 | 2,723,050 | 1,648,417 |
| 8 | 8 | 5,015,255 | 2,270,876 |

Monitoring has a measurable cost when the handler only increments a counter.
The test excludes external I/O and does not predict broker throughput or
long-term memory use. See the [load harness](../scripts/perf/README.md#queue-worker-throughput-and-heap).

## 0.9.0 candidate review

Run `bun run ci` and `VERSION=0.9.0 bun scripts/release.ts --dry-run`.
The release tooling accepts stable versions and the preview leaves all
manifests and tags untouched.

- `smoke:packages` checks 683 named exports across 21 entry points from
  v0.8.0 against built declarations. The Kafka consumer fixture also checks
  type inference and expected compilation failures. Other signature changes
  and behavioral compatibility still need review.
- `documentation:check` verifies embedded regions against their source,
  compiles the example projects and checks inline TypeScript against
  typed application fixtures. Snippets containing `yield*` use generator
  context. PostgreSQL compiles its examples in its own package type check.
- The [property tests](../packages/core/test/hardening.test.ts) and
  [Kafka cursor model](../packages/kafka/test/partition-progress-property.test.ts)
  use fixed seeds and bounded shrinking. Reproduce the generated sequence
  with the same seed and count. Preserve the smallest counterexample as a
  regression test when fixing a failure.

### Upgrade considerations

Keep the return value of each Kafka configuration step. For event-time
windows, specify `.eventTime()` if payload timestamps must win over Kafka
timestamps. Invalid worker settings now fail early with `WorkerConfigError`.
A new offset frontier clears previously buffered completions. Stop callbacks
from old ownership before resetting a tracker. Use a separate tracker per
generation when old work may still finish.

Adaptive concurrency is opt-in. With synthetic service capacity reduced from
eight to three, 26 of 192 calls exceeded the latency target with adaptation,
compared with 120 at a fixed eight slots. The initial unconstrained batch took
210 virtual milliseconds with adaptation and 120 with fixed concurrency.
These are simulation results only.

## Delivery boundaries and replay

A successful handler and its acknowledgement are separate operations. If the
process dies between them, the next consumer can repeat the write. Persist a
stable event ID with the business change and outbox insert in one transaction.

| Source | What protects progress | Failure or transfer |
| --- | --- | --- |
| Kafka | Sequential processing per partition and contiguous completed offsets | Rebalances can replay records. Failed final commits fail the app. |
| PgQueue | Each claim has a fresh lock token | A stale worker fails with queue.ack. Manual stale acknowledgements remain harmless no-ops. |
| PGMQ | Visibility timeout, optional renewal and checked delete/archive | Renewal failure interrupts the handler. Message IDs do not fence another reader after expiry. |
| Redis Streams | Atomic owner check and XACK on envelope and dead-letter acknowledgement | Stale ownership fails the delivery. Use distinct consumer names. Reusing a name does not fence earlier deliveries. |

Redis envelope acknowledgement requires EVAL, XPENDING and XACK. Manual
acknowledge(id) and the auto-ack subscription have different semantics. Use
workers for durable writes. A dead-letter copy may be repeated after a crash.
Test shutdown during writes, before acknowledgement and after a lost lease
with the worker-policy, Kafka worker and Redis/PostgreSQL integration suites.

Run the live handoff and broker restart tests with Docker using
`PERFECT_INTEGRATION=1 KAFKA_CHAOS=1 KAFKA_SOAK_ROUNDS=3 bun test packages/integration/test/kafka-chaos.test.ts`.
Increase rounds for longer runs. Each round adds 1,000 messages per Platformatic
protocol and 500 for KafkaJS. Reports include replay, lag, commits, rebalances
and heap samples. The test retains IDs for gap detection, so heap growth alone
does not demonstrate a leak. The deadline checks detect stalled recovery.
Before the fix, one three-round run reached all 8,040 expected IDs per protocol, with 2,463
replays on classic and zero on consumer. Counts depend on handoff timing.

A second run reproduced classic replay (2,514 repeated deliveries). Both
protocols committed offsets 4,067 and 4,013, matching the high watermark of
each partition independently. The 8,080-record input includes 40 priming records
and 40 more records after handoff. Consumers processed
8,040 distinct post-priming IDs. These observations do not establish the cause
of production rebalances. Capture assignment changes, partition offsets and
handler timing together before changing a production group's configuration.

### Classic group rejoin regression

In an instrumented run with Platformatic 2.14.0, the first reader kept
partition 0 across generations 3 and 4. At rejoin it had yielded offset 2,073
and the broker position was 85. The native stream drained its buffered records
through 2,538, then resumed at 85. The adapter now skips overlapping offsets in
the same continuously owned subscription. This check does not acknowledge
anything. Loss of ownership discards that partition's cursor. A new owner can
replay the uncommitted suffix, and messages tagged with an older generation
cannot advance the new owner's cursor. Explicit seeks bypass the check.

The live regression checks repeated IDs on the original worker, coverage
of every input ID across workers, and the committed offset of each partition
against its broker high watermark. This checks a consequence of rebalancing.
Investigate frequent group changes separately.

## Consumer compatibility

Run `bun run build:packages` followed by `bun run smoke:packages`. The API
check verifies the v0.8.0 export list and compiles the consumer in
`scripts/compat-v0.8.0.mts` against emitted declarations. Its inferred effect,
error, stream, publishing and topology types were checked against the v0.8.0
source tag. Test new APIs separately from the frozen consumer. This covers
representative callers, not every possible downstream TypeScript program.
