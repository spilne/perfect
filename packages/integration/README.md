# @spilne/perfect-integration

Testcontainers-based Kafka integration tests and shared Redis/PostgreSQL
container helpers. This package is private and never published. The default
test command can discover it, but CI skips its container-backed suites unless
`PERFECT_INTEGRATION=1` is set.

## Running

Requires a running Docker daemon. First run pulls images (may take minutes).

```bash
bun run build:packages && PERFECT_INTEGRATION=1 bun run smoke:orders  # install packed packages outside the workspace
bun test packages/integration        # from the repo root
KAFKA_FULL=1 bun test packages/integration  # include Apache Kafka and Platformatic
PERFECT_INTEGRATION=1 KAFKA_FULL=1 KAFKA_CHAOS=1 bun test packages/integration  # include restart and rebalance drills
cd packages/integration && bun test  # or from the package
```

Without Docker the suites skip cleanly (a note is printed), so a plain
`bun test --recursive packages/` stays green anywhere. In CI the suites also
skip unless `PERFECT_INTEGRATION=1` is set — this package is opt-in.

`KAFKA_FULL=1` additionally runs the `@platformatic/kafka` lane of the adapter
conformance suite against real Apache Kafka. That adapter negotiates a Metadata
API version Redpanda does not advertise (`PLT_KFK_UNSUPPORTED_API`), and its
consumer does not run on Bun at all, so the lane needs both the JVM broker and
a Node subprocess — see below. CI sets both flags to exercise both adapters. The default local Redpanda lane exercises the KafkaJS
adapter and needs neither.

## Adapter conformance suite

`src/adapter-suite.ts` holds one suite of cases that every Kafka adapter must
pass, written against the `@spilne/perfect-kafka` port rather than any driver. It
imports no test framework, because the adapters do not share a runtime:

| Adapter        | Runtime          | Broker                        | Binding                             |
| -------------- | ---------------- | ----------------------------- | ----------------------------------- |
| `kafkajs`      | Bun, in-process  | Redpanda and Apache Kafka     | `test/kafka-conformance.test.ts`    |
| `platformatic` | Node, subprocess | Apache Kafka (`KAFKA_FULL=1`) | bundled via `src/run-suite-node.ts` |

The Node lane bundles the same suite with the `bun build` CLI, runs it under
the package-local Node binary, and projects the per-case results back into
individual `it()`s so a failure names the case that failed.

Optional members of the port (`run`/`eachBatch`, `stream`, `seek`,
`onPartitionsAssigned`, `createTopics`, `fetchTopicPartitionCount`) are
declared per adapter in `ADAPTER_PROFILES`. A case that needs a member an
adapter does not implement is reported as **skipped**, not failed — so
`platformatic`, a stream-mode driver with no `run()`, skips the `batchEmit`
case instead of failing it.

Adding an adapter means adding one entry to `ADAPTER_PROFILES`, one client
factory in `run-suite-node.ts` (or one `inProcessSuite` call if it runs on
Bun), and nothing else.

## Containers

| Backend              | Image                           | Used by                                                                     |
| -------------------- | ------------------------------- | --------------------------------------------------------------------------- |
| Kafka (default)      | `redpandadata/redpanda:v24.3.7` | `withKafka`                                                                 |
| Kafka (full, opt-in) | `confluentinc/cp-kafka:8.2.2`   | `withApacheKafka` (`KAFKA_FULL=1`)                                          |
| Redis                | `redis:7-alpine`                | `withRedis`; the Redis package has its own suite using the same image       |
| Postgres             | `postgres:17-alpine`            | `withPostgres`; the PostgreSQL package has its own Postgres and PGMQ suites |

## Layout

- `src/infra.ts` — container lifecycle wrappers (`withKafka`, `withRedis`,
  `withPostgres`, `withAll`), Docker gating, `eventually()`, `uniqueName()`.
- `@spilne/perfect-kafka-kafkajs` — KafkaJS → `KafkaClient`, branding identifiers at
  the driver boundary.
- `@spilne/perfect-kafka-platformatic` — Platformatic's event-emitting
  `MessagesStream` → bounded Perfect stream bridge.
- `test/kafka.test.ts` — round-trip, batched-commit, and shuffle-transport
  suites against a real broker.

The Redis and PostgreSQL real-service tests live in
`packages/redis/test/integration.test.ts` and
`packages/postgres/test/integration.test.ts`, respectively. They are reported
by the recursive repository test command and skip cleanly when Docker is not
available.

## Kafka failure drills

Run `PERFECT_INTEGRATION=1 KAFKA_CHAOS=1 bun test packages/integration/test/kafka-chaos.test.ts`
with Docker. Scheduled and manually dispatched CI runs enable these drills.
The Platformatic test joins a second consumer during a backlog, slows the
handlers, removes a consumer, and checks the remaining worker's progress
under both group protocols. The KafkaJS test restarts a disposable Redpanda
broker and verifies the next checkpoint. A separate test cuts only the
consumer connections and checks that offsets stay fixed until reconnection.
Set `KAFKA_SOAK_ROUNDS=30` with `KAFKA_CHAOS=1` to exercise 30 additional
worker handoffs per protocol and 30 additional broker restarts. These tests use local containers.

Set `KAFKA_HANDOFF_PROTOCOL=classic` or `consumer` to isolate one Platformatic
protocol. The default runs both. A generation rejection during an overlapping
handoff requires the replacement worker to commit through that round before
the next round starts. Failure of the last worker's final commit always fails
the test.
