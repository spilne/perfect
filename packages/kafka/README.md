# @spilne/perfect-kafka

Kafka backend for the `@spilne/perfect-core/connect` contracts. `KafkaTopic<T>`
implements `Partitionable`, `Replayable`, `Acknowledgeable`, `KeyedSinkable`,
and `Checkpointable`, so a topic plugs directly into anything that consumes
those contracts — `@spilne/perfect-topology` DAGs included. The Kafka-specific
machinery (offsets, partitions, consumer groups, the eachMessage/eachBatch
driver model) lives here; the queue-agnostic layer (`Envelope`,
`OffsetTracker`, `autoCommitBatchWithin`, …) stays in `@spilne/perfect-core/connect`.

## Install

```bash
bun add @spilne/perfect-kafka @spilne/perfect-kafka-kafkajs kafkajs
```

**No driver is bundled.** Install `@spilne/perfect-kafka-kafkajs` for KafkaJS on Bun
or Node.js, or `@spilne/perfect-kafka-platformatic` for Platformatic Kafka on Node.js.
You can also implement the small `KafkaClient` driver interface directly.

## Quickstart

```ts
import { fromPromise } from "@spilne/perfect-core";
import { GroupId, kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";

interface Order {
  id: string;
  amount: number;
}

const orders = kafkaConfig<Order>()
  .client(
    createKafkajsClient({
      brokers: ["localhost:9092"],
      clientId: "billing-service",
    }),
  )
  .topic("orders")
  .group("billing")
  .consumer({ sessionTimeout: 30_000 })
  .build();

// produce — JSON codec by default; call .codec(myCodec) on the builder to override
// Use a dedicated demo topic. Replay can return an older order on a populated topic.
try {
  await orders.publish({ id: "o-1", amount: 42 }, { key: "o-1" }).orDie().run();
  const [first] = await orders
    .subscribeFrom({ group: GroupId("preview"), offset: { type: "earliest" } })
    .take(1)
    .toArray()
    .orDie()
    .run();
  console.log(first);
} finally {
  await orders.disconnect();
}
```

## Run a worker

Finish a topic configuration with `.worker()` to build a consumer application.
If you already have a topic, start with `orders.worker(...)`. Both paths use
the same partition scheduler. The handler returns an effect, and `.handle()`
returns the worker effect with its dependencies and errors intact.

```ts
const billing = kafkaConfig<Order>()
  .client(createKafkajsClient("localhost:9092"))
  .topic("orders")
  .group("billing")
  .worker({ concurrency: 8, onMissingOffset: "earliest" })
  .recover({ times: 4 })
  .monitor({ onSample: (health) => console.log(health) })
  .handle((order, { topic, partition, offset }) =>
    fromPromise(
      () => saveOrder(order, { idempotencyKey: `${topic}/${partition}/${offset}` }),
      (cause) => cause,
    ),
  );

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await billing.orDie().run({ signal: stop.signal });
```

- `.worker()` defaults to one active handler. Set `concurrency` to run more
  partitions in parallel. Each execution owns its subscription.
- `onMissingOffset` defaults to `"latest"`. Pick `"earliest"` to consume existing
  records when there is no checkpoint, including after a crash before the first
  commit. Both choices honor saved group offsets.
- `.recover()` opts into five retries per run with jittered exponential delays
  starting at 500 ms and capped at 30 seconds. A retry closes the old subscription
  before opening another. The default predicate accepts retryable driver failures
  and common network errors during subscription or commits. Use `when` to narrow
  or replace that predicate and `onRetry` to log the attempt and delay.
  Handler failures, cancellation and failed cleanup stop the worker.
- `.monitor()` samples every 10 seconds by default. It reads broker offsets
  through an admin client and requires permission to read group and topic
  offsets. Without monitoring the worker makes no sampling requests.
  A final sample with `closed: true` includes shutdown commits. Counters reset on each subscription. Lag is an offset distance encoded
  as a decimal string. A missing checkpoint or unavailable reading yields
  `null`. Check `sampleError` when broker reads fail.
- `stalled` flags a partition with outstanding deliveries and no acknowledgements
  or nonzero lag with no committed progress for `stallAfterMs` (default 60 seconds).
  Choose a threshold longer than normal handler and commit times. A stall is
  a diagnostic signal. Restarting on every slow handler can cause rebalance churn.

Use `.consumer({ rebalanceTimeout: 60_000 })` for the time to rejoin a group
with KafkaJS or classic Platformatic groups. The legacy `maxPollInterval`
option maps to that same setting. Neither option sets a handler deadline.
Platformatic's `consumer` protocol bypasses these classic group overrides.
Check handler latency, heartbeat gaps and group membership changes together
before changing timeouts.

## Choosing a consumer

- Use `processPartitioned` for projections, billing, or writes that must stay in Kafka order.
  Put every required write inside the handler. Returning successfully acknowledges the record.
  A handler failure fails the stream and leaves that record available for replay.
- Use `subscribeAck` for manual acknowledgement or custom scheduling. Keep the original
  envelope when processing out of order so the consumer can distinguish a missing record
  from a gap in a compacted log.
- Use `subscribe` for decoded values when driver-managed offset handling is sufficient.
  `partitions` filters delivered records locally. It does not change broker assignment,
  and the driver may advance offsets for filtered records.

One subscription uses one group member. Each assigned partition runs at most one handler
at a time. `concurrency` bounds active handlers, while `maxInFlight` bounds active and
waiting jobs together (default `Math.max(64, concurrency)`). A long run from one partition
can fill that window and delay other partitions. Results from different partitions interleave.

Offsets are committed in the background (default every second) and flushed on close.
A crash or rebalance can replay a successful write. Make the handler idempotent.
Use standalone `commitOffset` or `commitOffsets` for inactive groups with KafkaJS.

For explicit batched commits, create a
`startingOffsets: Map<PartitionId, KafkaOffset>` from the partition positions before
processing begins. Pass it to `commitBatchWithin` so out-of-order completions cannot
commit past unfinished records. Recreate the pipe after seeking or reassignment.

Use a
`subscribeAckWithHandle({ autoCommit: false })` subscription and pass its `consumer` and
`topic` to `commitBatchWithin`. The handle guarantees that consumption and commits use
the same joined consumer group member. Commit failures remain typed as
`Throws<KafkaCommitError>` instead of being swallowed. Handle-based subscriptions own
their consumer explicitly, so call `subscription.close()` in a `finally` block.

## Features

- `KafkaTopic<T>` — one class, all connect contracts:
  - `publish` / `publishBatch` (keyed, codec-encoded)
  - `subscribe` / `subscribeFrom` (earliest, latest, specific-offset, or timestamp replay)
  - `processPartitioned` — ordered handlers per partition, parallel across partitions
  - `subscribeAck` — `Stream<KafkaEnvelope<T>>` with typed metadata and background commits
  - `subscribeAckWithHandle` — explicit consumer ownership for external commit pipes
  - `batchEmit: true` — preserve callback-driver fetch batches as native Stream chunks
  - checkpoint support for `@spilne/perfect-topology`
- `commitBatchWithin` — typed batched offset-commit pipe (count or time window)
- `KafkaConfigBuilder` / `kafkaConfig<T>()` — validated fluent construction
  for the client, topic, group, codec, batch mode, and consumer tuning
- `KafkaShuffleTransport` — Kafka-backed `ShuffleTransport` for distributed
  topology stages
- Driver-agnostic types — `KafkaClient`, `KafkaConsumer`, `KafkaProducer`,
  `KafkaAdmin`, `KafkaConsumerOptions` (session, heartbeat and rebalance timing)
- Driver failures remain typed as `Throws<KafkaError>` through publish,
  consumption, acknowledgement, and commit operations

## Links

- Repo: https://github.com/spilne/perfect
- Connect contracts: `@spilne/perfect-core/connect`
- Messaging guide: [`documentation/16-messaging.md`](../../documentation/16-messaging.md)
- Stateful topology guide: [`documentation/18-topologies.md`](../../documentation/18-topologies.md)
