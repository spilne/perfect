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
import { tryPromise } from "@spilne/perfect-core";
import { GroupId, kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";

interface Order {
  id: string;
  amount: number;
}

const orders = kafkaConfig<Order>({
  client: createKafkajsClient("localhost:9092"),
  topic: "orders",
  group: "billing",
})
  .onMissingOffset("earliest")
  .consumer({ sessionTimeout: 30_000 })
  .build();

// produce — JSON codec by default; call .codec(myCodec) on the builder to override
// Use a dedicated demo topic. Replay can return an older order on a populated topic.
try {
  await orders.publish({ id: "o-1", amount: 42 }, { key: "o-1" }).orDie().run();
  const [first] = await orders
    .replayFrom({ group: GroupId("preview"), offset: { type: "earliest" } })
    .take(1)
    .toArray()
    .orDie()
    .run();
  console.log(first);
} finally {
  await orders.disconnect();
}
```

The type parameter checks application code at compile time. For runtime validation, supply a schema with `safeParse`. A Zod object schema
works directly. TypeScript infers the handler input and checks published values.

```ts
const orders = kafkaConfig({
  client: createKafkajsClient("localhost:9092"),
  topic: "orders",
  group: "billing",
  schema: OrderSchema,
});

const app = orders.worker({ concurrency: 8 }).handle((order) => saveOrder(order));

await app.orDie().run();
```

The fluent builder also checks that client, topic and group are present
before `.worker()`, `.build()` or `.toConfig()`. Builder steps return new
configurations. Keep the returned value when deriving a different group.
Use `.replayFrom({ group, offset })` with a dedicated group for intentional
replays. Running it again repeats the seek. For normal starts,
`onMissingOffset` applies only to partitions without a saved checkpoint.

## Run a worker

For a rolling restart, use
`orders.worker().parallel(8).timeout("3s").drainWithin("15s").handle(saveOrder)`.
Start with `const handle = app.start()` and call `await handle.stop()` during
shutdown. Inspect `handle.exit` for final commit failures. Add
`.retry(Retry.exponential("100ms").limit(2))` before the drain for idempotent
writes. Import `Retry` from `@spilne/perfect-core`.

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
    tryPromise(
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
  With KafkaJS, `.recover()` disables automatic driver restarts so the worker
  owns the retry budget. KafkaJS still retries individual broker requests.
  Platformatic can report a missing broker node during leader election as
  `PLT_KFK_USER`. Recovery retries that specific lookup failure within the
  same budget. Other user errors still stop the worker.
  If a subscription or commit fails together with its final flush, recovery
  requires every failure to pass the retry predicate. Handler failures,
  cancellation and standalone cleanup failures still stop the worker.
- Chain or save the result of `.monitor()` and `.recover()`. Both return
  a new worker so you can reuse the original settings for another consumer.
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
with KafkaJS or classic Platformatic groups. This setting does not set a handler deadline.
Platformatic's `consumer` protocol bypasses these classic group overrides.
Check handler latency, heartbeat gaps and group membership changes together
before changing timeouts.

### When Kafka rejects a generation

`topic.commit.fenced` means the broker rejected the consumer generation
or member ID. The worker drops the old commit batch and ignores late
acknowledgements. A running worker with `.recover()` can rejoin with a new
consumer. During shutdown the failed commit remains visible in the exit.
Confirm progress from the replacement worker's committed offsets. Its first
records may repeat writes completed by the previous worker, so use idempotent
handlers. Mixed errors such as fencing plus a permission failure remain failures.

### Finish active work on shutdown

Use a separate shutdown signal for a rolling deployment. Register the
signal handler once at the application boundary.

```ts
import { withWorkerPolicy } from "@spilne/perfect-core/connect";

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());

const handleOrder = withWorkerPolicy(saveOrder, {
  timeoutMs: 3_000,
  retry: { times: 2, delay: 100, backoff: "exponential" },
  deadLetter: ({ value, error }) => failedOrders.publish({ order: value, reason: String(error) }),
});

const app = orders.worker({ concurrency: 4 }).drainOn(stop.signal, 15_000).handle(handleOrder);

const exit = await app.runExit();
if (exit._tag === "Failure") throw new Error("Order worker failed", { cause: exit.cause });
```

Each attempt gets its own deadline. Typed handler failures, including
`HandlerTimeout`, can retry. Use `retry.when` to narrow which errors qualify.
After retries, the delivery is acknowledged only if the dead-letter write
succeeds. Defects, interruptions, decoding, and acknowledgement failures
bypass that policy. Keep writes idempotent. A timed-out remote operation
may already have taken effect.

Call `drainOn` after monitoring or recovery configuration. It stops admitting
handlers, waits for active work and acknowledgements, then closes the source.
Kafka flushes eligible offsets on close. Any prefetched work left unacknowledged
can replay. The deadline interrupts active work with `DrainTimeout`. Allow
additional shutdown time for uninterruptible cleanup and driver disconnects.
Passing the same signal to `runExit` would interrupt the entire worker immediately.

### Diagnose Kafka stalls

Pass `diagnoseKafka(sample)` a live monitor sample to get current findings.
Three rebalance signals within one minute on the same subscription produce
`rebalance-storm`. The warning clears as signals age out. Check deployments
and heartbeat gaps before restarting a member.
Log the topic, group and partition alongside each suggested action. A historical
commit failure alone does not mean the worker is still stalled.

```ts
import { diagnoseKafka } from "@spilne/perfect-kafka";

const monitored = orders.worker().monitor({
  stallAfterMs: 60_000,
  onSample(sample) {
    for (const { reason, action, partition } of diagnoseKafka(sample)) {
      console.warn({
        topic: sample.topic,
        group: sample.group,
        partition: partition?.partition,
        reason,
        action,
      });
    }
  },
});
```

For Grafana, import `examples/observability/kafka-workers.json` from the repository.
Select a Prometheus datasource that receives the OpenTelemetry worker metrics
with dots translated to underscores. Check sampling failures before relying on
the last reported lag.

Inspect `sample.recentEvents` for the last 32 ownership changes, rebalance
signals, heartbeat faults and failed commits in this subscription. Each entry
includes a wall-clock time and the gap since the last observed heartbeat.
Generation, partitions and broker error codes appear when available.
Log the instance name alongside each sample to correlate deployments.

- `awaiting-ack` means a delivered offset is still outstanding. Compare
  `delivered` and `acknowledged` with handler latency and retries.
- `commit-lag` means the group checkpoint has stopped advancing while lag
  remains positive. Check commit failures, group churn and the commit interval.
  Kafka commits the next offset, so acknowledging offset 41 can commit 42.
- A `closing` event is local shutdown. A `lost` event means ownership was
  lost and old offsets must not be committed. A rebalance signal alone
  cannot identify the initiating member or the broker's reason.

## Choosing a consumer

These methods return a Perfect `Stream`. Compose them with `evalMap`,
`take`, `toArray` or `drain`. See the [stream examples](../../documentation/16-messaging.md#choose-a-consumer-stream).

- Use `processPartitioned` for projections, billing, or writes that must stay in Kafka order.
  Put every required write inside the handler. Returning successfully acknowledges the record.
  A handler failure fails the stream and leaves that record available for replay.
- Use `partitionedRecords()` for a stream of partition streams. Process each with
  `evalMap`, acknowledge after writing and call `parJoinUnbounded()` on the outer stream.
  A full partition queue slows the shared reader. Use `processPartitioned` for bounded concurrency.
- Use `records()` (also available as `subscribeAck()`) for manual acknowledgement or custom scheduling. Keep the original
  envelope when processing out of order so the consumer can distinguish a missing record
  from a gap in a compacted log.
- Use `subscribe` for decoded values when driver-managed offset handling is sufficient.
  `partitions` filters delivered records locally. It does not change broker assignment,
  and the driver may advance offsets for filtered records.

With `processPartitioned`, one subscription uses one group member. Each assigned partition runs at most one handler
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
