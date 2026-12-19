# Messaging Contracts and Kafka

A worker that sends an order confirmation needs to acknowledge the message
after the send succeeds. Require `Acknowledgeable` so the worker controls
that moment. If the process stops between sending and acknowledging, the
message may return. Use the order ID to recognize a repeated delivery.

For a read-only feed, accept `Streamable`. For a producer, accept `Sinkable`.
These contracts live in `@spilne/perfect-core/connect`, so application
functions can declare the operations they use and preserve each driver's
failure types.

## Test redelivery without a broker

A worker saves two orders. The queue loses the second acknowledgement.
Run this with `@spilne/perfect-core` to see which order comes back.

```ts
import { sync } from "@spilne/perfect-core";
import { TestQueue } from "@spilne/perfect-core/connect";

const queue = new TestQueue(["order-1", "order-2"]).failOnce("ack", 1);
const writes: string[] = [];
const worker = queue.worker().handle(id => sync(() => { writes.push(id); }));

const first = await worker.runExit();
console.log(first._tag); // "Failure"
console.log(queue.pending); // ["order-2"]

await worker.orDie().run();
console.log(writes); // ["order-1", "order-2", "order-2"]
```

The second write succeeded twice. A real handler can use a unique order ID
to make a repeated write harmless. `failOnce` takes a zero-based index.
Use `"read"` instead of `"ack"` to fail before the handler runs.
For a longer processing delay, [advance a virtual clock](./10-testing.md#testruntime).

## Choose a consumer stream

| Goal | Start with | When acknowledgement happens |
| --- | --- | --- |
| Inspect Kafka values | `topic.subscribe()` | No application-controlled checkpoint |
| Process Kafka partitions in order | `topic.processPartitioned({ concurrency: 8 }, saveOrder)` | After the handler succeeds, before the result reaches downstream steps |
| Compose one stream per Kafka partition | `topic.partitionedRecords()` | After you call `record.ack()` inside each partition |
| Control acknowledgement yourself | `source.subscribeAck()` | When your effect calls `delivery.ack()` |
| Read disposable queue values | `queue.subscribe()` | PGMQ pops the message. Redis consumer groups and the broker queues below auto-acknowledge. |

In the following excerpts, `orders` is an order topic and `saveOrder`
returns an effect that persists one order. Keep the write
and acknowledgement in one `evalMap`. Apply `take` to the processed results
so the subscription stays open through the last acknowledgement.

```ts
const saved = orders.records().evalMap(delivery =>
  saveOrder(delivery.value)
    .flatMap(() => delivery.ack())
    .map(() => delivery.value.id),
);

const firstTen = await saved.take(10).toArray().orDie().run();
```

Kafka acknowledgement makes an offset eligible for a commit. A restart can
still replay records before the next broker commit. Use `processPartitioned`
for parallel Kafka handlers and `.worker().parallel(n)` for independent
queue deliveries.

### Compose streams per Kafka partition

Use `subscribe().map(decode).evalMap(enrich)` for a value feed.
When you need the offset, `records()` is the concrete adapter shorthand for
`subscribeAck()`. Each element carries the value, metadata and acknowledgement.
Mapping to the value alone discards the acknowledgement.

Like [FS2 Kafka](https://typelevel.org/fs2-kafka/docs/consumers),
`partitionedRecords()` returns a stream of streams. One subscription shares
one consumer. Each inner stream starts on its first record and ends on
revocation. Use sequential `evalMap` inside and join all partitions outside.

```ts
const saved = orders.partitionedRecords({ onMissingOffset: "earliest", bufferPerPartition: 32 })
  .map(partition =>
    partition.evalMap(record =>
      saveOrder(record.value)
        .flatMap(() => record.ack())
        .map(() => record.value.id),
    ),
  )
  .parJoinUnbounded();

const ids = await saved.take(100).toArray().orDie().run();
```

Consume every inner stream once. A full partition queue backpressures the
shared reader. A bounded join can stall if long-lived partitions occupy
every slot. For a fixed handler limit use `processPartitioned`. Apply `take`
after joining. Ending a partition early can fail the next delivery, and
filtering out an unacknowledged record can block later commits. A rebalance
can overlap an in-flight write, so make writes idempotent.

### Handle slow writes and failed deliveries

```ts
import { Retry } from "@spilne/perfect-core";

const worker = orders.worker()
  .adaptive({ min: 2, max: 12, targetMs: 200 })
  .retry(Retry.exponential("100ms").limit(3))
  .timeout("5s")
  .deadLetter(review)
  .drainWithin("30s")
  .handle(saveOrder);
```

Adaptive limits control active handlers. The worker can still admit up to
the configured maximum. Each attempt gets its own timeout. When attempts
run out, the worker publishes the original value to `review` before
acknowledging it. If publication fails, the input remains eligible for replay.
A crash between publication and acknowledgement can duplicate the review event.

## SQS, JetStream and RabbitMQ

Bring an initialized client and a codec. The adapters encode the codec
output as JSON and decode each receipt before it reaches your handler.
The application owns the client and closes it after the worker exits.

```ts
import { sqsQueue, codecFromSchema } from "@spilne/perfect-core/connect";

declare const client: Parameters<typeof sqsQueue>[0]["client"];
declare const orderSchema: { parse(raw: unknown): Order };
const queue = sqsQueue({
  client,
  queueUrl: "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
  codec: codecFromSchema(orderSchema),
});

const app = queue.worker().parallel(4).timeout("5s").drainWithin("15s").handle(saveOrder);
const result = await app.runExit();
```

- `sqsQueue({ client, queueUrl, codec })` takes the aggregated
  [AWS SDK v3 SQS client](https://docs.aws.amazon.com/AWSJavaScriptSDK/v3/latest/client/sqs/)
  for a standard queue. Acknowledgement deletes the receipt. Negative
  acknowledgement resets visibility. Set `autoRenewSeconds: 60` to request
  60 seconds of visibility and renew it every 30 seconds during worker processing.
  Stay within the [SQS visibility budget](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html)
  of 12 hours from receipt, including extensions.
- `jetStreamQueue({ client, consumer, subject, codec })` takes a JetStream
  client and an explicit-ack pull consumer from `@nats-io/jetstream`. Use a
  durable consumer for replay. A worker pulls up to its parallelism per
  batch and may wait up to `expiresMs` for the batch to fill. Allow for
  that wait in the acknowledgement deadline. Set `renewEveryMs` below the
  deadline to send progress updates during worker processing.
- `rabbitQueue({ channel, queue, codec })` takes an
  [amqplib confirm channel](https://amqp-node.github.io/amqplib/channel_api.html#confirmchannel)
  and a declared queue. Publishing waits for a broker confirmation.
  The adapter polls with `get` and sleeps for `idleMs` when empty. Use a
  dedicated channel so shutdown can release any outstanding deliveries.

Renewal runs in workers only. A renewal failure interrupts processing.
For malformed JSON or codec failures, supply an async `quarantine({ body, metadata, cause })`
callback. The adapter acknowledges only after quarantine succeeds. Keep
raw bodies out of logs and make quarantine writes safe to repeat.

These queues bind the destination at construction. They do not support
log offsets or changing groups per subscription. With `subscribeAck()`,
settle each delivery exactly once. A worker attempts to release outstanding
deliveries on failure. Configure broker redelivery limits and dead-letter
handling for malformed messages, and make writes idempotent.

## Capability interfaces

| Capability | Contract |
| --- | --- |
| Consume values | `Streamable<T, S>` |
| Publish values | `Sinkable<T, S>` / `KeyedSinkable<T, S>` |
| Manual acknowledgement | `Acknowledgeable<T, S>` → `Envelope<T, S>` |
| Replay from a position | `Replayable<T, S>` |
| Partition selection | `Partitionable<T, S>` |
| Save/restore source position | `Checkpointable<T, S>` |
| Managed assignment lifecycle | `ManagedAcknowledgeable<T, S>` |
| Atomic publication | `TransactionalSinkable<T, S, Tx>` |

The `S` parameter is the backend effect union. A generic connector function
therefore preserves both source and sink failures:

```ts
import type { Eff } from "@spilne/perfect-core";
import type { Sinkable, Streamable } from "@spilne/perfect-core/connect";

function copy<T, SourceS, SinkS>(
  source: Streamable<T, SourceS>,
  sink: Sinkable<T, SinkS>,
): Eff<void, SourceS | SinkS> {
  return source.subscribe().evalMap((value) => sink.publish(value)).drain();
}
```

## Codecs and identifiers

Every endpoint carries a `Codec<T>`. Core supplies `JsonCodec`,
`LosslessJsonCodec`, schema-derived codecs, tuple/record/array combinators,
canonical JSON, and stable payload hashes.

Confusable durable identifiers are branded: `ConsumerGroup`, `Partition`,
`TopologyId`, `StageId`, and related constructors prevent accidentally passing
one string/number identity where another is required. Backend-specific offsets
remain opaque at the shared boundary.

### Read older messages after a schema change

Suppose an order used to be just an ID. New producers send the ID and
currency. Keep parsing the old representation at the boundary so handlers
always receive a current order. This example uses Zod (install with
`bun add @spilne/perfect-core zod`) and assumes every legacy order used CAD.

```ts
import { z } from "zod";
import { codecFromSchema, versionedCodec } from "@spilne/perfect-core/connect";

const ids = versionedCodec({
  version: 1,
  acceptUnversioned: true,
  codec: codecFromSchema(z.string()),
});

const Order = z.object({ id: z.string(), currency: z.string() });
const orderMessages = ids.upgrade({
  version: 2,
  codec: codecFromSchema(Order),
  migrate: id => ({ id, currency: "CAD" }),
});

const order = orderMessages.decode(ids.encode("a1"));
console.log(order); // { id: "a1", currency: "CAD" }
```

Use `orderMessages` anywhere a `Codec` is expected. The wire format is
`{ version, payload }`. Each upgrade returns a new codec that writes only
the latest version. Historical payloads use their original decoder and
then each subsequent migration in order. Migrations should be deterministic
and validate any new business constraints.

Deploy readers first. Keep the old writer until every consumer can read
the new version. Enable `acceptUnversioned` only for old payloads without
a top-level `version` field. Invalid envelopes and unsupported versions
throw `MessageVersionError`. Decoder and migration errors propagate to the
connector's normal failure policy.

## Choose a worker

Kafka, PGMQ, PostgreSQL queues and Redis Streams share a worker API.
Return the effect that performs the write. Starting detached work inside
the handler can acknowledge the message before the write finishes.

| Goal | Expression | Result |
| --- | --- | --- |
| Reuse Kafka or PGMQ settings | `config.build()` | Topic or queue |
| Compose deliveries and decide when to acknowledge | `source.records()` | Stream of envelopes |
| Acquire a client for one task | `resource.use(client => process(client))` | Effect that releases the client on exit |
| Compose a worker with other effects | `source.worker().handle(saveOrder)` | Effect |
| Expose start, stop and graceful shutdown | `source.worker().drainWithin("15s").handle(saveOrder)` | App |

Use `.app()` on an existing effect to manage its lifetime. For workers,
choose `.drainWithin()` before the handler to finish active deliveries
during shutdown. For immediate cancellation, pass a signal directly to
the effect runner.

```ts
const work = orders.worker().parallel(4).handle(saveOrder);
await work.orDie().run({ signal: stop.signal });
```

| Source | What concurrency controls | Successful work |
| --- | --- | --- |
| Kafka | Active partitions, sequential within each partition | Advances the contiguous commit watermark |
| [PGMQ](./17-distributed-backends.md#pgmq) | Messages per read, one head per group in FIFO mode | Deletes or archives each message |
| [PgQueue](./17-distributed-backends.md#work-queues-without-an-extension) | Claimed rows per read | Acknowledges with the delivery lock token |
| [Redis Streams](./17-distributed-backends.md#messaging) | Entries per read or claim | Calls `XACK` on each successful entry |

Queue workers default to one handler. They finish a batch before the next
read. A failed handler stops the worker and leaves its delivery unacknowledged.
Successful siblings may already be acknowledged. An interrupt can also land
between writing and acknowledging, so use idempotent writes. Use
`work.runExit({ signal })` to inspect failures or interruption at the boundary.

### Finish active work on shutdown

For a rolling deployment, give each attempt a deadline and leave time for
the last acknowledgement. Register the signal handler once at the boundary.

```ts
import { Retry } from "@spilne/perfect-core";

const app = orders.worker()
  .parallel(4)
  .retry(Retry.exponential("100ms").limit(2))
  .timeout("3s")
  .drainWithin("15s")
  .handle(saveOrder);

const handle = app.start();
process.once("SIGTERM", () => { void handle.stop(); });
const result = await handle.exit;
if (result._tag === "Failure") throw new Error("Worker stopped", { cause: result.cause });
```

Configure monitoring, Kafka recovery and parallelism before handler policies.
Retry and timeout can appear in either order. Both apply to each delivery
before acknowledgement. Kafka recovery reopens a failed subscription.
A handler retry stays on the same record. Use an idempotency key for writes.

`drainWithin` turns the handler into an application. You can also call
`app.runExit({ signal })` to trigger the same drain from an existing signal.
Allow extra time for final commits, disconnects and other cleanup. A failed
final commit surfaces in the exit.

### Route exhausted deliveries to a dead-letter topic

For Kafka and queue workers such as PGMQ, chain the returned builder.
You can reuse a base worker for multiple configurations. Calling
`.monitor()` or Kafka's `.recover()` only changes the returned worker.

```ts
const base = orders.worker().parallel(4);
const plan = base.timeout("5s").deadLetter(review);
const work = plan.drainOn(stop.signal, "15s").handle(saveOrder);
```

Here `review.publish` receives the original value on a typed handler failure.
If publication fails, the delivery remains unacknowledged. Choose
`plan.drainWithin("15s").handle(saveOrder)` for a managed app or
`drainOn` for an effect controlled by an existing signal.

Use `withWorkerPolicy` for a custom fallback and `drainOn` to keep the result
as a composable effect with a separate shutdown signal.

```ts
import { withWorkerPolicy } from "@spilne/perfect-core/connect";

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());

const handleOrder = withWorkerPolicy(saveOrder, {
  timeoutMs: 3_000,
  retry: { times: 2, delay: 100, backoff: "exponential" },
  deadLetter: ({ value, error }) =>
    failedOrders.publish({ order: value, reason: String(error) }),
});

const app = orders.worker({ concurrency: 4 })
  .drainOn(stop.signal, "15s")
  .handle(handleOrder);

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

### Limit concurrent calls to a downstream service

Use a separate controller per downstream resource. Start with fixed worker
concurrency. Try this opt-in limit when load tests show that a downstream
service slows down under pressure.

```ts
import { AdaptiveConcurrency } from "@spilne/perfect-core/connect";

const writes = new AdaptiveConcurrency({
  min: 2, max: 8, targetMs: 150, samples: 32,
});
const app = orders.worker({ concurrency: 8 }).handle(writes.wrap(saveOrder));
await app.runExit();
```

The limit starts at the minimum. After a full sample window of fast successes
that reached capacity, it adds one slot. If at least 20% of calls failed or
exceeded the target, it halves the limit, rounding down. Active calls finish
normally. Interruptions are excluded. Inspect `writes.limit` and
`writes.inFlight` to see the current state.

Only the wrapped call is limited. Kafka partition ordering, fetch sizes,
worker concurrency and commit policy stay unchanged. Claimed queue entries
can wait for a slot, so include that wait when sizing leases. For PGMQ
consider automatic renewal. Apply the limiter inside a retry policy to
sample individual attempts.

### Monitor a worker

```ts
const app = jobs.worker({ concurrency: 4 })
  .monitor({
    intervalMs: 10_000,
    onSample: ({ inFlight, handledPerSecond, handlerFailures, ackFailures, backlog }) => {
      console.log({ inFlight, handledPerSecond, handlerFailures, ackFailures, backlog });
    },
  })
  .handle(job => saveOrder(job));

await app.orDie().run();
```

Monitoring is opt-in. `handled` counts successful handlers before acknowledgement.
`handledPerSecond` is the average since this run started. `lastHandlerMs`
measures the last completed attempt. Check `ackFailures` independently.
Sampling failures appear in `sampleError`. The final `closed` callback is
best effort and does not wait for an async metrics exporter.

| Source | Backlog | Oldest age |
| --- | --- | --- |
| Kafka | Sum of known partition lag when every assigned partition has a checkpoint | Unavailable |
| PGMQ | Queue length | Oldest message |
| PgQueue | Pending and processing rows | Oldest unfinished job |
| Redis Streams | Pending entries plus group lag when available | Earliest pending stream ID timestamp |

Unavailable fields are `null`. Sampling runs at most once per interval and
performs extra broker or database queries. Use a longer interval on large
queues. Kafka also includes per-partition lag, heartbeats and rebalance counts.

### Export worker metrics to OpenTelemetry

```ts
import { metrics } from "@opentelemetry/api";
import { workerMetrics } from "@spilne/perfect-otel";
import { withWorkerPolicy } from "@spilne/perfect-core/connect";

const telemetry = workerMetrics(metrics.getMeter("orders"), "billing");
const app = orders.worker({ concurrency: 4 })
  .monitor(telemetry)
  .handle(withWorkerPolicy(saveOrder, {
    retry: { times: 2, delay: 100 },
    onRetry: telemetry.onRetry,
  }));
await app.runExit();
```

Use a stable worker name. Handler failures and acknowledgements are
cumulative gauges for the current run. The retry counter increments only
when another attempt is scheduled. Partition lag is omitted if it cannot
be represented as a safe integer.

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
      console.warn({ topic: sample.topic, group: sample.group,
        partition: partition?.partition, reason, action });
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

## Acknowledgement

Use `subscribe()` for previews when processing progress is unimportant.
Redis acknowledges the entire read batch before your handler runs. Platformatic
leaves offsets uncommitted on this path. For durable work, use `subscribeAck()`
and acknowledge only after the write succeeds. Enable recovery on Redis Streams.

```ts
const handled = source.subscribeAck().evalMap((envelope) =>
  handle(envelope.value).flatMap(() => envelope.ack()),
);
```

Acknowledgement happens after processing. If processing fails, do not `ack`;
use `nack` only when the backend's immediate-redelivery behavior is desired.
`autoCommitBatchWithin` is backend-neutral, while Kafka's
`commitBatchWithin` writes explicit Kafka offsets.

## Kafka

`@spilne/perfect-kafka` contains the connector and driver interfaces. Install one
driver adapter separately:

```bash
bun add @spilne/perfect-kafka @spilne/perfect-kafka-kafkajs kafkajs
# or, on supported Node versions:
bun add @spilne/perfect-kafka @spilne/perfect-kafka-platformatic @platformatic/kafka
```

```ts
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

`KafkaConfigBuilder` validates that client, topic, and group are present and
brands their identifiers. `batchEmit(true)` preserves callback-driver fetch
batches as native Stream chunks.

The type parameter checks application code at compile time. For runtime validation, supply a schema with `safeParse`. A Zod object schema
works directly. TypeScript infers the handler input and checks published values.

```ts
import { kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";

const orders = kafkaConfig({
  client: createKafkajsClient("localhost:9092"),
  topic: "orders",
  group: "billing",
  schema: OrderSchema,
});

const app = orders.worker({ concurrency: 8 })
  .handle(order => saveOrder(order));

await app.orDie().run();
```

The fluent builder also checks that client, topic and group are present
before `.worker()`, `.build()` or `.toConfig()`. Builder steps return new
configurations. Keep the returned value when deriving a different group.
Use `.replayFrom({ group, offset })` with a dedicated group for intentional
replays. Running it again repeats the seek. For normal starts,
`onMissingOffset` applies only to partitions without a saved checkpoint.

### Build a long-running worker

Use `.worker()` on a Kafka configuration or an existing topic. In this
example, a new group processes the existing backlog. A restarted group
resumes from its checkpoints.

```ts
const billing = orders
  .worker({ concurrency: 8, onMissingOffset: "earliest" })
  .recover({ times: 4, onRetry: ({ attempt, delayMs }) => console.warn({ attempt, delayMs }) })
  .monitor({
    intervalMs: 10_000,
    stallAfterMs: 90_000,
    onSample: ({ partitions, heartbeat, rebalances, lastCommitMs, sampleError }) => {
      const stalled = partitions.filter((p) => p.stalled);
      if (stalled.length || heartbeat === "stalled" || sampleError) {
        console.warn({ stalled, heartbeat, rebalances, lastCommitMs, sampleError });
      }
    },
  })
  .handle((order, metadata) => persistOrder(order, metadata));

await billing.orDie().run();
```

`persistOrder` returns a Perfect effect. The worker acknowledges a record
when that effect succeeds. Recovery retries qualifying subscription and
commit failures with bounded exponential backoff and jitter. If the final
flush fails during recovery, every failure must qualify for a retry. A
standalone shutdown error is reported to the caller. Put retries
for business operations inside the handler. Monitoring reports per-partition
lag, assignment, commit counts and latency, rebalance events, and the last
heartbeat signal the driver exposed. An idle partition with zero lag does
not trigger a stall. See the [worker options](../packages/kafka/README.md#run-a-worker)
for sampling costs, defaults, and retry rules.

Use `.consumer({ rebalanceTimeout: 60_000 })` for the time to rejoin a group
with KafkaJS or classic Platformatic groups. This setting does not set a handler deadline.
Platformatic's `consumer` protocol bypasses these classic group overrides.
Check handler latency, heartbeat gaps and group membership changes together
before changing timeouts.

### Process orders in partition order

Publish events with the order ID as the key so updates to one order land on the
same partition. A worker can process separate partitions concurrently while
keeping each partition sequential.

```ts
import { tryPromise } from "@spilne/perfect-core";

const worker = orders.processPartitioned(
  { concurrency: 8, maxInFlight: 128, commitIntervalMs: 1_000 },
  (order, { topic, partition, offset }) =>
    tryPromise(
      () => saveOrderAsync(order, { idempotencyKey: `${topic}/${partition}/${offset}` }),
      (cause) => cause,
    ),
);

await worker.drain().orDie().run();
```

The handler receives a decoded order and typed Kafka metadata. It must finish
all durable work before it succeeds. A successful handler acknowledges its
record, so a later downstream operation is too late to affect that decision.
The worker stops on failure. A restart can replay writes made since the last
broker commit. Keep the writes idempotent.

One group member handles its assigned partitions. `concurrency` caps simultaneous
handlers. `maxInFlight` also counts records waiting behind a busy partition.
A larger window lets the worker see more partitions in a skewed input stream.
If a commit fails with `topic.commit.fenced`, the group rejected this
worker's generation or member ID. The old worker discards pending commits.
A running worker with `.recover()` can rejoin. On shutdown, check the
failed exit and verify the replacement's broker offsets. A handler that
finished before the rejection can run again.

During a rebalance, queued work from revoked partitions is skipped. An already
running handler may finish after ownership changes.

### Restart and replay

A normal restart uses the same group and no replay options. Platformatic now
restores saved positions, falling back to the end for new partitions.
Use `offset: { type: "earliest" }` for a deliberate rewind. The
`fromBeginning: true` shorthand also requests a rewind in Perfect.
Use `processPartitioned` or acknowledge records through `subscribeAck` to
advance the checkpoint. See the [Platformatic worker guide](../packages/kafka-platformatic/README.md)
for stream ownership and recovery after an upgrade.

### Explicit commits

For explicit batched commits, use
`subscribeAckWithHandle({ autoCommit: false })`, pass the returned joined
consumer to `commitBatchWithin`, and close the subscription in `finally`.
Also supply `startingOffsets: Map<PartitionId, KafkaOffset>` with the next
offset to process for each assigned partition, before parallel processing
starts. Do not seed from the first completed message: completions may arrive
out of order and skip unfinished records. Refresh the positions on reassignment.
Using the subscription's consumer avoids committing through a different
consumer-group member. Keep each envelope's metadata intact. The previous
delivered offset lets the pipe advance over compacted gaps while protecting
records still in flight. KafkaJS standalone checkpoint writes require an inactive group.

### Drivers

| Package | Runtime | Consumption bridge | Configuration |
| --- | --- | --- | --- |
| `@spilne/perfect-kafka-kafkajs` | Bun and Node.js | callback `eachMessage` / `eachBatch` | broker string/array or KafkaJS `KafkaConfig`; `createKafkajsTopic` is available for bootstrap/tests |
| `@spilne/perfect-kafka-platformatic` | Node.js | native async message stream through a bounded pause/resume bridge | broker string/array or `PlatformaticAdapterConfig` with producer, consumer, admin, and buffer options |

Both drivers implement the same `KafkaClient` boundary, including producer,
consumer, admin, seek/replay, offset commits, and managed partition assignment.
Platformatic's consumer currently requires Node; use KafkaJS under Bun.

Both adapters are exercised against real brokers in the opt-in integration
suite. The core Kafka package keeps unit tests broker-free through the
`KafkaClient` interface.

## Next

- [Redis and PostgreSQL backends](./17-distributed-backends.md)
- [Stateful topologies](./18-topologies.md)
