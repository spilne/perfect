# Messaging Contracts and Kafka

A worker that sends an order confirmation needs to acknowledge the message
after the send succeeds. Require `Acknowledgeable` so the worker controls
that moment. If the process stops between sending and acknowledging, the
message may return. Use the order ID to recognize a repeated delivery.

For a read-only feed, accept `Streamable`. For a producer, accept `Sinkable`.
These contracts live in `@spilne/perfect-core/connect`, so application
functions can declare the operations they use and preserve each driver's
failure types.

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

## Choose a worker

Use the same application shape for Kafka, PGMQ, PostgreSQL queues and Redis
Streams. Return the effect that performs the write. Starting detached work
inside the handler can acknowledge the message before the write finishes.

```ts
const app = orders.worker({ concurrency: 4 }).handle(order => saveOrder(order));
await app.orDie().run({ signal: stop.signal });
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
`app.runExit({ signal })` to inspect failures or interruption at the boundary.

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

`KafkaConfigBuilder` validates that client, topic, and group are present and
brands their identifiers. `batchEmit(true)` preserves callback-driver fetch
batches as native Stream chunks.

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
commit failures with bounded exponential backoff and jitter. Put retries
for business operations inside the handler. Monitoring reports per-partition
lag, assignment, commit counts and latency, rebalance events, and the last
heartbeat signal the driver exposed. An idle partition with zero lag does
not trigger a stall. See the [worker options](../packages/kafka/README.md#run-a-worker)
for sampling costs, defaults, and retry rules.

Use `.consumer({ rebalanceTimeout: 60_000 })` for the time to rejoin a group
with KafkaJS or classic Platformatic groups. The legacy `maxPollInterval`
option maps to that same setting. Neither option sets a handler deadline.
Platformatic's `consumer` protocol bypasses these classic group overrides.
Check handler latency, heartbeat gaps and group membership changes together
before changing timeouts.

### Process orders in partition order

Publish events with the order ID as the key so updates to one order land on the
same partition. A worker can process separate partitions concurrently while
keeping each partition sequential.

```ts
import { fromPromise } from "@spilne/perfect-core";

const worker = orders.processPartitioned(
  { concurrency: 8, maxInFlight: 128, commitIntervalMs: 1_000 },
  (order, { topic, partition, offset }) =>
    fromPromise(
      () => saveOrder(order, { idempotencyKey: `${topic}/${partition}/${offset}` }),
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
