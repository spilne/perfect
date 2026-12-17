# @spilne/perfect-kafka-platformatic

Platformatic Kafka driver adapter for `@spilne/perfect-kafka`. The native message stream is bridged into Perfect through a bounded `data`/`error`/`end` event queue with pause/resume backpressure.

`@platformatic/kafka` 2.14 requires Node 22.22+ or Node 24.6+. Its consumer is not supported on Bun; use `@spilne/perfect-kafka-kafkajs` for a Bun-native Kafka client.

## Install

```bash
bun add @spilne/perfect-kafka @spilne/perfect-kafka-platformatic @platformatic/kafka
```

## Quickstart

```ts
import { kafkaConfig } from "@spilne/perfect-kafka";
import { createPlatformaticClient } from "@spilne/perfect-kafka-platformatic";

const orders = kafkaConfig<unknown>()
  .client(
    createPlatformaticClient({
      bootstrapBrokers: ["localhost:9092"],
      clientId: "order-service",
      producerOptions: { idempotent: true, retries: 5 },
      streamBufferCapacity: 128,
    }),
  )
  .topic("orders")
  .group("order-workers")
  .build();
```

The adapter also accepts a broker string or array. Configure native producer,
consumer, and admin options through `PlatformaticAdapterConfig`; group IDs are
owned by `KafkaTopic` and injected per subscription.

Configure multiple bootstrap addresses for failover. Each new consumer on the
same client starts at the next address, keeping all brokers as fallbacks.
This lets a worker using `.recover()` move past a proxy that accepts TCP
connections but resets Kafka requests. Existing consumers keep their connections.

This example enables broker deduplication for producer retries within a session.
Platformatic uses all in-sync replicas and one in-flight request in this mode.
Set an explicit retry count above one to bound retries. Keep handlers idempotent
because a consumer can still replay work after a crash or rebalance.

## Restarting a worker

Keep the same group ID and omit `offset` and `fromBeginning` on normal starts.
The adapter restores each partition's committed next offset. Partitions with
no checkpoint start at the end of the log. To replay from the beginning,
use `offset: { type: "earliest" }` explicitly. Repeating that setting on
every start replays records even if the group already committed them.

Use `processPartitioned` for ordered writes or `subscribeAck` for manual
acknowledgements. Plain `subscribe` does not commit Platformatic offsets.
Running a `subscribeAck` stream again creates a fresh consumer. A
`subscribeAckWithHandle` subscription owns one consumer for its lifetime.
Close that handle in `finally` and acquire a new handle for the next run.

With the classic protocol, a rejoin can fetch from the broker's committed
offset while earlier records remain in the native read buffer. In committed
mode the adapter tracks the last offset delivered for each continuously owned
partition. If those batches overlap, only the first copy reaches the handler.
This uses one cursor per partition. It has no effect on the broker commit
position or explicit seeks.

On a handoff, the old worker discards pending offsets for lost partitions.
The new owner may replay uncommitted writes. Make writes idempotent and
monitor worker exits as well as group lag. If an older client skipped a
backlog and subsequently committed later records, upgrading alone cannot
recover the skipped range. Check the group's offsets against durable output
before choosing a replay point.

See [Messaging contracts and Kafka](../../documentation/16-messaging.md).
