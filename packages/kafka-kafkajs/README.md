# @spilne/perfect-kafka-kafkajs

KafkaJS driver adapter for `@spilne/perfect-kafka`.

## Install

```bash
bun add @spilne/perfect-kafka @spilne/perfect-kafka-kafkajs kafkajs
```

## Quickstart

```ts
import { kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";

const orders = kafkaConfig<unknown>()
  .client(createKafkajsClient(["localhost:9092"]))
  .topic("orders")
  .group("order-workers")
  .build();
```

`createKafkajsClient` also accepts a KafkaJS-style object with required
`brokers` plus `clientId`, SSL, SASL, log level, and other `KafkaConfig`
options. The adapter supports callback `eachMessage` and `eachBatch` modes,
replay/seek, commits, topic administration, and managed partition lifecycle.
`createKafkajsTopic(config, topic, partitions?)` is the convenience helper for
creating a topic in tests, examples, or application bootstrap code.

When several bootstrap brokers are configured, each new consumer on the
same client starts at the next address. This gives a recovering worker another
route into the cluster if a proxy accepts TCP connections but resets requests.

The adapter waits for the first group join before seeking. A retriable startup
failure keeps that wait open until KafkaJS joins, disconnects or reports a
terminal error. Use `onMissingOffset: "earliest"` for a new group that should
resume saved progress on later runs. Use an explicit rewind for reprocessing.

When using `.worker().recover()`, Perfect restarts the subscription and
disables KafkaJS's delayed consumer restart. With manual subscription
supervision, set `restartOnCrash: false` for the same behavior. A resolved
commit requires a matching KafkaJS commit event. A stopped runner can
otherwise resolve without sending any offsets.

### Investigating timer warnings on Node

KafkaJS 2.2.4 can emit `TimeoutNegativeWarning` after a request finishes.
When `node --trace-warnings` points to `RequestQueue.scheduleCheckPendingRequests`,
KafkaJS has scheduled an empty queue check with a past deadline. Node rounds
the delay to 1 ms. The timer can repeat until disconnect, so close idle
clients. Check heartbeat gaps, group events and committed offsets separately
before attributing a rebalance to this warning.

See [Messaging contracts and Kafka](../../documentation/16-messaging.md).
