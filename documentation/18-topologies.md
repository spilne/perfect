# Stateful Topologies

Use a [stream](./09-streams.md) to filter and enrich orders as they arrive.
To count clicks per user per minute, group by user ID and choose a
one-minute window. If counts need to survive restarts, configure a
persistent state backend. The [pipeline test](#test-a-pipeline-before-starting-a-consumer)
shows how to cross a window boundary without waiting a minute.

Check [delivery guarantees](#delivery-guarantees) before choosing a sink.
A restart can replay an event, so the sink may need to recognize duplicate
order IDs.

## Build and run

This example needs a Kafka broker on port 9092 and the `clicks` and
`click-counts` topics. The process runs until you stop it.

A topology source must implement both `Streamable` and `Acknowledgeable`; its
sink implements `Sinkable`. Here both endpoints are Kafka topics, but a
`RedisStream`, `PgmqQueue`, or application-defined implementation of the same
contracts works without changing the topology:

```ts
import { kafkaConfig } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";
import { ConsumerGroup, StreamTopology, TopologyRunner } from "@spilne/perfect-topology";

interface Click {
  userId: string;
  bot: boolean;
}

interface ClickCount {
  key: string;
  window: { start: number; end: number };
  count: number;
}

const kafka = createKafkajsClient("localhost:9092");
const clicks = kafkaConfig<Click>()
  .client(kafka)
  .topic("clicks")
  .group("analytics-input")
  .build();
const counts = kafkaConfig<ClickCount>()
  .client(kafka)
  .topic("click-counts")
  .group("analytics-output")
  .build();

const topology = StreamTopology.source(clicks)
  .filter((event) => !event.bot)
  .keyBy((event) => event.userId)
  .tumbling(60_000)
  .count()
  .to(counts);

const handle = await TopologyRunner.run(topology, {
  group: ConsumerGroup("analytics"),
  maxBufferSize: 1_024,
});

const shutdown = () => {
  void handle.shutdown().catch((error) => console.error("Shutdown failed", error));
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
const exits = await handle.awaitExit();
await handle.shutdown();
```

`awaitExit()` preserves typed failures from sinks and acknowledgements as
`Cause.Fail`. Inspect them with `Cause.failures(exit.cause)` after narrowing
to a failure. Branches can use different backends, so their shared error
type is `unknown`. Defects remain `Cause.Die`. A failed stage also stops
other stages waiting on shuffle channels.
For an unbounded source the runner waits until shutdown or failure. The
second `shutdown()` above awaits the same cleanup after `awaitExit()`. A
managed close or final commit failure rejects that promise. Report the
failure before the process exits.
The example assumes Kafka is running on `localhost:9092` and the two topics
exist (or broker-side topic auto-creation is enabled).

## Scoped execution

Use `.use()` to own the runner for the lifetime of an effect. This alternative
to manual shutdown also releases the handle on failure or interruption.

```ts
import { TopologyRunner, ConsumerGroup } from "@spilne/perfect-topology";
import { tryPromise } from "@spilne/perfect-core";

const app = TopologyRunner.scoped(topology, { group: ConsumerGroup("analytics") })
  .use(handle => tryPromise(() => handle.awaitExit(), cause => cause))
  .app();

const exits = await app.orDie().run({ signal: stop.signal });
```

Use `app.start()` when a supervisor needs a handle. Calling `handle.stop()`
interrupts the scoped effect and waits for runner cleanup.
Inspect the returned branch exits for processing failures. Startup and shutdown
failures use `TopologyLifecycleError` with the corresponding `operation`.

## Test a pipeline before starting a consumer

Count readings per sensor per minute without Kafka. The first two
readings arrive together. Advance the clock by a minute and send one
more. The test expects two windows with counts of 2 and 1.

This example uses `@spilne/perfect-topology` and `@spilne/perfect-core`.
The test replaces the source and sink. The `offline` function makes the
example fail if it ever touches the real endpoints.

```ts
import { StreamTopology, type TestSource } from "@spilne/perfect-topology";
import type { Sinkable } from "@spilne/perfect-core/connect";

function offline(): never {
  throw new Error("The test should never contact a broker");
}
const codec = { encode: offline, decode: offline };
type Reading = { sensorId: string; temperature: number };
const readings: TestSource<Reading> = { codec, subscribe: offline, subscribeAck: offline };
const counts: Sinkable<number> = { codec, publish: offline };

const graph = StreamTopology.source(readings)
  .keyBy(reading => reading.sensorId)
  .tumbling("1m", { name: "readings" })
  .count()
  .map(row => row.count)
  .to(counts);

await graph.test(readings, counts)
  .publish({ sensorId: "west", temperature: 9 })
  .publish({ sensorId: "west", temperature: 12 })
  .advanceBy("1m")
  .publish({ sensorId: "west", temperature: 13 })
  .expectOutput(2, 1)
  .expectCommitted(3)
  .expectNoPending()
  .run();
```

For a durable keyed processor, add `.crashBeforeAck()` immediately after
a `.publish(...)` to simulate a lost acknowledgement. The test restarts at
the first pending input with the same in-memory state backend. Add
`.replayFrom(0)` to redeliver the whole script once. Assert the exact output
sequence to detect duplicate writes. The result includes the attempt count
and simulated restart offsets. This exercises recovery logic in process.
Use a broker test to verify driver commits and rebalances.

The first two inputs share a window. The third closes that window, and
end of input flushes the last one. Advancing time sets the timestamp of
subsequent inputs and the process TTL clock. An explicit event-time extractor
overrides the source timestamp. For branching, select the sink you want to
assert and run the scenario once per sink. Use `.failSink("offline")` with
`.expectFailure("offline")` to inspect the returned pending inputs.

This test uses one source partition with immediate acknowledgement. Test
joins, external checkpoint storage and broker handoffs separately.

## Operators

| Stage | Operators |
| --- | --- |
| Stateless | `map`, `filter`, bounded `mapAsync` |
| Partition | `keyBy`, optional `shuffle` |
| Stateful | `process`, per-key `dedupe` |
| Windows | `tumbling`, `sliding`, `session` |
| Aggregation | `aggregate`, `count`, `sum` |
| Correlation | time-windowed keyed `join` |
| Terminal | `to(...sinks)` / `branch(...routes)` / `build()` |

`keyBy` is a logical key. Keyed state is kept **per source partition**: with
`TopologyRunner`, a key that appears in two partitions of the source has two
separate counts or windows. Make sure the source is partitioned by the same
key (for Kafka, produce with that key), or use `DistributedRunner` with
`shuffle()` so a `ShuffleTransport` routes equal keys to the same partition
before stateful operators. (`TopologyRunner` ignores `shuffle()`.)

## Send one input to several destinations

```ts
import { StreamTopology } from "@spilne/perfect-topology";

const plan = StreamTopology.source(orders).branch(
  { sink: audit },
  { when: order => order.total >= 1_000, sink: review },
);
```

All matching routes run in declaration order with a single subscription.
Use `.to(audit, analytics)` to send every record to both. A record with
no matches is acknowledged as filtered. To produce several values in
a keyed `process` step, return `{ state: next, emitMany: items }`. An empty
array produces no output.

The runner acknowledges the input after all its outputs succeed. If a later
sink fails, earlier writes can replay. Use idempotent sinks or transactional
delivery with all sinks in the same transaction domain.

## Event time and when windows close

Windows and joins use each record's **event time**: when it happened, not
when it was processed. Say where it comes from with `eventTime`:

```ts
import { StreamTopology } from "@spilne/perfect-topology";

StreamTopology.source(clicks)
  .eventTime((click) => Date.parse(click.occurredAt))
  .keyBy((click) => click.userId)
  .tumbling(60_000)
  .count();
```

The time stays with the record, so a later `map` can drop the field. A
function that returns something other than a finite number fails the
topology. With `DistributedRunner`, call `eventTime` after `shuffle()`: only
the value travels through the repartition channel.

Without `eventTime`, a nonnegative integer timestamp in envelope metadata
wins, including Kafka decimal millisecond strings. To preserve a payload
timestamp when migrating, set `.eventTime(row => row.ts)` explicitly.
Otherwise the runner falls back to the first payload field among `ts`,
`timestamp` or `eventTime` that is a number, or `createdAt` as an ISO date
string, and otherwise the current time.

`metrics().watermarkMs` is the oldest known window watermark across
active partitions and stages. `watermarkLagMs` measures its distance behind
wall time. Both are null until a window sees an event. An idle partition
can hold this metric back even when broker lag is zero.

### When windows close

Each partition keeps a **watermark**: the newest event time it has seen,
minus the window's allowed lateness. A window closes, and its result is
emitted, as soon as the watermark passes its end, whichever key moved it.
So a user who goes quiet still gets their window emitted once other records
move time on.

- **Late records** are records for windows that already closed. They are
  dropped and counted in `metrics().lateRecords`, so a window is never
  emitted twice.
- **Allowed lateness** keeps windows open for records that arrive out of
  order: `.tumbling(60_000, { allowedLatenessMs: 5_000 })` waits until the
  partition has seen a record 5 s past a window's end before closing it.
  `sliding` and `session` take the same option.
- **End of input:** when a finite source has no more records, every window
  still open is emitted. (A source stopped by `shutdown()` is not "ended":
  its windows stay in state for the next run.)
- **Sessions:** a key's session ends after `gapMs` without records. A record
  that lands between two sessions joins them into one; that needs the
  aggregate's `merge` function, which `count()` and `sum()` have. A custom
  `aggregate` without `merge` keeps the two sessions separate.
- The watermark is saved with the state, so a restart doesn't reopen
  windows that were already emitted.

## Stateful processing

```ts
import { StreamTopology } from "@spilne/perfect-topology";

const averages = StreamTopology.source(readings)
  .keyBy((reading) => reading.sensorId)
  .process({
    init: () => ({ average: 0 }),
    process: (state, reading) => {
      const average = state.average * 0.7 + reading.temperature * 0.3;
      return {
        state: { average },
        emit: { sensorId: reading.sensorId, average },
      };
    },
  })
  .to(output);
```

### Retire idle keys

For session counters, delete the state on logout and expire inactive sessions
after 30 minutes. A delete can still emit the final count.

```ts
import { StreamTopology } from "@spilne/perfect-topology";

const sessions = StreamTopology.source(events)
  .keyBy(event => event.sessionId)
  .process({
    ttlMs: 30 * 60_000,
    init: () => 0,
    process: (count: number, event) =>
      event.logout ? { delete: true, emit: count } : { state: count + 1 },
  }, { name: "sessions" })
  .to(counts);
```

Each write refreshes that key’s lifetime. The next record reaching the step
in that partition removes all expired keys, including keys other than its own.
An idle partition has no background timer. The runner saves last-write times
with state, so downtime counts toward expiry. Existing keys without timestamps
start aging on their first restore with TTL enabled. The clock uses processing
time in epoch milliseconds. Supply `stateClock` to the runner for deterministic
tests. Omit `ttlMs` for unlimited retention.

### Name your stateful steps

Give every stateful step (`process`, `dedupe`, a window, `join`) a name:

```ts
keyed.process(spec, { name: "running-average" })
keyed.tumbling(60_000, { name: "clicks-per-minute" })
keyed.join(other, { windowMs: 5_000, name: "orders-with-customers" })
```

Its saved state is kept under that name. Without one, the state is kept
under the step's position (`process:0`, `window:1`), so a later version that
adds a step of the same kind in front would hand this step's state to the
new one. With durable state, the runner warns at startup about unnamed
steps (pass `onWarning` to route the message). To name a step that already
has saved state, use its position number as the name: `{ name: "0" }` keeps
the state of `process:0`.

Durable state is namespaced by topology, stage, operator, source partition,
and key. Assignment restores a partition before delivery; revocation drains
in-flight work, checkpoints, and releases its fenced lease.

A partition's lease can still be held by its previous owner, for instance
while that owner finishes its last records during a rebalance. Its records
then wait, in order, and the other partitions carry on. If the lease isn't
free within `partitionLeaseMs` (default 30 s), the topology fails with
"partition N is owned by another instance".

Use `RedisPartitionedStateBackend` or `PgPartitionedStateBackend` for
multi-instance state. A legacy unpartitioned `StateBackend` is suitable for a
single process but is rejected for stateful multi-stage distributed runs.

## Distributed stages

`DistributedRunner` plans a stage boundary at each `shuffle()` and connects
the stages through a `ShuffleTransport`. Kafka supplies
`KafkaShuffleTransport`. The topology passed here should include a
`keyBy(...).shuffle()` boundary before distributed stateful operators.

```ts
import { ConsumerGroup, DistributedRunner } from "@spilne/perfect-topology";
import { KafkaShuffleTransport } from "@spilne/perfect-kafka";

const handle = await DistributedRunner.run(topology, {
  group: ConsumerGroup("analytics"),
  shuffleTransport: new KafkaShuffleTransport({ kafka }),
  partitionedStateBackend: state,
});
```

Each stage after a shuffle groups by the key set before that shuffle, so
windows, `aggregate`, `process` and `dedupe` work there as usual. To re-key,
end a stage with `process` (or a window), then `keyBy(...).shuffle()` again.
`DistributedRunner` takes the same options as `TopologyRunner`, plus
`shuffleTransport`.

### Join across workers

Match orders to audit events by order ID, even when the input topics
originally used different keys.

```ts
import { StreamTopology } from "@spilne/perfect-topology";

const auditedOrders = StreamTopology.source(orders)
  .keyBy(order => order.id)
  .shuffle()
  .join(StreamTopology.source(audit).keyBy(event => event.id), {
    windowMs: 60_000,
    name: "order-audit",
  })
  .map(({ left }) => left)
  .to(review);
```

Pass `auditedOrders` to `DistributedRunner.run` as above. Both publishers
write a side marker, key, timestamp and value to a shared channel. One
subscription owns the join buffer for each partition. A shuffle on one
side is enough. Explicitly distinct shuffle topic names add an extra hop.
Use dedicated internal topics for these tagged values and a transport that
routes equal keys to the same partition. A fresh Kafka shuffle group reads
from the earliest available record. An existing group resumes its commits.

Inspect `planStages({ compiled: topology.compiled, group })` before changing
a deployed pipeline. New stage IDs or topic names can require state migration
and replay. `analyzeTopology(topology.compiled)` warns about keyed state
that lacks a shuffle.

## Records a step fails on

By default, an exception in a step (a `map` that meets a malformed record,
say) fails the topology, and after a restart the same record fails again.
Give it a dead-letter sink to set such records aside instead:

```ts
import { TopologyRunner, ConsumerGroup } from "@spilne/perfect-topology";

await TopologyRunner.run(topology, {
  group: ConsumerGroup("orders"),
  deadLetter: deadLetterTopic, // a Sinkable<DeadLetter>
});
```

The record is published there as a `DeadLetter` (its original value, the
error's name and message, its topic, partition and offset, and when it
failed), then committed and acked, and the topology carries on. This covers
errors thrown by `map`, `filter`, `mapAsync`, `eventTime`, key functions,
`process`, `dedupe`, window functions and joins; `metrics().deadLetters`
counts them. State changes made by steps before the failing one are kept.

A sink that fails (including the dead-letter sink) still fails the topology,
since retrying makes sense there. With exactly-once delivery the dead letter
is published in the record's transaction, so the dead-letter sink must share
the transaction domain.

## Delivery guarantees

The default is `"at-least-once"`:

1. Process the source envelope.
2. Publish every sink output.
3. Persist state, source progress, checkpoint, and dedupe information.
4. Acknowledge the source.

A crash between these steps can replay an already-published output, so sinks
must be idempotent.

Records of a partition are committed and acked in **batches**: one round
trip to Redis or Postgres saves up to 100 records, instead of two or more round
trips per record. Tune it with:

```ts
import { TopologyRunner, ConsumerGroup } from "@spilne/perfect-topology";

await TopologyRunner.run(topology, {
  group: ConsumerGroup("analytics"),
  partitionedStateBackend: state,
  ackBatchSize: 100,   // commit up to 100 records at once (the default)
  ackMaxWaitMs: 1_000, // or whatever has gathered after 1 s (the default)
});
```

Set `ackBatchSize: 1` to commit and ack every record on its own.
Outputs are still published right away; only the commit and the ack wait for
the batch. A batch is also committed when the input ends, on shutdown, and
before a partition is handed to another instance. Exactly-once delivery
ignores these options and commits each record in its own transaction.

The dedupe information (which source records were already processed) is kept
forever by default. Set `processedRetentionMs` to forget records older than
that: on `TopologyRunner.run` when it keeps state itself (the default
in-memory state or a plain `stateBackend`), or on the partitioned state
backend (`InMemoryPartitionedState`, `PgPartitionedStateBackend`,
`RedisPartitionedStateBackend`). Redeliveries older than the retention are no
longer detected as duplicates.

`"exactly-once"` is accepted only when source envelope, sinks, and partitioned
state backend advertise the same transaction domain. Today the complete
atomic path is PGMQ source + PGMQ sink + `PgPartitionedStateBackend` sharing
one Drizzle database object. Backend and sink compatibility is checked during
startup; source-envelope compatibility is checked when committing a record.
The runner uses one `Tx<"topology">` per record. State, every publication
and the source acknowledgement run sequentially on that handle. A failed
publication rolls back the transaction and leaves the input eligible for
redelivery. The transaction cannot include Kafka shuffle channels or
external HTTP side effects. Existing callback-based stores are adapted via
`Transactor.fromCallback`. Their transaction function must invoke the body
once and roll back on rejection.

## Choosing Stream vs topology

| Need | Use |
| --- | --- |
| Finite transformation or local reactive pipeline | `Stream` |
| Local accumulator without recovery | `Stream.mapAccumulate` |
| Pluggable keyed state in one stream | `Stream.statefulMap` |
| Partition leases, fencing, restore, dedupe, checkpoints | `@spilne/perfect-topology` |
| Cross-stage repartitioning across instances | `DistributedRunner` |

## Next

- [Messaging contracts and Kafka](./16-messaging.md)
- [Redis and PostgreSQL backends](./17-distributed-backends.md)
