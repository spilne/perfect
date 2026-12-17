# @spilne/perfect-topology

Stateful stream processing on top of `@spilne/perfect-core`. Declare a processing
DAG — keyed state, time windows, stream joins, deduplication, checkpointing —
and run it over any source or sink that implements the
`@spilne/perfect-core/connect` contracts (`Streamable`, `Sinkable`,
`Acknowledgeable`, …). A `KafkaTopic` from `@spilne/perfect-kafka` plugs in
directly; so does an in-memory test double.

## Install

```bash
bun add @spilne/perfect-topology
```

## Quickstart

```ts
import { ConsumerGroup, StreamTopology, TopologyRunner } from "@spilne/perfect-topology";

// clicks / counts: configured KafkaTopic, RedisStream, PgmqQueue, or any
// application endpoint implementing the connect contracts.
const topology = StreamTopology.source(clicks)
  .keyBy((e) => e.userId)
  .tumbling(60_000)
  .aggregate({
    init: () => ({ count: 0 }),
    add: (state) => ({ count: state.count + 1 }),
    emit: (key, window, state) => ({ key, window, count: state.count }),
  })
  .to(counts);

const handle = await TopologyRunner.run(topology, {
  group: ConsumerGroup("analytics"),
});

console.log(handle.metrics().itemsProcessed);
const exits = await handle.awaitExit();
await handle.shutdown(); // rejects if a managed subscription fails its final commit
```

Durable identities use distinct constructors (`TopologyId`, `StageId`,
`TopologyInstanceId`, `SourceRecordId`, and `StateCheckpointId`) so values
cannot be accidentally swapped across state and connector APIs. Connector
offsets remain plain strings because their representation is backend-specific.

Stateless steps chain like a stream; keyed steps unlock windows and state:

```ts
StreamTopology.source(readings)
  .filter((r) => r.temp != null)
  .mapAsync(5, enrich) // concurrency-bounded async map
  .keyBy((r) => r.sensorId)
  .process({
    // per-key state machine
    init: () => ({ avg: 0 }),
    process: (state, r) => {
      const avg = state.avg * 0.7 + r.temp * 0.3;
      return {
        state: { avg },
        emit: { sensorId: r.sensorId, movingAvg: avg },
      };
    },
  })
  .to(sink);
```

## Scoped execution

Use `.use()` to own the runner for the lifetime of an effect. This alternative
to manual shutdown also releases the handle on failure or interruption.

```ts
import { fromPromise } from "@spilne/perfect-core";

const app = TopologyRunner.scoped(topology, { group: ConsumerGroup("analytics") }).use((handle) =>
  fromPromise(
    () => handle.awaitExit(),
    (cause) => cause,
  ),
);

const exits = await app.orDie().run({ signal: stop.signal });
```

Inspect the returned branch exits for processing failures. Startup and shutdown
failures use `TopologyLifecycleError` with the corresponding `operation`.

## Send one input to several destinations

```ts
const plan = StreamTopology.source(orders).branch(
  { sink: audit },
  { when: (order) => order.total >= 1_000, sink: review },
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

Window metrics include the oldest active `watermarkMs` and its
`watermarkLagMs`. An explicit `.eventTime()` takes precedence over a
source timestamp such as Kafka record time, then payload fields supply
the fallback.

## Features

- **Builder** — `StreamTopology.source(...)` with `map` / `filter` /
  `mapAsync`, `keyBy` → `KeyedTopology`, `.to(sink)` or `.build()`
- **Windows** — `tumbling`, `sliding`, `session`, with `aggregate` and the
  `count()` / `sum()` shorthands; `WindowManager` underneath
- **Joins** — windowed key joins between two keyed topologies (`JoinBuffer`), including [co-partitioned joins across workers](../../documentation/18-topologies.md#join-across-workers)
- **Dedup** — `.dedupe(keyFn)` per key
- **Execution** — `TopologyRunner.run(topology, { group })` →
  `TopologyHandle` with `shutdown()`, `awaitExit()`, `isRunning()`, and `metrics()`
  (throughput, buffer fill, backpressure stats)
- **Distribution** — `DistributedRunner` + `planStages` split the DAG at
  explicit `shuffle()` boundaries into stages connected by a `ShuffleTransport`
  (Kafka-backed one in `@spilne/perfect-kafka`)
- **Partition state** — state is namespaced by topology, stage, operator, and
  partition; fenced lease epochs prevent stale instances from committing.
  Redis and PostgreSQL provide durable atomic state/progress/dedupe commits
- **Rebalances** — assignment restores state before delivery; revocation drains
  in-flight records, checkpoints, and releases the partition lease
- **Delivery** — `at-least-once` publishes before committing state/progress and
  acknowledging the source. `exactly-once` is accepted only when source, sink,
  and state advertise the same transaction domain. PGMQ plus
  `PgPartitionedStateBackend` is the first fully atomic implementation
- **Supervision** — sink, acknowledgement, checkpoint, and branch failures are
  observable through `awaitExit()` and interrupt sibling branches
- **Analysis** — `analyzeTopology` returns `TopologyWarning`s for suspect
  DAGs before you run them

## Links

- Repo: https://github.com/spilne/perfect
- Connect contracts: `@spilne/perfect-core/connect`
- Kafka source/sink: `@spilne/perfect-kafka`
- Stateful topology guide: [`documentation/18-topologies.md`](../../documentation/18-topologies.md)
- Messaging contracts: [`documentation/16-messaging.md`](../../documentation/16-messaging.md)
- Redis/PostgreSQL state backends: [`documentation/17-distributed-backends.md`](../../documentation/17-distributed-backends.md)

## Test a window or branch without a broker

Pass the original source and one sink to bind their types. All sink writes
are intercepted. Only the selected sink contributes to output assertions.
Transformation functions still execute, so inject fakes for their dependencies.

```ts
const graph = StreamTopology.source(orders)
  .keyBy((order) => order.customer)
  .tumbling("1m", { name: "orders" })
  .count()
  .map((row) => row.count)
  .to(counts);

await graph
  .test(orders, counts)
  .publish({ customer: "Ana" })
  .publish({ customer: "Ana" })
  .advanceBy("1m")
  .publish({ customer: "Ana" })
  .expectOutput(2, 1)
  .expectCommitted(3)
  .expectNoPending()
  .run();
```

Time starts at zero. Advancing changes subsequent source timestamps. The
runner flushes remaining windows at end of input. An explicit eventTime
extractor takes precedence. This harness uses a single source partition and
immediate acknowledgements. It excludes joins, broker commits and distributed
execution. Use `.failSink("offline").expectFailure("offline")` to test replay
boundaries and inspect the returned `pending` records.

Use `TopologyRunner.app(graph, config).start()` for lifecycle management.
`handle.metrics()` reads the live counters and retains the final snapshot.
`handle.exit` includes branch failures. Use `await handle.stop()` for cleanup.
