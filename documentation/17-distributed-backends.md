# Redis and PostgreSQL Backends

When several replicas share a request budget, an in-process limiter gives
each replica its own allowance. Use a shared limiter in Redis or PostgreSQL
to enforce one budget across the service.

If your orders already live in PostgreSQL, [publish an event with each insert](#postgresql-transactions)
using PGMQ. For a processor that also tracks source positions and state,
see [transactional topology delivery](#transactional-topology-delivery).

## Redis

With a local Redis instance running, run this file twice in separate
processes. A fresh `demo:visits` key prints 1 and then 2. Both processes
increment the same counter. Later Redis snippets assume a connected
`redis` adapter for the lifetime of the worker.

```bash
bun add @spilne/perfect-redis ioredis
```

```ts
import Redis from "ioredis";
import { RedisRef, fromIoredis } from "@spilne/perfect-redis";

const client = new Redis("redis://localhost:6379");
try {
  const redis = fromIoredis(client);
  const counter = await RedisRef.make({ redis, key: "demo:visits", initial: 0 }).orDie().run();
  console.log(await counter.updateAndGet((n) => n + 1).orDie().run());
} finally {
  client.disconnect();
}
```

All driver failures surface as `Throws<RedisError>` and can be handled with
`.catchTag("RedisError", ...)`.

### Coordination

Redis implementations include `Ref`, `SubscriptionRef`, `Deferred`,
weighted `Semaphore`, `Latch`, `Barrier`, `Queue`, `PubSub`, `Singleflight`,
`RateLimiter`, `Throttle`, `CircuitBreaker`, `CacheStore`, `StateBackend`, and
partitioned topology state.

Atomic transitions use Lua or compare-and-set. Blocking list operations use
duplicated connections so fiber interruption can close a blocked command.
When a waiter is interrupted just as its `BRPOP` returns, the popped queue item
or wake-up token (`Queue`, `Latch`, `Barrier`, `Deferred`, `Singleflight`) is
pushed back for other consumers. A pushed-back item is not duplicated, but it
goes back to the end `BRPOP` takes from after another consumer may already
have taken a newer item, so order is not preserved across a give-back. This
narrows the window but is not a guarantee: if the connection closes after
Redis popped the value and before its reply arrives, the value is gone, so
`RedisQueue` delivery is at-most-once under interruption. `RedisQueue.take`
decodes an item in the same step that receives it, so no further wait follows
the pop.
Multi-key primitives derive related keys with a shared Redis Cluster hash tag.

### Messaging

- `RedisStream<T>` is durable: consumer groups, replay, manual ack/nack,
  claiming abandoned deliveries, keyed publication, metrics, and optional
  dead-letter recovery.
- `RedisChannel<T>` implements non-durable `Streamable`/`Sinkable` Pub/Sub,
  including pattern subscriptions.
- `RedisPubSub<T>` is the distributed implementation of the core PubSub-style
  concurrency interface.

Pub/Sub buffers are bounded (default 1,024). A slow subscriber fails with a
typed `RedisError` for `pubsub.overflow` rather than growing memory without
bound.

For jobs that must survive a crash, use a consumer group and enable recovery.
This example assumes the group already exists. New groups start at the beginning by default.
Set `offset: { type: "latest" }` during provisioning to skip the existing backlog.

```ts
import { sync } from "@spilne/perfect-core";
import { RedisStream } from "@spilne/perfect-redis";

const events = RedisStream.make<{ orderId: string }>({
  redis, stream: "orders", group: "indexer",
  recovery: { minIdleMs: 60_000, maxDeliveries: 5, deadLetterStream: "orders-dlq" },
});
const app = events.worker({ concurrency: 4 })
  .handle((order, { id }) => sync(() => console.log(id, order.orderId)));

await app.orDie().run();
```

Set `minIdleMs` above normal processing time. Another consumer may reclaim
an entry once it is idle that long. A failed worker exits and leaves the
entry pending for recovery. Plain `subscribe()` acknowledges the whole read
batch before processing. For manual recovery, keep following `nextStart`
through empty pages until `"0-0"` marks the end of the scan.

## PostgreSQL

```bash
bun add @spilne/perfect-postgres drizzle-orm postgres
```

The root package exports `PgQueue`, `PgChangeStream`, `PgRateLimiter`,
`PgThrottle`, `PgSingleflight`, `PgRef`, `PgLeaderElection`, and durable state
backends. `createPostgresDb(connectionString)` is the postgres-js convenience;
the public `DrizzleDb` type also accepts other Drizzle PostgreSQL drivers.

| Adapter | Role |
| --- | --- |
| `PgQueue` | durable work queue with `FOR UPDATE SKIP LOCKED`, delayed publication, manual ack/nack, redelivery when a consumer dies (after its visibility timeout), dead-lettering after `maxAttempts` (`requeueDead()` brings them back), archive mode and metrics |
| `PgChangeStream` | LISTEN/NOTIFY wakeups with offset-based polling replay so notifications are not the durability boundary |
| `PgRateLimiter` / `PgThrottle` | cross-instance admission and pacing |
| `PgSingleflight` | one leader execution per distributed key |
| `PgTransactor` | group Drizzle writes and PGMQ publications in one transaction |
| `PgRef` | transactional shared reference |
| `PgLeasePool` | renewable leadership or bounded concurrency with per-slot fencing tokens |
| `PgLeaderElection` | session advisory-lock leadership with explicit release |
| `PgStateBackend` | durable keyed state and checkpoint storage |
| `PgPartitionedStateBackend` | fenced topology leases plus atomic state, progress, checkpoint, and dedupe commits |

Driver failures stay typed as `Throws<PostgresError>`. Table/schema creation
helpers are exported for applications that manage migrations explicitly.

### Elect a leader and protect its writes

Use one slot for a singleton task such as closing a billing period.
Set `permits: 4` to let four workers share a downstream concurrency limit
across replicas. Use the same key and capacity on every replica.

```ts
import { sql } from "drizzle-orm";
import { PgLeasePool } from "@spilne/perfect-postgres";

const billing = await PgLeasePool.create({ db, key: "billing-close", ttl: "30s" });
const closePeriod = billing.withPermit(lease =>
  lease.guarded(async tx => {
    await tx.execute(sql`UPDATE periods SET closed = true
      WHERE ends_at <= now() AND closed = false`);
  })
);
const exit = await closePeriod.runExit({ signal: stop.signal });
```

`withPermit` polls for a free slot, renews every third of the TTL and
releases on exit. An expired lease produces `LeaseLost`, while database
failures produce `PostgresError`. For a single attempt, `tryAcquire()`
returns a lease or `null`. Manual holders own renewal and release.

Use the transaction passed to `guarded` for all protected database writes.
It locks the slot and checks ownership before and after the callback.
Keep transactions shorter than the TTL. A stalled transaction can block
renewal or takeover until PostgreSQL releases its locks.

A process can pause past expiry. For external writes, the destination
must atomically reject older fencing tokens for the same `(key, slot)`.
Tokens are bigint values and increase independently for each slot.
Preserve the rows in `perfect_lease_slots` across restarts. Deleting them
resets the fencing history. Use idempotency keys for repeatable jobs.

### Work queues without an extension

Use `PgQueue` for independent jobs in plain PostgreSQL. Each delivery carries
a lock token so a stale acknowledgement cannot delete a newer claim.

```ts
import { sync } from "@spilne/perfect-core";
import { PgQueue } from "@spilne/perfect-postgres";

const jobs = await PgQueue.create<{ orderId: string }>(db, "orders");
const app = jobs.worker({ concurrency: 4, visibilityTimeoutSeconds: 60 })
  .handle((job, { msgId, attemptCount }) =>
    sync(() => console.log(msgId, job.orderId, attemptCount)),
  );

await app.orDie().run();
```

### Replaying changes

`PgChangeStream` pairs each LISTEN notification with at most one equal poll
result. Two rows with the same payload both count. The matching window holds
10,000 unmatched events by default. Set `dedupeWindow: 0` to receive both
paths and deduplicate by event ID yourself. Include a unique event ID in the
payload when possible. Late commits behind the polling cursor can be missed.
Use a transactional queue when every committed event must be recoverable.

### PGMQ

For an order worker that archives each completed message, install the PGMQ
extension, set `DATABASE_URL`, then run `bun packages/postgres/examples/01-pgmq-worker.ts`.
The example publishes one order and keeps processing until SIGINT or SIGTERM.

<!-- @embed packages/postgres/examples/01-pgmq-worker.ts#pgmq-worker -->

```ts
import { Cause, sync } from "@spilne/perfect-core";
import { pgmqConfig } from "@spilne/perfect-postgres/pgmq";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";

const sql = postgres(process.env.DATABASE_URL!);
const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
process.once("SIGINT", () => stop.abort());

try {
  const jobs = await pgmqConfig<{ orderId: string }>({ db: drizzle(sql), queue: "order_jobs" })
    .consumer({ visibilityTimeoutSeconds: 60, ackMode: "archive" })
    .create();

  await jobs.publish({ orderId: "o-42" }).orDie().run();

  const app = jobs
    .worker({ concurrency: 4, autoRenew: true })
    .handle((job, { msgId, readCt }) =>
      sync(() => console.log("Processing", job.orderId, { msgId, readCt })),
    );

  const exit = await app.runExit({ signal: stop.signal });
  if (exit._tag === "Failure" && !Cause.isInterruptedOnly(exit.cause)) {
    throw Cause.squash(exit.cause);
  }
} finally {
  await sql.end();
}
```

<!-- @end -->

Choose `.create()` to provision the queue, `.build()` to wrap an existing
queue, or `.worker(...)` directly on a configuration for an existing queue.
Use `.fifo()` before creation and publish with a group key for ordered jobs.
The handler also receives `extendVisibility(seconds)`, an effect you can
sequence before a long step. Automatic renewal is opt-in and uses half the
visibility timeout by default. Set `autoRenew: { intervalMs: 5_000 }` for a
custom interval shorter than the timeout. Each renewal issues a SQL call.
The worker stops renewing when the handler settles and waits for any active
renewal before acknowledging. A failed extension interrupts the handler.
Slow SQL, event-loop stalls or a network outage can still exhaust visibility.
PGMQ acknowledges by message ID, so make writes idempotent and leave time for the
acknowledgement itself. A false delete or archive result fails the worker.

For explicit acknowledgement and FIFO keys, use the lower-level queue API.

```ts
import { createPostgresDb } from "@spilne/perfect-postgres";
import { PgmqQueue } from "@spilne/perfect-postgres/pgmq";

const db = createPostgresDb(process.env.DATABASE_URL!);
const jobs = await PgmqQueue.create<{ userId: string; sequence: number }>(
  db,
  "jobs",
  { fifo: true, defaultPollIntervalMs: 100 },
);

await jobs.publish({ userId: "u-1", sequence: 1 }, { group: "u-1" }).orDie().run();
const [job] = await jobs.subscribeAck().take(1).toArray().orDie().run();
await job!.ack().orDie().run();
```

With `fifo: true`, the recommended partial index is created and the `group`
publish option provides per-identity ordering: while one worker holds message
1 for group X, another worker cannot claim message 2 for X, but can continue
with another group.

Schema validation is optional. `onSchemaError` can be `"throw"`, `"skip"`, or
`"dlq"`; the loud typed failure is the default.

The `@spilne/perfect-postgres/pgmq` subpath also exports the low-level PGMQ operations
for queue creation, batched send, read/pop, delete/archive, visibility changes,
metrics, notifications, and FIFO index creation. Use those when the
`Streamable`/`Sinkable`/`Acknowledgeable` wrapper is not the desired boundary.

### PostgreSQL transactions

If an order commits and the process stops before publishing its event, a
worker can miss the order. Put the insert and the PGMQ send in one
`PgTransactor` transaction. A failed send then rolls back the insert, and
workers can only see the event after commit.

This example assumes the PGMQ extension and an `orders` table with a text
primary key named `id`. Use the same database for the queue and transactor.

```ts
import { sql } from "drizzle-orm";
import { tryPromise } from "@spilne/perfect-core";
import { createPostgresDb, PgTransactor, PostgresError } from "@spilne/perfect-postgres";
import { PgmqQueue } from "@spilne/perfect-postgres/pgmq";

const db = createPostgresDb(process.env.DATABASE_URL!);
const pg = PgTransactor.make({ db });
const events = await PgmqQueue.create<{ orderId: string }>(db, "order_created");

const insertOrder = (orderId: string) =>
  pg.withHandle(({ db: tx }) =>
    tryPromise(
      () => tx.execute(sql`insert into orders (id) values (${orderId})`),
      (cause) => new PostgresError({ operation: "insertOrder", cause }),
    ),
  );

const placeOrder = (orderId: string) =>
  pg.transact(function* () {
    yield* insertOrder(orderId);
    yield* events.publishIn(pg, { orderId });
  });

const outcome = await placeOrder("order-42").runExit();
```

Use the `tx` passed to `withHandle` for queries. Calling the outer `db`
or using ordinary `events.publish` would bypass this transaction. Keep
operations sequential because they share one connection.

`placeOrder` carries `Commits<"pg">` and can fail with `PostgresError` or
`PgmqQueueError`. An interruption during commit can still leave a committed
order. Check the order ID before retrying and make consumers idempotent.
See [transaction semantics](./02-effects.md#transactions) and the
[PostgreSQL reference](../packages/postgres/README.md#transactions).

### Deduplicate an order and publish through an outbox

Use a stable event ID across retries. Create the inbox and outbox once.
Here `saveOrderIn(pg, order)` performs its database update through
`pg.withHandle` on the same PostgreSQL connection.

```ts
import { PgInbox, PgQueue, PgTransactor } from "@spilne/perfect-postgres";

const pg = PgTransactor.make({ db });
const inbox = await PgInbox.create(db, "billing");
const outbox = await PgQueue.create<Order>(db, "billing_events");

const saveOnce = (order: Order) =>
  pg.transact(
    inbox.onceAndPublish(pg, {
      eventId: order.eventId,
      work: saveOrderIn(pg, order).map(() => order),
      outbox,
    }),
  );

// Run the relay in a supervised worker process.
await outbox.relayTo(orderTopic, { concurrency: 4 }).orDie().run();
```

The inbox key, database update and queued event commit together. A duplicate
returns `false` without running the write. Let failures escape `transact`
to roll back the key. Keep keys in `perfect_inbox` for the full replay
horizon and plan retention for older entries. Use `PgInbox.wrap("billing")`
if migrations already created the table.

The relay acknowledges only after publication. A crash between publication
and acknowledgement can send an event twice. Deduplicate at the destination
too. A publish failure stops the relay. Supervise restarts, configure the
visibility timeout above expected publish latency, and watch dead rows
after `maxAttempts`. For custom policies use
`outbox.worker().handle(event => orderTopic.publish(event))`.

## Transactional topology delivery

For a topology, the runtime manages source progress and acknowledgement
alongside output. Use the backend contract below for that workflow.


`PgPartitionedStateBackend` stores partition-scoped state, source progress,
checkpoints, dedupe records, owner leases, and fencing epochs. When a
`PgmqQueue` source, `PgmqQueue` sink, and this state backend share the same
Drizzle database object, `@spilne/perfect-topology` can atomically publish output,
commit state/progress, and delete/archive the source message in one PostgreSQL
transaction.

Other combinations—Kafka, Redis Streams, mixed databases—remain explicitly
at-least-once. Make their sinks idempotent and derive dedupe retention from the
source replay horizon.

## Next

- [Stateful topologies](./18-topologies.md)
- [Resilience and coordination](./11-resilience-and-coordination.md)
