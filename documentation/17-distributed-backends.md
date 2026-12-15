# Redis and PostgreSQL Backends

When several replicas share a request budget, an in-process limiter gives
each replica its own allowance. Use a shared limiter in Redis or PostgreSQL
to enforce one budget across the service.

If your orders already live in PostgreSQL, [publish an event with each insert](#postgresql-transactions)
using PGMQ. For a processor that also tracks source positions and state,
see [transactional topology delivery](#transactional-topology-delivery).

## Redis

Install the adapter and inject any client satisfying `RedisClient`:

```bash
bun add @spilne/perfect-redis ioredis
```

```ts
import Redis from "ioredis";
import { RedisRef, type RedisClient } from "@spilne/perfect-redis";

const redis = new Redis("redis://localhost:6379") as unknown as RedisClient;
const counter = await RedisRef.make({ redis, key: "counter", initial: 0 }).orDie().run();
const value = await counter.updateAndGet((n) => n + 1).orDie().run();
```

All driver failures surface as `Throws<RedisError>` and can be handled with
`.catchTag("RedisError", ...)`.

### Coordination

Redis implementations include `Ref`, `SubscriptionRef`/`Signal`, `Deferred`,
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
bound. Redis Stream consumption is at-least-once; apply `Stream.retry`
explicitly when reconnect behavior is appropriate.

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
| `PgLeaderElection` | session advisory-lock leadership with explicit release |
| `PgStateBackend` | durable keyed state and checkpoint storage |
| `PgPartitionedStateBackend` | fenced topology leases plus atomic state, progress, checkpoint, and dedupe commits |

Driver failures stay typed as `Throws<PostgresError>`. Table/schema creation
helpers are exported for applications that manage migrations explicitly.

### PGMQ

PGMQ lives under a separate export:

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
import { fromPromise } from "@spilne/perfect-core";
import { createPostgresDb, PgTransactor, PostgresError } from "@spilne/perfect-postgres";
import { PgmqQueue } from "@spilne/perfect-postgres/pgmq";

const db = createPostgresDb(process.env.DATABASE_URL!);
const pg = PgTransactor.make({ db });
const events = await PgmqQueue.create<{ orderId: string }>(db, "order_created");

const insertOrder = (orderId: string) =>
  pg.withHandle(({ db: tx }) =>
    fromPromise(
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
