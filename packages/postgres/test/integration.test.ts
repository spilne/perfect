// Integration tests — real Postgres via testcontainers.
//
// Gated on a runtime docker check: without a running Docker daemon every
// describe here fast-skips. Two containers:
//   - postgres:17-alpine        — everything except pgmq
//   - ghcr.io/pgmq/pg17-pgmq    — pgmq extension tests

import { describe, it, expect, beforeAll, afterAll } from "bun:test";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { drizzle } from "drizzle-orm/postgres-js";
import { sql } from "drizzle-orm";
import postgres from "postgres";
import {
  Cause,
  MixedTransactionDefect,
  type Throws,
  type Transactor,
  awaitFiber,
  fail,
  fork,
  tryPromise,
  interrupt,
  run,
  sleep,
  succeed,
} from "@spilne/perfect-core";
import {
  CheckpointName,
  LeaseEpoch,
  Partition,
  SourceRecordId,
  StageId,
  StateCheckpointId,
  TopologyId,
  TopologyInstanceId,
} from "@spilne/perfect-core/connect";
import type { DrizzleDb } from "../src/lib/drizzle-db";
import { PgInbox } from "../src/lib/pg-inbox";
import { PgQueue } from "../src/lib/pg-queue";
import { PgChangeStream } from "../src/lib/pg-change-stream";
import { PgLeasePool } from "../src/lib/pg-lease-pool";
import { PgLeaderElection } from "../src/lib/pg-leader-election";
import { PgStateBackend } from "../src/lib/pg-state-backend";
import { PgPartitionedStateBackend } from "../src/lib/pg-partitioned-state-backend";
import { PgRateLimiter } from "../src/lib/pg-rate-limiter";
import { PgRef } from "../src/lib/pg-ref";
import { PgSingleflight } from "../src/lib/pg-singleflight";
import { pgmqConfig } from "../src/pgmq/config";
import { PgmqQueue } from "../src/pgmq/pgmq-queue";
import { PgTransactor, type PgTx } from "../src/lib/pg-transactor";
import type { PostgresError } from "../src/lib/postgres-error";
import * as pgmq from "../src/pgmq/pgmq";
// These tests await effects directly (await queue.publish(x)).
import "@spilne/perfect-core/thenable";

const dockerAvailable = (() => {
  try {
    return Bun.spawnSync(["docker", "info"], { stdout: "ignore", stderr: "ignore" }).exitCode === 0;
  } catch {
    return false;
  }
})();

function startPostgres(image: string): Promise<StartedTestContainer> {
  return new GenericContainer(image)
    .withExposedPorts(5432)
    .withEnvironment({ POSTGRES_USER: "test", POSTGRES_PASSWORD: "test", POSTGRES_DB: "test" })
    .withCommand(["postgres", "-c", "fsync=off", "-c", "synchronous_commit=off"])
    .withWaitStrategy(Wait.forLogMessage("database system is ready to accept connections", 2))
    .withStartupTimeout(120_000)
    .start();
}

function connString(container: StartedTestContainer): string {
  return `postgres://test:test@${container.getHost()}:${container.getMappedPort(5432)}/test`;
}

// ---------------------------------------------------------------------------
// Plain Postgres — queue, CDC, coordination, state
// ---------------------------------------------------------------------------

describe.skipIf(!dockerAvailable)("integration — postgres:17-alpine", () => {
  let container: StartedTestContainer;
  let sqlClient: ReturnType<typeof postgres>;
  let db: DrizzleDb;

  beforeAll(async () => {
    container = await startPostgres("postgres:17-alpine");
    sqlClient = postgres(connString(container));
    db = drizzle(sqlClient);
  }, 180_000);

  afterAll(async () => {
    await sqlClient?.end();
    await container?.stop();
  });

  it("elects one leader, recovers expired slots and fences stale owners", async () => {
    const key = "billing";
    const [a, b] = await Promise.all([
      PgLeasePool.create({ db, key }),
      PgLeasePool.create({ db, key }),
    ]);
    const first = await a.tryAcquire().orDie().run();
    expect(first).not.toBeNull();
    expect(await b.tryAcquire().orDie().run()).toBeNull();
    await first!.renew().orDie().run();
    await db.execute(
      sql`UPDATE perfect_lease_slots SET expires_at=clock_timestamp() WHERE key=${key}`,
    );
    const next = await b.tryAcquire().orDie().run();
    expect(next!.token).toBeGreaterThan(first!.token);
    await first!.release().orDie().run();
    expect(await a.tryAcquire().orDie().run()).toBeNull();
    let writes = 0;
    const write = async () => ++writes;
    for (const stale of [first!.renew(), first!.guarded(write).asVoid()]) {
      expect(await stale.either().run()).toMatchObject({
        _tag: "Left",
        left: { _tag: "LeaseLost" },
      });
    }
    expect(await next!.guarded(write).orDie().run()).toBe(1);
    await next!.release().orDie().run();
    await expect(PgLeasePool.create({ db, key, permits: 2 })).rejects.toThrow("capacity");
  });

  it("rolls back a guarded write if the lease expires inside the transaction", async () => {
    const key = "protected";
    const pool = await PgLeasePool.create({ db, key });
    await db.execute(sql`CREATE TABLE protected_events (id int)`);
    const lease = await pool.tryAcquire().orDie().run();
    const result = await lease!
      .guarded(async (tx) => {
        await tx.execute(sql`INSERT INTO protected_events VALUES (1)`);
        await tx.execute(
          sql`UPDATE perfect_lease_slots SET expires_at=clock_timestamp() WHERE key=${key}`,
        );
      })
      .either()
      .run();
    expect(result).toMatchObject({ _tag: "Left", left: { _tag: "LeaseLost" } });
    expect(await sqlClient`SELECT * FROM protected_events`).toHaveLength(0);
    await lease!.release().orDie().run();
  });

  it("bounds concurrent owners across clients and releases cancelled work", async () => {
    const config = { db, key: "workers", permits: 2 };
    const a = await PgLeasePool.create(config);
    const b = await PgLeasePool.create(config);
    const attempts = await Promise.all(
      Array.from({ length: 12 }, (_, i) => (i % 2 ? a : b).tryAcquire().orDie().run()),
    );
    const acquired = attempts.filter((lease) => lease !== null);
    expect(acquired.length).toBe(2);
    expect(new Set(acquired.map((lease) => lease.slot)).size).toBe(2);
    await Promise.all(acquired.map((lease) => lease.release().orDie().run()));
    const ready = Promise.withResolvers<void>();
    const stop = new AbortController();
    const done = a
      .withPermit(() => {
        ready.resolve();
        return sleep("30s");
      })
      .runExit({ signal: stop.signal });
    await ready.promise;
    stop.abort();
    expect((await done)._tag).toBe("Failure");
    const pair = await Promise.all([a, b].map((pool) => pool.tryAcquire().orDie().run()));
    expect(pair.every(Boolean)).toBe(true);
    await Promise.all(pair.map((lease) => lease!.release().orDie().run()));
  });

  it("renews through long work and cancels the handler when the lease is lost", async () => {
    const key = "renewals";
    const pool = await PgLeasePool.create({ db, key, ttl: "600ms" });
    const token = await pool
      .withPermit((lease) => sleep("1s").flatMap(() => lease.guarded(async () => lease.token)))
      .orDie()
      .run();
    expect(token).toBe(1n);
    const result = await pool
      .withPermit(() =>
        tryPromise(async () => {
          await db.execute(
            sql`UPDATE perfect_lease_slots SET expires_at=clock_timestamp() WHERE key=${key}`,
          );
        }, String).flatMap(() => sleep("30s")),
      )
      .either()
      .run();
    expect(result).toMatchObject({ _tag: "Left", left: { _tag: "LeaseLost" } });
  }, 5000);
  it("worker commits successful jobs and redelivers failures after visibility expires", async () => {
    const jobs = await PgQueue.create<{ n: number }>(db, "worker_jobs");
    await jobs.publish({ n: 1 }).orDie().run();
    await jobs.publish({ n: 2 }).orDie().run();
    const app = jobs
      .worker({ visibilityTimeoutSeconds: 1 })
      .handle((job) => (job.n === 1 ? succeed(undefined) : fail("retry")));
    expect(await app.either().run({ signal: AbortSignal.timeout(5000) })).toEqual({
      _tag: "Left",
      left: "retry",
    });
    const [again] = await jobs
      .subscribeAck()
      .take(1)
      .toArray()
      .orDie()
      .run({ signal: AbortSignal.timeout(5000) });
    expect(again?.value).toEqual({ n: 2 });
    await again!.ack().orDie().run();
  }, 15000);

  it("worker monitoring samples pending and processing rows", async () => {
    const queue = await PgQueue.create<number>(db, "monitored");
    await queue.publish(1).orDie().run();
    await queue.publish(2).orDie().run();
    const observed = Promise.withResolvers<number | null>();
    const app = queue
      .worker()
      .monitor({
        intervalMs: 20,
        onSample: (s) => {
          if (s.inFlight) observed.resolve(s.backlog);
        },
      })
      .handle(() => tryPromise(() => observed.promise, String).flatMap((n) => fail(n)));
    expect(await app.either().run({ signal: AbortSignal.timeout(3000) })).toMatchObject({
      _tag: "Left",
      left: 2,
    });
  });

  it("pg-queue: SKIP LOCKED claim → ack empties the queue", async () => {
    const queue = await PgQueue.create<{ userId: string }>(db, "jobs", { pollIntervalMs: 50 });

    await queue.publish({ userId: "u_1" });
    await queue.publish({ userId: "u_2" });

    const envelopes = await run(queue.subscribeAck().take(2).toArray().orDie());
    expect(envelopes.map((e) => e.value)).toEqual([{ userId: "u_1" }, { userId: "u_2" }]);

    for (const e of envelopes) await e.ack();

    const m = await queue.metrics();
    expect(m.pending).toBe(0);
    expect(m.total).toBe(0);
  }, 20_000);

  it("pg-queue: claimed messages are invisible to a second consumer", async () => {
    const queue = await PgQueue.create<string>(db, "claims", { pollIntervalMs: 50 });
    await queue.publish("only-once");

    const [envelope] = await run(queue.subscribeAck().take(1).toArray().orDie());
    expect(envelope!.value).toBe("only-once");

    // Message is now 'processing' with a visibility timeout — nothing to claim
    const m = await queue.metrics();
    expect(m.pending).toBe(0);
    expect(m.processing).toBe(1);

    await envelope!.ack();
  }, 20_000);

  it("pg-queue: subscribe pops messages", async () => {
    const queue = await PgQueue.create<{ n: number }>(db, "pops", { pollIntervalMs: 50 });
    await queue.publish({ n: 1 });

    const items = await run(queue.subscribe().take(1).toArray().orDie());
    expect(items).toEqual([{ n: 1 }]);
    expect((await queue.metrics()).total).toBe(0);
  }, 20_000);

  it("worker reports a lost lock without acknowledging the replacement lease", async () => {
    const jobs = await PgQueue.create<string>(db, "lost_worker_lock", { pollIntervalMs: 20 });
    await jobs.publish("reclaim").orDie().run();
    const outcome = await jobs
      .worker({ visibilityTimeoutSeconds: 1 })
      .handle(() => jobs.subscribeAck().take(1).drain())
      .runExit({ signal: AbortSignal.timeout(5000) });
    expect(outcome).toMatchObject({
      _tag: "Failure",
      cause: { error: { operation: "queue.ack" } },
    });
    expect((await jobs.metrics()).processing).toBe(1);
  }, 10000);

  it("pg-queue: a message whose consumer died is delivered again after its timeout", async () => {
    const queue = await PgQueue.create<string>(db, "redelivery", { pollIntervalMs: 20 });
    await queue.publish("retry-me");

    // First consumer claims the message for 1 second and never acks.
    const [first] = await run(queue.subscribeAck({ vtSeconds: 1 }).take(1).toArray().orDie());
    expect(first!.metadata.attemptCount).toBe(1);

    // Once the timeout runs out, a second consumer gets it.
    const [second] = await run(queue.subscribeAck({ vtSeconds: 30 }).take(1).toArray().orDie());
    expect(second!.value).toBe("retry-me");
    expect(second!.metadata.attemptCount).toBe(2);

    // The first consumer's late ack must not delete the second delivery.
    await first!.ack();
    expect((await queue.metrics()).processing).toBe(1);

    await second!.ack();
    expect((await queue.metrics()).total).toBe(0);
  }, 20_000);

  it("pg-queue: a message is marked dead after maxAttempts, and requeueDead brings it back", async () => {
    const queue = await PgQueue.create<string>(db, "dead-letters", {
      pollIntervalMs: 20,
      maxAttempts: 2,
    });
    await queue.publish("poison");

    for (let attempt = 1; attempt <= 2; attempt++) {
      const [envelope] = await run(queue.subscribeAck().take(1).toArray().orDie());
      expect(envelope!.metadata.attemptCount).toBe(attempt);
      await envelope!.nack();
    }

    let m = await queue.metrics();
    expect(m.dead).toBe(1);
    expect(m.pending).toBe(0);

    expect(await queue.requeueDead()).toBe(1);
    m = await queue.metrics();
    expect(m.dead).toBe(0);
    expect(m.pending).toBe(1);
  }, 20_000);

  it("pg-queue: works with a queue name that has capitals and dashes", async () => {
    const queue = await PgQueue.create<{ n: number }>(db, "Order-Events", { pollIntervalMs: 20 });
    await queue.publish({ n: 1 }, { headers: { "it's": "quoted" } });
    const [envelope] = await run(queue.subscribeAck().take(1).toArray().orDie());
    expect(envelope!.value).toEqual({ n: 1 });
    expect(envelope!.metadata.headers).toEqual({ "it's": "quoted" });
    await envelope!.ack();
    await queue.drop();
  }, 20_000);

  it("change-stream: NOTIFY round-trip reaches a live subscriber", async () => {
    await db.execute(
      sql.raw(`
      CREATE TABLE IF NOT EXISTS events (
        id BIGSERIAL PRIMARY KEY,
        payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `),
    );

    const stream = new PgChangeStream<{ type: string }>({
      db,
      sql: sqlClient,
      channel: "evt_channel",
      table: "events",
      payloadColumn: "payload",
      pollIntervalMs: 60_000, // poll fallback out of the picture — LISTEN only
    });

    const received = run(stream.subscribe().take(1).toArray().orDie());
    // Give LISTEN a moment to register before notifying
    await new Promise((r) => setTimeout(r, 500));
    await stream.notify({ type: "hello" });

    expect(await received).toEqual([{ type: "hello" }]);
  }, 20_000);

  it("change-stream: rows that share a timestamp are not skipped between polls", async () => {
    await db.execute(
      sql.raw(`
      CREATE TABLE same_time_events (
        id BIGSERIAL PRIMARY KEY,
        payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL
      );
      INSERT INTO same_time_events (payload, created_at)
      SELECT jsonb_build_object('n', n), '2026-01-01T00:00:00.123456Z'
      FROM generate_series(1, 5) AS n;
    `),
    );
    const stream = new PgChangeStream<{ n: number }>({
      db,
      sql: sqlClient,
      channel: "same_time_events",
      table: "same_time_events",
      payloadColumn: "payload",
      pollIntervalMs: 20,
      pollBatchSize: 2,
    });

    const values = await run(
      stream
        .subscribeFrom({ offset: { type: "earliest" } })
        .take(5)
        .toArray()
        .orDie(),
    );
    expect(values.map((v) => v.n)).toEqual([1, 2, 3, 4, 5]);
  }, 20_000);

  it("change-stream: poll fallback replays rows from an offset", async () => {
    await db.execute(
      sql.raw(`
      CREATE TABLE IF NOT EXISTS poll_events (
        id BIGSERIAL PRIMARY KEY,
        payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `),
    );
    await db.execute(sql.raw(`INSERT INTO poll_events (payload) VALUES ('{"n":1}'), ('{"n":2}')`));

    const stream = new PgChangeStream<{ n: number }>({
      db,
      sql: sqlClient,
      channel: "poll_channel",
      table: "poll_events",
      payloadColumn: "payload",
      pollIntervalMs: 100,
    });

    const items = await run(
      stream
        .subscribeFrom({ offset: { type: "earliest" } })
        .take(2)
        .toArray()
        .orDie(),
    );
    expect(items).toEqual([{ n: 1 }, { n: 2 }]);
  }, 20_000);

  it("leader election: only one session holds the lock; release hands it over", async () => {
    // Advisory locks are session-scoped — use two single-connection clients
    const a = postgres(connString(container), { max: 1 });
    const b = postgres(connString(container), { max: 1 });
    try {
      const leaderA = new PgLeaderElection({ db: drizzle(a), lockId: 7777 });
      const leaderB = new PgLeaderElection({ db: drizzle(b), lockId: 7777 });

      expect(await leaderA.tryAcquire()).toBe(true);
      expect(await leaderB.tryAcquire()).toBe(false);

      await leaderA.release();
      expect(await leaderB.tryAcquire()).toBe(true);
      await leaderB.release();
    } finally {
      await a.end();
      await b.end();
    }
  }, 20_000);

  it("state-backend: checkpoint / restore round-trip", async () => {
    const backend = new PgStateBackend({ db });
    await backend.ensureTable();
    await backend.clear();

    await backend.put("a", { count: 1 });
    await backend.put("b", "two");
    await backend.checkpoint({ name: CheckpointName("cp1") });

    await backend.put("a", { count: 99 });
    await backend.delete("b");
    expect(await backend.get("a")).toEqual({ count: 99 });
    expect(await backend.get("b")).toBeUndefined();

    await backend.restore({ name: CheckpointName("cp1") });
    expect(await backend.get("a")).toEqual({ count: 1 });
    expect(await backend.get("b")).toBe("two");
    expect(await backend.keys()).toEqual(["a", "b"]);
  }, 20_000);

  it("partitioned state: atomically fences owners and commits progress", async () => {
    const backend = new PgPartitionedStateBackend({ db, table: "integration_partition_state" });
    await backend.ensureTables();
    const scope = {
      topologyId: TopologyId("orders"),
      stageId: StageId("aggregate"),
      partition: Partition(0),
    };
    const first = await backend.acquire({
      scope,
      ownerId: TopologyInstanceId("worker-a"),
      leaseMs: 30_000,
    });
    expect(first).toBeDefined();
    expect(
      await backend.acquire({
        scope,
        ownerId: TopologyInstanceId("worker-b"),
        leaseMs: 30_000,
      }),
    ).toBeUndefined();

    expect(
      await backend.commit({
        lease: first!,
        mutations: [{ type: "put", key: "count", value: 42 }],
        sourceId: SourceRecordId("orders:0:7"),
        sourceOffset: "7",
        checkpointId: StateCheckpointId("cp-7"),
      }),
    ).toBe("committed");
    expect(
      await backend.commit({
        lease: first!,
        mutations: [],
        sourceId: SourceRecordId("orders:0:7"),
      }),
    ).toBe("duplicate");
    expect((await backend.load(first!))?.values.get("count")).toBe(42);

    // A batch commit marks all its source records at once...
    expect(
      await backend.commit({
        lease: first!,
        mutations: [{ type: "put", key: "batch", value: 1 }],
        sourceIds: [SourceRecordId("orders:0:20"), SourceRecordId("orders:0:21")],
      }),
    ).toBe("committed");
    // ...and a batch with one record that was already processed changes nothing.
    expect(
      await backend.commit({
        lease: first!,
        mutations: [{ type: "put", key: "batch", value: 2 }],
        sourceIds: [SourceRecordId("orders:0:21"), SourceRecordId("orders:0:22")],
      }),
    ).toBe("duplicate");
    expect(
      await backend.isProcessed({ lease: first!, sourceId: SourceRecordId("orders:0:20") }),
    ).toBe(true);
    expect(
      await backend.isProcessed({ lease: first!, sourceId: SourceRecordId("orders:0:22") }),
    ).toBe(false);
    expect((await backend.load(first!))?.values.get("batch")).toBe(1);

    expect(await backend.release(first!)).toBe(true);
    const second = await backend.acquire({
      scope,
      ownerId: TopologyInstanceId("worker-b"),
      leaseMs: 30_000,
    });
    expect(second?.epoch).toBe(LeaseEpoch(first!.epoch + 1));
    expect(await backend.commit({ lease: first!, mutations: [] })).toBe("fenced");
    await backend.release(second!);
  }, 20_000);

  it("rate limiter: grants up to the limit, then fails typed", async () => {
    const rl = await PgRateLimiter.create({ db, key: "api", limit: 2, windowMs: 60_000 });

    expect(await run(rl.tryAcquire.orDie())).toBe(true);
    expect(await run(rl.tryAcquire.orDie())).toBe(true);

    const third = await run(rl.acquire.either());
    expect(third._tag).toBe("Left");
    if (third._tag === "Left") {
      expect(third.left._tag).toBe("RateLimitExceeded");
      if (third.left._tag === "RateLimitExceeded") {
        expect(third.left.retryAfterMs).toBeGreaterThan(0);
      }
    }
    expect(await run(rl.remaining.orDie())).toBe(0);
  }, 20_000);

  it("rate limiter: many callers at once never get more than the limit", async () => {
    const rl = await PgRateLimiter.create({ db, key: "burst", limit: 5, windowMs: 60_000 });

    const results = await Promise.all(Array.from({ length: 30 }, () => run(rl.tryAcquire.orDie())));

    expect(results.filter(Boolean)).toHaveLength(5);
  }, 20_000);

  it("pg-ref: transactional modify is atomic across concurrent updates", async () => {
    const ref = await PgRef.make<number>({ db, name: "counter", initial: 0 });

    await Promise.all(Array.from({ length: 10 }, () => run(ref.update((n) => n + 1).orDie())));
    expect(await run(ref.get.orDie())).toBe(10);

    const previous = await run(ref.getAndSet(100).orDie());
    expect(previous).toBe(10);
    expect(await run(ref.get.orDie())).toBe(100);
  }, 20_000);

  it("singleflight: concurrent callers share one execution", async () => {
    const sf = await PgSingleflight.make({ db, pollIntervalMs: 10 });
    let executions = 0;

    const work = async () => {
      executions += 1;
      await new Promise((r) => setTimeout(r, 50));
      return "result";
    };

    const [r1, r2, r3] = await Promise.all([
      sf.doAsync("job", work),
      sf.doAsync("job", work),
      sf.doAsync("job", work),
    ]);

    expect([r1, r2, r3]).toEqual(["result", "result", "result"]);
    expect(executions).toBe(1);
  }, 20_000);

  // ── PgTransactor ────────────────────────────────────────────────

  type PgTransactorFor<K extends string> = Transactor<K, PgTx, Throws<PostgresError>>;

  const countItems = async (client: ReturnType<typeof postgres>, table: string) =>
    Number((await client.unsafe(`SELECT count(*)::int AS n FROM ${table}`))[0]!.n);

  const insertItem = (pg: PgTransactorFor<"pg">, table: string, id: string) =>
    pg.withHandle(({ db: tx }) =>
      tryPromise(
        () => tx.execute(sql.raw(`INSERT INTO ${table} (id) VALUES ('${id}')`)),
        (cause) => cause,
      ).orDie(),
    );

  it("outbox rollback releases the inbox key and concurrent duplicates write once", async () => {
    await sqlClient`CREATE TABLE inbox_orders (id text PRIMARY KEY)`;
    const pg = PgTransactor.make({ db });
    const inbox = await PgInbox.create(db, "orders");
    const outbox = await PgQueue.create<string>(db, "outbox", { pollIntervalMs: 10 });
    const write = inbox.onceAndPublish(pg, {
      eventId: "id-1",
      outbox,
      work: insertItem(pg, "inbox_orders", "one").map(() => "created"),
    });
    const rolledBack = pg.transact(write.flatMap(() => fail("rollback")));
    expect((await rolledBack.runExit())._tag).toBe("Failure");
    expect(await countItems(sqlClient, "inbox_orders")).toBe(0);
    expect(await countItems(sqlClient, "pgq_outbox")).toBe(0);
    const results = await Promise.all([
      pg.transact(write).orDie().run(),
      pg.transact(write).orDie().run(),
    ]);
    expect(results.sort()).toEqual([false, true]);
    expect(await countItems(sqlClient, "inbox_orders")).toBe(1);
    expect(await countItems(sqlClient, "pgq_outbox")).toBe(1);
    const failed = await outbox
      .relayTo({ publish: () => fail("offline") }, { visibilityTimeoutSeconds: 1 })
      .runExit();
    expect(failed._tag).toBe("Failure");
    expect(await countItems(sqlClient, "pgq_outbox")).toBe(1);
    const [retry] = await outbox.subscribeAck().take(1).toArray().orDie().run();
    expect(retry?.value).toBe("created");
    await retry!.ack().orDie().run();
    expect(await countItems(sqlClient, "pgq_outbox")).toBe(0);
  }, 20000);

  it("pg-transactor: commit makes all writes visible", async () => {
    await sqlClient`CREATE TABLE tx_commit (id text PRIMARY KEY)`;
    const pg = PgTransactor.make({ db });

    await run(
      pg
        .transact(function* () {
          yield* insertItem(pg, "tx_commit", "a");
          yield* insertItem(pg, "tx_commit", "b");
        })
        .orDie(),
    );

    expect(await countItems(sqlClient, "tx_commit")).toBe(2);
  }, 20_000);

  it("pg-transactor: a typed failure rolls back", async () => {
    await sqlClient`CREATE TABLE tx_rollback (id text PRIMARY KEY)`;
    const pg = PgTransactor.make({ db });

    await run(
      pg
        .transact(function* () {
          yield* insertItem(pg, "tx_rollback", "a");
          return yield* fail({ _tag: "Declined" as const });
        })
        .catchTag("Declined", () => succeed(undefined))
        .orDie(),
    );

    expect(await countItems(sqlClient, "tx_rollback")).toBe(0);
  }, 20_000);

  it("pg-transactor: uncommitted writes are invisible to another connection", async () => {
    await sqlClient`CREATE TABLE tx_isolation (id text PRIMARY KEY)`;
    const pg = PgTransactor.make({ db });
    const other = postgres(connString(container));
    let seenInside = -1;

    await run(
      pg
        .transact(function* () {
          yield* insertItem(pg, "tx_isolation", "a");
          seenInside = yield* tryPromise(
            () => countItems(other, "tx_isolation"),
            (cause) => cause,
          ).orDie();
        })
        .orDie(),
    );

    expect(seenInside).toBe(0);
    expect(await countItems(other, "tx_isolation")).toBe(1);
    await other.end();
  }, 20_000);

  it("cancelled checkouts release a saturated single-connection pool without executing writes", async () => {
    await sqlClient`CREATE TABLE tx_wait (id text PRIMARY KEY)`;
    const pool = postgres(connString(container), { max: 1 });
    const pg = PgTransactor.make({ db: drizzle(pool) });
    const slot = await pool.reserve();
    try {
      try {
        const exit = await pg
          .transact(insertItem(pg, "tx_wait", "cancelled"))
          .runExit({ signal: AbortSignal.timeout(100) });
        expect(exit._tag === "Failure" && Cause.isInterruptedOnly(exit.cause)).toBe(true);
      } finally {
        slot.release();
      }
      await pg
        .transact(insertItem(pg, "tx_wait", "next"))
        .orDie()
        .run({ signal: AbortSignal.timeout(5000) });
      expect((await pool`SELECT id FROM tx_wait`).map((row) => row.id)).toEqual(["next"]);
    } finally {
      await pool.end({ timeout: 1 });
    }
  }, 10000);

  it("pg-transactor: interrupting rolls back", async () => {
    await sqlClient`CREATE TABLE tx_interrupt (id text PRIMARY KEY)`;
    const pg = PgTransactor.make({ db });

    await run(
      fork(
        pg.transact(insertItem(pg, "tx_interrupt", "a").flatMap(() => sleep(1_000_000))).exit(),
      ).flatMap((fiber) =>
        sleep(200)
          .flatMap(() => interrupt(fiber))
          .flatMap(() => awaitFiber(fiber)),
      ),
    );

    expect(await countItems(sqlClient, "tx_interrupt")).toBe(0);
    expect(await countItems(sqlClient, "tx_commit")).toBe(2); // the pool still works
  }, 20_000);

  it('pg-transactor: a second transactor left at "pg" cannot use the first one\'s transaction', async () => {
    await sqlClient`CREATE TABLE tx_same_kind (id text PRIMARY KEY)`;
    const main = PgTransactor.make({ db });
    const billing = PgTransactor.make({ db });

    const exit = await run(main.transact(insertItem(billing, "tx_same_kind", "a")).exit());

    expect(exit._tag).toBe("Failure");
    const defect = exit._tag === "Failure" ? Cause.defects(exit.cause)[0] : undefined;
    expect(defect).toBeInstanceOf(MixedTransactionDefect);
    expect(await countItems(sqlClient, "tx_same_kind")).toBe(0);
  }, 20_000);

  it("pg-transactor: a failed commit fails with PostgresError", async () => {
    await sqlClient`CREATE TABLE tx_deferred (id text, CONSTRAINT tx_deferred_unique UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)`;
    const pg = PgTransactor.make({ db });

    const result = await run(
      pg
        .transact(function* () {
          yield* insertItem(pg, "tx_deferred", "a");
          yield* insertItem(pg, "tx_deferred", "a");
        })
        .map(() => "committed")
        .catchTag("PostgresError", (e) => succeed(e.operation)),
    );

    expect(result).toBe("pg.commit");
    expect(await countItems(sqlClient, "tx_deferred")).toBe(0);
  }, 20_000);
});

// ---------------------------------------------------------------------------
// pgmq extension — requires the pgmq image
// ---------------------------------------------------------------------------

describe.skipIf(!dockerAvailable)("integration — pgmq (ghcr.io/pgmq/pg17-pgmq)", () => {
  let container: StartedTestContainer;
  let sqlClient: ReturnType<typeof postgres>;
  let db: DrizzleDb;

  beforeAll(async () => {
    container = await startPostgres("ghcr.io/pgmq/pg17-pgmq:latest");
    sqlClient = postgres(connString(container));
    db = drizzle(sqlClient);
    await sqlClient`CREATE EXTENSION IF NOT EXISTS pgmq`;
  }, 300_000);

  afterAll(async () => {
    await sqlClient?.end();
    await container?.stop();
  });

  it("worker commits successful jobs and redelivers failures after visibility expires", async () => {
    const jobs = await pgmqConfig<{ n: number }>({ db, queue: "worker_jobs" }).create();
    await jobs.publish({ n: 1 }).orDie().run();
    await jobs.publish({ n: 2 }).orDie().run();
    const app = jobs
      .worker({ visibilityTimeoutSeconds: 1 })
      .handle((job) => (job.n === 1 ? succeed(undefined) : fail("retry")));
    expect(await app.either().run({ signal: AbortSignal.timeout(5000) })).toEqual({
      _tag: "Left",
      left: "retry",
    });
    const [again] = await jobs
      .subscribeAck()
      .take(1)
      .toArray()
      .orDie()
      .run({ signal: AbortSignal.timeout(5000) });
    expect(again?.value).toEqual({ n: 2 });
    await again!.ack().orDie().run();
  }, 15000);

  it("a second reader cannot claim a job while its worker renews visibility", async () => {
    const jobs = await pgmqConfig<{ id: number }>({ db, queue: "renewal_jobs" }).create();
    await jobs.publish({ id: 42 }).orDie().run();
    const started = Promise.withResolvers<void>();
    const stop = new AbortController();
    const observed: unknown[] = [];
    const app = jobs
      .worker({ visibilityTimeoutSeconds: 1, autoRenew: { intervalMs: 200 } })
      .monitor({
        intervalMs: 100,
        onSample: (s) => {
          if (s.inFlight) observed.push(s);
        },
      })
      .handle(() =>
        tryPromise(async () => {
          started.resolve();
          await new Promise((resolve) => setTimeout(resolve, 5000));
        }, String),
      );
    const exit = app.runExit({ signal: stop.signal });
    try {
      await started.promise;
      await new Promise((resolve) => setTimeout(resolve, 1450));
      expect(observed[0]).toMatchObject({ inFlight: 1, backlog: 1 });
      expect(await pgmq.read(db, "renewal_jobs", { _tag: "standard", vt: 1, qty: 1 })).toHaveLength(
        0,
      );
    } finally {
      stop.abort();
      await exit;
    }
    await new Promise((resolve) => setTimeout(resolve, 1200));
    expect(await pgmq.read(db, "renewal_jobs", { _tag: "standard", vt: 1, qty: 1 })).toHaveLength(
      1,
    );
  }, 15000);

  it("send / read / ack (delete) drains the queue", async () => {
    const queue = await PgmqQueue.create<{ job: string }>(db, "work", {
      defaultPollIntervalMs: 50,
    });

    await queue.publish({ job: "a" });
    await queue.publish({ job: "b" });

    const envelopes = await run(queue.subscribeAck().take(2).toArray().orDie());
    expect(envelopes.map((e) => e.value)).toEqual([{ job: "a" }, { job: "b" }]);
    expect(envelopes[0]!.metadata.msgId).toBeGreaterThan(0);

    for (const e of envelopes) await e.ack();

    const m = await queue.metrics();
    expect(m.queueLength).toBe(0);
  }, 60_000);

  it("sendBatch sends a whole batch in one call, with and without headers", async () => {
    await pgmq.createQueue(db, "batched");
    const ids = await pgmq.sendBatch(db, "batched", [
      { data: { n: 1 } },
      { data: { n: 2 }, headers: { "x-pgmq-group": "g" } },
      { data: { n: 3 } },
    ]);
    expect(ids).toHaveLength(3);
    expect(new Set(ids).size).toBe(3);

    const records = await pgmq.read<{ n: number }>(db, "batched", {
      _tag: "standard",
      vt: 30,
      qty: 10,
    });
    expect(records.map((r) => r.message.n)).toEqual([1, 2, 3]);
    expect(records[1]!.headers).toEqual({ "x-pgmq-group": "g" });

    const plain = await pgmq.sendBatch(db, "batched", [{ data: { n: 4 } }, { data: { n: 5 } }]);
    expect(plain).toHaveLength(2);
  }, 60_000);

  it("publishBatch + subscribe skips messages that fail the schema", async () => {
    const queue = await PgmqQueue.create<{ n: number }>(db, "validated", {
      defaultPollIntervalMs: 20,
      schema: {
        safeParse: (data: unknown) =>
          typeof (data as { n?: unknown })?.n === "number"
            ? { success: true as const, data: data as { n: number } }
            : { success: false as const, error: "no n" },
      },
      onSchemaError: "skip",
    });
    await pgmq.sendBatch(db, "validated", [
      { data: { n: 1 } },
      { data: { bad: true } },
      { data: { n: 3 } },
    ]);

    const values = await run(queue.subscribe().take(2).toArray().orDie());
    expect(values).toEqual([{ n: 1 }, { n: 3 }]);
  }, 60_000);

  it("low-level send/read/deleteMessage round-trip", async () => {
    await pgmq.createQueue(db, "lowlevel");
    const msgId = await pgmq.send(db, "lowlevel", { data: { n: 42 } });
    expect(msgId).toBeGreaterThan(0);

    const records = await pgmq.read<{ n: number }>(db, "lowlevel", {
      _tag: "standard",
      vt: 30,
      qty: 10,
    });
    expect(records).toHaveLength(1);
    expect(records[0]!.message).toEqual({ n: 42 });
    expect(records[0]!.msgId).toBe(msgId);

    expect(await pgmq.deleteMessage(db, "lowlevel", msgId)).toBe(true);
    expect(await pgmq.read(db, "lowlevel", { _tag: "standard", vt: 30, qty: 10 })).toHaveLength(0);
  }, 60_000);

  it("PGMQ publish, partition progress, and source ack share one transaction", async () => {
    const input = await PgmqQueue.create<{ value: number }>(db, "atomic_input", {
      defaultPollIntervalMs: 50,
    });
    const output = await PgmqQueue.create<{ value: number }>(db, "atomic_output", {
      defaultPollIntervalMs: 50,
    });
    const state = new PgPartitionedStateBackend({ db, table: "atomic_topology_state" });
    await state.ensureTables();
    const scope = {
      topologyId: TopologyId("atomic"),
      stageId: StageId("stage-0"),
      partition: Partition(0),
    };
    const lease = await state.acquire({
      scope,
      ownerId: TopologyInstanceId("worker"),
      leaseMs: 30_000,
    });
    await input.publish({ value: 21 });
    const [envelope] = await run(input.subscribeAck().take(1).toArray().orDie());

    await state.transaction(async (transaction) => {
      await output.publishInTransaction(transaction, { value: envelope!.value.value * 2 });
      expect(
        await state.commitInTransaction(transaction, {
          lease: lease!,
          mutations: [{ type: "put", key: "last", value: envelope!.value.value }],
          sourceId: SourceRecordId(`atomic:0:${String(envelope!.metadata.offset)}`),
          sourceOffset: String(envelope!.metadata.offset),
        }),
      ).toBe("committed");
      await envelope!.ackInTransaction(transaction);
    });

    expect((await input.metrics()).queueLength).toBe(0);
    expect((await state.load(lease!))?.values.get("last")).toBe(21);
    expect(await run(output.subscribe().take(1).toArray().orDie())).toEqual([{ value: 42 }]);
    await state.release(lease!);
  }, 60_000);

  it("nack (setVt) makes the message re-readable", async () => {
    const queue = await PgmqQueue.create<string>(db, "nacks", { defaultPollIntervalMs: 50 });
    await queue.publish("retry-me");

    const [envelope] = await run(queue.subscribeAck().take(1).toArray().orDie());
    await envelope!.nack(); // vt = 1s

    await new Promise((r) => setTimeout(r, 1_500));
    const [again] = await run(queue.subscribeAck().take(1).toArray().orDie());
    expect(again!.value).toBe("retry-me");
    expect(again!.metadata.readCt as number).toBeGreaterThanOrEqual(2);
    await again!.ack();
  }, 60_000);

  it("FIFO groups do not expose message 2 while message 1 is processing", async () => {
    type Job = { userId: string; sequence: number };
    const queue = await PgmqQueue.create<Job>(db, "ordered_users", {
      fifo: true,
      defaultQty: 10,
      defaultPollIntervalMs: 50,
    });
    await queue.publish({ userId: "x", sequence: 1 }, { group: "x" });
    await queue.publish({ userId: "x", sequence: 2 }, { group: "x" });
    await queue.publish({ userId: "y", sequence: 1 }, { group: "y" });

    const workerOne = PgmqQueue.wrap<Job>({
      db,
      queue: "ordered_users",
      fifo: true,
      defaultQty: 1,
      defaultPollIntervalMs: 50,
    });
    const workerTwo = PgmqQueue.wrap<Job>({
      db,
      queue: "ordered_users",
      fifo: true,
      defaultQty: 10,
      defaultPollIntervalMs: 50,
    });

    const [x1] = await run(workerOne.subscribeAck().take(1).toArray().orDie());
    expect(x1!.value).toEqual({ userId: "x", sequence: 1 });

    const [whileXIsBusy] = await run(workerTwo.subscribeAck().take(1).toArray().orDie());
    expect(whileXIsBusy!.value).toEqual({ userId: "y", sequence: 1 });
    await whileXIsBusy!.ack();

    await x1!.ack();
    const [x2] = await run(workerTwo.subscribeAck().take(1).toArray().orDie());
    expect(x2!.value).toEqual({ userId: "x", sequence: 2 });
    await x2!.ack();
  }, 60_000);

  // ── publishIn: PGMQ inside a Postgres transaction ───────────────

  it("publishIn commits with the other writes", async () => {
    await sqlClient`CREATE TABLE tx_payments (id text PRIMARY KEY)`;
    const queue = await PgmqQueue.create<{ job: string }>(db, "tx_commit_q", {
      defaultPollIntervalMs: 50,
    });
    const pg = PgTransactor.make({ db });

    await run(
      pg
        .transact(function* () {
          yield* pg.withHandle(({ db: tx }) =>
            tryPromise(
              () => tx.execute(sql`INSERT INTO tx_payments (id) VALUES ('p1')`),
              (cause) => cause,
            ).orDie(),
          );
          yield* queue.publishIn(pg, { job: "a" });
        })
        .orDie(),
    );

    const rows = await sqlClient`SELECT id FROM tx_payments`;
    expect(rows.length).toBe(1);
    const [envelope] = await run(queue.subscribeAck().take(1).toArray().orDie());
    expect(envelope!.value).toEqual({ job: "a" });
    await envelope!.ack();
  }, 30_000);

  it("publishIn rolls back with the transaction", async () => {
    await sqlClient`CREATE TABLE tx_payments_rb (id text PRIMARY KEY)`;
    const queue = await PgmqQueue.create<{ job: string }>(db, "tx_rollback_q", {
      defaultPollIntervalMs: 50,
    });
    const pg = PgTransactor.make({ db });

    await run(
      pg
        .transact(function* () {
          yield* pg.withHandle(({ db: tx }) =>
            tryPromise(
              () => tx.execute(sql`INSERT INTO tx_payments_rb (id) VALUES ('p1')`),
              (cause) => cause,
            ).orDie(),
          );
          yield* queue.publishIn(pg, { job: "a" });
          return yield* fail({ _tag: "Declined" as const });
        })
        .catchTag("Declined", () => succeed(undefined))
        .orDie(),
    );

    const rows = await sqlClient`SELECT id FROM tx_payments_rb`;
    expect(rows.length).toBe(0);
    expect((await queue.metrics()).queueLength).toBe(0);
  }, 30_000);

  it("publishIn outside a transaction does not compile", async () => {
    const queue = await PgmqQueue.create<{ job: string }>(db, "tx_types_q");
    const pg = PgTransactor.make({ db });
    // @ts-expect-error publishIn needs Tx<"pg">, so it must run inside pg.transact
    const _outside = () => run(queue.publishIn(pg, { job: "a" }).orDie());
    expect(_outside).toBeDefined();
  });
});
