import { afterAll, beforeAll, describe, expect, it, setSystemTime } from "bun:test";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { fail, succeed, tryPromise } from "@spilne/perfect-core";
import { CheckpointName } from "@spilne/perfect-core/connect";
import type { DrizzleDb } from "../src/lib/drizzle-db";
import { PgChangeStream } from "../src/lib/pg-change-stream";
import { PgLeaderElection } from "../src/lib/pg-leader-election";
import { PgQueue } from "../src/lib/pg-queue";
import { PgRateLimiter } from "../src/lib/pg-rate-limiter";
import { PgSingleflight } from "../src/lib/pg-singleflight";
import { PgStateBackend } from "../src/lib/pg-state-backend";
import { runUnchecked } from "./run-unchecked";

const dockerAvailable = (() => {
  try {
    return Bun.spawnSync(["docker", "info"], { stdout: "ignore", stderr: "ignore" }).exitCode === 0;
  } catch {
    return false;
  }
})();

describe.skipIf(!dockerAvailable)("correctness — postgres:17-alpine", () => {
  let container: StartedTestContainer;
  let client: ReturnType<typeof postgres>;
  let db: DrizzleDb;
  let url: string;

  beforeAll(async () => {
    container = await new GenericContainer("postgres:17-alpine")
      .withExposedPorts(5432)
      .withEnvironment({ POSTGRES_USER: "test", POSTGRES_PASSWORD: "test", POSTGRES_DB: "test" })
      .withCommand(["postgres", "-c", "fsync=off"])
      .withWaitStrategy(Wait.forLogMessage("database system is ready to accept connections", 2))
      .withStartupTimeout(120_000)
      .start();
    url = `postgres://test:test@${container.getHost()}:${container.getMappedPort(5432)}/test`;
    client = postgres(url, { onnotice: () => {} });
    db = drizzle(client);
  }, 180_000);

  afterAll(async () => {
    await client?.end();
    await container?.stop();
  });

  it("a queue name with quotes cannot inject SQL while creating the table", async () => {
    await client`CREATE TABLE victim (id int)`;

    await PgQueue.create(db, `x" (i int); DROP TABLE victim; CREATE TABLE "y`).catch(() => {});

    const [row] = await client`SELECT to_regclass('victim') AS name`;
    expect(row?.name).toBe("victim");
  });

  it("state backend works with a table name that needs quoting", async () => {
    const backend = new PgStateBackend({ db, table: "My-State" });
    await backend.ensureTable();

    await backend.put("a", { n: 1 });

    expect(await backend.get("a")).toEqual({ n: 1 });
  });

  it("a failed restore leaves the live state untouched", async () => {
    const backend = new PgStateBackend({ db, table: "atomic_state" });
    await backend.ensureTable();
    await backend.put("a", 1);
    await backend.checkpoint({ name: CheckpointName("cp") });
    await client.unsafe(`
      CREATE FUNCTION reject() RETURNS trigger AS $$ BEGIN RAISE 'rejected'; END $$ LANGUAGE plpgsql;
      CREATE TRIGGER reject_insert BEFORE INSERT ON atomic_state
        FOR EACH ROW EXECUTE FUNCTION reject();
    `);

    await expect(backend.restore({ name: CheckpointName("cp") })).rejects.toThrow();

    expect(await backend.get("a")).toBe(1);
  });

  it("refuses a checkpoint named like the live state", async () => {
    const backend = new PgStateBackend({ db, table: "live_name_state" });
    await backend.ensureTable();
    await backend.put("a", 1);

    await expect(backend.checkpoint({ name: CheckpointName("live") })).rejects.toThrow();
    await expect(backend.restore({ name: CheckpointName("live") })).rejects.toThrow();

    expect(await backend.get("a")).toBe(1);
  });

  it("one release hands over leadership after repeated tryAcquire", async () => {
    const a = postgres(url, { max: 1 });
    const b = postgres(url, { max: 1 });
    try {
      const first = new PgLeaderElection({ db: drizzle(a), lockId: 99 });
      const second = new PgLeaderElection({ db: drizzle(b), lockId: 99 });
      expect(await first.tryAcquire()).toBe(true);
      expect(await first.tryAcquire()).toBe(true);

      await first.release();

      expect(await second.tryAcquire()).toBe(true);
    } finally {
      await a.end();
      await b.end();
    }
  });

  it("singleflight callers racing on a new key all get the result", async () => {
    const config = { db, table: "flight_race", pollIntervalMs: 5 };
    const flights = await Promise.all(Array.from({ length: 6 }, () => PgSingleflight.make(config)));

    const results = await Promise.all(
      flights.map((flight) =>
        flight.doAsync("key", async () => {
          await Bun.sleep(100);
          return 7;
        }),
      ),
    );

    expect(results).toEqual([7, 7, 7, 7, 7, 7]);
  });

  it("singleflight supports effects that return nothing", async () => {
    const flight = await PgSingleflight.make({ db, table: "flight_void" });

    expect(await runUnchecked(flight.do("key", succeed(undefined)))).toBeUndefined();
  });

  it("singleflight followers see the failure the winner had", async () => {
    const config = { db, table: "flight_error", pollIntervalMs: 5 };
    const winner = await PgSingleflight.make(config);
    const follower = await PgSingleflight.make(config);
    const started = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<void>();

    const failing = tryPromise(
      async () => {
        started.resolve();
        await finish.promise;
      },
      (e) => new Error(String(e)),
    ).flatMap(() => fail(new Error("card declined")));

    const leading = runUnchecked(winner.do("key", failing).either());
    await started.promise;
    const following = follower.doAsync("key", async () => "unused");
    await Bun.sleep(50);
    finish.resolve();

    await leading;
    await expect(following).rejects.toThrow("card declined");
  });

  it("singleflight takes over a key whose winner died", async () => {
    const flight = await PgSingleflight.make({ db, table: "flight_dead", pollIntervalMs: 5 });
    // What a process leaves behind when it dies mid-flight.
    await client`INSERT INTO flight_dead (key, gen, status, expires_at)
      VALUES ('key', 1, 'running', now() - interval '1 second')`;

    expect(await flight.doAsync("key", async () => 3)).toBe(3);
  }, 3000);

  it("singleflight keeps a long flight alive", async () => {
    const config = { db, table: "flight_long", pollIntervalMs: 5, ttlMs: 150 };
    const winner = await PgSingleflight.make(config);
    const follower = await PgSingleflight.make(config);
    let runs = 0;
    const work = async () => {
      runs++;
      await Bun.sleep(600);
      return runs;
    };

    const first = winner.doAsync("key", work);
    await Bun.sleep(30);

    expect(await Promise.all([first, follower.doAsync("key", work)])).toEqual([1, 1]);
  });

  it("the insert trigger does not reject rows too large to notify", async () => {
    await client`CREATE TABLE big_rows (id serial PRIMARY KEY, body text, created_at timestamptz DEFAULT now())`;
    const stream = new PgChangeStream({ db, sql: client, channel: "big", table: "big_rows" });
    await stream.installTrigger();

    await client`INSERT INTO big_rows (body) VALUES (${"x".repeat(10_000)})`;

    const [row] = await client`SELECT count(*)::int AS count FROM big_rows`;
    expect(row?.count).toBe(1);
  });

  it("a 'latest' subscription starts at the database clock, not the app clock", async () => {
    await client`CREATE TABLE skewed (id serial PRIMARY KEY, payload jsonb, created_at timestamptz DEFAULT now())`;
    const stream = new PgChangeStream<number>({
      db,
      sql: client,
      channel: "skewed",
      table: "skewed",
      payloadColumn: "payload",
      pollIntervalMs: 20,
    });
    setSystemTime(new Date(Date.now() + 3_600_000));
    try {
      const next = stream
        .subscribe()
        .head()
        .orDie()
        .run({ signal: AbortSignal.timeout(2000) });
      await Bun.sleep(200);
      await client`INSERT INTO skewed (payload) VALUES ('5'::jsonb)`;

      expect(await next).toBe(5);
    } finally {
      setSystemTime();
    }
  });

  it("nextSlotIn is measured with the database clock", async () => {
    const limiter = await PgRateLimiter.create({ db, key: "skew", limit: 1, windowMs: 60_000 });
    await runUnchecked(limiter.tryAcquire);
    setSystemTime(new Date(Date.now() + 3_600_000));
    try {
      expect(await runUnchecked(limiter.nextSlotIn)).toBeGreaterThan(50_000);
    } finally {
      setSystemTime();
    }
  });

  it("accepts a fractional rate limit window", async () => {
    const limiter = await PgRateLimiter.create({ db, key: "frac", limit: 1, windowMs: 10_000 / 3 });

    expect(await runUnchecked(limiter.tryAcquire)).toBe(true);
    expect(await runUnchecked(limiter.tryAcquire)).toBe(false);
    expect(await runUnchecked(limiter.remaining)).toBe(0);
  });
});
