import { expect, test } from "bun:test";
import { sleep, Barrier, fail, succeed, sync, type Eff, type Throws } from "@spilne/perfect-core";
import { pgmqConfig, type PgmqQueueError } from "../src/pgmq";
import { fakeDb } from "./fake-db";

const row = (n: number) => ({
  msg_id: String(n),
  read_ct: 1,
  enqueued_at: new Date(),
  vt: new Date(),
  message: { n },
  headers: null,
});

test("FIFO workers finish one bounded batch before reading again and archive only successes", async () => {
  const gate = await Barrier.make({ parties: 2 }).run();
  const done: number[] = [];
  const archived: unknown[] = [];
  let reads = 0;
  const { db, fake } = fakeDb((query, params) => {
    if (query.includes("pgmq.read_grouped_head")) {
      if (++reads === 1) return [row(1), row(2)];
      return [row(3)];
    }
    if (query.includes("pgmq.archive")) {
      archived.push(params[1]);
      return [{ archived: true }];
    }
    throw new Error(query);
  });
  const config = pgmqConfig<{ n: number }>({ db, queue: "jobs" })
    .fifo()
    .consumer({ visibilityTimeoutSeconds: 60, ackMode: "archive" });
  const app = config
    .worker()
    .parallel(2)
    .handle(({ n }, { msgId, readCt }) => {
      if (n === 3) return fail("stop" as const);
      expect(readCt).toBe(1);
      expect(msgId).toBe(n);
      return gate.await.flatMap(() =>
        sync(() => {
          done.push(n);
        }),
      );
    });
  const typed: Eff<void, Throws<PgmqQueueError> | Throws<"stop">> = app;
  expect(await typed.either().run({ signal: AbortSignal.timeout(2000) })).toEqual({
    _tag: "Left",
    left: "stop",
  });
  expect(fake.queries[0]?.params).toEqual(["jobs", 60, 2]);
  expect(fake.queries.map((q) => q.sql.includes("pgmq.archive"))).toEqual([
    false,
    true,
    true,
    false,
  ]);
  expect(done.sort()).toEqual([1, 2]);
  expect(archived.map(String).sort()).toEqual(["1", "2"]);
});

test("a rejected acknowledgement fails the worker without a second read", async () => {
  const { db, fake } = fakeDb((sql) =>
    sql.includes("pgmq.read") ? [row(1)] : [{ deleted: false }],
  );
  const worker = pgmqConfig<{ n: number }>({ db, queue: "jobs" }).worker();
  const exit = await worker
    .handle((job) => succeed(job.n))
    .either()
    .run({ signal: AbortSignal.timeout(1000) });
  expect(exit).toMatchObject({
    _tag: "Left",
    left: { _tag: "PostgresError", operation: "pgmq.ack" },
  });
  expect(fake.queries).toHaveLength(2);
});

test("invalid worker limits fail before reading", () => {
  const { db, fake } = fakeDb();
  const jobs = pgmqConfig({ db, queue: "jobs" });
  expect(() => jobs.worker({ concurrency: 0 })).toThrow(RangeError);
  expect(() => jobs.worker({ visibilityTimeoutSeconds: 0 })).toThrow(RangeError);
  expect(() => jobs.worker({ pollIntervalMs: -1 })).toThrow(RangeError);
  expect(fake.queries).toHaveLength(0);
});

test("a failed visibility extension stops work before acknowledging", async () => {
  const { db, fake } = fakeDb((sql) => (sql.includes("pgmq.read") ? [row(5)] : []));
  const app = pgmqConfig({ db, queue: "jobs" })
    .worker()
    .handle((_, { extendVisibility }) => extendVisibility(60));
  expect(await app.either().run()).toMatchObject({
    _tag: "Left",
    left: { operation: "pgmq.extendVisibility" },
  });
  expect(fake.allSql).not.toContain("pgmq.delete");
});

test("invalid values from a custom codec stay in the typed schema channel", async () => {
  const { db, fake } = fakeDb(() => [row(1)]);
  const app = pgmqConfig<number>({
    db,
    queue: "jobs",
    codec: {
      encode: (n) => n,
      decode: () => {
        throw new Error("bad data");
      },
    },
  })
    .worker()
    .handle((n) => succeed(n));
  expect(await app.either().run()).toMatchObject({
    _tag: "Left",
    left: { _tag: "PgmqSchemaValidationError", msgId: 1 },
  });
  expect(fake.queries).toHaveLength(1);
});

test("an unsafe bigint delivery ID cannot acknowledge a neighbouring message", async () => {
  const { db, fake } = fakeDb(() => [{ ...row(1), msg_id: "9007199254740993" }]);
  const app = pgmqConfig({ db, queue: "jobs" })
    .worker()
    .handle(() => succeed(undefined));
  expect(await app.either().run()).toMatchObject({
    _tag: "Left",
    left: { operation: "pgmq.read" },
  });
  expect(fake.queries).toHaveLength(1);
});

test("renewal failure interrupts a slow handler without deleting its job", async () => {
  const { db, fake } = fakeDb((sql) => (sql.includes("pgmq.read") ? [row(5)] : []));
  let finished = false;
  const app = pgmqConfig({ db, queue: "jobs" })
    .worker({ autoRenew: { intervalMs: 5 } })
    .handle(() =>
      sleep(200).map(() => {
        finished = true;
      }),
    );
  expect(await app.either().run({ signal: AbortSignal.timeout(1000) })).toMatchObject({
    _tag: "Left",
    left: { operation: "pgmq.extendVisibility" },
  });
  expect(finished).toBe(false);
  expect(fake.allSql).not.toContain("pgmq.delete");
});

test("auto-renew stops before ack and reports failures without polling for short runs", async () => {
  const { db, fake } = fakeDb((sql) =>
    sql.includes("pgmq.delete") ? [{ deleted: false }] : [row(1)],
  );
  const samples: unknown[] = [];
  const app = pgmqConfig({ db, queue: "jobs" })
    .worker({ autoRenew: { intervalMs: 5 } })
    .monitor({
      onSample: (s) => {
        samples.push(s);
      },
    })
    .handle(() => sleep(30));
  await app.either().run();
  expect(fake.allSql).toContain("pgmq.set_vt");
  const count = fake.queries.length;
  await new Promise((r) => setTimeout(r, 20));
  expect(fake.queries).toHaveLength(count);
  expect(fake.allSql).not.toContain("pgmq.metrics");
  expect(samples).toMatchObject([{ closed: true, handled: 1, inFlight: 0, ackFailures: 1 }]);
});
