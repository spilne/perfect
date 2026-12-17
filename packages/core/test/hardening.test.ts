import { expect, test } from "bun:test";
import {
  yieldNow,
  all,
  fail,
  forAll,
  Gen,
  runSync,
  Semaphore,
  sleep,
  succeed,
  sync,
  TestRuntime,
} from "../src";
import {
  AdaptiveConcurrency,
  OffsetTracker,
  Partition,
  TestQueue,
  WorkerConfigError,
  withWorkerPolicy,
} from "../src/connect";
import { Stream } from "../src/stream";

const seed = 19372;
test("a new offset frontier discards buffered completions from the old delivery", () => {
  for (const reset of ["setFrontier", "observe"] as const) {
    const tracker = new OffsetTracker();
    const p = Partition(0);
    tracker.observe(p, 10);
    tracker.complete(p, 11);
    tracker[reset](p, 9);
    tracker.complete(p, 9);
    tracker.complete(p, 10);
    expect(tracker.committable().get(p)).toBe(11);
    expect(tracker.pendingCount()).toBe(0);
  }
});

test("committable offsets match the contiguous prefix after arbitrary duplicate completions", () => {
  runSync(
    forAll(
      Gen.array(Gen.int(0, 12), { length: 48 }),
      500,
      (values) => {
        const p = Partition(0),
          tracker = new OffsetTracker(),
          done = new Set<number>();
        tracker.observe(p, 17);
        let next = 0;
        for (const n of values) {
          done.add(n);
          tracker.complete(p, n + 17);
          const old = next;
          while (done.has(next)) next++;
          if (
            tracker.committable().get(p) !== (next === old ? undefined : next + 17) ||
            tracker.pendingCount() !== done.size - next
          )
            return false;
        }
        return true;
      },
      { seed },
    ).orDie(),
  );
});

test("flatMap associates across typed failures", () => {
  const f = (a: number) => (a % 5 === 0 ? fail("five") : succeed(a * 2));
  const g = (a: number) => (a < 0 ? fail("negative") : succeed(a + 1));
  runSync(
    forAll(
      Gen.int(-100, 100),
      250,
      (n) => {
        const lhs = runSync(succeed(n).flatMap(f).flatMap(g).either());
        const rhs = runSync(
          succeed(n)
            .flatMap((x) => f(x).flatMap(g))
            .either(),
        );
        return lhs._tag === "Left"
          ? rhs._tag === "Left" && lhs.left === rhs.left
          : rhs._tag === "Right" && lhs.right === rhs.right;
      },
      { seed },
    ).orDie(),
  );
});

test("rechunking preserves map and filter order", async () => {
  const inputs = Gen.tuple(Gen.int(1, 12), Gen.array(Gen.int(-100, 100), { maxLength: 40 }));
  await forAll(
    inputs,
    250,
    ([size, values]) => {
      const map = (x: number) => x + 2;
      const keep = (x: number) => x % 3 !== 0;
      const expected = values.map(map).filter(keep);
      return Stream.fromArray(values)
        .rechunk(size)
        .map(map)
        .filter(keep)
        .toArray()
        .map(
          (actual) =>
            actual.length === expected.length && actual.every((n, i) => n === expected[i]),
        );
    },
    { seed, maxShrinks: 50 },
  )
    .orDie()
    .run();
});

test("adaptive slots grow under saturation, back off on slow work and survive cancellation", async () => {
  const runtime = TestRuntime.make({ failOnFiberLeak: true });
  const pool = new AdaptiveConcurrency({ min: 1, max: 4, targetMs: 10, samples: 4 });
  let peak = 0;
  const job = pool.wrap((delay: number) =>
    sync(() => {
      peak = Math.max(peak, pool.inFlight);
    }).flatMap(() => sleep(delay)),
  );
  const batch = (delay: number, n: number) => all(Array.from({ length: n }, () => job(delay)));
  await runtime.runAdvancing(batch(1, 24));
  expect(peak).toBe(4);
  expect(pool.limit).toBe(4);
  await runtime.runAdvancing(batch(20, 12));
  expect(pool.limit).toBe(1);
  await runtime.runAdvancing(batch(50, 32).timeoutOption(1));
  expect(pool.inFlight).toBe(0);
  expect(runtime.clock.pendingCount).toBe(0);
  await runtime.runAdvancing(job(1));
  expect(pool.inFlight).toBe(0);
});

test("cancelled weighted waiters unblock smaller requests without losing permits", async () => {
  const t = TestRuntime.make({ failOnFiberLeak: true });
  const sem = await Semaphore.make(1).run();
  const result = await t.runAdvancing(
    all([sem.withPermits(2, succeed(0)).timeoutOption(5), sem.withPermit(succeed(1))]),
  );
  expect(result).toEqual([undefined, 1]);
  expect(await sem.available.run()).toBe(1);
});

test("worker diagnostics identify the invalid field before reading", () => {
  const queue = new TestQueue([1]);
  expect(() => queue.worker({ concurrency: 1.5 })).toThrow(WorkerConfigError);
  expect(() => queue.worker().monitor({ intervalMs: 0, onSample: () => {} })).toThrow(
    "monitor.intervalMs",
  );
  expect(() => new AdaptiveConcurrency({ min: 4, max: 1, targetMs: 100 })).toThrow("adaptive.max");
  expect(() => withWorkerPolicy(() => succeed(1), { retry: { times: 1, delay: NaN } })).toThrow(
    "retry.delay",
  );
  expect(queue.pending).toEqual([1]);
});

test("replaying after read or ack failure preserves every message and repeats only failed writes", async () => {
  const faults = Gen.object({
    operation: Gen.oneOf(Gen.constant("ack" as const), Gen.constant("read" as const)),
    index: Gen.int(0, 16),
  });
  await forAll(
    faults,
    100,
    ({ operation, index }) => {
      const values = Array.from({ length: 16 }, (_, i) => i);
      const queue = new TestQueue(values).failOnce(operation, index);
      const writes: number[] = [];
      const work = queue.worker().handle((n) =>
        sync(() => {
          writes.push(n);
        }),
      );
      return work.exit().flatMap((first) =>
        work.exit().map((second) => {
          const expected = values.slice();
          if (operation === "ack") expected.splice(index, 0, index);
          return (
            first._tag === "Failure" &&
            second._tag === "Success" &&
            !queue.pending.length &&
            writes.join() === expected.join()
          );
        }),
      );
    },
    { seed, maxShrinks: 50 },
  )
    .orDie()
    .run();
});

test("randomized parallel failures return all permits and finalize exactly once", async () => {
  await forAll(
    Gen.tuple(Gen.int(1, 8), Gen.array(Gen.bool, { minLength: 1, maxLength: 32 })),
    150,
    ([slots, failures]) =>
      Semaphore.make(slots).flatMap((sem) => {
        let active = 0,
          peak = 0,
          closed = 0;
        const jobs = failures.map((fails, index) =>
          sem
            .withPermit(
              sync(() => {
                peak = Math.max(peak, ++active);
              })
                .flatMap(() => yieldNow)
                .flatMap(() => (fails ? fail(index) : succeed(index)))
                .ensuring(
                  sync(() => {
                    active--;
                    closed++;
                  }),
                ),
            )
            .exit(),
        );
        return all(jobs).flatMap((results) =>
          sem.available.map(
            (left) =>
              left === slots &&
              active === 0 &&
              peak <= slots &&
              closed === jobs.length &&
              results.every((r, i) => (r._tag === "Failure") === failures[i]),
          ),
        );
      }),
    { seed, maxShrinks: 50 },
  )
    .orDie()
    .run();
});

test("invalid permit counts fail before they can park a waiter forever", async () => {
  const sem = await Semaphore.make(1).run();
  for (const invalid of [-1, NaN, Infinity, 1.5]) {
    expect(() => sem.withPermits(invalid, succeed(0))).toThrow(RangeError);
    expect((await Semaphore.make(invalid).runExit())._tag).toBe("Failure");
  }
  expect(await sem.available.run()).toBe(1);
});
