import { describe, expect, test } from "bun:test";
import { WorkerPool, all, run, timeoutOption } from "../src";

const busyFor = (ms: number) => {
  const end = Date.now() + ms;
  while (Date.now() < end) {}
  return ms;
};

describe("WorkerPool queue", () => {
  test("fast tasks don't wait behind a slow one", async () => {
    const pool = await run(WorkerPool.make(2, { tasksPerWorker: 1 }));
    try {
      const gate = new Int32Array(new SharedArrayBuffer(4));
      const slow = pool.execute((flag: Int32Array) => Atomics.wait(flag, 0, 0, 2500), gate);
      const fast = (n: number) => pool.execute((x: number) => x, n);
      const work = all([
        slow,
        fast(1),
        fast(2),
        fast(3),
        fast(4).map((n) => {
          Atomics.store(gate, 0, 1);
          Atomics.notify(gate, 0);
          return n;
        }),
      ]);
      const [status, ...values] = await run(work.orDie());
      expect(status).not.toBe("timed-out");
      expect(values).toEqual([1, 2, 3, 4]);
    } finally {
      await run(pool.shutdown());
    }
  });

  test("a task that gives up while queued is never run", async () => {
    const pool = await run(WorkerPool.make(1, { tasksPerWorker: 1 }));
    try {
      const slow = run(pool.execute(busyFor, 100).orDie());
      // Queued behind the slow task, and abandoned right away.
      const abandoned = await run(timeoutOption(pool.execute(busyFor, 1000), 1).orDie());
      expect(abandoned).toBeUndefined();
      await slow;
      const started = Date.now();
      expect(await run(pool.execute(busyFor, 1).orDie())).toBe(1);
      // If the abandoned 1000 ms task had run, this would have waited for it.
      expect(Date.now() - started).toBeLessThan(1_000);
    } finally {
      await run(pool.shutdown());
    }
  });

  test("tasksPerWorker must be a positive integer", () => {
    expect(() => WorkerPool.make(1, { tasksPerWorker: 0 })).toThrow(RangeError);
  });
});
