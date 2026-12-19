import { expect, test } from "bun:test";
import { fail, sleep, sync, TestRuntime } from "../src";
import { DrainTimeout, HandlerTimeout, TestQueue, withWorkerPolicy } from "../src/connect";

test("virtual time drives retries and only successful dead-letter writes allow ack", async () => {
  const queue = new TestQueue([1, 2]);
  const runtime = TestRuntime.make();
  const failures: unknown[] = [];
  let attempts = 0;
  const work = queue.worker().handle(
    withWorkerPolicy(
      (n: number) => {
        attempts++;
        return sleep(5000).map(() => n);
      },
      {
        timeoutMs: "100ms",
        retry: { times: 2, delay: "10ms" },
        deadLetter: ({ value, error }) => {
          failures.push(error);
          return value === 1 ? sync(() => {}) : fail("DLQ unavailable");
        },
      },
    ),
  );
  const result = await runtime.runAdvancing(work.exit());
  expect(result._tag).toBe("Failure");
  expect(attempts).toBe(6);
  expect(failures.every((error) => error instanceof HandlerTimeout)).toBe(true);
  expect(queue.acknowledged).toEqual([1]);
  expect(queue.pending).toEqual([2]);
  expect(runtime.clock.now()).toBe(640);
});

test("restarting after a failed ack only replays unacknowledged deliveries", async () => {
  const queue = new TestQueue(["a", "b", "c"]).failOnce("ack", 1);
  const seen: string[] = [];
  const work = queue.worker().handle((value, { attempt }) =>
    sync(() => {
      seen.push(value + attempt);
    }),
  );
  expect((await work.runExit())._tag).toBe("Failure");
  await work.orDie().run();
  expect(seen).toEqual(["a1", "b1", "b2", "c1"]);
  expect(queue.pending).toEqual([]);
});

test("draining blocks admission and times out uncooperative work without ack", async () => {
  for (const ms of [5, 500]) {
    const queue = new TestQueue([1, 2]);
    const stop = new AbortController();
    const runtime = TestRuntime.make();
    const work = queue
      .worker()
      .drainOn(stop.signal, 50)
      .handle(() => sync(() => stop.abort()).flatMap(() => sleep(ms)));
    const result = await runtime.runAdvancing(work.catch((error) => sync(() => error)));
    if (ms > 50) expect(result).toBeInstanceOf(DrainTimeout);
    else expect(result).toBeUndefined();
    expect(queue.pending).toEqual(ms > 50 ? [1, 2] : [2]);
  }
});

test("a drain waits for every active slot and rejects failed work", async () => {
  for (const shouldFail of [false, true]) {
    const queue = new TestQueue([1, 2, 3]);
    const stop = new AbortController();
    const runtime = TestRuntime.make();
    const work = queue
      .worker({ concurrency: 2 })
      .drainOn(stop.signal, 100)
      .handle((n) =>
        n === 1
          ? sleep(20).flatMap(() => (shouldFail ? fail("write failed") : sync(() => {})))
          : sleep(5).map(() => stop.abort()),
      );
    const result = await runtime.runAdvancing(work.exit());
    expect(result._tag).toBe(shouldFail ? "Failure" : "Success");
    expect(queue.pending).toEqual(shouldFail ? [1, 3] : [3]);
    expect(runtime.clock.now()).toBe(20);
  }
});

test("a read fault precedes processing and a pre-aborted drain never opens the source", async () => {
  const queue = new TestQueue([42]).failOnce("read", 0);
  const worker = queue.worker();
  const handle = () => sync(() => {});
  await worker.drainOn(AbortSignal.abort(), 100).handle(handle).orDie().run();
  expect((await worker.handle(handle).runExit())._tag).toBe("Failure");
  expect(queue.pending).toEqual([42]);
  await worker.handle(handle).orDie().run();
  expect(queue.pending).toEqual([]);
});

test("a dead-letter plan drains in-flight publication and preserves failed deliveries", async () => {
  const queue = new TestQueue([1, 2]);
  const stop = new AbortController();
  const sent: number[] = [];
  const plan = queue.worker().deadLetter({
    publish: (n: number) =>
      sync(() => {
        sent.push(n);
        stop.abort();
      }),
  });
  expect(() => plan.drainOn(stop.signal, -1)).toThrow();
  await plan
    .drainOn(stop.signal, "1s")
    .handle(() => fail("bad"))
    .orDie()
    .run();
  expect(sent).toEqual([1]);
  expect(queue.acknowledged).toEqual([1]);
  const exit = await queue
    .worker()
    .deadLetter({ publish: () => fail("offline") })
    .drainOn(new AbortController().signal, "1s")
    .handle(() => fail("bad"))
    .runExit();
  expect(exit._tag).toBe("Failure");
  expect(queue.pending).toEqual([2]);
});
