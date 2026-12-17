import { expect, test } from "bun:test";
import {
  Duration,
  Exit,
  fail,
  forAll,
  Gen,
  Retry,
  service,
  sleep,
  succeed,
  sync,
  TestRuntime,
} from "../src";
import { TestQueue } from "../src/connect";

test("independent starts and repeated stops wait for finalizers", async () => {
  let releases = 0;
  const started = Promise.withResolvers<void>();
  const app = sync(() => started.resolve())
    .flatMap(() => sleep("1m"))
    .ensuring(
      sync(() => {
        releases++;
      }),
    )
    .app();
  const other = new AbortController();
  const first = app.start();
  await started.promise;
  const second = app.start({ signal: other.signal });
  expect(first.stop()).toBe(first.exit);
  expect(first.stop()).toBe(first.exit);
  expect(first.state).toBe("stopping");
  expect(Exit.isInterrupted(await first.exit)).toBe(true);
  expect(first.state).toBe("interrupted");
  expect(releases).toBe(1);
  expect(second.state).toBe("running");
  other.abort();
  expect(Exit.isInterrupted(await second.exit)).toBe(true);
});

test("completion is stable after stop and typed failures remain observable", async () => {
  const handle = succeed(42).app().start();
  expect(await handle.exit).toEqual({ _tag: "Success", value: 42 });
  await handle.stop();
  expect(handle.state).toBe("succeeded");
  const failed = fail("offline").app().start();
  expect(await failed.exit).toMatchObject({ _tag: "Failure", cause: { error: "offline" } });
  expect(failed.state).toBe("failed");
  expect(await succeed(42).app().run()).toBe(42);
});

test("a pre-aborted drain takes no leases and the same app can restart", async () => {
  const queue = new TestQueue([1, 2, 3]);
  const app = queue
    .worker()
    .parallel(2)
    .drainWithin("5s")
    .handle((n) => succeed(n));
  await app.runExit({ signal: AbortSignal.abort() });
  expect(queue.acknowledged).toEqual([]);
  await app.orDie().run();
  expect(queue.pending).toEqual([]);
});

test("each retry receives a fresh deadline regardless of policy order", async () => {
  for (const retryFirst of [true, false]) {
    const runtime = TestRuntime.make();
    const queue = new TestQueue(["order"]);
    const policy = Retry.exponential("10ms").limit(2);
    const worker = queue.worker();
    const plan = retryFirst
      ? worker.retry(policy).timeout("100ms")
      : worker.timeout(Duration.millis(100)).retry(policy);
    let attempts = 0;
    const work = plan.handle(() => (++attempts === 3 ? succeed(undefined) : sleep("1s")));
    await runtime.runAdvancing(work.orDie());
    expect(runtime.clock.now()).toBe(230);
    expect(attempts).toBe(3);
    expect(queue.acknowledged).toEqual(["order"]);
  }
});

test("retry budgets bound handler attempts and acknowledgement across generated failures", async () => {
  await forAll(
    Gen.tuple(Gen.int(0, 6), Gen.int(0, 8)),
    80,
    ([budget, failures]) => {
      const queue = new TestQueue([1]);
      let attempts = 0;
      return queue
        .worker()
        .retry(Retry.recurs(budget))
        .handle(() => (++attempts <= failures ? fail("retry") : succeed(1)))
        .exit()
        .map(
          (result) =>
            attempts === Math.min(failures, budget) + 1 &&
            (result._tag === "Success") === failures <= budget &&
            queue.acknowledged.length === Number(failures <= budget),
        );
    },
    { seed: 521 },
  )
    .orDie()
    .run();
});

test("a draining application supplies services and catches failures at the boundary", async () => {
  const Billing = service<{ currency: string }>()("Billing");
  const queue = new TestQueue([1]);
  const app = queue
    .worker()
    .drainWithin("1s")
    .handle(() => Billing.get.flatMap(({ currency }) => fail(currency)));
  expect(
    await app
      .provide(Billing, { currency: "CAD" })
      .catch((error) => succeed(error))
      .run(),
  ).toBe("CAD");
  expect(queue.pending).toEqual([1]);
});

test("tagged recovery sees acknowledgement failures and preserves replay", async () => {
  const queue = new TestQueue(["a"]).failOnce("ack", 0);
  const app = queue
    .worker()
    .drainWithin("1s")
    .handle(() => succeed(1))
    .catchTag("TestQueueError", (error) => succeed(error.operation))
    .orDie();
  expect(await app.run()).toBe("ack");
  expect(queue.pending).toEqual(["a"]);
  await app.run();
  expect(queue.pending).toEqual([]);
});

test("invalid limits and deadlines fail before starting a worker", () => {
  const worker = new TestQueue([0]).worker();
  expect(() => worker.parallel(0)).toThrow(RangeError);
  expect(() => worker.timeout("0s")).toThrow(RangeError);
  expect(() => worker.drainWithin("bad")).toThrow();
  expect(() => Retry.exponential("1s").limit(NaN)).toThrow(RangeError);
});

test("worker snapshots are per run, stable after completion and isolated from observers", async () => {
  const jobs = new TestQueue([1]).failOnce("ack", 0);
  const app = jobs
    .worker()
    .drainWithin("1s")
    .handle((n) => succeed(n));
  const events: string[] = [];
  const handle = app.start({
    onState: (event) => {
      events.push(event.state);
      throw new Error("observer failed");
    },
  });
  expect((await handle.exit)._tag).toBe("Failure");
  expect(events).toEqual(["running", "failed"]);
  const snapshot = handle.diagnostics();
  expect(snapshot).toMatchObject({
    state: "failed",
    status: "failed",
    metrics: { kind: "worker", closed: true, handled: 1, ackFailures: 1 },
  });
  const next = app.start();
  await next.exit;
  expect(next.metrics()).toMatchObject({ handled: 1, ackFailures: 0 });
  expect(handle.diagnostics()).toEqual(snapshot);
});
