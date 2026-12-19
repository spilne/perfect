import { expect, test } from "bun:test";
import {
  App,
  Cause,
  failCause,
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
import { TestQueue, WorkerStats } from "../src/connect";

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
  expect(snapshot.issues.map(({ code }) => code)).toEqual(["ack-failed", "typed-failure"]);
  expect(next.diagnostics().issues).toEqual([]);
  expect(next.metrics()).toMatchObject({ handled: 1, ackFailures: 0 });
  expect(handle.diagnostics()).toEqual(snapshot);
});

test("diagnostics sample once, recover after reader errors and keep secrets out of hints", async () => {
  const ready = Promise.withResolvers<void>();
  let reads = 0;
  const handle = App.instrumented((_, register) => {
    register?.(() => {
      if (++reads === 1) throw new Error("secret");
      return {
        kind: "worker",
        closed: false,
        inFlight: 1,
        handled: 0,
        handlerFailures: 0,
        ackFailures: 0,
        lastHandlerMs: null,
        handledPerSecond: 0,
        backlog: null,
        oldestAgeMs: null,
        stalled: reads === 2,
        rebalanceStorm: reads === 2,
        saturatedMs: reads === 2 ? 60000 : 0,
        sampleError: reads === 2 ? "secret" : undefined,
      };
    });
    ready.resolve();
    return sleep("1m");
  }).start();
  await ready.promise;
  try {
    expect(handle.diagnostics()).toMatchObject({
      status: "degraded",
      metrics: null,
      issues: [{ code: "metrics-unavailable" }],
    });
    const snapshot = handle.diagnostics();
    expect(reads).toBe(2);
    expect(snapshot.issues.map(({ code }) => code)).toEqual([
      "rebalance-storm",
      "capacity-stalled",
      "stalled",
      "sample-failed",
    ]);
    expect(JSON.stringify(snapshot.issues)).not.toContain("secret");
    expect(handle.health().status).toBe("running");
  } finally {
    await handle.stop();
  }
  expect(handle.diagnostics().issues).toEqual([]);
});

test("terminal observer reports defects without exposing the exception", async () => {
  const events: string[] = [];
  const handle = sync(() => {
    throw new Error("secret");
  })
    .app()
    .start({
      onState: ({ issues }) => events.push(...issues.map(({ code }) => code)),
    });
  await handle.exit;
  expect(events).toEqual(["defect"]);
  expect(JSON.stringify(handle.diagnostics())).not.toContain("secret");
});

test("a finalizer defect does not hide the original typed failure", async () => {
  const failure = Cause.then(Cause.fail("offline"), Cause.die(new Error("cleanup")));
  const handle = failCause(failure).app().start();
  await handle.exit;
  expect(handle.diagnostics().issues.map(({ code }) => code)).toEqual(["typed-failure", "defect"]);
});

test("missing dependency diagnostics identify the remedy without logging service names", async () => {
  const tag = service<string>()("private-db");
  // Untyped consumers can bypass the compile-time requirement.
  // @ts-expect-error missing service
  const handle = tag.get.app().start();
  await handle.exit;
  const hints = handle.diagnostics().issues;
  expect(hints.map((item) => item.code)).toEqual(["missing-service"]);
  expect(JSON.stringify(hints)).not.toContain("private-db");
});

test("adaptive retries publish exhausted records before acknowledgement", async () => {
  const jobs = new TestQueue([1, 2]);
  const failed: number[] = [];
  let attempts = 0;
  const app = jobs
    .worker()
    .adaptive({ min: 1, max: 2, targetMs: 10, samples: 1 })
    .retry(Retry.recurs(1))
    .deadLetter({
      publish: (value) =>
        sync(() => {
          expect(jobs.pending).toContain(value);
          failed.push(value);
        }),
    })
    .drainWithin("1s")
    .handle((value) => {
      attempts++;
      return value === 1 ? fail("bad") : succeed(value);
    });
  await app.orDie().run();
  expect(attempts).toBe(3);
  expect(failed).toEqual([1]);
  expect(jobs.pending).toEqual([]);
  const retry = new TestQueue([3]);
  const result = await retry
    .worker()
    .deadLetter({ publish: () => fail("offline") })
    .handle(() => fail("bad"))
    .runExit();
  expect(result).toMatchObject({ _tag: "Failure", cause: { error: "offline" } });
  expect(retry.pending).toEqual([3]);
});

test("record streams and workers share pending messages, attempts and faults", async () => {
  const queue = new TestQueue(["a", "b"]).failOnce("ack", 0);
  const first = queue
    .records()
    .take(1)
    .evalMap((delivery) => delivery.ack().map(() => delivery.metadata.attempt))
    .toArray();
  expect((await first.runExit())._tag).toBe("Failure");
  expect(queue.pending).toEqual(["a", "b"]);
  expect(await first.orDie().run()).toEqual([2]);
  expect(queue.pending).toEqual(["b"]);
  await queue
    .worker()
    .handle((value, metadata) =>
      sync(() => {
        expect([value, metadata.attempt]).toEqual(["b", 1]);
      }),
    )
    .orDie()
    .run();
  expect(await first.orDie().run()).toEqual([]);
});

test("worker saturation resets as soon as a handler slot is freed", async () => {
  const stats = new WorkerStats(2);
  const snapshot = () => stats.snapshot(false, performance.now() + 60000);
  const started = Promise.withResolvers<void>();
  const task = stats
    .track(() => sync(() => started.resolve()).flatMap(() => sleep("1m")))
    .app()
    .start();
  try {
    await started.promise;
    expect(snapshot().saturatedMs).toBe(0);
    const full = await stats.track(() => sync(snapshot)).run();
    expect(full.saturatedMs).toBeGreaterThanOrEqual(60000);
    expect(snapshot().saturatedMs).toBe(0);
  } finally {
    await task.stop();
  }
  expect(snapshot().inFlight).toBe(0);
});
