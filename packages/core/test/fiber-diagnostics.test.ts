import { test, expect } from "bun:test";
import {
  acquireRelease,
  scoped,
  succeed,
  sync,
  FiberDiagnostics,
  Queue,
  all,
  async,
  awaitFiber,
  runFiber,
  SyncScheduler,
  runSync,
  sleep,
} from "../src";

test("diagnostics show a live tree, distinguish waits and remove finished fibers", async () => {
  const monitor = FiberDiagnostics.start();
  const queue = runSync(Queue.bounded<number>(1));
  const scheduler = new SyncScheduler();
  const root = runFiber(
    all([queue.take().orDie(), sleep(60_000), async<void>(() => {}, "remote reply")]),
    scheduler,
  );
  try {
    scheduler.flush();
    expect(monitor.waitingFor(0).some((row) => row.wait === "Queue.take")).toBe(true);
    expect(monitor.waitingFor(60000)).toEqual([]);
    const rows = monitor.snapshot();
    const parent = rows.find((f) => f.wait === "all")!;
    expect(parent.parentId).toBeNull();
    expect(parent.childCount).toBe(3);
    expect(
      rows
        .filter((f) => f.parentId === parent.id)
        .map((f) => f.wait)
        .sort(),
    ).toEqual(["Queue.take", "remote reply", "sleep"]);
    expect(monitor.dump()).toContain("  #");
    expect(monitor.dump()).toContain("on Queue.take");
    await queue.offer(1).orDie().run();
    scheduler.flush();
    expect(monitor.snapshot().some((f) => f.wait === "Queue.take")).toBe(false);
    expect(monitor.snapshot().find((f) => f.wait === "all")?.id).toBe(parent.id);
  } finally {
    root.interrupt();
    scheduler.flush();
    await awaitFiber(root).run();
    monitor.stop();
  }
  expect(monitor.snapshot()).toEqual([]);
});

test("monitors detach independently and do not retain ended fibers", async () => {
  const a = FiberDiagnostics.start();
  const b = FiberDiagnostics.start();
  const scheduler = new SyncScheduler();
  const fiber = runFiber(sleep(60_000), scheduler);
  try {
    scheduler.flush();
    a[Symbol.dispose]();
    a.stop();
    expect(a.dump()).toBe("");
    expect(b.dump()).toContain("sleep");
    fiber.interrupt();
    scheduler.flush();
    await awaitFiber(fiber).run();
    expect(b.snapshot()).toEqual([]);
  } finally {
    fiber.interrupt();
    scheduler.flush();
    a.stop();
    b.stop();
  }
});

test("a dump flags retained scoped releases without exposing the resource", async () => {
  const monitor = FiberDiagnostics.start();
  let releases = 0;
  const resource = acquireRelease(succeed("private"), () =>
    sync(() => {
      releases++;
    }),
  );
  const scheduler = new SyncScheduler();
  const worker = runFiber(scoped(resource.flatMap(() => sleep(60_000))), scheduler);
  try {
    scheduler.flush();
    expect(monitor.snapshot().find((row) => row.wait === "sleep")?.scopeFinalizers).toBe(1);
    expect(monitor.dump()).toContain("finalizers=1");
    expect(monitor.dump()).not.toContain("private");
  } finally {
    worker.interrupt();
    scheduler.flush();
    await awaitFiber(worker).run();
    monitor.stop();
  }
  expect(releases).toBe(1);
});
