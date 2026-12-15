import { test, expect } from "bun:test";
import {
  all,
  Exit,
  runSync,
  runFiber,
  SyncScheduler,
  runExit,
  STM,
  TRef,
  awaitFiber,
  FiberDiagnostics,
} from "../src";

test("TRef composes reads and writes, each commit starts a new transaction", () => {
  const a = runSync(TRef.make(10));
  const b = runSync(TRef.make(0));
  const move = STM.gen(function* () {
    const prior = yield* a.modify((n) => [n, n - 3]);
    yield* b.update((n) => n + 3);
    return [prior, yield* a.get, yield* b.get];
  });
  expect(runSync(move.commit())).toEqual([10, 7, 3]);
  expect(runSync(STM.atomically(move))).toEqual([7, 4, 6]);
});

test("typed failures and defects discard every staged write", async () => {
  const a = runSync(TRef.make(1));
  const b = runSync(TRef.make(2));
  const writes = a.set(3).flatMap(() => b.set(4));
  expect(await runExit(writes.flatMap(() => STM.fail("bad")).commit())).toEqual(Exit.fail("bad"));
  const error = new Error("boom");
  expect(
    await runExit(
      writes
        .map(() => {
          throw error;
        })
        .commit(),
    ),
  ).toEqual(Exit.die(error));
  expect(runSync(all([a.get.commit(), b.get.commit()]))).toEqual([1, 2]);
});

test("retry suspends until a read reference changes and rolls back tentative writes", async () => {
  const stock = runSync(TRef.make(0));
  const sold = runSync(TRef.make(0));
  let attempts = 0;
  const buy = STM.gen(function* () {
    attempts++;
    yield* sold.update((n) => n + 1);
    const available = yield* stock.get;
    yield* STM.check(available > 0);
    yield* stock.set(available - 1);
    return yield* sold.get;
  });
  const pending = buy.commit().run();
  expect(attempts).toBe(1);
  expect(runSync(sold.get.commit())).toBe(0);
  runSync(stock.set(0).commit());
  await Promise.resolve();
  expect(attempts).toBe(1);
  runSync(stock.set(1).commit());
  expect(await pending).toBe(1);
  expect(runSync(stock.get.commit())).toBe(0);
  expect(attempts).toBe(2);
});

test("competing waiters on multiple references cannot spend the same inventory", async () => {
  const a = runSync(TRef.make(0));
  const b = runSync(TRef.make(0));
  const take = STM.gen(function* () {
    const x = yield* a.get;
    const y = yield* b.get;
    yield* STM.check(x + y > 0);
    yield* (x ? a : b).update((n) => n - 1);
    return x ? "a" : "b";
  });
  const pending = Promise.all([take.commit().run(), take.commit().run()]);
  runSync(
    a
      .set(1)
      .flatMap(() => b.set(1))
      .commit(),
  );
  expect((await pending).sort()).toEqual(["a", "b"]);
});

test("interruption unregisters retry and a check without a read cannot wait forever", async () => {
  const monitor = FiberDiagnostics.start();
  try {
    const ref = runSync(TRef.make(false));
    let runs = 0;
    const scheduler = new SyncScheduler();
    const fiber = runFiber(
      ref.get
        .flatMap((open) => {
          runs++;
          return STM.check(open);
        })
        .commit(),
      scheduler,
    );
    scheduler.flush();
    expect(monitor.snapshot().some((f) => f.wait === "STM.retry")).toBe(true);
    fiber.interrupt();
    scheduler.flush();
    expect(Exit.isInterrupted(await awaitFiber(fiber).run())).toBe(true);
    runSync(ref.set(true).commit());
    await Promise.resolve();
    expect(runs).toBe(1);
    expect(() => runSync(STM.retry.commit())).toThrow("prior read");
  } finally {
    monitor.stop();
  }
});

test("deeply composed updates use a bounded call stack", () => {
  let tx = STM.succeed(0);
  for (let i = 0; i < 100_000; i++) tx = tx.flatMap((n) => STM.succeed(n + 1));
  expect(runSync(tx.commit())).toBe(100_000);
});
