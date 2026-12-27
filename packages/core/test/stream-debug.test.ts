import { test, expect } from "bun:test";
import {
  Clock,
  Exit,
  Stream,
  TestClock,
  provide,
  runSync,
  sync,
  type StreamDebugEvent,
  runFiber,
  SyncScheduler,
  awaitFiber,
  sleep,
} from "../src";

test("debug separates upstream latency from downstream demand and resets on each run", () => {
  const clock = new TestClock();
  const events: StreamDebugEvent[] = [];
  const flow = Stream.of(1, 2)
    .map((n) => {
      clock.advance(5);
      return n * 2;
    })
    .debug({ label: "orders", onEvent: (e) => events.push(e) })
    .tap(() => clock.advance(15));
  const read = provide(flow.toArray(), Clock, clock);
  expect(runSync(read)).toEqual([2, 4]);
  expect(runSync(read)).toEqual([2, 4]);
  expect(events.map((e) => e.phase)).toEqual([
    "pull",
    "chunk",
    "pull",
    "end",
    "pull",
    "chunk",
    "pull",
    "end",
  ]);
  expect(events[1]).toMatchObject({
    label: "orders",
    upstreamMs: 10,
    downstreamMs: 0,
    chunkSize: 2,
    totalItems: 2,
    itemsPerSecond: 200,
  });
  expect(events[3]).toMatchObject({
    elapsedMs: 40,
    downstreamMs: 30,
    chunks: 1,
    totalItems: 2,
    itemsPerSecond: 50,
  });
  expect(events[7]).toEqual(events[3]!);
});

test("debug does not change failures, demand, or finalizer execution", async () => {
  let closed = 0;
  const events: string[] = [];
  const opts = {
    label: "source",
    onEvent: (e: StreamDebugEvent) => {
      events.push(e.phase);
      throw new Error("ignored");
    },
  };
  const flow = Stream.of(1, 2)
    .onFinalize(
      sync(() => {
        closed++;
      }),
    )
    .debug(opts);
  expect(runSync(flow.take(1).toArray())).toEqual([1]);
  expect(events).toEqual(["pull", "chunk"]);
  expect(closed).toBe(1);
  expect(await Stream.fail("failure").debug(opts).drain().runExit()).toEqual(Exit.fail("failure"));
  expect(events.at(-1)).toBe("failure");
});

test("a rejected observer promise cannot fail the consumer", async () => {
  const events: string[] = [];
  const flow = Stream.of(1).debug({
    label: "async",
    async onEvent(event) {
      events.push(event.phase);
      throw new Error("observer unavailable");
    },
  });
  expect(await flow.toArray().run()).toEqual([1]);
  expect(events).toEqual(["pull", "chunk", "pull", "end"]);
});

test("an interrupted pull reports interruption and completes upstream cleanup", async () => {
  const events: string[] = [];
  const flow = Stream.fromEffect(sleep(60_000))
    .onFinalize(sync(() => events.push("closed")))
    .debug({ label: "wait", onEvent: (e) => events.push(e.phase) });
  const scheduler = new SyncScheduler();
  const fiber = runFiber(flow.drain(), scheduler);
  scheduler.flush();
  fiber.interrupt();
  scheduler.flush();
  expect(Exit.isInterrupted(await awaitFiber(fiber).run())).toBe(true);
  expect(events).toEqual(["pull", "interrupt", "closed"]);
});
