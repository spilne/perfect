import { describe, test, expect } from "bun:test";
import { sync, run, TestRuntime, Ref, Schedule, retryWith, repeat } from "../src";

function delays(schedule: Schedule, count: number) {
  const result: number[] = [];
  let state = schedule.initial;
  while (result.length < count) {
    const step = schedule.step(undefined, state);
    if (step._tag === "Done") break;
    result.push(step.delay);
    state = step.state;
  }
  return result;
}

describe("Schedule", () => {
  test("recurs(3) retries 3 times", async () => {
    let attempts = 0;
    const flaky = sync(() => {
      attempts++;
      if (attempts < 4) throw new Error("nope");
      return "ok";
    });

    expect(await run(retryWith(flaky, Schedule.recurs(3)))).toBe("ok");
    expect(attempts).toBe(4);
  });

  test("recurs(2) gives up after 2 retries", async () => {
    let attempts = 0;
    const always_fail = sync(() => {
      attempts++;
      throw new Error("always");
    });

    await expect(run(retryWith(always_fail, Schedule.recurs(2)))).rejects.toBeInstanceOf(Error);
    expect(attempts).toBe(3); // initial + 2 retries
  });

  test("spaced adds delay between retries", async () => {
    let attempts = 0;
    const flaky = sync(() => {
      attempts++;
      if (attempts < 2) throw new Error("nope");
      return "ok";
    });

    const runtime = TestRuntime.make();
    const policy = Schedule.intersect(Schedule.recurs(3), Schedule.spaced(30));
    expect(await runtime.runAdvancing(retryWith(flaky, policy))).toBe("ok");
    expect(runtime.clock.now()).toBe(30);
    expect(attempts).toBe(2);
  });

  test("exponential backoff", () => {
    expect(delays(Schedule.exponential(100, 2), 3)).toEqual([100, 200, 400]);
  });

  test("intersect stops when either schedule finishes", () => {
    const schedule = Schedule.intersect(Schedule.recurs(2), Schedule.spaced(100));
    expect(delays(schedule, 3)).toEqual([100, 100]);
  });

  test("maxDelay caps delay", () => {
    const capped = Schedule.maxDelay(Schedule.exponential(100, 2), 300);
    expect(delays(capped, 5)).toEqual([100, 200, 300, 300, 300]);
  });

  test("repeat runs effect multiple times", async () => {
    const program = Ref.make(0).flatMap((counter) =>
      repeat(
        counter.update((n) => n + 1),
        Schedule.recurs(4),
      ).flatMap(() => counter.get),
    );
    expect(await run(program)).toBe(5); // initial + 4 repeats
  });
});
