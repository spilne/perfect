import { expect, test } from "bun:test";
import {
  Cause,
  all,
  allSettled,
  die,
  Exit,
  fail,
  run,
  runSync,
  succeed,
  sync,
  yieldNow,
} from "../src";

test("all preserves symbol and __proto__ keys without changing the result prototype", () => {
  const key = Symbol("id");
  const payload = { role: "reader" };
  const results = runSync(all({ [key]: succeed(42), ["__proto__"]: succeed(payload) }));
  expect(results[key]).toBe(42);
  expect(Object.hasOwn(results, "__proto__")).toBe(true);
  expect(results["__proto__"]).toBe(payload);
  expect(Object.getPrototypeOf(results)).toBe(Object.prototype);
});

test("allSettled preserves names and returns typed failures and defects alongside successes", async () => {
  const key = Symbol("slow");
  const defect = new Error("broken");
  const results = await run(
    allSettled({
      [key]: yieldNow.map(() => 42),
      optional: fail("missing"),
      ["__proto__"]: die(defect),
    }),
  );
  expect(results[key]).toEqual(Exit.succeed(42));
  expect(results.optional).toEqual(Exit.fail("missing"));
  expect(results["__proto__"]).toEqual(Exit.die(defect));
  expect(Object.getPrototypeOf(results)).toBe(Object.prototype);
});

test("allSettled preserves tuple order and runs each callback once per execution", async () => {
  let calls = 0;
  const task = allSettled([yieldNow.map(() => "a"), sync(() => ++calls), fail(3)] as const);
  expect(await run(task)).toEqual([Exit.succeed("a"), Exit.succeed(1), Exit.fail(3)]);
  expect(await run(task)).toEqual([Exit.succeed("a"), Exit.succeed(2), Exit.fail(3)]);
});

test("allSettled returns fresh results even for literals and empty records", () => {
  const task = allSettled([succeed(1), fail("oops")]);
  const first = runSync(task);
  expect(first).toEqual([Exit.succeed(1), Exit.fail("oops")]);
  expect(runSync(task)[0]).not.toBe(first[0]);
  expect(runSync(allSettled({}))).toEqual({});
  expect(runSync(allSettled([]))).toEqual([]);
});

test("allSettled takes a snapshot of an input array and its effects stay lazy", () => {
  let attempts = 0;
  const tasks = [sync(() => ++attempts)];
  const program = allSettled(tasks);
  tasks.length = 0;
  expect(attempts).toBe(0);
  expect(runSync(program)).toEqual([Exit.succeed(1)]);
  expect(runSync(program)).toEqual([Exit.succeed(2)]);
});

test("settling a child defect waits for sibling cleanup and retains the full cause", async () => {
  const events: string[] = [];
  const error = new Error("cleanup");
  const outcomes = await run(
    allSettled({
      write: fail("rejected").ensuring(die(error)),
      audit: yieldNow.map(() => events.push("audited")),
    }),
  );
  expect(events).toEqual(["audited"]);
  expect(outcomes.write).toEqual(
    Exit.failure(Cause.then(Cause.fail("rejected"), Cause.die(error))),
  );
  expect(outcomes.audit).toEqual(Exit.succeed(1));
});
