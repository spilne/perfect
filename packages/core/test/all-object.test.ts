import { describe, test, expect } from "bun:test";
import { all, succeed, fail, Barrier, run, runSync, type Eff, type Throws } from "../src";
import { runUnchecked } from "./run-unchecked";

describe("all() — object form", () => {
  test("returns a record keyed by input keys", () => {
    const result = runSync(
      all({
        a: succeed(1),
        b: succeed("hi"),
        c: succeed(true),
      }),
    );
    expect(result).toEqual({ a: 1, b: "hi", c: true });
  });

  test("destructure pattern works", () => {
    const { user, posts } = runSync(
      all({
        user: succeed({ id: 7, name: "alice" }),
        posts: succeed([{ id: 1 }, { id: 2 }]),
      }),
    );
    expect(user).toEqual({ id: 7, name: "alice" });
    expect(posts).toEqual([{ id: 1 }, { id: 2 }]);
  });

  test("all branches can reach the same barrier", async () => {
    const gate = await run(Barrier.make({ parties: 3 }));
    const tasks = all({ a: gate.await, b: gate.await, c: gate.await });
    await run(tasks, { signal: AbortSignal.timeout(2000) });
    expect(await run(gate.arrived)).toBe(3);
  });

  test("any failure interrupts the rest", async () => {
    const program = all({
      a: succeed(1),
      b: fail("nope") as Eff<never, Throws<string>>,
      c: succeed(3),
    });
    await expect(runUnchecked(program)).rejects.toBe("nope");
  });

  test("array form still works", () => {
    const [a, b, c] = runSync(all([succeed(1), succeed(2), succeed(3)]));
    expect([a, b, c]).toEqual([1, 2, 3]);
  });
});
