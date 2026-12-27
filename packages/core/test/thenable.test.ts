import { spawnSync } from "node:child_process";
import { describe, test, expect } from "bun:test";
import { succeed, fail, sync, sleep, Clock, TestClock, provide, type Eff } from "../src";
import "../src/thenable";

describe("thenable is opt-in", () => {
  test("a Node bundle retains the opt-in import during tree shaking", async () => {
    const bundle = spawnSync("bun", [
      "build",
      "--target=node",
      `${import.meta.dir}/fixtures/await-bundled.ts`,
    ]);
    expect(bundle.status).toBe(0);
    const check = spawnSync("node", ["--input-type=module"], { input: bundle.stdout });
    expect(check.status).toBe(0);
    expect(check.stdout.toString().trim()).toBe("42");
  });

  test("without the import, effects are not awaitable", () => {
    // A separate process: in this one the import above has already run.
    const check = Bun.spawnSync({
      cmd: [
        "bun",
        "-e",
        `const { succeed } = await import(${JSON.stringify(`${import.meta.dir}/../src/index.ts`)});
         console.log(typeof succeed(1).then);`,
      ],
    });
    expect(check.stdout.toString().trim()).toBe("undefined");
  });
});

describe("thenable — await eff", () => {
  test("await succeed(x) resolves to x", async () => {
    expect(await succeed(42)).toBe(42);
  });

  test("await fail(e) rejects", async () => {
    await expect(Promise.resolve(fail("boom"))).rejects.toBe("boom");
  });

  test("await composed chain (pure) resolves correctly", async () => {
    const chain: Eff<number, never> = succeed(1)
      .flatMap((x: number) => succeed(x + 2))
      .flatMap((x: number) => succeed(x * 10));
    expect(await chain).toBe(30);
  });

  test("await sync side effects run", async () => {
    let ran = false;
    await sync(() => {
      ran = true;
    });
    expect(ran).toBe(true);
  });

  test("await defect (thrown) rejects with the thrown error", async () => {
    const eff = sync(() => {
      throw new Error("oops");
    });
    await expect(Promise.resolve(eff)).rejects.toBeInstanceOf(Error);
  });

  test("await with async effect — sleep completes on real clock", async () => {
    const start = Date.now();
    await sleep(10).flatMap(() => succeed(undefined));
    expect(Date.now() - start).toBeGreaterThanOrEqual(5);
  });

  test("await works with provide (service injection)", async () => {
    const c = new TestClock();
    const eff = provide(
      sync(() => "hi"),
      Clock,
      c,
    );
    expect(await eff).toBe("hi");
  });

  test("catchAll still fires when eff is awaited", async () => {
    const recovered = fail("e").catch(() => succeed("ok"));
    expect(await recovered).toBe("ok");
  });

  test("await works with Promise.all — mixed effects", async () => {
    const [a, b, c] = await Promise.all([
      succeed(1),
      succeed(2).flatMap((x: number) => succeed(x * 10)),
      succeed(3),
    ]);
    expect([a, b, c]).toEqual([1, 20, 3]);
  });
});
