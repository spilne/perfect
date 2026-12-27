// Rewrites that used to change what the program does without any error.

import { describe, test, expect } from "bun:test";
import { rewriteEffBlocks, RewriteError } from "../src/rewrite";

async function exec(source: string): Promise<unknown> {
  const transformed = rewriteEffBlocks(source);
  const { succeed, sync, run } = await import("../../core/src");
  const js = new Bun.Transpiler({ loader: "ts" }).transformSync(
    `async function main() { "use strict"; ${transformed} }`,
  );
  const fn = new Function("succeed", "sync", "run", `${js}; return main();`);
  return fn(succeed, sync, run);
}

const program = (block: string) => `const p = eff(($) => {\n${block}\n}); return await run(p);`;

describe("multi-line statements", () => {
  test("a continuation line starting with an operator stays in its statement", async () => {
    const block = `const a = $(succeed(1))
      const total = a
        + 2
        + 3
      return total`;
    expect(await exec(program(block))).toBe(6);
  });

  test("a line ending with an operator continues on the next one", async () => {
    const block = `const total = 1 +
        2
      return total`;
    expect(await exec(program(block))).toBe(3);
  });

  test("a method chain on the following line is kept", async () => {
    const block = `const xs = [1, 2]
        .map((n) => n * 10)
      return xs`;
    expect(await exec(program(block))).toEqual([10, 20]);
  });

  test("a yield expression continues onto the next line", async () => {
    const src = `const p = for {
      a <- succeed(1)
    } yield a
      + 2
    return await run(p);`;
    expect(await exec(src)).toBe(3);
  });

  test("a regex containing // is not cut off as a comment", async () => {
    const block = `const re = /https?:\\/\\//
      return re.test("http://x")`;
    expect(await exec(program(block))).toBe(true);
  });
});

describe("statements the rewriter has to keep intact", () => {
  test("an arrow in a type annotation does not split the declaration", async () => {
    const block = `const f: () => number = () => 7
      return f()`;
    expect(await exec(program(block))).toBe(7);
  });

  test("a declaration without an initializer stays visible", async () => {
    const block = `let x: number
      x = 4
      return x`;
    expect(await exec(program(block))).toBe(4);
  });

  test("a function declaration stays visible to later statements", async () => {
    const block = `function double(n: number) {
        return n * 2
      }
      const x = $(succeed(4))
      return double(x)`;
    expect(await exec(program(block))).toBe(8);
  });

  test("a returned bind keeps a following method call on the whole effect", async () => {
    const src = `const p = eff(($) => { return $(false ? succeed(1) : succeed(2)) }).map((n) => n * 10);
      return await run(p);`;
    expect(await exec(src)).toBe(20);
  });

  test("an empty block succeeds with undefined", () => {
    expect(rewriteEffBlocks("const p = eff(($) => {});")).toBe("const p = succeed(undefined);");
  });
});

describe("rejected instead of miscompiled", () => {
  test.each([
    ["braceless early return", `if (c) return 1\n return 2`],
    ["early return in a block", `if (c) { return 1 }\n return 2`],
    ["return inside a loop", `for (const n of xs) { return n }\n return 0`],
    ["return in the final if", `if (c) { return 1 } else { return 2 }`],
  ])("%s", (_name, block) => {
    expect(() => rewriteEffBlocks(program(block))).toThrow(RewriteError);
  });

  test("$ inside a template interpolation", () => {
    const block = "console.log(`value ${$(e)}`)\n return 1";
    expect(() => rewriteEffBlocks(program(block))).toThrow(RewriteError);
  });

  test("a return inside a callback is not an early return", async () => {
    const block = `const seen: number[] = []
      ;[1, 2].forEach((n): void => { if (n > 1) return; seen.push(n) })
      return seen`;
    expect(await exec(program(block))).toEqual([1]);
  });
});
