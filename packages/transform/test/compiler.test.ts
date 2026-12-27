import { expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { compileFiles } from "../src/compiler";

test("perfectc checks freshness without modifying files and protects handwritten code", () => {
  const dir = mkdtempSync(join(tmpdir(), "perfectc-"));
  try {
    const input = join(dir, "order.peff");
    const output = input + ".ts";
    const check = () => compileFiles(["--check", input]);
    writeFileSync(input, "export const ids = for { x <- [1] } yield x;");
    expect(check).toThrow(/stale/);
    compileFiles([input]);
    check();
    const first = readFileSync(output, "utf8");
    writeFileSync(input, "export const ids = for { x <- [2] } yield x;");
    expect(check).toThrow(/stale/);
    expect(readFileSync(output, "utf8")).toBe(first);
    compileFiles([input]);
    expect(readFileSync(output, "utf8")).toContain("[2]");
    writeFileSync(input, "\nconst broken = for { x <- [1] } yield ;");
    expect(() => compileFiles([input])).toThrow(/order.peff: .*line 2.*expression/);
    expect(readFileSync(output, "utf8")).toContain("[2]");
    writeFileSync(output, "// handwritten");
    writeFileSync(input, "export const n = 42;");
    expect(() => compileFiles([input])).toThrow(/handwritten/);
    expect(readFileSync(output, "utf8")).toBe("// handwritten");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
