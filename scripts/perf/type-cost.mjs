import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { API } from "typescript/sync";

const config = resolve("scripts/perf/tsconfig.consumer.json");
const diagnostics = execFileSync("tsc", ["-p", config, "--extendedDiagnostics"], {
  encoding: "utf8",
});
process.stdout.write(diagnostics);
const instantiations = Number(/^Instantiations:\s+(\d+)$/m.exec(diagnostics)?.[1]);
assert(instantiations > 0 && instantiations <= 225000, "Expected at most 225k type instantiations");
const file = resolve("scripts/smoke-kafka-types.mts");
const source = readFileSync(file, "utf8");
const api = new API();
try {
  const snapshot = api.createSnapshot({ openProjects: [config] });
  const project = snapshot.getConfiguredProject(config);
  assert(project);
  const declarations = project.program
    .getSourceFileNames()
    .filter((path) => path.includes("/dist/types/") && path.endsWith(".d.ts"));
  assert(declarations.length);
  const bytes = declarations.reduce((sum, path) => sum + statSync(path).size, 0);
  console.log({ declarations: declarations.length, bytes });
  assert(bytes <= 320 * 1024, "Consumer declaration footprint exceeded 320 KiB");
  for (const [expression, expected] of [
    ["customer.", "email"],
    ["plan.deadLetter(review).", "drainOn"],
    ["orders.", "records"],
    ["orders.worker().", "parallel"],
    ["plan.", "drainWithin"],
    ["app.", "runExit"],
  ]) {
    const index = source.indexOf(expression);
    assert(index >= 0, expression);
    const position = index + expression.length;
    const complete = () => {
      const start = performance.now();
      const result = project.languageService.getCompletionsAtPosition(file, position);
      const elapsed = performance.now() - start;
      assert(
        result?.entries.some((item) => item.name === expected),
        expression + expected,
      );
      return elapsed;
    };
    const firstMs = complete();
    const warm = Array.from({ length: 20 }, complete).sort((a, b) => a - b);
    console.log({ expression, firstMs, p50Ms: warm[9], p95Ms: warm[18] });
  }
} finally {
  api.close();
}

// Exercise inference across many binds without checking in generated code.
const dir = mkdtempSync(resolve(tmpdir(), "perfect-types-"));
try {
  const program = resolve(dir, "checkout.mts");
  const core = resolve("packages/core/dist/types/index.js");
  const services = Array.from({ length: 16 }, (_, i) => `"service${i}"`);
  const binds = Array.from(
    { length: 256 },
    (_, i) => `total += yield* read(${services[i % services.length]});`,
  );
  writeFileSync(
    program,
    `
    import { eff, type Eff, type Needs, type Throws } from ${JSON.stringify(core)};
    declare function read<K extends string>(name:K): Eff<number, Needs<number,K> | Throws<K>>;
    const checkout = eff(function* () {
      let total = 0;
      ${binds.join("\n")}
      return total;
    });
    type Key = ${services.join(" | ")};
    const typed: Eff<number,Needs<number,Key> | Throws<Key>> = checkout;
    // @ts-expect-error the final service must still be present
    const missing: Eff<number,Needs<number,Exclude<Key,"service15">> | Throws<Key>> = checkout;
    // @ts-expect-error services have to be supplied before execution
    checkout.runExit();
  `,
  );
  const report = execFileSync(
    "tsc",
    [
      "--ignoreConfig",
      "--strict",
      "--noEmit",
      "--skipLibCheck",
      "--module",
      "nodenext",
      "--extendedDiagnostics",
      program,
    ],
    { encoding: "utf8" },
  );
  const count = Number(/^Instantiations:\s+(\d+)$/m.exec(report)?.[1]);
  console.log({
    binds: binds.length,
    instantiations: count,
    checkTime: /^Check time:\s+(.+)$/m.exec(report)?.[1],
  });
  assert(count > 0 && count <= 110000, "Large generator exceeded 110k type instantiations");
} finally {
  rmSync(dir, { recursive: true, force: true });
}
