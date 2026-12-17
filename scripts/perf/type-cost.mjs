import assert from "node:assert/strict";
import { readFileSync, statSync } from "node:fs";
import { resolve } from "node:path";
import { API } from "typescript/unstable/sync";

const config = resolve("scripts/perf/tsconfig.consumer.json");
const file = resolve("scripts/smoke-kafka-types.mts");
const source = readFileSync(file, "utf8");
const api = new API();
try {
  const snapshot = api.updateSnapshot({ openProjects: [config] });
  const project = snapshot.getProject(config);
  assert(project);
  const declarations = project.program
    .getSourceFileNames()
    .filter((path) => path.includes("/dist/types/") && path.endsWith(".d.ts"));
  assert(declarations.length);
  const bytes = declarations.reduce((sum, path) => sum + statSync(path).size, 0);
  console.log({ declarations: declarations.length, bytes });
  for (const [expression, expected] of [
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
      const result = project.checker.getCompletionsAtPosition(file, position);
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
