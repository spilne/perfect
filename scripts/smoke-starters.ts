import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createApp, parseOptions } from "./create-app";

for (const args of [[], ["app", "extra"], ["app", "--template", "unknown"], ["--unknown"]]) {
  assert.throws(() => parseOptions(args));
}
const root = await mkdtemp(join(tmpdir(), "perfect-starters-"));
try {
  for (const template of ["basic", "worker"] as const) {
    const target = join(root, template);
    const options = parseOptions(
      template === "basic" ? [target] : [target, "--template", template],
    );
    assert.deepEqual(options, { target, template });
    await createApp(options, { build: false });
    await assert.rejects(createApp(options, { build: false }), /already exists/);
    for (const args of [
      ["install", "--ignore-scripts"],
      ["run", "typecheck"],
      ["test"],
      ["start"],
    ]) {
      const child = Bun.spawnSync([process.execPath, ...args], {
        cwd: target,
        stdout: "inherit",
        stderr: "inherit",
      });
      assert.equal(child.exitCode, 0, `${template} failed at bun ${args.join(" ")}`);
    }
    if (template === "worker") {
      const failure = Bun.spawnSync([process.execPath, "main.ts", "--fail-ack"], { cwd: target });
      assert.equal(failure.exitCode, 1);
      assert.match(failure.stdout.toString(), /ack-failed/);
    }
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
