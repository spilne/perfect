import { cp, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const root = resolve(import.meta.dir, "..");
const integration = join(root, "packages/integration");
const target = await mkdtemp(join(tmpdir(), "perfect-orders-"));

async function run(cwd: string, ...args: string[]) {
  const result = await Bun.spawn([process.execPath, ...args], {
    cwd,
    stdout: "inherit",
    stderr: "inherit",
  }).exited;
  if (result !== 0) throw new Error("Failed bun " + args.join(" "));
}

try {
  const manifest = await Bun.file(join(integration, "package.json")).json();
  const dependencies: Record<string, string> = {};
  for (const [name, range] of Object.entries<string>(manifest.dependencies)) {
    if (!range.startsWith("workspace:")) {
      dependencies[name] = range;
      continue;
    }
    if (name === "@spilne/perfect-kafka-platformatic") continue;
    const dir = name.replace("@spilne/perfect-", "");
    const archive = dir + ".tgz";
    await run(
      join(root, "packages", dir),
      "pm",
      "pack",
      "--quiet",
      "--filename",
      join(target, archive),
    );
    dependencies[name] = "file:./" + archive;
  }
  const { kafkajs, testcontainers, "@testcontainers/kafka": kafka } = manifest.devDependencies;
  await Bun.write(
    join(target, "package.json"),
    JSON.stringify({
      private: true,
      type: "module",
      dependencies,
      overrides: Object.fromEntries(
        Object.entries(dependencies).filter(([, range]) => range.startsWith("file:")),
      ),
      devDependencies: {
        kafkajs,
        testcontainers,
        "@testcontainers/kafka": kafka,
        "@types/bun": "1.4.4",
        typescript: "7.0.2",
      },
    }),
  );
  await Bun.write(
    join(target, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "ESNext",
        module: "ESNext",
        moduleResolution: "bundler",
        types: ["bun"],
        strict: true,
        skipLibCheck: true,
        noEmit: true,
        noUncheckedIndexedAccess: true,
      },
    }),
  );
  for (const path of ["src/orders", "src/infra.ts", "test/orders.test.ts"])
    await cp(join(integration, path), join(target, path), { recursive: true });
  await run(target, "install", "--ignore-scripts");
  await run(target, "run", "tsc", "--noEmit");
  await run(target, "test", "test/orders.test.ts");
} finally {
  await rm(target, { recursive: true, force: true });
}
