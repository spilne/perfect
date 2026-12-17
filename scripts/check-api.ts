// Check the released type and value names through each current package export.
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import baseline from "./api-v0.8.0.json";

const dir = await mkdtemp(".api-check-");
try {
  const checks: string[] = [];
  for (const [key, entry] of Object.entries(baseline)) {
    const [pkg, path] = key.split(":");
    const manifest = await Bun.file(pkg + "/package.json").json();
    const declaration = manifest.exports[path!]?.types;
    if (!declaration) throw new Error(`Missing type entry for ${key}`);
    const target = JSON.stringify("../" + pkg + "/" + declaration.replace(/\.d\.ts$/, ".js"));
    const imports = entry.types.split(" ").filter(Boolean);
    const values = entry.values.split(" ").filter(Boolean);
    const id = checks.length;
    if (imports.length)
      checks.push(
        `import type { ${imports.map((n) => n + " as T" + id + "_" + n).join(", ")} } from ${target};`,
      );
    if (values.length)
      checks.push(
        `type V${id}=Pick<typeof import(${target}),${values.map((v) => JSON.stringify(v)).join("|")}>;`,
      );
  }
  const file = dir + "/public.mts";
  const consumer = await Bun.file("scripts/compat-v0.8.0.mts").text();
  checks.push(
    consumer.replace(/"@spilne\/perfect-([a-z-]+)(?:\/([a-z-]+))?"/g, (_, pkg, sub) =>
      JSON.stringify("../packages/" + pkg + "/dist/types/" + (sub ? sub + "/" : "") + "index.js"),
    ),
  );
  await writeFile(file, checks.join("\n"));
  process.exitCode = await Bun.spawn(
    [
      "node_modules/.bin/tsc",
      "--ignoreConfig",
      "--strict",
      "--skipLibCheck",
      "--module",
      "nodenext",
      "--noEmit",
      file,
    ],
    { stdout: "inherit", stderr: "inherit" },
  ).exited;
} finally {
  await rm(dir, { recursive: true, force: true });
}
