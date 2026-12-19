import { mkdtemp, readFile, writeFile, rm } from "node:fs/promises";
import { resolve } from "node:path";
import { identifiersIn } from "../documentation/embeds";

// Embedded regions are compiled with their setup in typecheck:examples.
const fixtures = await readFile("documentation/fixtures.ts", "utf8");
const imports: Record<string, string[]> = {
  "../documentation/.vitepress/theme/paid-orders": ["paidOrders"],
  "../documentation/fixtures": [
    ...fixtures.matchAll(/^export (?:declare )?(?:function|interface|type|const) (\w+)/gm),
  ].map((m) => m[1]!),
  "@spilne/perfect-core":
    "eff succeed sync Throws Eff Layer acquireRelease acquireDisposable scoped runDisposable tryPromise Retry provide Random TestRandom Gen forAll DurationInput Duration sleep resolveMs".split(
      " ",
    ),
  "@spilne/perfect-core/stream": ["Stream", "Pipes", "Sinks"],
  "@spilne/perfect-net": ["Cluster", "Tcp"],
  "@spilne/perfect-http": ["httpStream", "parseSSE"],
  "@spilne/perfect-kafka": ["kafkaConfig"],
  "@spilne/perfect-kafka-kafkajs": ["createKafkajsClient"],
  "@spilne/perfect-topology": ["StreamTopology", "TopologyRunner", "ConsumerGroup"],
  "bun:test": ["expect"],
};
function prepare(code: string, chapter: string) {
  const used = identifiersIn(code);
  const declared = identifiersIn(
    code
      .match(/^import [^;]+;|(?:interface|type|const|function|let|class|using) \w+/gm)
      ?.join("\n") ?? "",
  );
  const prelude: string[] = [];
  if (chapter === "09") declared.add("events");
  for (const [name, options] of Object.entries(imports)) {
    const selected = [...new Set(options)].filter((n) => used.has(n) && !declared.has(n));
    if (selected.length) prelude.push(`import { ${selected.join(", ")} } from "${name}";`);
  }
  if (chapter === "09")
    prelude.push(
      'declare const events:import("@spilne/perfect-core/stream").Stream<import("../documentation/fixtures").Message,never>;',
    );
  if (code.includes("yield*") && !code.includes("function*") && !code.includes("import "))
    code = "function* example(){\n" + code + "\n}";
  return prelude.join("\n") + "\n" + code + "\nexport {};\n";
}
const dir = await mkdtemp(".docs-check-");
try {
  const files: string[] = [];
  for (const file of new Bun.Glob("documentation/*.md").scanSync()) {
    const md = await readFile(file, "utf8");
    for (const match of md.matchAll(/^```(?:ts|typescript)\s*\n([\s\S]*?)^```/gm)) {
      const before = md.slice(0, match.index);
      if (/<!-- @embed [^>]*-->\s*$/.test(before)) continue;
      const chapter = file.slice(14, 16);
      const name = chapter + "-" + before.split("\n").length + ".ts";
      files.push(name);
      await writeFile(resolve(dir, name), prepare(match[1]!, chapter));
    }
  }
  const paths: Record<string, string[]> = {};
  for (const file of new Bun.Glob("packages/*/package.json").scanSync()) {
    const manifest = await Bun.file(file).json();
    const src = resolve(file, "../src");
    paths[manifest.name] = [src + "/index.ts"];
    paths[manifest.name + "/*"] = [src + "/*"];
    for (const name of Object.keys({ ...manifest.dependencies, ...manifest.devDependencies })) {
      const dep = resolve(file, "../node_modules", name);
      if (
        !name.startsWith("@spilne/") &&
        ["drizzle-orm", "postgres", "ioredis", "@opentelemetry/api", "zod"].includes(name)
      ) {
        paths[name] = [dep];
        paths[name + "/*"] = [dep + "/*"];
      }
    }
  }
  await writeFile(
    resolve(dir, "tsconfig.json"),
    JSON.stringify({
      extends: "../tsconfig.scripts.json",
      compilerOptions: { paths, skipLibCheck: true },
      include: files,
    }),
  );
  const child = Bun.spawn(["node_modules/.bin/tsc", "-p", dir, "--pretty", "false"], {
    stdout: "inherit",
    stderr: "inherit",
  });
  process.exitCode = await child.exited;
  console.log(files.length, "guide fragments");
} finally {
  await rm(dir, { recursive: true, force: true });
}
