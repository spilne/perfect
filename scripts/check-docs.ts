import { mkdtemp, readFile, writeFile, rm } from "node:fs/promises";
import { resolve } from "node:path";
import { identifiersIn } from "../documentation/embeds";

// Embedded regions are compiled with their setup in typecheck:examples.
const fixtures = await readFile("documentation/fixtures.ts", "utf8");
const fixtureNames = [
  ...fixtures.matchAll(/^export (?:declare )?(?:function|interface|type|const) (\w+)/gm),
].map((m) => m[1]!);

function prepare(code: string, chapter: string) {
  const used = identifiersIn(code);
  const declared = identifiersIn(
    code
      .match(/^import [^;]+;|(?:interface|type|const|function|let|class|using) \w+/gm)
      ?.join("\n") ?? "",
  );
  const prelude: string[] = [];
  if (chapter === "09") declared.add("events");
  const selected = fixtureNames.filter((name) => used.has(name) && !declared.has(name));
  if (selected.length)
    prelude.push(`import { ${selected.join(", ")} } from "../documentation/fixtures";`);
  if (chapter === "09")
    prelude.push(
      'declare const events:import("@spilne/perfect-core/stream").Stream<import("../documentation/fixtures").Message,never>;',
    );
  return prelude.join("\n") + "\n" + code + "\nexport {};\n";
}
const dir = await mkdtemp(".docs-check-");
try {
  const files: string[] = [];
  for (const file of new Bun.Glob("documentation/*.md").scanSync()) {
    const md = await readFile(file, "utf8");
    let opening = true;
    for (const match of md.matchAll(/^```(?:ts|typescript)\s*\n([\s\S]*?)^```/gm)) {
      const before = md.slice(0, match.index);
      const standalone = opening;
      opening = false;
      if (!standalone && /<!-- @embed [^>]*-->\s*$/.test(before)) continue;
      const chapter = file.slice(14, 16);
      const name = chapter + "-" + before.split("\n").length + ".ts";
      files.push(name);
      // Readers should be able to paste the first TS block without our hidden fixtures.
      const code = standalone ? match[1]! + "\nexport {};\n" : prepare(match[1]!, chapter);
      await writeFile(resolve(dir, name), code);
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
      include: [...files, "../documentation/.vitepress/theme/paid-orders.ts"],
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
