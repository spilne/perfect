import { existsSync } from "node:fs";
import { copyFile, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";
import { parseArgs } from "node:util";

const usage = "bun run create:app <new-directory> [--template basic|worker]";
const core = resolve(import.meta.dir, "../packages/core");

interface Options {
  target: string;
  template: "worker" | "basic";
}

export function parseOptions(args: string[]): Options | undefined {
  const { positionals, values } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      template: { type: "string", multiple: true },
      help: { type: "boolean", short: "h" },
    },
  });
  if (values.help) return;
  const directory = positionals[0];
  const [template, extra] = values.template ?? ["basic"];
  if (
    !directory?.trim() ||
    positionals.length !== 1 ||
    extra !== undefined ||
    (template !== "worker" && template !== "basic")
  )
    throw new Error(usage);
  return { target: resolve(directory), template };
}

function runCore(args: string[]) {
  const child = Bun.spawnSync([process.execPath, ...args], {
    cwd: core,
    stdout: "inherit",
    stderr: "inherit",
  });
  if (!child.success)
    throw new Error("Could not prepare Perfect core. Run bun install in the checkout first.");
}

export async function createApp({ target, template }: Options, { build = true } = {}) {
  if (existsSync(target)) throw new Error(`Directory already exists: ${target}`);
  const manifest = {
    name:
      basename(target)
        .toLowerCase()
        .replace(/[^a-z0-9-]+/g, "-")
        .replace(/^-+|-+$/g, "") || "perfect-app",
    private: true,
    type: "module",
    scripts: { start: "bun main.ts", test: "bun test", typecheck: "tsc --noEmit" },
    dependencies: { "@spilne/perfect-core": "file:./core.tgz" },
    devDependencies: { "@types/bun": "1.4.4", typescript: "7.0.2" },
  };
  const config = {
    compilerOptions: {
      target: "ESNext",
      module: "ESNext",
      moduleResolution: "bundler",
      types: ["bun"],
      strict: true,
      noUncheckedIndexedAccess: true,
      noEmit: true,
    },
  };
  const staging = await mkdtemp(join(tmpdir(), "perfect-pack-"));
  try {
    if (build) runCore(["run", "build"]);
    const archive = join(staging, "core.tgz");
    runCore(["pm", "pack", "--quiet", "--filename", archive]);
    await mkdir(target);
    await copyFile(archive, join(target, "core.tgz"));
    for (const file of ["main.ts", "main.test.ts"]) {
      await copyFile(join(import.meta.dir, "starters", template, file), join(target, file));
    }
    await writeFile(join(target, ".gitignore"), "node_modules/\n");
    for (const [file, content] of [
      ["package.json", manifest],
      ["tsconfig.json", config],
    ] as const) {
      await writeFile(join(target, file), JSON.stringify(content, null, 2) + "\n");
    }
  } finally {
    await rm(staging, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  try {
    const options = parseOptions(Bun.argv.slice(2));
    if (!options) console.log(usage);
    else {
      await createApp(options);
      console.log("Created", options.target);
      console.log(
        "In the new directory run bun install, bun run typecheck, bun test and bun start.",
      );
    }
  } catch (error) {
    console.error(error instanceof Error ? error.message : error);
    process.exitCode = 1;
  }
}
