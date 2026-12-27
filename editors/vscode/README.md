# Perfect Effect — VS Code Extension

Syntax highlighting for the Perfect effect runtime.

## Features

Grammar injection into `source.ts` and `source.tsx` — no file-extension change
needed. Works alongside the default TypeScript support.

- Highlights `eff(($) => …)`, `$(…)` bind, and for-comprehension binds (inside
  valid-TS blocks)
- Effect constructors: `succeed`, `fail`, `fork`, `forkDaemon`, `uninterruptible`,
  `race`, `allSettled`, `timeout`, `timeoutFail`, `onExit`, `acquireRelease`, etc.
- Fluent methods: `.flatMap`, `.catch`, `.orDie`, `.option`, `.tapError`, `.ensuring`,
  `.onExit`, `.timeout`, and the rest of the algebra
- Types: `Eff`, `Throws`, `Needs`, `Exit`, `Cause`, `Stream`, `Chunk`, `Pipe`, `Fiber`
- Namespaces: `Stream.`, `Queue.`, `Schedule.`, `Cause.`, `Exit.`, etc.

## Installation (dev)

```bash
# Package locally
npm install -g @vscode/vsce
cd editors/vscode
vsce package
# Then: "Extensions: Install from VSIX..." and pick the generated .vsix
```

Or drop the folder into `~/.vscode/extensions/`.

## Syntax support

### `eff(($) => …)` — works out of the box

Valid TypeScript. The VS Code TS server treats it as a normal function call. The
SWC WASM plugin (in `crates/swc-plugin-perfect/`) rewrites it to `.flatMap` chains
at build time.

### Scala-style comprehensions

Save source as `order.peff`. The extension recognizes the file, highlights
the TypeScript and comprehension syntax, and offers a `foryield` snippet.
Install `@spilne/perfect-transform` in the project and run
`npx perfectc --watch order.peff` to regenerate `order.peff.ts` on save.

Open the generated module beside the source for TypeScript diagnostics
and hover information. Import `./order.peff.js` from a NodeNext project
to get ordinary TypeScript completion on the module's exports.
The extension provides grammar support only inside the source file.
Putting the raw syntax in a `.ts` file still produces parser errors.

## Publishing to the marketplace

1. Create a publisher: <https://marketplace.visualstudio.com/manage>
2. Get a Personal Access Token from dev.azure.com with `Marketplace.Manage` scope.
3. `vsce login <publisher>` then `vsce publish`.

Details: <https://code.visualstudio.com/api/working-with-extensions/publishing-extension>.

## Roadmap

- [ ] TypeScript Language Service Plugin: type hints through `$()` binds
- [ ] Map generated TypeScript diagnostics back to `.peff` source ranges
- [ ] Go-to-definition through the desugared form
