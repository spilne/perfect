# @spilne/perfect-transform

Source-text for-comprehension compiler for Perfect: a TypeScript rewriter
with a Node CLI and Bun preload. It desugars two syntaxes before the TS parser
sees the file — the `eff(($) => …)` sugar and the Scala-style
`for { x <- e } yield` comprehension. For bundler builds (Next.js, Vite) the
canonical `eff($)` compiler is `@spilne/perfect-swc-plugin` (AST-level, source
maps); this package covers Bun preload workflows and is the _only_ home of
the `for {} yield` syntax, which is not valid TypeScript and therefore can't
be handled by any AST plugin.

## Install

```bash
bun add @spilne/perfect-transform
```

## Scala-style syntax with TypeScript tooling

Keep the comprehension in `src/order.peff`. This keeps syntax that the
TypeScript parser cannot read out of your handwritten `.ts` modules.

```text
import { succeed } from "@spilne/perfect-core";

export const order = for {
  quantity <- succeed(2)
  price <- succeed(21)
} yield { total: quantity * price };
```

```sh
npx perfectc src/order.peff
npx perfectc --watch src/order.peff
```

The first command creates `src/order.peff.ts`. The second watches the
listed files during development. Use the installed binary in package
scripts, for example `"build": "perfectc src/order.peff && tsc"`.
Pass multiple input paths separated by spaces. If you commit generated
modules, `perfectc --check src/order.peff` fails on stale or missing
output without writing. A failed rewrite leaves the last build intact.

In a NodeNext project, use the generated module from ordinary TypeScript.

```ts
import { order } from "./order.peff.js";

const total: number = order.runSync().total; // 42
```

TypeScript infers the result and the effects through the emitted method
calls. Run `tsc` for type errors. Diagnostics and completions refer to
the generated TypeScript. The repository's VS Code extension highlights
`.peff` and provides a `foryield` snippet. For inline type feedback while
writing each bind, use `eff(function* () { ... })` in a regular TS file.

## Bun preload

Wire the preload in `bunfig.toml`:

```toml
preload = ["@spilne/perfect-transform/preload"]
```

Bun can now execute either syntax in `.ts` files outside dependencies. Only the first example parses directly in TypeScript.

```ts
import { eff, succeed } from "@spilne/perfect-core";

// eff($) — Eff-specific; becomes a composed .flatMap chain
const program = eff(($) => {
  const a = $(succeed(21));
  const b = $(succeed(2));
  return a * b;
});

// for-comprehension — monad-generic; desugars to plain .flatMap/.map,
// so it works on Eff, Array, Stream, or any type with those methods
const doubled = for {
  a <- succeed(21)
  b <- succeed(2)
} yield a * b;
```

Missing `succeed` / `sync` imports are added automatically when the
desugared output needs them.

## Programmatic use

```ts
import { rewriteEffBlocks, RewriteError } from "@spilne/perfect-transform";

const output = rewriteEffBlocks(source);
// throws RewriteError instead of emitting code with a dangling `$`
```

## Entry points

| Import                                 | What it does                                            |
| -------------------------------------- | ------------------------------------------------------- |
| `@spilne/perfect-transform`            | `rewriteEffBlocks` / `RewriteError` — the pure rewriter |
| `@spilne/perfect-transform/preload`    | Bun preload that registers the plugin                   |
| `@spilne/perfect-transform/plugin`     | Registers the Bun plugin when imported                  |
| `@spilne/perfect-transform/bun-plugin` | Same as `/plugin` (kept as an alias)                    |

The three plugin entry points register the same plugin. it handles both syntaxes, adds the core
imports the rewritten code needs, and skips files in `node_modules`.

## What it handles

- `eff(($) => { const x = $(e); … return x })` — direct binds,
  destructuring, multiline bind expressions, and sync statements wrapped
  automatically
- `for { a <- e1; b <- e2 } yield a + b` →
  `e1.flatMap((a) => e2.map((b) => a + b))`
- Strings and comments are masked before scanning — code-looking text inside
  literals is never rewritten; nested comprehensions rewrite recursively

## Limitations

- Regular expressions in common expression positions such as `check(/[};]/)`
  are masked. The rewriter uses a lexical heuristic for slash versus division.
  Move ambiguous expressions into a helper when using the text transform.
- Guards (`if cond` inside `for {}`) are not supported — they'd need a
  type-specific `filter`/`fail`. Use `.filter()` on the monad, or the
  SWC-compiled `eff($)` form
- `$()` inside loops, `try` blocks, callbacks, `if` statements, function-call
  arguments, or larger expressions is rejected with a `RewriteError`. Use the
  AST-based `@spilne/perfect-swc-plugin` for supported `if`/`else` control flow
- Comprehensions inside template-literal `${…}` interpolations are not
  transformed
- Source-text rewriting means no source maps — for `eff($)` with source maps
  use `@spilne/perfect-swc-plugin`

## Links

- Repo: https://github.com/spilne/perfect
- Pipeline design: [`docs/transform-pipeline.md`](../../docs/transform-pipeline.md)
- Syntax comparison: [`documentation/03-syntax.md`](../../documentation/03-syntax.md)
