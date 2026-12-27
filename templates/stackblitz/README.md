# Perfect StackBlitz playground

This standalone Vite project is the source for Perfect's one-click StackBlitz
starter. The first example filters unpaid orders. Change `.take(2)` to `.take(3)`
and run it again to see order 104 join the result.

Other presets cover concurrency, typed failures, per-record recovery, source
retry, state, cancellation, single-pass observation, and reactive composition
without requiring a compiler plugin. Edited code runs in a disposable Web Worker
with a five-second limit. The editor exposes `Stream`, `Retry`, `delay`,
`succeed`, and `fail` as globals.

The project intentionally depends on the registry package rather than a relative
workspace path because StackBlitz imports only this directory.

From the Perfect repository, validate the template against the local package:

```bash
bun run build:packages
bun run smoke:stackblitz
```

After publication, this directory also runs independently:

```bash
npm install
npm run dev
```
