// Layers — clean composition of services. A Layer<S> is an Eff that
// produces a record of services. Build, merge, and apply with .with().
//
// Run: bun packages/core/examples/05-layers.ts

import { eff, succeed, sync, acquireRelease, service, Layer, type Eff } from "../src";
import { assertEq } from "./_assert";

interface Db {
  query(sql: string): Eff<string, never>;
}
interface Logger {
  log(msg: string): void;
}

const Db = service<Db>()("Db");
const Logger = service<Logger>()("Logger");

// >>> example: layer-build
interface Cache {
  get(key: string): string | undefined;
}
const Cache = service<Cache>()("Cache");
const logs: string[] = [];

const DbLive = succeed({ Db: { query: (s: string) => succeed(`db:${s}`) } });

const CacheLive = succeed({
  Cache: { get: () => undefined },
});

const LoggerLive = succeed({
  Logger: { log: (m: string) => logs.push(m) },
});
const AppLive = Layer.merge(DbLive, CacheLive, LoggerLive);
// <<< example

// >>> example: layer-apply
const program = eff(function* () {
  const db = yield* Db.get;
  const log = yield* Logger.get;
  log.log("running");
  return yield* db.query("SELECT 1");
});

assertEq(program.with(AppLive).runSync(), "db:SELECT 1");
// <<< example

// >>> example: layer-apply-flat
const programFlat = Db.get.flatMap((db) =>
  Logger.get.flatMap((log) => {
    log.log("running");
    return db.query("SELECT 1");
  }),
);

assertEq(programFlat.with(AppLive).runSync(), "db:SELECT 1");
// <<< example

// >>> example: layer-chain
// Three equivalent chain styles:
const a = program.with(Layer.merge(DbLive, CacheLive, LoggerLive));
const b = program.with(DbLive.and(CacheLive).and(LoggerLive));
const c = program.with(DbLive).with(CacheLive).with(LoggerLive);
assertEq([a.runSync(), b.runSync(), c.runSync()], ["db:SELECT 1", "db:SELECT 1", "db:SELECT 1"]);
// <<< example

// >>> example: layer-scoped
// Scoped layer: acquireRelease finalizers fire when the program exits.
const events: string[] = [];
const ScopedLogger = eff(function* () {
  const logger = yield* acquireRelease(
    sync(() => {
      events.push("acquire");
      return { log: (m: string) => events.push(`log:${m}`) } as Logger;
    }),
    () =>
      sync(() => {
        events.push("release");
      }),
  );
  return { Logger: logger };
});

await program.with(Layer.merge(DbLive, CacheLive, ScopedLogger)).run();
assertEq(events, ["acquire", "log:running", "release"]);
// <<< example

// >>> example: layer-test-swap
// Test-time swap is a one-liner — supply a different layer.
const FakeAll = succeed({
  Db: { query: () => succeed("FAKE") } as Db,
  Cache: { get: () => undefined } as Cache,
  Logger: { log: () => {} } as Logger,
});

assertEq(program.with(FakeAll).runSync(), "FAKE");
// <<< example

// >>> example: layer-auto-wire
// Layer.build puts layers in the right order for you. Each layer says what
// it provides and what it needs (Layer.describe), and build() makes sure a
// layer is built after the layers it needs, whatever order you pass them in.
const built: string[] = [];
const DbWired = Layer.describe(
  { provides: ["Db"] },
  sync(() => {
    built.push("Db");
    return { Db: { query: (s: string) => succeed(`db:${s}`) } as Db };
  }),
);
const CacheWired = Layer.describe(
  { provides: ["Cache"], requires: ["Db"] },
  eff(function* () {
    yield* Db.get; // a real cache would load from the database here
    built.push("Cache");
    return { Cache: { get: (k: string) => k } as Cache };
  }),
);

const AppWired = Layer.build(CacheWired, DbWired); // Cache listed first on purpose

const lookup = eff(function* () {
  const cache = yield* Cache.get;
  return cache.get("user:1");
});
assertEq(lookup.with(AppWired).runSync(), "user:1");
assertEq(built, ["Db", "Cache"]);
// <<< example
