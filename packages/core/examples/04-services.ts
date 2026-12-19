// Services — effect-tracked dependency injection.
//
// service<T>()(name) creates a typed handle. .get is an effect that retrieves
// the implementation from context. provide(eff, tag, impl) installs one.
//
// Run: bun packages/core/examples/04-services.ts

import { eff, succeed, service, provide, type Eff } from "../src";
import { assertEq } from "./_assert";

// >>> example: delivery-price
interface Delivery {
  price: (country: string) => Eff<number, never>;
}
const Delivery = service<Delivery>()("Delivery");

const checkout = Delivery.get.flatMap((carrier) => carrier.price("CA")).map((fee) => 2400 + fee);
const standard = provide(checkout, Delivery, { price: () => succeed(800) });
const promotion = provide(checkout, Delivery, { price: () => succeed(0) });

assertEq(await standard.run(), 3200);
assertEq(await promotion.run(), 2400);
// <<< example

// >>> example: database-tags
interface Db {
  query(sql: string): Eff<string, never>;
}
interface Logger {
  log(msg: string): void;
}

const Db = service<Db>()("Db");
const Logger = service<Logger>()("Logger");

// <<< example

// >>> example: service-multiple
const captured: string[] = [];
const app = eff(function* () {
  const db = yield* Db.get;
  const log = yield* Logger.get;
  log.log("querying");
  return yield* db.query("SELECT 1");
});

const wired2 = provide(provide(app, Db, { query: (s) => succeed(`row:${s}`) }), Logger, {
  log: (m) => captured.push(m),
});

assertEq(wired2.runSync(), "row:SELECT 1");
assertEq(captured, ["querying"]);
// <<< example

// >>> example: service-multiple-flat
// Multiple services in chainable form — nested .flatMap for each .get.
const capturedFlat: string[] = [];
const appFlat = Db.get.flatMap((db) =>
  Logger.get.flatMap((log) => {
    log.log("querying");
    return db.query("SELECT 1");
  }),
);

const wired2Flat = provide(provide(appFlat, Db, { query: (s) => succeed(`row:${s}`) }), Logger, {
  log: (m) => capturedFlat.push(m),
});

assertEq(wired2Flat.runSync(), "row:SELECT 1");
assertEq(capturedFlat, ["querying"]);
// <<< example
