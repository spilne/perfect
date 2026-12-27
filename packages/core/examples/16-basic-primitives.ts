// The basic building blocks: Queue, Semaphore, Ref, Deferred, and the
// cached / cachedBy memoizers.
//
// Run: bun packages/core/examples/16-basic-primitives.ts

import {
  Stream,
  sync,
  sleep,
  all,
  cached,
  cachedBy,
  Queue,
  Semaphore,
  Ref,
  Deferred,
  RequestResolver,
} from "../src";
import { assertEq } from "./_assert";

// >>> example: queue
const printer = await Queue.bounded<string>(2).run();
await printer.offerAll(["invoice.pdf", "label.pdf"]).orDie().run();

const receiptQueued = printer.offer("receipt.pdf").orDie().run();
assertEq(await printer.size.run(), 2);

const first = await printer.take().orDie().run();
assertEq(first, "invoice.pdf");

await receiptQueued;
assertEq(await printer.size.run(), 2);
await printer.close().run();
const remaining = await Stream.fromQueue(printer).toArray().run();
assertEq(remaining, ["label.pdf", "receipt.pdf"]);
// <<< example

// >>> example: semaphore
// At most 2 tasks run at the same time; the others wait for a permit.
let running = 0;
let mostAtOnce = 0;
const task = (ms: number) =>
  sync(() => {
    running++;
    mostAtOnce = Math.max(mostAtOnce, running);
  })
    .flatMap(() => sleep(ms))
    .flatMap(() => sync(() => void running--));

const permits = await Semaphore.make(2).run();
const batch = (files: number[]) => all(files.map((ms) => permits.withPermit(task(ms))));
await all([batch([10, 20]), batch([15, 10])]).run();
assertEq(mostAtOnce, 2);
// <<< example

// >>> example: ref
const bytes = await Ref.make(0).run();
const chunks = [512, 256, 128];
await all(chunks.map((size) => bytes.update((total) => total + size))).run();
const uploaded = await bytes.get.run();
assertEq(uploaded, 896);
// <<< example

// >>> example: deferred
const ready = await Deferred.make<string>().run();
const download = ready.await.run();
await ready.succeed("report.csv").run();
const file = await download;
assertEq(file, "report.csv");
// <<< example

// >>> example: cached
// cached(eff) runs eff once and remembers the result. Failures are not
// remembered, so a failed run is tried again next time. Callers that ask
// at the same time share one run.
let loads = 0;
const config = cached(
  sync(() => {
    loads++;
    return { region: "eu" };
  }),
  { ttlMs: 60_000 }, // optional: forget the value after a minute
);

await all([config, config, config]).run();
assertEq(loads, 1);

await config.invalidate.run(); // forget it now
await config.run();
assertEq(loads, 2);
// <<< example

// >>> example: cached-by
// cachedBy keeps one cached value per key. maxSize drops the least recently
// used key when the cache is full.
const fetched: string[] = [];
const users = cachedBy(
  (id: string) =>
    sync(() => {
      fetched.push(id);
      return { id, name: `user ${id}` };
    }),
  { ttlMs: 30_000, maxSize: 1_000 },
);

await users.get("a").run();
await users.get("a").run();
await users.get("b").run();
assertEq(fetched, ["a", "b"]);
// <<< example

// >>> example: request-resolver
// Lookups made together become one load: here three orders need their
// customers, and the load runs once, for the two distinct ids.
const queries: string[][] = [];
const CustomerById = RequestResolver.make({
  load: (ids: readonly string[]) =>
    sync(() => {
      queries.push([...ids]); // e.g. select * from customers where id = any($1)
      return new Map(ids.map((id) => [id, { id, name: `customer ${id}` }] as const));
    }),
});

const orders = [{ customer: "c1" }, { customer: "c2" }, { customer: "c1" }];
const customers = await all(orders.map((order) => CustomerById.get(order.customer))).run();
assertEq(
  customers.map((customer) => customer?.name),
  ["customer c1", "customer c2", "customer c1"],
);
assertEq(queries, [["c1", "c2"]]);
// <<< example
