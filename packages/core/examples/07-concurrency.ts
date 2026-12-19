// Concurrency primitives: fork, race, all, forEachPar.
//
// Run: bun packages/core/examples/07-concurrency.ts

import {
  succeed,
  sleep,
  join,
  race,
  all,
  allSettled,
  forEachParDiscard,
  forEachPar,
  eff,
  fail,
  Actor,
  Entities,
  type Eff,
  type Reply,
  type Throws,
} from "../src";
import { assertEq } from "./_assert";

// >>> example: fork-join
const label = sleep(20).map(() => "Label ready");
const pack = sleep(10).map(() => "Parcel packed");

const shipment = label.fork().flatMap((printing) => pack.zip(join(printing)));
assertEq(await shipment.orDie().run(), ["Parcel packed", "Label ready"]);
// <<< example

// >>> example: race-method
const inventory = sleep(50).map(() => "In stock");
const deadline = sleep(10).map(() => "Check availability at checkout");
assertEq(await inventory.race(deadline).run(), "Check availability at checkout");
// <<< example

// >>> example: race-variadic
const mirror = (region: string, latency: number) => sleep(latency).map(() => region);
const winner = await race([mirror("east", 30), mirror("west", 10), mirror("central", 20)]).run();
assertEq(winner, "west");
// <<< example

// >>> example: all-parallel
const shipping = sleep(20).map(() => 800);
const subtotal = sleep(5).map(() => 2400);
const [delivery, items] = await all([shipping, subtotal]).run();
assertEq(delivery, 800);
assertEq(items, 2400);
// <<< example

// >>> example: all-object
// all() also accepts an object — destructure named results.
const { user, posts, friends } = await all({
  user: sleep(10).flatMap(() => succeed({ id: 7, name: "alice" })),
  posts: sleep(20).flatMap(() => succeed([{ id: 1 }, { id: 2 }])),
  friends: sleep(15).flatMap(() => succeed(["bob", "carol"])),
})
  .orDie()
  .run();

assertEq(user, { id: 7, name: "alice" });
assertEq(posts, [{ id: 1 }, { id: 2 }]);
assertEq(friends, ["bob", "carol"]);
// <<< example

// >>> example: for-each-par
let active = 0;
let peak = 0;
function upload(file: string) {
  active++;
  peak = Math.max(peak, active);
  return sleep(10).map(() => {
    active--;
    return file;
  });
}

const photos = ["cover.jpg", "front.jpg", "back.jpg"];
const uploaded = await forEachPar(photos, upload, { concurrency: 2 }).run();
assertEq(peak, 2);
assertEq(uploaded, ["cover.jpg", "front.jpg", "back.jpg"]);
// <<< example

// >>> example: actor
// An account as an actor: its balance belongs to one fiber and changes only
// through messages, handled one at a time, so it needs no locks.
type AccountMessage =
  | { readonly type: "deposit"; readonly amount: number }
  | { readonly type: "withdraw"; readonly amount: number; readonly reply: Reply<number> }
  | { readonly type: "balance"; readonly reply: Reply<number> };

const account = {
  initial: 0,
  receive: (balance: number, message: AccountMessage): Eff<number, Throws<string>> => {
    switch (message.type) {
      case "deposit":
        return succeed(balance + message.amount);
      case "withdraw":
        // A failure leaves the balance as it was and fails this ask.
        return message.amount > balance
          ? fail("insufficient funds")
          : message.reply(balance - message.amount).map(() => balance - message.amount);
      case "balance":
        return message.reply(balance).map(() => balance);
    }
  },
};

const outcome = await eff(function* () {
  const acme = yield* Actor.make(account);
  // A hundred deposits at the same time: none of them is lost.
  yield* all(Array.from({ length: 100 }, () => acme.tell({ type: "deposit", amount: 1 })));
  const left = yield* acme.ask<number>((reply) => ({ type: "withdraw", amount: 30, reply }));
  const refused = yield* acme
    .ask<number>((reply) => ({ type: "withdraw", amount: 500, reply }))
    .either();
  return { left, refused: refused._tag };
})
  .orDie()
  .run();
assertEq(outcome, { left: 70, refused: "Left" });
// <<< example

// >>> example: entities
// One actor per key, made on its first message: each account's messages are
// handled in order, different accounts at the same time.
const balances = await eff(function* () {
  const accounts = yield* Entities.make({ behavior: () => account, idleMs: 60_000 });
  yield* accounts.tell("ann", { type: "deposit", amount: 50 });
  yield* accounts.tell("bob", { type: "deposit", amount: 20 });
  return {
    ann: yield* accounts.ask("ann", (reply: Reply<number>) => ({ type: "balance", reply })),
    bob: yield* accounts.ask("bob", (reply: Reply<number>) => ({ type: "balance", reply })),
  };
})
  .orDie()
  .run();
assertEq(balances, { ann: 50, bob: 20 });
// <<< example

// >>> example: partial-dashboard
const dashboard = await allSettled({
  profile: succeed({ name: "Ada" }),
  alerts: fail({ _tag: "Offline" as const }),
}).run();

const heading = dashboard.profile._tag === "Success" ? dashboard.profile.value.name : "Guest";
assertEq(heading, "Ada");
assertEq(dashboard.alerts._tag, "Failure");
// <<< example

// >>> example: discard-results
const cache = new Map<number, string>();
const refresh = (id: number) => sleep(1).map(() => cache.set(id, `user-${id}`));

await forEachParDiscard([1, 2, 3, 4], refresh, { concurrency: 2 }).run();
assertEq(cache.size, 4);
// <<< example
