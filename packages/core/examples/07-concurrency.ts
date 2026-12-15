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
// .fork() spawns a fiber. join() awaits its result.
const forkExample = sleep(10)
  .flatMap(() => succeed(42))
  .fork()
  .flatMap((fiber) => join(fiber));

assertEq(await forkExample.orDie().run(), 42);
// <<< example

// >>> example: race-method
// .race(other) — fluent two-way race. The first to settle wins.
const fast = sleep(10).flatMap(() => succeed("fast"));
const slow = sleep(50).flatMap(() => succeed("slow"));

assertEq(await fast.race(slow).orDie().run(), "fast");
// <<< example

// >>> example: race-variadic
// race([...]) — variadic form for 3+ effects.
const winner = await race([
  sleep(30).flatMap(() => succeed("a")),
  sleep(10).flatMap(() => succeed("b")),
  sleep(20).flatMap(() => succeed("c")),
])
  .orDie()
  .run();
assertEq(winner, "b");
// <<< example

// >>> example: all-parallel
// all() runs effects in parallel and collects their results.
const results = await all([
  sleep(10).flatMap(() => succeed("a")),
  sleep(20).flatMap(() => succeed("b")),
  sleep(30).flatMap(() => succeed("c")),
])
  .orDie()
  .run();

assertEq(results, ["a", "b", "c"]);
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
// forEachPar() maps items to effects with at most `concurrency` in flight.
const fetchUser = (id: number) => sleep(10).flatMap(() => succeed({ id, name: `user-${id}` }));

const users = await forEachPar([1, 2, 3, 4, 5], (id) => fetchUser(id), { concurrency: 2 }).run();

const names = users.map((u) => u.name);
assertEq(names, ["user-1", "user-2", "user-3", "user-4", "user-5"]);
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
