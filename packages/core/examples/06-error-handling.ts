// Errors flow through the type as Throws<E>. Catch them with .catch /
// .catchTag / .catchAllCause; remove them from the type by handling them.
//
// Run: bun packages/core/examples/06-error-handling.ts

import { succeed, fail, sync, type Eff, type Throws } from "../src";
import { assertEq } from "./_assert";

// >>> example: catch-typed
const title = fail("Missing title").catch(() => succeed("Untitled"));

assertEq(title.runSync(), "Untitled");
// <<< example

// >>> example: catch-tag
type LookupError = { _tag: "NotFound"; id: number } | { _tag: "Forbidden" };

function lookup(id: number): Eff<string, Throws<LookupError>> {
  if (id === 1) return succeed("Alice");
  if (id === 2) return fail({ _tag: "Forbidden" });
  return fail({ _tag: "NotFound", id });
}

const displayName = (id: number) =>
  lookup(id)
    .catchTag("NotFound", (error) => succeed(`Missing user ${error.id}`))
    .catchTag("Forbidden", () => succeed("Private profile"));

assertEq(displayName(1).runSync(), "Alice");
assertEq(displayName(2).runSync(), "Private profile");
assertEq(displayName(99).runSync(), "Missing user 99");
// <<< example

// >>> example: catch-cause
// .catchAllCause — see the full Cause (Fail | Die | Interrupt | composites).
const wild = fail("boom").catchAllCause((cause) => succeed(`cause: ${cause._tag}`));

assertEq(wild.runSync(), "cause: Fail");
// <<< example

// >>> example: tap-error
// .tapError — observe a typed failure without handling it (re-fails).
let observedError: string | null = null;
const observed = fail("bad")
  .tapError((e) =>
    sync(() => {
      observedError = e;
    }),
  )
  .catch(() => succeed("ok"));

assertEq(observed.runSync(), "ok");
assertEq(observedError, "bad");
// <<< example

// >>> example: orelse
// .orElse — if this effect fails, run another.
const fallback = fail("first").orElse(() => succeed("second"));
assertEq(await fallback.run(), "second");
// <<< example
