// The smallest possible Eff program: build a value, run it, assert.
//
// Run: bun packages/core/examples/01-hello.ts

import { eff, succeed } from "../src";
import { assertEq } from "./_assert";

// >>> example: hello-sync
// runSync — for programs that complete synchronously.
const greet = succeed("hello, perfect");
assertEq(greet.runSync(), "hello, perfect");
// <<< example

// >>> example: hello-generator
const total = eff(function* () {
  const price = yield* succeed(14);
  const quantity = yield* succeed(3);
  return price * quantity;
});

assertEq(total.runSync(), 42);
// <<< example

// >>> example: hello-flatmap
const price = succeed(14);
const quantity = succeed(3);

const subtotal = price.flatMap((amount) => quantity.map((count) => amount * count));

assertEq(subtotal.runSync(), 42);
// <<< example
