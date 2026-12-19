// Streams: lazy, fused sequences with effect-typed pulls.
// Adjacent map/filter/tap ops fuse into a single chunk pass.
//
// Run: bun packages/core/examples/10-streams.ts

import { Stream, succeed, sync } from "../src";
import { assertEq } from "./_assert";

// >>> example: stream-collect
// Build a stream from an array, transform, collect.
const collected = await Stream.fromArray([1, 2, 3, 4, 5])
  .map((x) => x * 10)
  .filter((x) => x > 20)
  .toArray()
  .run();

assertEq(collected, [30, 40, 50]);
// <<< example

// >>> example: stream-foreach
// forEach — apply an effect per element, return when stream exhausts.
const seen: number[] = [];
await Stream.range(1, 4)
  .forEach((n) => {
    seen.push(n);
    return succeed(undefined);
  })
  .run();
assertEq(seen, [1, 2, 3]);
// <<< example

// >>> example: stream-mapchunks
// take(n) — short-circuit after n elements (lazy: never produces beyond).
const first3 = await Stream.iterate(0, (n) => n + 1)
  .take(3)
  .toArray()
  .run();
assertEq(first3, [0, 1, 2]);
// <<< example

// >>> example: stream-async-iterable
// toAsyncIterable — consume with `for await`; leaving the loop finalizes the stream.
let finalized = 0;
const numbers = Stream.range(1, 1_000_000).onFinalize(
  sync(() => {
    finalized++;
  }),
);

const firstThree: number[] = [];
for await (const n of numbers.toAsyncIterable()) {
  firstThree.push(n);
  if (firstThree.length === 3) break;
}
assertEq(firstThree, [1, 2, 3]);
assertEq(finalized, 1);
// <<< example

// >>> example: stream-par-join
// parJoin(n) — run up to n inner streams at once and interleave their output.
const pages = await Stream.fromArray(["a", "b", "c"])
  .map((shard) => Stream.range(1, 3).map((page) => `${shard}${page}`))
  .parJoin(2)
  .toArray()
  .run();
assertEq([...pages].sort(), ["a1", "a2", "b1", "b2", "c1", "c2"]);
// <<< example

// >>> example: stream-merge-interrupt-after
// merge's background fibers belong to the stream, so pulls racing a timer
// (interruptAfter, timeout, takeUntil, …) don't stop them.
const ticks = await Stream.tick(10)
  .take(3)
  .merge(Stream.tick(15).take(2))
  .interruptAfter(1_000)
  .toArray()
  .run();
assertEq(ticks.length, 5);
// <<< example

// >>> example: paid-feed
const inspected: number[] = [];
const page = await Stream.iterate(101, (id) => id + 1)
  .tap((id) => {
    inspected.push(id);
  })
  .filter((id) => id % 2 === 1)
  .take(2)
  .toArray()
  .run();
assertEq(page, [101, 103]);
assertEq(inspected, [101, 102, 103]);
// <<< example
