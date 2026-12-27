// Testing primitives — TestClock, TestRandom, TestConsole.
// Provide them as services to make time, randomness, and IO deterministic.
//
// Run: bun packages/core/examples/12-testing.ts

import {
  sleep,
  provide,
  Clock,
  TestClock,
  Random,
  TestRandom,
  Console,
  TestConsole,
  TestRuntime,
  Log,
  Retry,
  fail,
  sync,
  succeed,
} from "../src";
import { assertEq } from "./_assert";

// >>> example: test-clock
const clock = new TestClock();
const tick = () => new Promise((resolve) => setTimeout(resolve, 0));
const reminder = sleep(1000).map(() => clock.now());
const result = provide(reminder, Clock, clock).run();
await tick();
clock.advance(1000);
assertEq(await result, 1000);
// <<< example

// >>> example: test-random
const draw = Random.get.flatMap((random) => random.nextInt(100));
const first = await provide(draw, Random, new TestRandom(42)).run();
const replay = await provide(draw, Random, new TestRandom(42)).run();
assertEq(first === replay, true);
// <<< example

// >>> example: test-console
const captured = new TestConsole();
const notify = Console.get.flatMap((output) => output.log("Order shipped"));
await provide(notify, Console, captured).run();
assertEq(captured.logs(), ["Order shipped"]);
// <<< example

// >>> example: test-runtime
const test = TestRuntime.make();
let attempts = 0;
const readStock = sync(() => ++attempts).flatMap((attempt) => {
  if (attempt === 3) return succeed("In stock");
  return Log.warn(`Attempt ${attempt} failed`).flatMap(() => fail(503));
});

const retry = Retry.exponential("1s").limit(2);
const answer = await test.runAdvancing(readStock.retry(retry).orDie());
assertEq(answer, "In stock");
assertEq(test.clock.now(), 3_000);
assertEq(test.logger.messages, ["Attempt 1 failed", "Attempt 2 failed"]);
// <<< example
