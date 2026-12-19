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
  type Eff,
  type Throws,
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
// Every test service at once. runAdvancing moves the clock from one sleep
// to the next, so retries with backoff finish at once, in order.
const t = TestRuntime.make({ seed: 1 });
let attempts = 0;
const callApi: Eff<string, Throws<string>> = sync(() => ++attempts).flatMap((n) =>
  n < 3 ? Log.warn(`attempt ${n} failed`).flatMap(() => fail("unavailable")) : sync(() => "ok"),
);
const answer = await t.runAdvancing(callApi.retry(Retry.exponential(1_000).limit(5)).orDie());
assertEq(answer, "ok");
assertEq(t.clock.now(), 3_000); // waited 1 s, then 2 s, in test time
assertEq(
  t.logger.atLevel("warn").map((entry) => entry.message),
  ["attempt 1 failed", "attempt 2 failed"],
);
// <<< example
