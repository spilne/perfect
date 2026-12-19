# Testing

To check a retry policy, run the real policy against a virtual clock and
assert both the elapsed time and the logged attempts. To reproduce a
random failure, supply a seeded `TestRandom`. For input combinations you
might overlook, [generate carts and test a discount rule](#test-a-discount-rule).

## TestRuntime

A failed request waits one second, then two, before it succeeds.
`runAdvancing` moves the test clock through both delays without making
the test wait three real seconds.

<!-- @embed packages/core/examples/12-testing.ts#test-runtime -->

```ts
import { TestRuntime, Log, Retry, fail, sync, type Eff, type Throws } from "@spilne/perfect-core";

// Every test service at once. runAdvancing moves the clock from one sleep
// to the next, so retries with backoff finish at once, in order.
const t = TestRuntime.make({ seed: 1 });
let attempts = 0;
const callApi: Eff<string, Throws<string>> = sync(() => ++attempts).flatMap((n) =>
  n < 3 ? Log.warn(`attempt ${n} failed`).flatMap(() => fail("unavailable")) : sync(() => "ok"),
);
const answer = await t.runAdvancing(callApi.retry(Retry.exponential(1_000).limit(5)).orDie());
console.log(answer); // → "ok"
// waited 1 s, then 2 s, in test time
console.log(t.clock.now()); // → 3_000
console.log(t.logger.atLevel("warn").map((entry) => entry.message)); // → ["attempt 1 failed", "attempt 2 failed"]
```

<!-- @end -->

`TestRuntime.make()` creates all the test services below and provides them
in one go. It has a `TestClock`, a `TestRandom` (seed 42 unless `seed`), a
`TestConsole`, a `TestLogger`, a `TestTracer`, a `TestFileSystem` (`files`)
and a `TestConfigProvider` (`config`). The test checks them afterwards as
`t.clock`, `t.logger`, `t.console` and so on.

Use `TestRuntime.make({ failOnFiberLeak: true })` to catch a forgotten
`forkDaemon`. When the root finishes, the runtime interrupts live detached
workers on that run’s scheduler. A successful run with a leak fails the
test. An existing failure keeps its original cause. Independently started
fibers are outside the check. Keep the default when a test deliberately
returns a running daemon to its caller.

When `runAdvancing` hits its time limit, it requests interruption of the root
and gives finalizers a chance to run. Masked or blocked cleanup may outlive
the timeout.

| | |
| --- | --- |
| `t.app.run()` / `t.app.runExit()` | run with the test services; the clock moves only when the test moves it |
| `t.runAdvancing(eff, { maxMs?, maxIdleMs? })` | run, moving the clock to each next sleep's end until done |
| `t.advance(ms)` | let fibers reach their sleeps, move the clock, let them react |
| `t.provide(eff)` | `eff` with all the test services, to run any other way |

`runAdvancing` fails if the effect isn't done after `maxMs` of test time
(default one day), or waits longer than `maxIdleMs` of real time (default
5 s) on something other than the clock. A test that would never end fails
instead of hanging.

## TestClock

Virtual time. `sleep(ms)` doesn't actually wait — you `advance(ms)` to fire
the sleep. Run with `provide(eff, Clock, testClock)`.

<!-- @embed packages/core/examples/12-testing.ts#test-clock -->

```ts
import { eff, sleep, provide, Clock, TestClock } from "@spilne/perfect-core";

// TestClock gives virtual time — `sleep` doesn't wait, you advance manually.
const clock = new TestClock();
const program = eff(function* () {
  const start = clock.now(); // 0
  yield* sleep(1000); // would be 1s in real time
  return clock.now() - start;
});

const result = provide(program, Clock, clock).run(); // a Promise, started now
await tick(); // let the program reach its sleep
clock.advance(1000); // fire the sleep
// 1000ms elapsed in virtual time, ~0ms real
console.log(await result); // → 1000
```

<!-- @end -->

The `tick()` helper (`Promise<void>` resolving on the next macrotask) lets
the fiber reach its next suspension before you advance. `run()` starts work
immediately, but earlier asynchronous operations may delay sleep registration.
Check `pendingCount` or use a synchronous test scheduler when you need an exact
registration boundary.

| API / concept | Behavior |
|---|---|
| `new TestClock(start = 0)` | construct with optional start time |
| `.now()` | current virtual time |
| `.advance(ms)` | move forward, fire eligible sleeps |
| `.setTime(t)` | jump to absolute time (must be ≥ now) |
| `.pendingCount` | sleeps still waiting |
| `.pendingDeadlines()` | their deadlines, sorted |

## TestRandom

Seeded PRNG for reproducibility:

<!-- @embed packages/core/examples/12-testing.ts#test-random -->

```ts
import { eff, provide, Random, TestRandom } from "@spilne/perfect-core";

// TestRandom — seeded for reproducibility.
const seeded = new TestRandom(42);
const guess = await provide(
  eff(function* () {
    const r = yield* Random.get;
    return yield* r.nextInt(100);
  }),
  Random,
  seeded,
).run();
// Deterministic output for seed=42 — re-running gives the same number.
const second = await provide(
  eff(function* () {
    const r = yield* Random.get;
    return yield* r.nextInt(100);
  }),
  Random,
  new TestRandom(42),
).run();
console.log(guess); // → second
```

<!-- @end -->

Use `random.setNextValues([0.1, 0.9])` to supply the next two floats in `[0, 1)`.
After that queue is consumed, generation resumes from the seeded PRNG.
`reseed(seed)` resets the generator and clears queued values.

`Random.get` and `Clock.get` add `Needs<Random>` / `Needs<Clock>` to the
type, as any service does. But there is always a clock and a random source:
the real ones unless a test provides others. `currentRandom` and
`currentClock` read the one in use and need nothing, so library code can
follow a `TestRandom` or `TestClock` without asking its callers to provide
one.

## TestConsole

Captures `log` / `warn` / `error` calls instead of writing to stdout:

<!-- @embed packages/core/examples/12-testing.ts#test-console -->

```ts
import { eff, provide, Console, TestConsole } from "@spilne/perfect-core";

// TestConsole captures log output instead of writing to stdout.
const captured = new TestConsole();
await provide(
  eff(function* () {
    const c = yield* Console.get;
    yield* c.log("hello");
    yield* c.log("world");
    return undefined;
  }),
  Console,
  captured,
).run();
console.log(captured.logs()); // → ["hello", "world"]
```

<!-- @end -->

| API / concept | Behavior |
|---|---|
| `.logs()` | array of `log()` messages |
| `.warns()` | array of `warn()` messages |
| `.errors()` | array of `error()` messages |
| `.all()` | unified, with `level` tags |
| `.clear()` | reset captured state |
| `new TestConsole(["line 1", "line 2"])` / `.feed(...lines)` | lines that `readLine()` returns, in order (`undefined` when there are none left) |
| `.remainingInput()` | lines not read yet |

## Files, logs and spans

The other built-in services have test versions too:

| Service | Test version | Check with |
| --- | --- | --- |
| `FileSystem` | `new TestFileSystem({ "/path": "contents" })` | read the files back through the service |
| `ConfigProvider` | `new TestConfigProvider({ PORT: "8080" })` | the settings your code reads |
| `Logger` | `new TestLogger()` | `.entries`, `.messages`, `.atLevel("warn")`, `.clear()` |
| `Tracer` | `new TestTracer()` | `.finished` (ended spans, children first), `.find(name)`, `.clear()` |

See [Files](./12-utilities.md#filesystem) and
[Observability](./15-observability.md) for examples.

## Running fibers step by step — `SyncScheduler`

Fibers normally run on the default scheduler, which picks its own moment.
`SyncScheduler` only runs them when you call `flush()`, so a test decides
exactly when each step happens:

<!-- @embed packages/core/examples/17-runtime-utilities.ts#sync-scheduler -->

```ts
import { join, sync, SyncScheduler } from "@spilne/perfect-core";

// SyncScheduler runs fibers only when you call flush(), which makes the
// order of steps in a test fully predictable.
const scheduler = new SyncScheduler();
const steps: string[] = [];
const fiber = sync(() => steps.push("ran")).runFiber(scheduler);
// nothing yet
console.log(steps); // → []
scheduler.flush();
console.log(steps); // → ["ran"]
console.log(await join(fiber).run()); // → 1
```

<!-- @end -->

Pass the scheduler to `app.runFiber(scheduler)` or `app.run(scheduler)`
for one effect. `setDefaultScheduler(scheduler)` changes it for everything
that doesn't pass one; set it back when the test ends.

## Property-based testing — `Gen` and `forAll`

### Test a discount rule

A coupon can reduce a cart total to zero. It should never make the total
negative or raise it above the subtotal. Generate both inputs together and
let TypeScript infer their types from the shape.

<!-- @embed packages/core/examples/18-storefront.ts#discount -->

```ts
import { forAll, Gen, provide, Random, TestRandom } from "@spilne/perfect-core";

const cart = Gen.object({
  subtotal: Gen.int(0, 100_001),
  coupon: Gen.int(0, 5_001),
});
const total = (subtotal: number, coupon: number) => Math.max(0, subtotal - coupon);

const check = forAll(cart, 500, ({ subtotal, coupon }) => {
  const due = total(subtotal, coupon);
  return due >= 0 && due <= subtotal;
});

await provide(check, Random, new TestRandom(42)).orDie().run();
```

<!-- @end -->

Try removing `Math.max(0, ...)` from `total`. The first oversized coupon
stops the run. To inspect the counterexample, replace the final line with
the following handler. It receives the reduced cart and the one-based
attempt number.

```ts
import { succeed } from "@spilne/perfect-core";

const report = check.catch(({ value, attempt }) =>
  succeed({ cart: value, attempt }),
);
console.log(await provide(report, Random, new TestRandom(42)).run());
```

A passing run returns `undefined`.

`forAll` shares the same random source between the generator and the
predicate. The predicate can return a boolean or an effect that reads
`Random`. By default each run chooses a seed and records it on failure.
Pass it back with the same generator and deterministic predicate to repeat
the draws up to the failing attempt, including shrinking.

```ts
const valid = (n: number) => n < 7;
const numbers = Gen.int(0, 100);
const result = await forAll(numbers, 100, valid).either().run();
if (result._tag === "Left") {
  const { seed, attempt, value } = result.left;
  console.log({ seed, attempt, value });
  if (seed !== undefined) {
    await forAll(numbers, attempt, valid, { seed }).either().run();
  }
}
```

An explicit seed starts a fresh `TestRandom` each time. A provided
`TestRandom` otherwise contributes its current generator state. A custom
source or a queue of forced draws may have no replay seed. Use the reduced
`value` as a regression case in that situation.

When sampling directly, supply `Random` to `.generate`:

```ts
const sample = Gen.oneOf(Gen.bool, Gen.int(0, 10));
const value = provide(sample.generate, Random, new TestRandom(42)).runSync();
// value has type boolean | number
```

`Gen.int(min, max)` excludes the upper bound. String and array lengths
include both bounds. Counts and lengths must be non-negative safe integers.

### Shrink a counterexample

The first failing draw can be much larger than the input that exposes the
bug. Here the generator picks 91. The smallest failing integer is 7.

<!-- @embed packages/core/examples/19-debugging-and-stm.ts#smaller-case -->

```ts
import { provide, Gen, forAll, TestRandom, Random } from "@spilne/perfect-core";

const random = new TestRandom();
random.setNextValues([0.91]);
const property = forAll(Gen.int(0, 100), 10, (n) => n < 7);
const outcome = await provide(property.either(), Random, random).run();

console.log(outcome._tag); // → "Left"
if (outcome._tag === "Left") {
  console.log(outcome.left.originalValue); // → 91
  console.log(outcome.left.value); // → 7
}
```

<!-- @end -->

`forAll` tries smaller valid candidates and restarts from each candidate
that still fails. It reports the best failure found in `value`, with
`originalValue` and `shrinkAttempts` when it tried candidates. `attempt`
always counts the original draws. The search is bounded and can stop at a
local minimum.

Boolean predicates get up to 100 extra checks. Pass `{ maxShrinks: 0 }` as
the fourth argument for a stateful check that must run only once per draw.
Predicates returning effects require an explicit positive budget to replay.
Use replay only when repeating the predicate is safe and deterministic.

Integers shrink toward the nearest allowed value to zero. Booleans shrink
toward false. Strings and arrays respect length limits, and tuples and
records shrink one field at a time. For a mapped or custom generator,
supply candidates in preferred order, for example
`Gen.withShrink(Gen.constant(10), n => n > 0 ? [0, n - 1] : [])`.
Keep candidates inside the domain of the property.

### Test a record pipeline without a broker

`TestQueue.records()` gives you a finite stream. Rerunning it reads the pending
messages, including any delivery whose acknowledgement failed.

```ts
import { TestQueue } from "@spilne/perfect-core/connect";

const queue = new TestQueue(["first", "second"]).failOnce("ack", 0);
const consume = queue.records()
  .evalMap(record => record.ack().map(() => record.value))
  .toArray();

const failed = await consume.runExit();
const retried = await consume.orDie().run();
expect(failed._tag).toBe("Failure");
expect(retried).toEqual(["first", "second"]);
expect(queue.pending).toEqual([]);
```

### Check a recovery invariant

Use fresh state for every generated example and every shrink. A failed
acknowledgement can repeat the write, but it must never skip a message.

```ts
import { Gen, forAll, sync } from "@spilne/perfect-core";
import { TestQueue } from "@spilne/perfect-core/connect";

const recovery = forAll(Gen.int(0, 8), 40, index => {
  const input = Array.from({ length: 8 }, (_, i) => i);
  const queue = new TestQueue(input).failOnce("ack", index);
  const writes: number[] = [];
  const work = queue.worker().handle(n => sync(() => { writes.push(n); }));
  return work.exit().flatMap(first => work.exit().map(second =>
    first._tag === "Failure" && second._tag === "Success" &&
    queue.pending.length === 0 && writes.filter(n => n === index).length === 2,
  ));
}, { seed: 19372, maxShrinks: 50 });

await recovery.orDie().run();
```

The repository uses the same generators for effect laws, stream chunking,
permit release, and compacted Kafka offsets. Keep a focused regression case
when a property exposes a bug.

## Pitfalls

- **`runSync` doesn't work with TestClock + sleep.** Sleeps suspend; use
  `run` and remember to `await tick()` before `advance`.
- **TestClock advance order matters.** Advance fires sleeps with
  `deadline ≤ time` in deadline order — register everything first.

## Next

- [Comparison vs other libraries](./comparison.md)
