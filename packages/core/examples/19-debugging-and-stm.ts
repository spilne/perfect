import {
  STM,
  TRef,
  all,
  FiberDiagnostics,
  Deferred,
  runFiber,
  awaitFiber,
  Stream,
  TestClock,
  Clock,
  provide,
  Gen,
  forAll,
  TestRandom,
  Random,
} from "../src";
import { assertEq } from "./_assert";

// >>> example: stock-transfer
const warehouse = await TRef.make(3).run();
const store = await TRef.make(0).run();

const transfer = (quantity: number) =>
  STM.gen(function* () {
    if (!Number.isSafeInteger(quantity) || quantity <= 0)
      return yield* STM.fail("InvalidQuantity" as const);
    const available = yield* warehouse.get;
    yield* STM.check(available >= quantity);
    yield* warehouse.set(available - quantity);
    yield* store.update((n) => n + quantity);
    return yield* store.get;
  });

const inStore = await transfer(2).commit().orDie().run();
assertEq(inStore, 2);
assertEq(await warehouse.get.commit().run(), 1);
// <<< example

// >>> example: inspect-waits
const signal = await Deferred.make<void>().run();
const monitor = FiberDiagnostics.start();
const worker = runFiber(all([signal.await, signal.await]));
try {
  await new Promise((resolve) => setTimeout(resolve, 0));
  const blocked = monitor.snapshot().filter((row) => row.wait === "Deferred.await");
  assertEq(blocked.length, 2);
  assertEq(monitor.dump().includes("on Deferred.await"), true);
} finally {
  await signal.succeed(undefined).run();
  await awaitFiber(worker).run();
  monitor.stop();
}
// <<< example

// >>> example: stream-timings
const clock = new TestClock();
const timings: number[] = [];
const stream = Stream.of("a", "b")
  .tap(() => clock.advance(5))
  .debug({
    label: "orders",
    onEvent(event) {
      if (event.phase === "chunk") timings.push(event.upstreamMs);
      if (event.phase === "end") timings.push(event.downstreamMs);
    },
  })
  .tap(() => clock.advance(15));

assertEq(await provide(stream.toArray(), Clock, clock).run(), ["a", "b"]);
assertEq(timings, [10, 30]);
// <<< example

// >>> example: smaller-case
const random = new TestRandom();
random.setNextValues([0.91]);
const property = forAll(Gen.int(0, 100), 10, (n) => n < 7);
const outcome = await provide(property.either(), Random, random).run();

assertEq(outcome._tag, "Left");
if (outcome._tag === "Left") {
  assertEq(outcome.left.originalValue, 91);
  assertEq(outcome.left.value, 7);
}
// <<< example
