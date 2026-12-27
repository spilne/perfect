import { bench, group, run } from "mitata";
import { all, allSettled, forEachPar, forEachParDiscard, runSync, succeed } from "../src";

const tasks = Array.from({ length: 100 }, (_, i) => succeed(i));
const settled = allSettled(tasks);
const wrapped = all(tasks.map((task) => task.exit()));

group("100 literal successes", () => {
  bench("allSettled", () => runSync(settled));
  bench("all with individual exits", () => runSync(wrapped));
});

const ids = Array.from({ length: 100_000 }, (_, i) => i);
const options = { concurrency: 8 };
const collected = forEachPar(ids, succeed, options).asVoid();
const discarded = forEachParDiscard(ids, succeed, options);

// Both modes share the interpreter loop. Warm both branches before timing either.
for (let i = 0; i < 50; i++) {
  runSync(collected);
  runSync(discarded);
}

group("100,000 results unused", () => {
  bench("forEachPar + asVoid", () => runSync(collected));
  bench("forEachParDiscard", () => runSync(discarded));
});

await run();
