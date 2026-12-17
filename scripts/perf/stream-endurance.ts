import assert from "node:assert/strict";
import { all, sync, yieldNow } from "../../packages/core/src";
import { Stream } from "../../packages/core/src/stream";
import { retainedHeap } from "../../packages/integration/src/retained-heap";

const rounds = Number(process.env.ROUNDS ?? 500);
assert.ok(Number.isSafeInteger(rounds) && rounds > 0);
const sample = retainedHeap("concurrent stream terminals", 8);
let acquired = 0;
let released = 0;
const source = Stream.bracket(
  sync(() => ++acquired),
  () =>
    sync(() => {
      released++;
    }),
)
  .flatMap(() => Stream.range(0, 128))
  .rechunk(8)
  .buffer(16)
  .parEvalMap(4, (n) => yieldNow.map(() => n));
const program = all([source.take(3).toArray(), source.take(17).toArray(), source.toArray()]);
for (let i = -20; i < rounds; i++) {
  const result = await program.run();
  assert.deepEqual(
    result.map((items) => items.length),
    [3, 17, 128],
  );
  assert.equal(acquired, (i + 21) * 3);
  assert.equal(released, acquired);
  if (i === -1 || i % 100 === 99 || i === rounds - 1) {
    await Bun.sleep(0);
    sample();
  }
}
