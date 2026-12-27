import { strict as assert } from "node:assert";
import { getEventListeners } from "node:events";
import { all, async, Semaphore, succeed, sync } from "../../packages/core/src";
import { TestQueue } from "../../packages/core/src/connect";

const rounds = Number(process.env.ROUNDS ?? 100);
assert(Number.isSafeInteger(rounds) && rounds > 0);
const stop = new AbortController();
const permits = await Semaphore.make(4).run();
let released = 0,
  baseline = 0;
for (let i = 0; i <= rounds; i++) {
  const queue = new TestQueue(Array.from({ length: 128 }, (_, index) => index));
  const program = queue
    .worker({ concurrency: 8 })
    .drainOn(stop.signal, 5000)
    .handle(() =>
      permits.withPermit(
        succeed(1).ensuring(
          sync(() => {
            released++;
          }),
        ),
      ),
    );
  await program.orDie().run();
  assert.equal(queue.pending.length, 0);
  assert.equal(getEventListeners(stop.signal, "abort").length, 0);
  const cancel = new AbortController();
  let started = 0;
  const waiting = async<void>(() => {
    if (++started === 4) queueMicrotask(() => cancel.abort());
    return () => {
      released++;
    };
  });
  const exit = await all(Array.from({ length: 32 }, () => permits.withPermit(waiting))).runExit({
    signal: cancel.signal,
  });
  assert.equal(exit._tag, "Failure");
  assert.equal(started, 4);
  assert.equal(await permits.available.run(), 4);
  assert.equal(released, (i + 1) * 132);
  if (i === 0 || i === rounds) {
    await Bun.sleep(0);
    Bun.gc(true);
    const heap = process.memoryUsage().heapUsed;
    if (!i) baseline = heap;
    else {
      console.log({ rounds, released, retainedKiB: Math.round((heap - baseline) / 1024) });
      assert(heap - baseline < 8 * 1024 * 1024);
    }
  }
}
