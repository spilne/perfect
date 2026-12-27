// Synthetic downstream saturation with deterministic service time. No broker or network.
import { strict as assert } from "node:assert";
import { all, sleep, suspend, sync, TestRuntime } from "../../packages/core/src";
import { AdaptiveConcurrency } from "../../packages/core/src/connect";

for (const mode of ["fixed", "adaptive"]) {
  const runtime = TestRuntime.make({ failOnFiberLeak: true });
  const pool = new AdaptiveConcurrency({ min: 2, max: 8, targetMs: 10, samples: 16 });
  let active = 0,
    peak = 0;
  for (const capacity of [8, 3, 8]) {
    const times: number[] = [];
    const started = runtime.clock.now();
    const request = () =>
      suspend(() => {
        peak = Math.max(peak, ++active);
        const before = runtime.clock.now();
        const delay = active > capacity ? 40 : 5;
        return sleep(delay).ensuring(
          sync(() => {
            active--;
            times.push(runtime.clock.now() - before);
          }),
        );
      });
    const work = mode === "fixed" ? request : pool.wrap(request);
    for (let i = 0; i < 24; i++) await runtime.runAdvancing(all(Array.from({ length: 8 }, work)));
    assert.equal(times.length, 192);
    assert.equal(active, 0);
    assert(peak <= 8);
    if (mode === "adaptive") assert(capacity === 3 ? pool.limit <= 3 : pool.limit === 8);
    console.log({
      mode,
      capacity,
      limit: mode === "fixed" ? 8 : pool.limit,
      elapsedMs: runtime.clock.now() - started,
      slow: times.filter((t) => t > 10).length,
    });
  }
}
