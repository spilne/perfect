import { test } from "bun:test";
import { Gen, forAll, runSync } from "@spilne/perfect-core";
import { PartitionProgress } from "../src/partition-progress";

test("compacted Kafka offsets advance only across the completed delivery prefix", () => {
  const cases = Gen.object({
    gaps: Gen.array(Gen.int(1, 100), { length: 12 }),
    order: Gen.array(Gen.int(0, 12), { length: 32 }),
  });
  runSync(
    forAll(
      cases,
      500,
      ({ gaps, order }) => {
        let offset = 2n ** 54n;
        const offsets = gaps.map((gap) => (offset += BigInt(gap)));
        const progress = new PartitionProgress(offsets[0]!);
        const finished = new Set<number>();
        let next = 0;
        for (const index of [...order, ...offsets.keys()]) {
          progress.complete(offsets[index]!, offsets[index - 1] ?? null);
          finished.add(index);
          const old = next;
          while (finished.has(next)) next++;
          const expected = next === old ? undefined : String(offsets[next - 1]! + 1n);
          if (progress.take() !== expected || progress.take() !== undefined) return false;
        }
        return next === offsets.length;
      },
      { seed: 8181 },
    ).orDie(),
  );
});
