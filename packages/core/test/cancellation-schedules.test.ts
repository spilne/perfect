import { expect, test } from "bun:test";
import { Cause, Semaphore, Stream, runFiber, runSync, sync, yieldNow } from "../src";
import { exploreSchedules } from "./step-scheduler";

test("cancelling a terminal never releases its sibling's resource", () => {
  const outcomes = new Set<string>();
  const paths = exploreSchedules((scheduler) => {
    let issued = 0;
    const live = new Set<number>();
    const source = Stream.bracket(
      sync(() => {
        live.add(++issued);
        return issued;
      }),
      (id) =>
        yieldNow.map(() => {
          expect(live.delete(id)).toBe(true);
        }),
    ).evalMap((id) =>
      yieldNow.map(() => {
        expect(live.has(id)).toBe(true);
        return id;
      }),
    );
    const terminal = source.toArray();
    const first = runFiber(terminal, scheduler);
    const sibling = runFiber(terminal, scheduler);
    scheduler.schedule(() => first.interrupt());
    scheduler.flush();
    if (!sibling.result?.ok || !first.result) throw new Error("Missing terminal result");
    expect(sibling.result.value).toHaveLength(1);
    if (first.result.ok) {
      expect(first.result.value).toHaveLength(1);
      expect(first.result.value).not.toEqual(sibling.result.value);
      outcomes.add("completed");
    } else {
      expect(Cause.isInterruptedOnly(first.result.cause)).toBe(true);
      outcomes.add(issued === 1 ? "before acquisition" : "after acquisition");
    }
    expect(live.size).toBe(0);
  });
  expect(paths).toBeGreaterThan(3);
  expect(outcomes).toEqual(new Set(["before acquisition", "after acquisition", "completed"]));
});

test("permit ownership survives cancellation before and after handoff", () => {
  const outcomes = new Set<string>();
  const paths = exploreSchedules((scheduler) => {
    const permit = runSync(Semaphore.make(1));
    runSync(permit.acquire());
    let active = 0;
    const work = permit.withPermit(
      sync(() => {
        expect(++active).toBe(1);
      })
        .flatMap(() => yieldNow)
        .ensuring(
          sync(() => {
            active--;
          }),
        ),
    );
    const first = runFiber(work, scheduler);
    const second = runFiber(work, scheduler);
    scheduler.schedule(() => first.interrupt());
    scheduler.schedule(() => runSync(permit.release()));
    scheduler.flush();
    expect(second.result?.ok).toBe(true);
    if (!first.result) throw new Error("First waiter did not settle");
    if (first.result.ok) outcomes.add("completed");
    else {
      expect(Cause.isInterruptedOnly(first.result.cause)).toBe(true);
      outcomes.add("interrupted");
    }
    expect(active).toBe(0);
    expect(runSync(permit.available)).toBe(1);
  });
  expect(paths).toBeGreaterThan(4);
  expect(outcomes.size).toBe(2);
});
