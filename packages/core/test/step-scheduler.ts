import type { Scheduler } from "../src/scheduler";

export class StepScheduler implements Scheduler {
  readonly queue: Array<() => void> = [];
  constructor(private readonly choose?: (width: number) => number) {}

  schedule(task: () => void): void {
    this.queue.push(task);
  }

  step(): void {
    const index = this.choose && this.queue.length > 1 ? this.choose(this.queue.length) : 0;
    if (index === 0) this.queue.shift()?.();
    else this.queue.splice(index, 1)[0]!();
  }

  flush(): void {
    let steps = 0;
    while (this.queue.length > 0) {
      if (++steps > 5_000_000) throw new Error("scheduler livelock");
      this.step();
    }
  }

  shutdown(): void {
    this.queue.length = 0;
  }
}

// Replay from scratch. At each new choice, queue every sibling prefix exactly
// once. Only use this for small finite programs without native async work.
export function exploreSchedules(scenario: (scheduler: StepScheduler) => void) {
  const pending: number[][] = [[]];
  let runs = 0;
  while (pending.length) {
    if (++runs > 10000) throw new Error("Schedule search exceeded 10000 paths");
    const prefix = pending.pop()!;
    const path: number[] = [];
    const scheduler = new StepScheduler((width) => {
      if (path.length >= 32) throw new Error("Schedule search exceeded 32 choices");
      const index = prefix[path.length] ?? 0;
      if (index >= width) throw new Error("Non-deterministic replay");
      if (path.length >= prefix.length)
        for (let i = width - 1; i > 0; i--) pending.push([...path, i]);
      path.push(index);
      return index;
    });
    try {
      scenario(scheduler);
      if (scheduler.queue.length || path.length < prefix.length)
        throw new Error("Incomplete schedule");
    } catch (cause) {
      throw new Error("Failed ready queue positions [" + path.join(",") + "]", { cause });
    }
  }
  return runs;
}
