import { suspend, sync } from "../constructors.js";
import { Cause } from "../cause.js";
import type { Eff } from "../eff.js";

export interface WorkerHealth {
  readonly closed: boolean;
  readonly inFlight: number;
  /** Time with every handler slot occupied and no completion. */
  readonly saturatedMs?: number;
  readonly handled: number;
  readonly handlerFailures: number;
  readonly ackFailures: number;
  readonly lastHandlerMs: number | null;
  readonly handledPerSecond: number;
  readonly backlog: number | null;
  readonly oldestAgeMs: number | null;
  readonly sampleError?: unknown;
}

export interface WorkerMonitorOptions<H extends WorkerHealth = WorkerHealth> {
  readonly intervalMs?: number;
  readonly onSample: (sample: H) => void | Promise<void>;
}

export class WorkerStats {
  private readonly start = performance.now();
  private fullSince?: number;

  constructor(private readonly concurrency = Infinity) {}
  private inFlight = 0;
  private handled = 0;
  private failures = 0;
  private duration: number | null = null;
  ackFailures = 0;

  track<A, S>(work: () => Eff<A, S>): Eff<A, S> {
    return suspend(() => {
      const start = performance.now();
      if (++this.inFlight === this.concurrency) this.fullSince = start;
      return suspend(work).onExit((exit) =>
        sync(() => {
          if (--this.inFlight < this.concurrency) this.fullSince = undefined;
          this.duration = performance.now() - start;
          if (exit._tag === "Success") this.handled++;
          else if (!Cause.isInterruptedOnly(exit.cause)) this.failures++;
        }),
      );
    });
  }

  snapshot(closed: boolean, now = performance.now()): WorkerHealth {
    return {
      closed,
      inFlight: this.inFlight,
      saturatedMs: closed || this.fullSince === undefined ? 0 : Math.max(0, now - this.fullSince),
      handled: this.handled,
      handlerFailures: this.failures,
      ackFailures: this.ackFailures,
      lastHandlerMs: this.duration,
      handledPerSecond: (this.handled * 1000) / Math.max(1, now - this.start),
      backlog: null,
      oldestAgeMs: null,
    };
  }
}

export type QueueDepth = Pick<WorkerHealth, "backlog" | "oldestAgeMs">;

export function observeQueue(
  stats: WorkerStats,
  options: WorkerMonitorOptions,
  depth?: () => Promise<QueueDepth>,
) {
  let sampling = false;
  let closed = false;
  let latest: Partial<QueueDepth> = {};
  async function report(sample: WorkerHealth) {
    try {
      await options.onSample(sample);
    } catch (error) {
      console.warn("Queue monitor callback failed", error);
    }
  }
  async function sample() {
    if (sampling || closed) return;
    sampling = true;
    let sampleError: unknown;
    try {
      if (depth) latest = await depth();
    } catch (error) {
      latest = {};
      sampleError = error;
    }
    if (!closed) await report({ ...stats.snapshot(false), ...latest, sampleError });
    sampling = false;
  }
  const timer = setInterval(() => void sample(), options.intervalMs ?? 10000);
  return () => {
    closed = true;
    clearInterval(timer);
    void report({ ...stats.snapshot(true), ...latest });
  };
}
