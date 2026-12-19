import type { Cont } from "./eff.js";
import { resolveMs, type DurationInput } from "./duration.js";
import { addFiberSupervisor, type Fiber, type FiberSnapshot } from "./fiber.js";

export interface FiberInfo extends FiberSnapshot {
  readonly id: number;
  readonly parentId: number | null;
  readonly ageMs: number;
  readonly wait: string | null;
  readonly waitMs: number;
  readonly interruptible: boolean;
  readonly scopeFinalizers: number;
  /** Time in the outermost active cleanup, excluding ordinary masked regions. */
  readonly finalizingMs: number | null;
}

export interface FiberIssue {
  readonly reason:
    | "long-wait"
    | "queue-backpressure"
    | "pool-wait"
    | "slow-finalizer"
    | "scope-growth";
  readonly fiber: FiberInfo;
}

export interface FiberDiagnosticsOptions {
  readonly waitAfter?: DurationInput;
  readonly finalizerAfter?: DurationInput;
  readonly maxScopeFinalizers?: number;
  readonly interval?: DurationInput;
  readonly onIssue?: (issue: FiberIssue) => void | Promise<void>;
}

function threshold(value: DurationInput): number {
  const ms = resolveMs(value);
  if (!Number.isFinite(ms) || ms < 0) throw new RangeError("Invalid diagnostic threshold");
  return ms;
}

let cleanups: WeakMap<Cont, number> | undefined;

/** @internal */
export function recordCleanup(frame: Cont): void {
  cleanups?.set(frame, performance.now());
}

function cleanupTime(fiber: Fiber, now: number): number | null {
  let elapsed: number | null = null;
  for (let frame = fiber.stack; frame; frame = frame.next) {
    const start = cleanups?.get(frame);
    if (start !== undefined) elapsed = now - start;
  }
  return elapsed;
}

type Wait = { label: string; since: number };
let waits: WeakMap<Fiber, Wait> | undefined;
let monitors = 0;

/** @internal */
export function recordWait(fiber: Fiber, label: string): void {
  waits?.set(fiber, { label, since: performance.now() });
}

/** Tracks fibers started after installation. Call stop() to detach and release live fibers. */
export class FiberDiagnostics {
  private readonly live = new Map<Fiber, { id: number; start: number }>();
  private next = 1;
  private detach: (() => void) | undefined;

  private readonly waitMs: number;
  private readonly finalizerMs: number;
  private readonly limit: number;
  private timer?: ReturnType<typeof setInterval>;

  private constructor(options: FiberDiagnosticsOptions) {
    this.waitMs = threshold(options.waitAfter ?? "30s");
    this.finalizerMs = threshold(options.finalizerAfter ?? "5s");
    this.limit = options.maxScopeFinalizers ?? 1000;
    if (!Number.isSafeInteger(this.limit) || this.limit < 0)
      throw new RangeError("Invalid finalizer limit");
    const interval = threshold(options.interval ?? "1s");
    if (!Number.isInteger(interval) || interval < 1 || interval > 2147483647)
      throw new RangeError("Invalid diagnostic interval");
    cleanups ??= new WeakMap();
    monitors++;
    waits ??= new WeakMap();
    this.detach = addFiberSupervisor({
      onStart: (fiber) => this.live.set(fiber, { id: this.next++, start: performance.now() }),
      onEnd: (fiber) => this.live.delete(fiber),
    });
    const report = options.onIssue;
    if (report) {
      let previous = new Set<string>();
      this.timer = setInterval(() => {
        const current = new Set<string>();
        for (const issue of this.issues()) {
          const key = issue.fiber.id + ":" + issue.reason;
          current.add(key);
          if (previous.has(key) || !this.detach) continue;
          try {
            Promise.resolve(report(issue)).catch(() => {});
          } catch {
            // A telemetry failure must not crash the application.
          }
        }
        previous = current;
      }, interval);
      this.timer.unref?.();
    }
  }

  static start(options: FiberDiagnosticsOptions = {}): FiberDiagnostics {
    return new FiberDiagnostics(options);
  }

  snapshot(): FiberInfo[] {
    const now = performance.now();
    const rows: FiberInfo[] = [];
    for (const [fiber, { id, start }] of this.live) {
      const wait = fiber.status === "suspended" ? waits?.get(fiber) : undefined;
      rows.push({
        ...fiber.snapshot(),
        id,
        parentId: fiber.parent ? (this.live.get(fiber.parent)?.id ?? null) : null,
        ageMs: now - start,
        wait: wait?.label ?? null,
        waitMs: wait ? now - wait.since : 0,
        interruptible: fiber.interruptible,
        finalizingMs: cleanupTime(fiber, now),
        scopeFinalizers: fiber.scope?.pendingFinalizers ?? 0,
      });
    }
    return rows;
  }

  /** Candidates for investigation. No fiber is interrupted automatically. */
  issues(): FiberIssue[] {
    const issues: FiberIssue[] = [];
    for (const fiber of this.snapshot()) {
      if (fiber.scopeFinalizers > this.limit) issues.push({ reason: "scope-growth", fiber });
      if (fiber.finalizingMs !== null) {
        if (fiber.finalizingMs >= this.finalizerMs)
          issues.push({ reason: "slow-finalizer", fiber });
      } else if (
        fiber.wait &&
        fiber.waitMs >= this.waitMs &&
        fiber.wait !== "sleep" &&
        fiber.wait !== "Queue.take"
      ) {
        const reason =
          fiber.wait === "Queue.offer"
            ? "queue-backpressure"
            : fiber.wait === "Pool.acquire"
              ? "pool-wait"
              : "long-wait";
        issues.push({ reason, fiber });
      }
    }
    return issues;
  }

  /** Long waits are candidates for inspection. An idle queue can be healthy. */
  waitingFor(duration: DurationInput): FiberInfo[] {
    const ms = threshold(duration);
    return this.snapshot()
      .filter((row) => row.wait !== null && row.waitMs >= ms)
      .sort((a, b) => b.waitMs - a.waitMs);
  }

  dump(): string {
    const children = new Map<number | null, FiberInfo[]>();
    for (const row of this.snapshot()) {
      const group = children.get(row.parentId);
      if (group) group.push(row);
      else children.set(row.parentId, [row]);
    }
    const lines: string[] = [];
    const stack = (children.get(null) ?? []).reverse().map((row) => ({ row, depth: 0 }));
    while (stack.length) {
      const { row, depth } = stack.pop()!;
      const reason = row.wait ? ` on ${row.wait} (${Math.floor(row.waitMs)} ms)` : "";
      const flags = (row.interrupted ? " interrupted" : "") + (row.interruptible ? "" : " masked");
      const scope = row.scopeFinalizers ? ` finalizers=${row.scopeFinalizers}` : "";
      const cleanup =
        row.finalizingMs === null ? "" : ` finalizing=${Math.floor(row.finalizingMs)}ms`;
      lines.push(
        `${"  ".repeat(depth)}#${row.id} ${row.status}${reason}${flags}${scope}${cleanup}`,
      );
      const nested = children.get(row.id);
      if (nested)
        for (const child of nested.reverse()) stack.push({ row: child, depth: depth + 1 });
    }
    return lines.join("\n");
  }

  stop(): void {
    if (!this.detach) return;
    clearInterval(this.timer);
    this.detach();
    this.detach = undefined;
    this.live.clear();
    if (--monitors === 0) {
      waits = undefined;
      cleanups = undefined;
    }
  }

  [Symbol.dispose](): void {
    this.stop();
  }
}
