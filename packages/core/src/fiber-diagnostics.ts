import { addFiberSupervisor, type Fiber, type FiberSnapshot } from "./fiber.js";

export interface FiberInfo extends FiberSnapshot {
  readonly id: number;
  readonly parentId: number | null;
  readonly ageMs: number;
  readonly wait: string | null;
  readonly waitMs: number;
  readonly interruptible: boolean;
  readonly scopeFinalizers: number;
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

  private constructor() {
    monitors++;
    waits ??= new WeakMap();
    this.detach = addFiberSupervisor({
      onStart: (fiber) => this.live.set(fiber, { id: this.next++, start: performance.now() }),
      onEnd: (fiber) => this.live.delete(fiber),
    });
  }

  static start(): FiberDiagnostics {
    return new FiberDiagnostics();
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
        scopeFinalizers: fiber.scope?.pendingFinalizers ?? 0,
      });
    }
    return rows;
  }

  /** Long waits are candidates for inspection. An idle queue can be healthy. */
  waitingFor(ms: number): FiberInfo[] {
    if (!Number.isFinite(ms) || ms < 0) throw new RangeError("Invalid wait threshold");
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
      lines.push(`${"  ".repeat(depth)}#${row.id} ${row.status}${reason}${flags}${scope}`);
      const nested = children.get(row.id);
      if (nested)
        for (const child of nested.reverse()) stack.push({ row: child, depth: depth + 1 });
    }
    return lines.join("\n");
  }

  stop(): void {
    if (!this.detach) return;
    this.detach();
    this.detach = undefined;
    this.live.clear();
    if (--monitors === 0) waits = undefined;
  }

  [Symbol.dispose](): void {
    this.stop();
  }
}
