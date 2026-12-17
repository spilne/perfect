// OffsetTracker — tracks completed offsets per partition for safe parallel
// commit. Reusable by any LOG-SHAPED backend (Kafka, Redis Streams, Kinesis);
// ported from promin's kafka package unchanged.
//
// Problem: if you process messages in parallel and commit out of order,
// a crash can lose uncommitted messages with lower offsets.
//
// Solution: track completion per offset, only commit the highest contiguous
// offset (the "high-water mark"). Messages after a gap are held until
// the gap is filled.
//
// Example:
//   Completed: [1, _, 3, 4, _]  → committable: 2 (only offset 1 is contiguous)
//   Completed: [1, 2, 3, 4, _]  → committable: 5 (offsets 1-4 are contiguous)
//   Completed: [1, 2, 3, 4, 5]  → committable: 6 (all done)
//
// Partitions are branded (`Partition`) — a partition id is a confusable
// identifier next to an offset of the same primitive. OFFSETS stay plain
// numbers on purpose: this class is offset arithmetic (cursor++, min
// comparisons, +1 commit positions), and a Brand<number> degrades to number
// on every operation anyway — branding would force rebrand ceremony at each
// step for no swap protection inside a single (partition, offset) pair.

import type { Partition } from "./contracts.js";

export class OffsetTracker {
  // partition → set of completed offsets
  private completed = new Map<Partition, Set<number>>();
  // partition → lowest uncommitted offset (the frontier)
  private frontier = new Map<Partition, number>();

  /**
   * Seed/lower the per-partition frontier from a delivered offset. Call once
   * per delivered record (before `complete`).
   *
   * Sets the frontier to the LOWEST offset observed for the partition. This
   * fixes two bugs that a fixed `frontier=0` causes:
   *
   *  - **Non-zero resume stall:** a group resuming from a committed offset
   *    (e.g. 5000) would never advance from 0 → commits stall forever. Seeding
   *    from the first delivered offset starts the frontier in the right place.
   *  - **Rebalance / seek rewind:** if a partition is revoked then reassigned
   *    (or seeked), the broker redelivers from the last *committed* offset,
   *    which can be BELOW our advanced frontier. Lowering to it lets commits
   *    resume — no driver rebalance callback required. A rewind starts a new
   *    generation. Stop old completions before observing a rewind.
   */
  observe(partition: Partition, offset: number): void {
    const front = this.frontier.get(partition);
    if (front === undefined || offset < front) {
      if (front !== undefined) this.completed.delete(partition);
      this.frontier.set(partition, offset);
    }
  }

  /**
   * Set the starting frontier for a partition explicitly (e.g. after commit
   * recovery). Prefer {@link observe}, which seeds automatically in delivery order.
   */
  setFrontier(partition: Partition, offset: number): void {
    this.completed.delete(partition);
    this.frontier.set(partition, offset);
  }

  complete(partition: Partition, offset: number): void {
    // Already committed (a redelivered message finishing again). Recording it
    // would leave it below the frontier forever, where the cursor never
    // looks, and pendingCount would keep growing.
    const frontier = this.frontier.get(partition);
    if (frontier !== undefined && offset < frontier) return;
    if (!this.completed.has(partition)) {
      this.completed.set(partition, new Set());
    }
    this.completed.get(partition)!.add(offset);

    // Fallback only — real callers seed via `observe()` (in delivery order)
    // BEFORE the first `complete()`, so this `0` is overridden in practice.
    if (!this.frontier.has(partition)) {
      this.frontier.set(partition, 0);
    }
  }

  /**
   * Get the highest contiguous offset that is safe to commit per partition.
   * Returns null for a partition if nothing new is committable.
   *
   * After calling this, the returned offsets are "consumed" — calling again
   * without new completions returns empty.
   */
  committable(): Map<Partition, number> {
    const result = new Map<Partition, number>();

    for (const [partition, completedSet] of this.completed) {
      let cursor = this.frontier.get(partition) ?? 0;
      let advanced = false;

      while (completedSet.has(cursor)) {
        completedSet.delete(cursor);
        cursor++;
        advanced = true;
      }

      if (advanced) {
        // Commit offset is cursor (next offset to read = one past the last completed)
        result.set(partition, cursor);
        this.frontier.set(partition, cursor);
      }
    }

    return result;
  }

  /**
   * Get pending count — how many completed offsets are waiting behind a gap.
   * Useful for monitoring: if this grows, something is stuck.
   */
  pendingCount(): number {
    let total = 0;
    for (const completedSet of this.completed.values()) {
      total += completedSet.size;
    }
    return total;
  }
}
