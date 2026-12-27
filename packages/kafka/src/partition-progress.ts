import { KafkaOffset } from "./brands.js";

// A compacted log may deliver 10, 15, 20. Completing 20 links 15 → 20,
// but cannot advance the cursor until the handler for 15 also succeeds.
export class PartitionProgress {
  private readonly waiting = new Map<bigint, bigint>();
  private dirty = false;
  private next: bigint;

  constructor(readonly start: bigint) {
    this.next = start;
  }

  complete(offset: bigint, previous: bigint | null | undefined): void {
    if (offset < this.next) return;
    // Plain envelopes lack delivery metadata. Require numeric adjacency
    // for those rather than inferring a gap from completion order.
    const from = previous === null ? this.start : previous === undefined ? offset : previous + 1n;
    if (from !== this.next) {
      if (from > this.next) this.waiting.set(from, offset);
      return;
    }
    this.next = offset + 1n;
    this.dirty = true;
    for (
      let queued = this.waiting.get(this.next);
      queued !== undefined;
      queued = this.waiting.get(this.next)
    ) {
      this.waiting.delete(this.next);
      this.next = queued + 1n;
    }
  }

  take(): KafkaOffset | undefined {
    if (!this.dirty) return;
    this.dirty = false;
    return KafkaOffset(String(this.next));
  }
}
