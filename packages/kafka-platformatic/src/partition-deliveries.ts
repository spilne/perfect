interface Cursor {
  readonly acquired: number;
  last?: bigint;
}

/** One classic group subscription. A cursor survives only continuous ownership. */
export class PartitionDeliveries {
  private cursors = new Map<number, Cursor>();

  assign(partitions: readonly number[], generation: number) {
    const next = new Map<number, Cursor>();
    for (const partition of partitions) {
      next.set(partition, this.cursors.get(partition) ?? { acquired: generation });
    }
    this.cursors = next;
  }

  accept(partition: number, offset: bigint, fetchedIn: number | undefined) {
    const cursor = this.cursors.get(partition);
    if (!cursor || (fetchedIn !== undefined && fetchedIn < cursor.acquired)) return false;
    // A classic join refreshes fetch offsets from the broker without clearing
    // the native readable buffer. Both copies can reach the same iterator.
    if (cursor.last !== undefined && offset <= cursor.last) return false;
    cursor.last = offset;
    return true;
  }
}
