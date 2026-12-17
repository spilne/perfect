import type { KafkaHealth } from "@spilne/perfect-kafka";

export function soakRounds() {
  const rounds = Number(process.env.KAFKA_SOAK_ROUNDS ?? 0);
  if (!Number.isSafeInteger(rounds) || rounds < 0)
    throw new RangeError("Invalid KAFKA_SOAK_ROUNDS");
  return rounds;
}

/** Keep the observer bounded so it doesn't introduce a heap growth trend. */
export class SoakStats {
  private readonly start = performance.now();
  private readonly initial = process.memoryUsage().heapUsed;
  private peak = this.initial;
  private maxLag = 0n;
  private assigned = false;
  private commits = 0;
  private rebalances = 0;
  private replays = 0;
  private readonly progress = new Map<number, { commits: number; rebalances: number }>();

  observe(worker: number, sample: KafkaHealth) {
    const prev = this.progress.get(worker);
    this.commits += sample.commits - (prev?.commits ?? 0);
    this.rebalances += sample.rebalances - (prev?.rebalances ?? 0);
    if (sample.closed) this.progress.delete(worker);
    else this.progress.set(worker, { commits: sample.commits, rebalances: sample.rebalances });
    this.assigned ||= sample.recentEvents.some((event) => event.kind === "assigned");
    for (const p of sample.partitions)
      if (p.lag !== null && BigInt(p.lag) > this.maxLag) this.maxLag = BigInt(p.lag);
    this.peak = Math.max(this.peak, process.memoryUsage().heapUsed);
  }

  record(seen: RecordHistory, value: number) {
    if (seen.has(value)) this.replays++;
    seen.add(value);
  }

  report() {
    return {
      elapsedMs: Math.round(performance.now() - this.start),
      heapDelta: process.memoryUsage().heapUsed - this.initial,
      peakHeap: this.peak,
      maxLag: this.maxLag.toString(),
      assigned: this.assigned,
      commits: this.commits,
      rebalances: this.rebalances,
      replays: this.replays,
    };
  }
}

// Reserve the record history before measuring retained memory. Keeping a growing
// Set and every completed worker makes a healthy process look like it leaks.
export class RecordHistory {
  private readonly seen: Uint8Array;
  size = 0;

  constructor(limit: number) {
    this.seen = new Uint8Array(limit);
  }

  has(id: number) {
    return this.seen[id] === 1;
  }

  add(id: number) {
    if (!Number.isInteger(id) || id < 0 || id >= this.seen.length)
      throw new RangeError("Unexpected record " + id);
    if (!this.has(id)) this.size++;
    this.seen[id] = 1;
  }
}
