import assert from "node:assert/strict";
import { createHistogram } from "node:perf_hooks";
import type { KafkaRecordMetadata } from "@spilne/perfect-kafka";

export const batchSize = 100;

// Records are striped across partitions. A per-partition cursor proves order
// and coverage without retaining each payload or each latency observation.
export class ClusterProgress {
  private readonly cursors: number[];
  private readonly latencies = createHistogram();
  private readonly partitionLatency;
  private finished = 0;
  private peakPending = 0;
  private replays = 0;
  processed = 0;

  constructor(private readonly partitions: number) {
    this.cursors = Array.from({ length: partitions }, () => 0);
    this.partitionLatency = this.cursors.map(() => createHistogram());
  }

  record(value: number, { partition, offset }: KafkaRecordMetadata, sent?: Float64Array) {
    const sequence = Math.floor(value / this.partitions);
    assert.equal(partition, value % this.partitions);
    assert.equal(offset, String(sequence));
    const next = this.cursors[partition]!;
    if (sequence < next) {
      this.replays++;
      return;
    }
    assert.equal(sequence, next, "Out-of-order record on partition " + partition);
    this.cursors[partition] = next + 1;
    this.processed++;
    if (!sent) return;
    this.finished = performance.now();
    const batch = Math.floor(value / batchSize) - 1;
    const micros = Math.max(1, Math.round((this.finished - sent[batch]!) * 1000));
    this.latencies.record(micros);
    this.partitionLatency[partition]!.record(micros);
  }

  sample(published: number, limit: number) {
    this.peakPending = Math.max(this.peakPending, published - this.processed);
    assert.ok(this.peakPending < limit + batchSize, "Publisher exceeded its pending window");
  }

  verify(published: number, offsets: readonly { partition: number; offset: string }[]) {
    assert.equal(this.processed, published);
    assert.equal(offsets.length, this.partitions);
    for (const [id, next] of this.cursors.entries()) {
      assert.equal(next, published / this.partitions);
      assert.equal(
        offsets.find((p) => p.partition === id)?.offset,
        String(next),
        "Commit on partition " + id,
      );
    }
  }

  report(started: number, records: number) {
    assert.equal(this.latencies.count, records);
    const ms = (n: number) => this.latencies.percentile(n) / 1000;
    return {
      records,
      recordsPerSecond: Math.round((records * 1000) / (this.finished - started)),
      p50Ms: ms(50),
      p99Ms: ms(99),
      partitionP99Ms: this.partitionLatency.map((h) => h.percentile(99) / 1000),
      peakPending: this.peakPending,
      replays: this.replays,
    };
  }
}
