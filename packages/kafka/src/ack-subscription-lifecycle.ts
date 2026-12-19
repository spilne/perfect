import type {
  Partition,
  PartitionAssignment,
  PartitionLifecycle,
} from "@spilne/perfect-core/connect";
import type { SubscriptionMonitor } from "./subscription-monitor.js";
import { KafkaError } from "./kafka-error.js";
import { PartitionProgress } from "./partition-progress.js";
import type { KafkaOffset, TopicName } from "./brands.js";
import type { KafkaConsumer, KafkaOffsetCommit } from "./kafka-types.js";

function generationRejected(error: unknown): boolean {
  if (!(error instanceof Error) || !("code" in error)) return false;
  if (error.code === "PLT_KFK_PROTOCOL" && "apiId" in error)
    return error.apiId === "ILLEGAL_GENERATION" || error.apiId === "UNKNOWN_MEMBER_ID";
  return (
    "type" in error &&
    ((error.code === 22 && error.type === "ILLEGAL_GENERATION") ||
      (error.code === 25 && error.type === "UNKNOWN_MEMBER_ID"))
  );
}

interface SubscriptionOptions {
  readonly consumer: KafkaConsumer;
  readonly topic: TopicName;
  readonly monitor?: SubscriptionMonitor;
  readonly autoCommit: boolean;
}

export class AckSubscriptionLifecycle {
  // Ordered delivery, not integer adjacency, defines the safe prefix on
  // compacted topics. Old ack closures retain only a detached generation.
  private readonly deliveries = new Map<
    Partition,
    {
      progress: PartitionProgress;
      last: KafkaOffset | null;
    }
  >();
  stopped = false;
  private fenced = false;
  private commitTimer: ReturnType<typeof setInterval> | undefined;
  private flushPromise: Promise<void> | null = null;
  private closePromise: Promise<void> | null = null;
  private pendingCommit: KafkaOffsetCommit[] | null = null;
  private lifecycle: PartitionLifecycle | undefined;
  private readonly revoking = new Set<Partition>();
  private readonly activePartitions = new Set<Partition>();
  private activeGeneration: number | undefined;
  private transition: Promise<void> = Promise.resolve();
  private changing = 0;
  private readonly removeAssigned: (() => void) | undefined;
  private readonly removeRevoked: (() => void) | undefined;

  constructor(private readonly options: SubscriptionOptions) {
    this.removeAssigned = options.consumer.onPartitionsAssigned?.((assignment) =>
      this.coordinate(async () => {
        for (const partition of assignment.partitions) {
          this.activePartitions.add(partition);
          options.monitor?.assigned(partition);
        }
        options.monitor?.record({
          kind: "assigned",
          generation: assignment.generation,
          partitions: assignment.partitions,
        });
        this.activeGeneration = assignment.generation;
        await this.lifecycle?.assigned({
          partitions: assignment.partitions,
          generation: assignment.generation,
        });
      }),
    );
    this.removeRevoked = options.consumer.onPartitionsRevoked?.((assignment) =>
      this.coordinate(() => this.revoke(assignment)),
    );
  }

  private coordinate(change: () => Promise<void>): Promise<void> {
    if (this.stopped) return Promise.resolve();
    this.changing++;
    const next = this.transition
      .then(async () => {
        // A failed flush is reported by its caller. Ownership must still
        // change so that a failed batch cannot cross generations.
        await this.flushPromise?.catch(() => {});
        await change();
      })
      .finally(() => this.changing--);
    this.transition = next.catch(() => {});
    return next;
  }

  setPartitionLifecycle(lifecycle: PartitionLifecycle): void {
    this.lifecycle = lifecycle;
  }

  startCommitTimer(params: { intervalMs: number; onFailure: (cause: unknown) => void }): void {
    if (!this.options.autoCommit || this.stopped) return;
    this.commitTimer = setInterval(() => {
      if (!this.changing && !this.flushPromise) void this.flushCommits().catch(params.onFailure);
    }, params.intervalMs);
  }

  deliver(partition: Partition, offset: KafkaOffset) {
    let records = this.deliveries.get(partition);
    if (!records) {
      records = { progress: new PartitionProgress(BigInt(offset)), last: null };
      this.deliveries.set(partition, records);
    }
    this.options.monitor?.delivered(partition, offset);
    const previousOffset = records.last;
    records.last = offset;
    return {
      previousOffset,
      isCurrent: () =>
        !this.stopped &&
        !this.fenced &&
        !this.revoking.has(partition) &&
        this.deliveries.get(partition) === records,
      acknowledge: () => {
        if (this.options.monitor && this.deliveries.get(partition) === records)
          this.options.monitor.acknowledged(partition, offset);
        if (this.options.autoCommit)
          records.progress.complete(
            BigInt(offset),
            previousOffset === null ? null : BigInt(previousOffset),
          );
      },
    };
  }

  private takeOffsets(): KafkaOffsetCommit[] {
    const offsets: KafkaOffsetCommit[] = [];
    for (const [partition, { progress }] of this.deliveries) {
      const offset = progress.take();
      if (offset !== undefined) offsets.push({ topic: this.options.topic, partition, offset });
    }
    return offsets;
  }

  flushCommits(): Promise<void> {
    if (!this.options.autoCommit || this.fenced) return Promise.resolve();
    if (this.flushPromise) return this.flushPromise;
    this.flushPromise = (async () => {
      // Keep a failed request intact for retry. Drain again after an
      // in-flight request when closing or revoking a partition.
      const offsets = this.pendingCommit ?? this.takeOffsets();
      if (!offsets.length) return;
      this.pendingCommit = offsets;
      const started = this.options.monitor && performance.now();
      try {
        await this.options.consumer.commitOffsets(offsets);
        this.pendingCommit = null;
      } catch (error) {
        const code = error && typeof error === "object" && "code" in error ? error.code : undefined;
        this.options.monitor?.record({
          kind: "commit-failed",
          generation: this.activeGeneration,
          partitions: offsets.map((row) => row.partition),
          code: typeof code === "string" || typeof code === "number" ? code : undefined,
        });
        // The broker rejected our membership. A later close must never
        // submit this generation's offsets using a newly acquired identity.
        const errors: unknown[] =
          error instanceof AggregateError && code === "PLT_KFK_RESPONSE" ? error.errors : [error];
        if (errors.some(generationRejected)) {
          this.fenced = true;
          this.pendingCommit = null;
          this.deliveries.clear();
          this.options.monitor?.record({
            kind: "lost",
            generation: this.activeGeneration,
            partitions: [...this.activePartitions],
          });
          if (errors.every(generationRejected))
            throw new KafkaError({
              topic: this.options.topic,
              operation: "topic.commit.fenced",
              cause: error,
            });
        }
        throw error;
      } finally {
        if (started !== undefined)
          this.options.monitor?.commit(
            performance.now() - started,
            !this.fenced && this.pendingCommit === null,
          );
      }
    })().finally(() => {
      this.flushPromise = null;
    });
    return this.flushPromise;
  }

  private async drainCommits(): Promise<void> {
    if (this.flushPromise) await this.flushPromise;
    if (this.pendingCommit) await this.flushCommits();
    await this.flushCommits();
  }

  private async revoke(
    assignment: PartitionAssignment & { readonly lost?: boolean },
  ): Promise<void> {
    this.options.monitor?.record({
      kind: this.stopped ? "closing" : assignment.lost ? "lost" : "revoked",
      generation: assignment.generation,
      partitions: assignment.partitions,
    });
    for (const partition of assignment.partitions) this.revoking.add(partition);
    if (assignment.lost) {
      for (const partition of assignment.partitions) this.deliveries.delete(partition);
    }
    try {
      await this.lifecycle?.revoking({
        partitions: assignment.partitions,
        generation: assignment.generation,
      });
      if (!assignment.lost) await this.drainCommits();
    } finally {
      // A failed broker request may still be pending. Never retry old
      // ownership's offsets once a partition has been returned.
      if (this.pendingCommit) {
        const retained = this.pendingCommit.filter(
          ({ partition }) => !assignment.partitions.includes(partition),
        );
        this.pendingCommit = retained.length ? retained : null;
      }
      for (const partition of assignment.partitions) {
        this.options.monitor?.revoked(partition);
        this.activePartitions.delete(partition);
        this.deliveries.delete(partition);
        this.revoking.delete(partition);
      }
    }
  }

  close(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.stopped = true;
    if (this.commitTimer) clearInterval(this.commitTimer);
    this.closePromise = (async () => {
      let failure: unknown;
      try {
        await this.transition;
        if (this.activePartitions.size > 0) {
          await this.revoke({
            partitions: [...this.activePartitions],
            generation: this.activeGeneration,
          });
        } else {
          await this.drainCommits();
        }
      } catch (cause) {
        failure = cause;
      }
      this.options.monitor?.close();
      this.removeAssigned?.();
      this.removeRevoked?.();
      try {
        await this.options.consumer.disconnect();
      } catch (cause) {
        if (failure === undefined) failure = cause;
        else if (this.fenced)
          failure = new AggregateError([failure, cause], "Commit fenced and disconnect failed");
      }
      if (failure !== undefined) throw failure;
    })();
    return this.closePromise;
  }
}
