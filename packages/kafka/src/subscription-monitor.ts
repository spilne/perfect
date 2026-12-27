import { withAdmin } from "./with-admin.js";
import type { GroupId, KafkaOffset, PartitionId, TopicName } from "./brands.js";
import type { KafkaClient, KafkaConsumer, KafkaConsumerSignal } from "./kafka-types.js";

export interface KafkaPartitionHealth {
  readonly partition: PartitionId;
  readonly committed: KafkaOffset | null;
  readonly end: KafkaOffset | null;
  /** Offset distance as a decimal string, including any compacted gaps. */
  readonly lag: string | null;
  readonly stalled: boolean;
  readonly stallReason: "awaiting-ack" | "commit-lag" | null;
  readonly delivered: KafkaOffset | null;
  readonly acknowledged: KafkaOffset | null;
}

export interface KafkaDiagnostic {
  readonly at: number;
  readonly kind:
    | "assigned"
    | "revoked"
    | "lost"
    | "rebalance"
    | "heartbeat-error"
    | "heartbeat-stalled"
    | "commit-failed"
    | "closing";
  readonly generation?: number;
  readonly memberId?: string;
  readonly stalledMs?: number;
  readonly partitions?: readonly PartitionId[];
  readonly heartbeatGapMs: number | null;
  readonly code?: string | number;
}

export interface KafkaHealth {
  readonly recentEvents: readonly KafkaDiagnostic[];
  readonly closed: boolean;
  readonly topic: TopicName;
  readonly group: GroupId;
  readonly partitions: readonly KafkaPartitionHealth[];
  readonly rebalances: number;
  readonly rebalanceStorm: boolean;
  readonly commits: number;
  readonly commitFailures: number;
  readonly lastCommitMs: number | null;
  readonly heartbeat: "unknown" | "ok" | "error" | "stalled";
  readonly lastHeartbeatAt: number | null;
  readonly sampleError?: unknown;
}

export interface KafkaMonitorOptions {
  readonly intervalMs?: number;
  readonly stallAfterMs?: number;
  readonly onSample: (sample: KafkaHealth) => void | Promise<void>;
}

interface Progress {
  committed?: KafkaOffset;
  pendingSince?: number;
  lagSince?: number;
  delivered?: KafkaOffset;
  acknowledged?: KafkaOffset;
}

export class SubscriptionMonitor {
  private readonly progress = new Map<PartitionId, Progress>();
  private readonly events: KafkaDiagnostic[] = [];
  private commits = 0;
  private failures = 0;
  private duration: number | null = null;
  private rebalances = 0;
  private readonly rebalanceTimes: number[] = [];
  private heartbeat: KafkaHealth["heartbeat"] = "unknown";
  private lastHeartbeatAt: number | null = null;
  private timer?: ReturnType<typeof setInterval>;
  private unsubscribe?: () => void;
  private polling = false;
  private closed = false;

  constructor(
    private readonly config: KafkaMonitorOptions & {
      topic: TopicName;
      group: GroupId;
      kafka: KafkaClient;
      consumer: KafkaConsumer;
    },
  ) {}

  record(event: Omit<KafkaDiagnostic, "at" | "heartbeatGapMs">): void {
    const at = Date.now();
    if (this.events.length === 32) this.events.shift();
    this.events.push({
      ...event,
      at,
      heartbeatGapMs: this.lastHeartbeatAt === null ? null : at - this.lastHeartbeatAt,
    });
  }

  start(): void {
    if (this.closed || this.timer !== undefined) return;
    this.unsubscribe = this.config.consumer.onSignal?.((event: KafkaConsumerSignal, details) => {
      if (event === "rebalance") {
        this.rebalances++;
        if (this.rebalanceTimes.length === 3) this.rebalanceTimes.shift();
        this.rebalanceTimes.push(Date.now());
        this.record({ ...details, kind: "rebalance" });
      } else {
        this.heartbeat = event;
        if (event === "ok") this.lastHeartbeatAt = Date.now();
        else
          this.record({
            ...details,
            kind: event === "error" ? "heartbeat-error" : "heartbeat-stalled",
          });
      }
    });
    this.timer = setInterval(() => void this.sample(), this.config.intervalMs ?? 10000);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.timer);
    this.unsubscribe?.();
    void this.report([]);
  }

  assigned(partition: PartitionId): void {
    if (!this.progress.has(partition)) this.progress.set(partition, {});
  }
  revoked(partition: PartitionId): void {
    this.progress.delete(partition);
  }
  delivered(partition: PartitionId, offset: KafkaOffset): void {
    this.assigned(partition);
    const state = this.progress.get(partition)!;
    state.delivered = offset;
    state.pendingSince ??= Date.now();
  }
  acknowledged(partition: PartitionId, offset: KafkaOffset): void {
    const state = this.progress.get(partition);
    if (!state) return;
    state.acknowledged = offset;
    state.pendingSince = state.delivered === offset ? undefined : Date.now();
  }
  commit(durationMs: number, success: boolean): void {
    this.duration = durationMs;
    if (success) this.commits++;
    else this.failures++;
  }

  async sample(clock: () => number = Date.now): Promise<void> {
    if (this.polling || this.closed) return;
    this.polling = true;
    const { kafka, topic, group, stallAfterMs = 60000 } = this.config;
    try {
      const ends = new Map<PartitionId, KafkaOffset>();
      const commits = new Map<PartitionId, KafkaOffset>();
      let sampleError: unknown;
      if (this.progress.size) {
        try {
          await withAdmin(kafka, async (admin) => {
            const offsets = await admin.fetchOffsets({ groupId: group, topics: [topic] });
            for (const p of offsets.find((t) => t.topic === topic)?.partitions ?? []) {
              if (p.offset !== "-1") commits.set(p.partition, p.offset);
            }
            for (const p of await admin.fetchTopicOffsetsByTimestamp(topic, -1))
              ends.set(p.partition, p.offset);
          });
        } catch (error) {
          sampleError = error;
        }
      }
      if (this.closed) return;
      const now = clock();
      const partitions = [...this.progress].map(([partition, state]) => {
        const committed = commits.get(partition) ?? null;
        const end = ends.get(partition) ?? null;
        const distance =
          end !== null && committed !== null ? BigInt(end) - BigInt(committed) : null;
        const lag = distance === null ? null : String(distance > 0n ? distance : 0n);
        if (lag !== null && lag !== "0") {
          if (state.committed !== committed) state.lagSince = now;
          state.lagSince ??= now;
        } else if (lag === "0") state.lagSince = undefined;
        if (committed !== null) state.committed = committed;
        const blocked =
          state.pendingSince !== undefined && now - state.pendingSince >= stallAfterMs;
        const lagging =
          lag !== null && state.lagSince !== undefined && now - state.lagSince >= stallAfterMs;
        const stallReason: KafkaPartitionHealth["stallReason"] = blocked
          ? "awaiting-ack"
          : lagging
            ? "commit-lag"
            : null;
        return {
          partition,
          committed,
          end,
          lag,
          stalled: stallReason !== null,
          stallReason,
          delivered: state.delivered ?? null,
          acknowledged: state.acknowledged ?? null,
        };
      });
      await this.report(partitions, sampleError, now);
    } finally {
      this.polling = false;
    }
  }

  private async report(
    partitions: readonly KafkaPartitionHealth[],
    sampleError?: unknown,
    now = Date.now(),
  ): Promise<void> {
    try {
      await this.config.onSample({
        closed: this.closed,
        topic: this.config.topic,
        group: this.config.group,
        partitions,
        recentEvents: this.events.slice(),
        rebalances: this.rebalances,
        rebalanceStorm:
          !this.closed &&
          this.rebalanceTimes.length === 3 &&
          this.rebalanceTimes[0]! > now - 60000 &&
          this.rebalanceTimes[2]! <= now,
        commits: this.commits,
        commitFailures: this.failures,
        lastCommitMs: this.duration,
        heartbeat: this.heartbeat,
        lastHeartbeatAt: this.lastHeartbeatAt,
        sampleError,
      });
    } catch (error) {
      console.warn("Kafka monitor callback failed", error);
    }
  }
}
