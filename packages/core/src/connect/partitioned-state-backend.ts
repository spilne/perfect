import {
  LeaseEpoch,
  type Partition,
  type SourceRecordId,
  type StageId,
  type StateCheckpointId,
  type TopologyId,
  type TopologyInstanceId,
} from "./contracts.js";

export interface StatePartitionScope {
  readonly topologyId: TopologyId;
  readonly stageId: StageId;
  readonly partition: Partition;
}

export interface StatePartitionLease {
  readonly scope: StatePartitionScope;
  readonly ownerId: TopologyInstanceId;
  readonly epoch: LeaseEpoch;
  readonly expiresAt: number;
}

export type StateMutation<V> =
  | { readonly type: "put"; readonly key: string; readonly value: V }
  | { readonly type: "delete"; readonly key: string };

export interface PartitionStateCommit<V> {
  readonly lease: StatePartitionLease;
  readonly mutations: readonly StateMutation<V>[];
  /** The source record this commit finishes. */
  readonly sourceId?: SourceRecordId;
  /**
   * More source records this commit finishes, when one commit saves a batch
   * of records. If any of them (or `sourceId`) was already processed, the
   * commit changes nothing and returns "duplicate".
   */
  readonly sourceIds?: readonly SourceRecordId[];
  readonly sourceOffset?: string;
  readonly checkpointId?: StateCheckpointId;
}

/** Every source record id a commit finishes: `sourceId` and `sourceIds`. */
export function committedSourceIds(commit: PartitionStateCommit<unknown>): SourceRecordId[] {
  const ids = commit.sourceIds ? [...commit.sourceIds] : [];
  if (commit.sourceId !== undefined) ids.unshift(commit.sourceId);
  return ids;
}

export type PartitionCommitResult = "committed" | "duplicate" | "fenced";

export interface PartitionStateSnapshot<V> {
  readonly values: ReadonlyMap<string, V>;
  readonly sourceOffset?: string;
  readonly checkpointId?: StateCheckpointId;
}

export interface PartitionedStateBackend<V = unknown> {
  acquire(params: {
    scope: StatePartitionScope;
    ownerId: TopologyInstanceId;
    leaseMs: number;
  }): Promise<StatePartitionLease | undefined>;

  renew(params: {
    lease: StatePartitionLease;
    leaseMs: number;
  }): Promise<StatePartitionLease | undefined>;

  load(lease: StatePartitionLease): Promise<PartitionStateSnapshot<V> | undefined>;

  isProcessed(params: { lease: StatePartitionLease; sourceId: SourceRecordId }): Promise<boolean>;

  commit(commit: PartitionStateCommit<V>): Promise<PartitionCommitResult>;

  release(lease: StatePartitionLease): Promise<boolean>;
}

export interface TransactionalPartitionedStateBackend<
  V = unknown,
  Transaction = unknown,
> extends PartitionedStateBackend<V> {
  readonly transactionDomain: object;

  transaction<A>(work: (transaction: Transaction) => Promise<A>): Promise<A>;

  commitInTransaction(
    transaction: Transaction,
    commit: PartitionStateCommit<V>,
  ): Promise<PartitionCommitResult>;
}

export function isTransactionalPartitionedStateBackend<V = unknown, Transaction = unknown>(
  backend: PartitionedStateBackend<V>,
): backend is TransactionalPartitionedStateBackend<V, Transaction> {
  return (
    "transactionDomain" in backend &&
    typeof backend.transactionDomain === "object" &&
    backend.transactionDomain !== null &&
    "transaction" in backend &&
    typeof backend.transaction === "function" &&
    "commitInTransaction" in backend &&
    typeof backend.commitInTransaction === "function"
  );
}

interface InMemoryPartition<V> {
  ownerId?: TopologyInstanceId;
  epoch: number;
  expiresAt: number;
  values: Map<string, V>;
  // Source records already committed, with the time they were committed.
  // A Map keeps insertion order, so the oldest come first.
  processed: Map<SourceRecordId, number>;
  sourceOffset?: string;
  checkpointId?: StateCheckpointId;
}

export interface InMemoryPartitionedStateOptions {
  /**
   * Forget processed source records after this many ms, like the Postgres and
   * Redis backends. Without it every source record id is kept forever, so a
   * long-running topology's memory keeps growing. Duplicates older than this
   * are no longer detected.
   */
  readonly processedRetentionMs?: number;
}

/**
 * Partitioned state kept in this process. Values are copied when they are
 * committed and when they are loaded, like a real store that saves them as
 * bytes. Without the copies, a caller that kept changing an object after
 * committing it would change the "saved" state too, and a restart would
 * see changes that were never committed.
 */
export class InMemoryPartitionedState<V = unknown> implements PartitionedStateBackend<V> {
  private readonly partitions = new Map<string, InMemoryPartition<V>>();
  private readonly processedRetentionMs?: number;

  constructor(options: InMemoryPartitionedStateOptions = {}) {
    const retention = options.processedRetentionMs;
    if (retention !== undefined && (!Number.isSafeInteger(retention) || retention < 1)) {
      throw new RangeError(
        `processedRetentionMs must be a positive safe integer, got ${retention}`,
      );
    }
    this.processedRetentionMs = retention;
  }

  async acquire(params: {
    scope: StatePartitionScope;
    ownerId: TopologyInstanceId;
    leaseMs: number;
  }): Promise<StatePartitionLease | undefined> {
    validateLeaseMs(params.leaseMs);
    const key = scopeKey(params.scope);
    const now = Date.now();
    const current = this.partitions.get(key) ?? {
      epoch: 0,
      expiresAt: 0,
      values: new Map<string, V>(),
      processed: new Map<SourceRecordId, number>(),
    };

    if (current.ownerId === params.ownerId && current.expiresAt > now) {
      current.expiresAt = now + params.leaseMs;
    } else {
      if (current.ownerId !== undefined && current.expiresAt > now) return undefined;
      current.ownerId = params.ownerId;
      current.epoch += 1;
      current.expiresAt = now + params.leaseMs;
    }

    this.partitions.set(key, current);
    return leaseOf(params.scope, current);
  }

  async renew(params: {
    lease: StatePartitionLease;
    leaseMs: number;
  }): Promise<StatePartitionLease | undefined> {
    validateLeaseMs(params.leaseMs);
    const current = this.partitions.get(scopeKey(params.lease.scope));
    if (!current || !owns(current, params.lease)) return undefined;
    current.expiresAt = Date.now() + params.leaseMs;
    return leaseOf(params.lease.scope, current);
  }

  async load(lease: StatePartitionLease): Promise<PartitionStateSnapshot<V> | undefined> {
    const current = this.partitions.get(scopeKey(lease.scope));
    if (!current || !owns(current, lease)) return undefined;
    return {
      values: new Map(structuredClone([...current.values])),
      sourceOffset: current.sourceOffset,
      checkpointId: current.checkpointId,
    };
  }

  async commit(commit: PartitionStateCommit<V>): Promise<PartitionCommitResult> {
    const current = this.partitions.get(scopeKey(commit.lease.scope));
    if (!current || !owns(current, commit.lease)) return "fenced";
    const sourceIds = committedSourceIds(commit);
    if (sourceIds.some((id) => current.processed.has(id))) return "duplicate";

    // Copy everything first: a value that cannot be copied must not leave
    // half a commit behind.
    const mutations = commit.mutations.map((mutation) =>
      mutation.type === "put" ? { ...mutation, value: structuredClone(mutation.value) } : mutation,
    );
    for (const mutation of mutations) {
      if (mutation.type === "put") current.values.set(mutation.key, mutation.value);
      else current.values.delete(mutation.key);
    }
    for (const id of sourceIds) current.processed.set(id, Date.now());
    this.forgetOldRecords(current);
    if (commit.sourceOffset !== undefined) current.sourceOffset = commit.sourceOffset;
    if (commit.checkpointId !== undefined) current.checkpointId = commit.checkpointId;
    return "committed";
  }

  async isProcessed(params: {
    lease: StatePartitionLease;
    sourceId: SourceRecordId;
  }): Promise<boolean> {
    const current = this.partitions.get(scopeKey(params.lease.scope));
    return Boolean(
      current && owns(current, params.lease) && current.processed.has(params.sourceId),
    );
  }

  // Drop processed records older than the retention, oldest first.
  private forgetOldRecords(partition: InMemoryPartition<V>): void {
    if (this.processedRetentionMs === undefined) return;
    const cutoff = Date.now() - this.processedRetentionMs;
    for (const [sourceId, committedAt] of partition.processed) {
      if (committedAt >= cutoff) break;
      partition.processed.delete(sourceId);
    }
  }

  async release(lease: StatePartitionLease): Promise<boolean> {
    const current = this.partitions.get(scopeKey(lease.scope));
    if (!current || !owns(current, lease)) return false;
    current.ownerId = undefined;
    current.expiresAt = 0;
    return true;
  }
}

function scopeKey(scope: StatePartitionScope): string {
  return `${scope.topologyId}\u0000${scope.stageId}\u0000${scope.partition}`;
}

function owns<V>(partition: InMemoryPartition<V>, lease: StatePartitionLease): boolean {
  return (
    partition.ownerId === lease.ownerId &&
    partition.epoch === lease.epoch &&
    partition.expiresAt > Date.now()
  );
}

function leaseOf<V>(
  scope: StatePartitionScope,
  partition: InMemoryPartition<V>,
): StatePartitionLease {
  return {
    scope,
    ownerId: partition.ownerId!,
    epoch: LeaseEpoch(partition.epoch),
    expiresAt: partition.expiresAt,
  };
}

function validateLeaseMs(leaseMs: number): void {
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
    throw new RangeError(`leaseMs must be a positive safe integer, got ${leaseMs}`);
  }
}
