// ---------------------------------------------------------------------------
// Kafka client types — driver-agnostic interface
//
// Works with any Kafka client:
//   - kafkajs (factory pattern: kafka.producer())
//   - @confluentinc/kafka-javascript (kafkajs-compatible)
//   - @platformatic/kafka (independent classes with stream-based consumer)
//
// The consumer interface is callback-based (kafkajs-style): subscribe()
// then run({ eachMessage }); KafkaTopic adapts it to perfect Streams.
//
// Identifier params are branded (TopicName / GroupId / PartitionId /
// KafkaOffset — see brands.ts). Adapters wrapping a real driver construct
// the brands at the boundary (e.g. `TopicName(raw.topic)`); free-form
// payloads (keys, values, headers, timestamps) stay plain.
// ---------------------------------------------------------------------------

import type { TopicName, GroupId, PartitionId, KafkaOffset } from "./brands.js";

// ---------------------------------------------------------------------------
// Client — entry point for creating producers, consumers, admins
// ---------------------------------------------------------------------------

/** Consumer group timing in milliseconds. Drivers may ignore unsupported options. */
export interface KafkaConsumerOptions {
  groupId: GroupId;
  /** Disable driver restarts when the worker owns recovery. */
  restartOnCrash?: boolean;
  /** Time allowed to rejoin during a group rebalance. */
  rebalanceTimeout?: number;
  /** @deprecated Use rebalanceTimeout. Both bundled adapters map this to the rebalance timeout. */
  maxPollInterval?: number;
  /** Group session timeout (ms). */
  sessionTimeout?: number;
  /** Heartbeat interval (ms). */
  heartbeatInterval?: number;
}

export interface KafkaClient {
  producer(): KafkaProducer;
  consumer(config: KafkaConsumerOptions): KafkaConsumer;
  admin(): KafkaAdmin;
  /** For drivers that require a separate admin operation on inactive groups. */
  setGroupOffsets?(params: {
    groupId: GroupId;
    topic: TopicName;
    partitions: KafkaPartitionOffset[];
  }): Promise<void>;
}

// ---------------------------------------------------------------------------
// Producer
// ---------------------------------------------------------------------------

export interface KafkaProducer {
  /** Connect to the broker. No-op if already connected or auto-connecting. */
  connect(): Promise<void>;
  /** Disconnect from the broker. */
  disconnect(): Promise<void>;
  /** Send messages to a topic. */
  send(params: { topic: TopicName; messages: KafkaOutgoingMessage[] }): Promise<void>;
}

export interface KafkaOutgoingMessage {
  key: string | null;
  value: string;
  headers?: Record<string, string>;
}

// ---------------------------------------------------------------------------
// Consumer
// ---------------------------------------------------------------------------

export type KafkaConsumerSignal = "ok" | "error" | "stalled" | "rebalance";

export interface KafkaConsumer {
  onSignal?(
    listener: (
      signal: KafkaConsumerSignal,
      details?: {
        generation?: number;
        memberId?: string;
        code?: number | string;
        stalledMs?: number;
      },
    ) => void,
  ): () => void;
  /** Connect to the broker. No-op if already connected or auto-connecting. */
  connect(): Promise<void>;
  /** Disconnect from the broker. */
  disconnect(): Promise<void>;

  /** Subscribe to a topic. */
  subscribe(params: { topic: TopicName; fromBeginning?: boolean }): Promise<void>;

  /**
   * Start consuming messages. Three patterns are supported:
   *
   * **Batch callback** (kafkajs-compatible, selected by `batchEmit`):
   * ```ts
   * await consumer.run({ eachBatch: async ({ batch }) => { ... } });
   * ```
   * Lets KafkaTopic emit a whole Kafka batch as a single Stream chunk —
   * fewer fiber-scheduling events per message at high throughput.
   *
   * **Per-message callback** (kafkajs-compatible):
   * ```ts
   * await consumer.run({ eachMessage: async (msg) => { ... } });
   * ```
   * The default callback mode.
   *
   * **Stream mode** (platformatic-compatible):
   * ```ts
   * const stream = consumer.stream();
   * for await (const msg of stream) { ... }
   * ```
   *
   * Implementations must support stream mode or the callback mode selected by
   * the topic configuration.
   */
  run?(params: {
    /** Report a terminal driver crash after startup, excluding internal restarts. */
    onCrash?: (cause: unknown) => void;
    autoCommit?: boolean;
    eachMessage?: (payload: KafkaMessage) => Promise<void>;
    /**
     * Batch callback. Payload shape matches kafkajs's own:
     * `{ batch: { topic, partition, messages: [{key,value,offset,...}] } }`.
     * Drivers used with `batchEmit: true` must implement this callback.
     */
    eachBatch?: (payload: KafkaBatchPayload) => Promise<void>;
  }): Promise<void>;

  /** Async iterable of messages. Alternative to callback-based run(). */
  stream?(): AsyncIterable<KafkaMessage>;

  /** Commit offsets manually. */
  commitOffsets(offsets: KafkaOffsetCommit[]): Promise<void>;

  /** Seek to a specific offset (runtime). Optional — not all clients support this. */
  seek?(params: { topic: TopicName; partition: PartitionId; offset: KafkaOffset }): void;

  onPartitionsAssigned?(
    listener: (assignment: KafkaPartitionAssignment) => void | Promise<void>,
  ): () => void;

  onPartitionsRevoked?(
    listener: (assignment: KafkaPartitionAssignment) => void | Promise<void>,
  ): () => void;
}

export interface KafkaPartitionAssignment {
  readonly topic: TopicName;
  readonly partitions: readonly PartitionId[];
  readonly generation?: number;
  /** Ownership has already changed. A final broker commit would be stale. */
  readonly lost?: boolean;
}

// ---------------------------------------------------------------------------
// Admin
// ---------------------------------------------------------------------------

export interface KafkaAdmin {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  fetchOffsets(params: { groupId: GroupId; topics: TopicName[] }): Promise<KafkaTopicOffsets[]>;
  fetchTopicOffsetsByTimestamp(
    topic: TopicName,
    timestamp: number,
  ): Promise<KafkaPartitionOffset[]>;
  /** Fetch partition count for a topic. Optional — not all clients expose this. */
  fetchTopicPartitionCount?(topic: TopicName): Promise<number>;
  /** Create topics. Optional — used by KafkaShuffleTransport for repartition topics. */
  createTopics?(params: {
    topics: { topic: TopicName; numPartitions: number; replicationFactor: number }[];
  }): Promise<void>;
}

// ---------------------------------------------------------------------------
// Message types
// ---------------------------------------------------------------------------

export interface KafkaMessage {
  topic: TopicName;
  partition: PartitionId;
  message: {
    key: Buffer | string | null;
    value: Buffer | string | null;
    offset: KafkaOffset;
    // Stringly like `offset`, but a VALUE (epoch millis), not an identifier —
    // stays plain; branding `offset` alone already blocks the swap.
    timestamp: string;
    headers?: Record<string, Buffer | string | (Buffer | string)[] | undefined>;
  };
}

/**
 * Shape of the kafkajs `eachBatch` callback payload, minus the helper
 * methods (`resolveOffset`, `heartbeat`, etc.) that KafkaTopic doesn't
 * use. Declared separately so drivers and users can type against the
 * same shape.
 */
export interface KafkaBatchPayload {
  readonly batch: {
    readonly topic: TopicName;
    readonly partition: PartitionId;
    readonly messages: ReadonlyArray<KafkaMessage["message"]>;
  };
}

export interface KafkaOffsetCommit {
  topic: TopicName;
  partition: PartitionId;
  offset: KafkaOffset;
}

export interface KafkaTopicOffsets {
  topic: TopicName;
  partitions: KafkaPartitionOffset[];
}

export interface KafkaPartitionOffset {
  partition: PartitionId;
  offset: KafkaOffset;
}
