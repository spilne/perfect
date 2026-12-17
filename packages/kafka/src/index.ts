// @spilne/perfect-kafka — Kafka backend for the @spilne/perfect-core/connect contracts.
//
// Kafka-specific by design: offsets, partitions, consumer groups, and the
// eachMessage/stream driver model live here. The queue-agnostic layer
// (Envelope, OffsetTracker, autoCommitBatchWithin, …) is @spilne/perfect-core/connect.

export { TopicName, GroupId, PartitionId, KafkaOffset } from "./brands.js";
export {
  KafkaTopic,
  type KafkaTopicConfig,
  type KafkaAckOptions,
  type KafkaRecordMetadata,
  type KafkaEnvelope,
  type PartitionProcessingOptions,
  type KafkaAckSubscription,
} from "./kafka-topic.js";
export {
  KafkaWorkerBuilder,
  type KafkaWorkerOptions,
  type KafkaWorkerHealth,
  type KafkaWorkerMonitorOptions,
  type KafkaRecoveryOptions,
} from "./kafka-worker.js";
export type {
  KafkaHealth,
  KafkaDiagnostic,
  KafkaPartitionHealth,
  KafkaMonitorOptions,
} from "./subscription-monitor.js";
export { commitBatchWithin, type CommitBatchWithinConfig } from "./commit-batch-within.js";
export { AssignmentTracker, type AssignmentListener } from "./assignment-tracker.js";
export { KafkaCommitError } from "./kafka-error.js";
export { KafkaError } from "./kafka-error.js";
export { KafkaConfigBuilder, kafkaConfig, type KafkaSchemaConfig } from "./kafka-config-builder.js";
export {
  KafkaShuffleTransport,
  type KafkaShuffleTransportConfig,
} from "./kafka-shuffle-transport.js";
export type {
  KafkaClient,
  KafkaConsumer,
  KafkaConsumerOptions,
  KafkaConsumerSignal,
  KafkaPartitionAssignment,
  KafkaProducer,
  KafkaAdmin,
  KafkaMessage,
  KafkaBatchPayload,
  KafkaOutgoingMessage,
  KafkaOffsetCommit,
  KafkaTopicOffsets,
  KafkaPartitionOffset,
} from "./kafka-types.js";
export { diagnoseKafka, type KafkaFinding } from "./diagnostics.js";
