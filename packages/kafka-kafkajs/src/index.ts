import { Kafka, logLevel } from "kafkajs";
import type { KafkaConfig } from "kafkajs";
import type { KafkaAdmin, KafkaClient, KafkaConsumer, KafkaProducer } from "@spilne/perfect-kafka";
import { AssignmentTracker, KafkaOffset, PartitionId, TopicName } from "@spilne/perfect-kafka";

export interface KafkajsAdapterConfig extends Omit<KafkaConfig, "brokers"> {
  readonly brokers: string[];
}

export function createKafkajsClient(
  config: string | readonly string[] | KafkajsAdapterConfig,
): KafkaClient {
  const settings = normalizeConfig(config);
  const kafka = new Kafka(settings);
  let nextBroker = 0;

  return {
    producer(): KafkaProducer {
      const producer = kafka.producer();
      return {
        connect: () => producer.connect(),
        disconnect: () => producer.disconnect(),
        send: async (params) => {
          await producer.send(params);
        },
      };
    },

    consumer(config): KafkaConsumer {
      // KafkaJS resets its bootstrap index for each new consumer. Rotate the
      // first address across subscriptions even when a proxy accepts then resets.
      const { brokers } = settings;
      const start = nextBroker;
      nextBroker = start + 1 < brokers.length ? start + 1 : 0;
      const client =
        start === 0
          ? kafka
          : new Kafka({
              ...settings,
              brokers: brokers.slice(start).concat(brokers.slice(0, start)),
            });
      const consumer = client.consumer({
        groupId: config.groupId,
        // A delayed KafkaJS restart can rejoin after the worker has replaced
        // the consumer and keep a partition assigned to an abandoned reader.
        ...(config.restartOnCrash === false
          ? { retry: { restartOnFailure: async () => false } }
          : {}),
        sessionTimeout: config.sessionTimeout,
        heartbeatInterval: config.heartbeatInterval,
        rebalanceTimeout: config.rebalanceTimeout,
      });
      const tracker = new AssignmentTracker();
      // KafkaJS can resolve run() while retrying startup. Seeking requires a joined group.
      let joining: PromiseWithResolvers<void> | undefined;
      let reportCrash: ((cause: unknown) => void) | undefined;
      consumer.on(consumer.events.CRASH, ({ payload }) => {
        tracker.revokeAll({ lost: true });
        if (payload.restart) return;
        joining?.reject(payload.error);
        reportCrash?.(payload.error);
      });

      consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
        tracker.assignAll(Object.entries(payload.memberAssignment));
        joining?.resolve();
      });
      consumer.on(consumer.events.REBALANCING, () => tracker.revokeAll());

      return {
        connect: () => consumer.connect(),
        disconnect: async () => {
          joining?.reject(new Error("Disconnected before joining the consumer group"));
          reportCrash = undefined;
          tracker.revokeAll();
          let failure: unknown;
          try {
            await tracker.settle();
          } catch (cause) {
            failure = cause;
          }
          try {
            await consumer.disconnect();
          } catch (cause) {
            if (failure === undefined) failure = cause;
          }
          if (failure !== undefined) throw failure;
        },
        subscribe: (params) => consumer.subscribe(params),
        run: async (params) => {
          reportCrash = params.onCrash;
          const ready = Promise.withResolvers<void>();
          joining = ready;
          try {
            await Promise.all([
              ready.promise,
              consumer.run({
                autoCommit: params.autoCommit,
                eachMessage: params.eachMessage
                  ? async (payload) => {
                      const wait = tracker.ensureAssigned(payload.topic, payload.partition);
                      if (wait) await wait;
                      await params.eachMessage!({
                        topic: TopicName(payload.topic),
                        partition: PartitionId(payload.partition),
                        message: {
                          key: payload.message.key,
                          value: payload.message.value,
                          offset: KafkaOffset(payload.message.offset),
                          timestamp: payload.message.timestamp ?? "",
                          headers: payload.message.headers,
                        },
                      });
                    }
                  : undefined,
                eachBatch: params.eachBatch
                  ? async (payload) => {
                      const wait = tracker.ensureAssigned(
                        payload.batch.topic,
                        payload.batch.partition,
                      );
                      if (wait) await wait;
                      await params.eachBatch!({
                        batch: {
                          topic: TopicName(payload.batch.topic),
                          partition: PartitionId(payload.batch.partition),
                          messages: payload.batch.messages.map((message) => ({
                            key: message.key,
                            value: message.value,
                            offset: KafkaOffset(message.offset),
                            timestamp: message.timestamp ?? "",
                            headers: message.headers,
                          })),
                        },
                      });
                    }
                  : undefined,
              }),
            ]);
          } finally {
            joining = undefined;
          }
        },
        async commitOffsets(offsets) {
          if (offsets.length === 0) return;
          // A stopped KafkaJS runner can resolve commitOffsets without sending the
          // request. Only a broker response emits COMMIT_OFFSETS before resolution.
          const pending = new Set(
            offsets.map(({ topic, partition, offset }) => topic + ":" + partition + ":" + offset),
          );
          const remove = consumer.on(consumer.events.COMMIT_OFFSETS, ({ payload }) => {
            for (const { topic, partitions } of payload.topics)
              for (const { partition, offset } of partitions)
                pending.delete(topic + ":" + partition + ":" + offset);
          });
          try {
            await consumer.commitOffsets(offsets);
            if (pending.size)
              throw Object.assign(new Error("KafkaJS stopped before confirming offsets"), {
                retriable: true,
              });
          } finally {
            remove();
          }
        },
        seek: (params) => consumer.seek(params),
        onSignal(listener) {
          const heartbeat = consumer.on(consumer.events.HEARTBEAT, () => listener("ok"));
          const rebalance = consumer.on(consumer.events.REBALANCING, () => listener("rebalance"));
          return () => {
            heartbeat();
            rebalance();
          };
        },
        onPartitionsAssigned: (listener) => tracker.onAssigned(listener),
        onPartitionsRevoked: (listener) => tracker.onRevoked(listener),
      };
    },

    async setGroupOffsets(params) {
      const admin = kafka.admin();
      try {
        await admin.connect();
        await admin.setOffsets(params);
      } finally {
        await admin.disconnect();
      }
    },

    admin(): KafkaAdmin {
      const admin = kafka.admin();
      return {
        connect: () => admin.connect(),
        disconnect: () => admin.disconnect(),
        fetchOffsets: async (params) => {
          const offsets = await admin.fetchOffsets({
            groupId: params.groupId,
            topics: [...params.topics],
          });
          return offsets.map((topic) => ({
            topic: TopicName(topic.topic),
            partitions: topic.partitions.map((partition) => ({
              partition: PartitionId(partition.partition),
              offset: KafkaOffset(partition.offset),
            })),
          }));
        },
        fetchTopicOffsetsByTimestamp: async (topic, timestamp) => {
          const offsets = await admin.fetchTopicOffsetsByTimestamp(topic, timestamp);
          return offsets.map((offset) => ({
            partition: PartitionId(offset.partition),
            offset: KafkaOffset(offset.offset),
          }));
        },
        fetchTopicPartitionCount: async (topic) => {
          const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
          return metadata.topics[0]?.partitions.length ?? 1;
        },
        createTopics: async (params) => {
          await admin.createTopics({ topics: [...params.topics], waitForLeaders: true });
        },
      };
    },
  };
}

export async function createKafkajsTopic(
  config: string | readonly string[] | KafkajsAdapterConfig,
  topic: string,
  partitions = 1,
): Promise<void> {
  const kafka = new Kafka(normalizeConfig(config));
  const admin = kafka.admin();
  try {
    await admin.connect();
    await admin.createTopics({
      topics: [{ topic, numPartitions: partitions, replicationFactor: 1 }],
      waitForLeaders: true,
    });
  } finally {
    await admin.disconnect();
  }
}

function normalizeConfig(
  config: string | readonly string[] | KafkajsAdapterConfig,
): KafkajsAdapterConfig {
  if (typeof config === "string") return { brokers: [config], logLevel: logLevel.NOTHING };
  if (Array.isArray(config)) return { brokers: [...config], logLevel: logLevel.NOTHING };
  return config as KafkajsAdapterConfig;
}
