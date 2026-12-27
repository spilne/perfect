import { PartitionDeliveries } from "./partition-deliveries.js";
import { Admin, Consumer, Producer } from "@platformatic/kafka";
import type {
  AdminOptions,
  ConsumerOptions,
  Message,
  MessagesStream,
  ProducerOptions,
} from "@platformatic/kafka";
import type {
  KafkaAdmin,
  KafkaClient,
  KafkaConsumer,
  KafkaMessage,
  KafkaProducer,
} from "@spilne/perfect-kafka";
import { AssignmentTracker, KafkaOffset, PartitionId, TopicName } from "@spilne/perfect-kafka";

type BinaryConsumerOptions = ConsumerOptions<Buffer, Buffer, Buffer, Buffer>;
type BinaryProducerOptions = ProducerOptions<Buffer, Buffer, Buffer, Buffer>;

declare global {
  interface RequestInit {
    dispatcher?: unknown;
  }
}

type AdapterConsumerOptions<T> = T extends unknown
  ? Omit<T, "bootstrapBrokers" | "clientId" | "groupId">
  : never;

export interface PlatformaticAdapterConfig {
  readonly bootstrapBrokers: string[];
  readonly clientId?: string;
  readonly producerOptions?: Omit<BinaryProducerOptions, "bootstrapBrokers" | "clientId">;
  readonly consumerOptions?: AdapterConsumerOptions<BinaryConsumerOptions>;
  readonly adminOptions?: Omit<AdminOptions, "bootstrapBrokers" | "clientId">;
  readonly streamBufferCapacity?: number;
}

export function createPlatformaticClient(
  config: string | readonly string[] | PlatformaticAdapterConfig,
): KafkaClient {
  const normalized = normalizeConfig(config);
  const bootstrapBrokers = normalized.bootstrapBrokers;
  let nextBroker = 0;
  const clientId = normalized.clientId ?? "perfect";
  const streamBufferCapacity = Math.max(1, normalized.streamBufferCapacity ?? 128);

  return {
    producer(): KafkaProducer {
      const producer = new Producer({
        ...normalized.producerOptions,
        bootstrapBrokers,
        clientId: `${clientId}-producer`,
      });

      return {
        connect: async () => {},
        disconnect: () => producer.close(),
        send: async (params) => {
          await producer.send({
            messages: params.messages.map((message) => ({
              topic: params.topic,
              key: message.key === null ? undefined : Buffer.from(message.key),
              value: Buffer.from(message.value),
              headers: message.headers
                ? Object.fromEntries(
                    Object.entries(message.headers).map(([key, value]) => [
                      key,
                      Buffer.from(value),
                    ]),
                  )
                : undefined,
            })),
          });
        },
      };
    },

    consumer(config): KafkaConsumer {
      const configuredConsumer = normalized.consumerOptions ?? {};
      const usesConsumerGroupProtocol = configuredConsumer.groupProtocol === "consumer";
      // A proxy can accept TCP but reset every request. Platformatic 2.14 starts
      // coordinator discovery at the first bootstrap address on every retry.
      const start = nextBroker;
      nextBroker = start + 1 < bootstrapBrokers.length ? start + 1 : 0;
      const consumer = new Consumer({
        ...normalized.consumerOptions,
        bootstrapBrokers: bootstrapBrokers.slice(start).concat(bootstrapBrokers.slice(0, start)),
        clientId: `${clientId}-consumer-${crypto.randomUUID().slice(0, 8)}`,
        groupId: config.groupId,
        ...(usesConsumerGroupProtocol
          ? {}
          : {
              sessionTimeout:
                config.sessionTimeout ??
                ("sessionTimeout" in configuredConsumer
                  ? configuredConsumer.sessionTimeout
                  : undefined) ??
                30_000,
              heartbeatInterval:
                config.heartbeatInterval ??
                ("heartbeatInterval" in configuredConsumer
                  ? configuredConsumer.heartbeatInterval
                  : undefined) ??
                3_000,
              rebalanceTimeout:
                config.rebalanceTimeout ?? configuredConsumer.rebalanceTimeout ?? 60_000,
            }),
      } as BinaryConsumerOptions);

      let subscribedTopic = "";
      let mode: "committed" | "earliest" | "latest" = "committed";
      let fallbackMode: "earliest" | "latest" = "latest";
      let stopped = false;
      // A heartbeat rejoin can fail on the consumer itself, even after close.
      // Keep its error listener for the consumer's lifetime.
      const rejoinFailure = new AbortController();
      consumer.on("error", (cause) => {
        if (!stopped) rejoinFailure.abort(cause);
      });
      // Iterator cancellation and disconnect race during shutdown. The group
      // must remain joined until both paths have awaited the same native close.
      let closeStream: (() => Promise<void>) | undefined;
      const offsets = new Map<number, bigint>();
      const tracker = new AssignmentTracker();

      // With the consumer protocol the rebalance event precedes the new
      // assignment. The follow-up heartbeat sees the installed partitions.
      let snapshot: typeof consumer.assignments;
      let owned = new Set<number>();
      let deliveries: PartitionDeliveries | undefined;
      const refreshOwnership = () => {
        if (stopped || snapshot === consumer.assignments) return;
        snapshot = consumer.assignments;
        const partitions = snapshot?.find((a) => a.topic === subscribedTopic)?.partitions ?? [];
        owned = new Set(partitions);
        deliveries?.assign(partitions, consumer.generationId);
        tracker.reconcile(
          subscribedTopic,
          partitions,
          usesConsumerGroupProtocol ? undefined : consumer.generationId,
        );
      };

      consumer.on("consumer:group:join", refreshOwnership);
      if (usesConsumerGroupProtocol) consumer.on("consumer:heartbeat:start", refreshOwnership);

      return {
        connect: async () => {},
        disconnect: async () => {
          stopped = true;
          tracker.revokeAll();
          let failure: unknown;
          try {
            await tracker.settle();
          } catch (cause) {
            failure = cause;
          }
          try {
            await closeStream?.();
          } catch (cause) {
            if (failure === undefined) failure = cause;
          }
          try {
            await consumer.close();
          } catch (cause) {
            if (failure === undefined) failure = cause;
          }
          if (failure !== undefined) throw failure;
        },
        subscribe: async (params) => {
          subscribedTopic = params.topic;
          fallbackMode = params.fromBeginning ? "earliest" : "latest";
        },
        async *stream(): AsyncIterable<KafkaMessage> {
          if (!usesConsumerGroupProtocol && mode === "committed" && offsets.size === 0) {
            deliveries = new PartitionDeliveries();
            deliveries.assign([...owned], consumer.generationId);
          }
          const stream = await consumer.consume(
            offsets.size > 0
              ? {
                  topics: [subscribedTopic],
                  mode: "manual",
                  offsets: [...offsets].map(([partition, offset]) => ({
                    topic: subscribedTopic,
                    partition,
                    offset,
                  })),
                  autocommit: false,
                }
              : {
                  topics: [subscribedTopic],
                  // Only committed mode restores group offsets on start and rejoin.
                  mode,
                  fallbackMode,
                  autocommit: false,
                },
          );
          let closing: Promise<void> | undefined;
          const close = () => (closing ??= stream.close());
          closeStream = close;

          try {
            if (stopped) return;
            for await (const message of eventIterable(
              stream,
              streamBufferCapacity,
              rejoinFailure.signal,
            )) {
              if (stopped) break;
              refreshOwnership();
              if (!owned.has(message.partition)) continue;
              const wait = tracker.ensureAssigned(message.topic, message.partition);
              if (wait) {
                await wait;
                refreshOwnership();
                if (!owned.has(message.partition)) continue;
              }
              if (deliveries) {
                const source = message.metadata.consumer;
                const generation =
                  source &&
                  typeof source === "object" &&
                  "generationId" in source &&
                  typeof source.generationId === "number"
                    ? source.generationId
                    : undefined;
                if (!deliveries.accept(message.partition, message.offset, generation)) continue;
              }
              yield toKafkaMessage(message);
            }
          } finally {
            deliveries = undefined;
            await close();
            if (closeStream === close) closeStream = undefined;
          }
        },
        commitOffsets: async (commits) => {
          await consumer.commit({
            offsets: commits.map((commit) => ({
              topic: commit.topic,
              partition: commit.partition,
              offset: BigInt(commit.offset),
              leaderEpoch: -1,
            })),
          });
        },
        seek: (params) => {
          if (params.offset === "-2") {
            mode = "earliest";
            offsets.delete(params.partition);
          } else if (params.offset === "-1") {
            mode = "latest";
            offsets.delete(params.partition);
          } else {
            offsets.set(params.partition, BigInt(params.offset));
          }
        },
        onSignal(listener) {
          const ok = () => listener("ok");
          const codeOf = (cause?: Error) => {
            const code = cause && "code" in cause ? cause.code : undefined;
            return typeof code === "string" || typeof code === "number" ? code : undefined;
          };
          const error = (event: {
            error: Error;
            memberId?: string | null;
            generationId?: number;
          }) =>
            listener("error", {
              code: codeOf(event.error),
              generation: event.generationId,
              memberId: event.memberId ?? undefined,
            });
          const stalled = (event: { lastError?: Error; stalledFor: number }) =>
            listener("stalled", { code: codeOf(event.lastError), stalledMs: event.stalledFor });
          const rebalance = () => listener("rebalance");
          consumer.on("consumer:heartbeat:end", ok);
          consumer.on("consumer:heartbeat:error", error);
          consumer.on("consumer:heartbeat:stalled", stalled);
          consumer.on("consumer:group:rebalance", rebalance);
          return () => {
            consumer.off("consumer:heartbeat:end", ok);
            consumer.off("consumer:heartbeat:error", error);
            consumer.off("consumer:heartbeat:stalled", stalled);
            consumer.off("consumer:group:rebalance", rebalance);
          };
        },
        onPartitionsAssigned: (listener) => tracker.onAssigned(listener),
        onPartitionsRevoked: (listener) => tracker.onRevoked(listener),
      };
    },

    admin(): KafkaAdmin {
      const admin = new Admin({
        ...normalized.adminOptions,
        bootstrapBrokers,
        clientId: `${clientId}-admin`,
      });

      return {
        connect: async () => {},
        disconnect: () => admin.close(),
        fetchOffsets: async (params) => {
          const groups = await admin.listConsumerGroupOffsets({ groups: [params.groupId] });
          const group = groups.find((candidate) => candidate.groupId === params.groupId);
          return params.topics.map((topic) => {
            const result = group?.topics.find((candidate) => candidate.name === topic);
            return {
              topic,
              partitions: (result?.partitions ?? []).map((partition) => ({
                partition: PartitionId(partition.partitionIndex),
                offset: KafkaOffset(String(partition.committedOffset)),
              })),
            };
          });
        },
        fetchTopicOffsetsByTimestamp: async (topic, timestamp) => {
          const metadata = await admin.metadata({ topics: [topic] });
          const count = metadata.topics.get(topic)?.partitionsCount ?? 1;
          const topics = await admin.listOffsets({
            topics: [
              {
                name: topic,
                partitions: Array.from({ length: count }, (_, partitionIndex) => ({
                  partitionIndex,
                  timestamp: BigInt(timestamp),
                })),
              },
            ],
          });
          return (topics[0]?.partitions ?? []).map((partition) => ({
            partition: PartitionId(partition.partitionIndex),
            offset: KafkaOffset(String(partition.offset)),
          }));
        },
        fetchTopicPartitionCount: async (topic) => {
          const metadata = await admin.metadata({ topics: [topic] });
          return metadata.topics.get(topic)?.partitionsCount ?? 1;
        },
        createTopics: async (params) => {
          for (const topic of params.topics) {
            try {
              await admin.createTopics({
                topics: [topic.topic],
                partitions: topic.numPartitions,
                replicas: topic.replicationFactor,
              });
            } catch (error) {
              if (!topicAlreadyExists(error)) throw error;
            }
          }
        },
      };
    },
  };
}

function topicAlreadyExists(error: unknown): boolean {
  if (error instanceof AggregateError) return error.errors.every(topicAlreadyExists);
  return error instanceof Error && "apiId" in error && error.apiId === "TOPIC_ALREADY_EXISTS";
}

async function* eventIterable<T>(
  stream: MessagesStream<T, T, T, T>,
  capacity: number,
  rejoinFailure: AbortSignal,
): AsyncIterable<Message<T, T, T, T>> {
  const buffer: Message<T, T, T, T>[] = [];
  let terminalError: unknown;
  let ended = false;
  let wake: (() => void) | null = null;

  const signal = () => {
    const waiter = wake;
    wake = null;
    waiter?.();
  };
  const onData = (message: Message<T, T, T, T>) => {
    buffer.push(message);
    if (buffer.length >= capacity) stream.pause();
    signal();
  };
  const onError = (error: Error) => {
    terminalError = error;
    ended = true;
    signal();
  };
  const onEnd = () => {
    ended = true;
    signal();
  };

  stream.on("data", onData);
  stream.once("error", onError);
  stream.once("end", onEnd);
  stream.once("close", onEnd);
  rejoinFailure.addEventListener("abort", signal);
  stream.resume();

  try {
    while (true) {
      rejoinFailure.throwIfAborted();
      const message = buffer.shift();
      if (message) {
        if (stream.isPaused() && buffer.length < capacity) stream.resume();
        yield message;
        continue;
      }
      if (terminalError !== undefined) throw terminalError;
      if (ended) return;
      await new Promise<void>((resolve) => {
        wake = resolve;
      });
    }
  } finally {
    rejoinFailure.removeEventListener("abort", signal);
    stream.off("data", onData);
    stream.off("error", onError);
    stream.off("end", onEnd);
    stream.off("close", onEnd);
  }
}

function normalizeConfig(
  config: string | readonly string[] | PlatformaticAdapterConfig,
): PlatformaticAdapterConfig {
  if (typeof config === "string") return { bootstrapBrokers: [config] };
  if (Array.isArray(config)) return { bootstrapBrokers: [...config] };
  return config as PlatformaticAdapterConfig;
}

function toKafkaMessage(message: Message<Buffer, Buffer, Buffer, Buffer>): KafkaMessage {
  return {
    topic: TopicName(message.topic),
    partition: PartitionId(message.partition),
    message: {
      key: message.key ?? null,
      value: message.value ?? null,
      offset: KafkaOffset(String(message.offset)),
      timestamp: String(message.timestamp),
      headers: Object.fromEntries(
        [...message.headers].map(([key, value]) => [key.toString(), value]),
      ),
    },
  };
}
