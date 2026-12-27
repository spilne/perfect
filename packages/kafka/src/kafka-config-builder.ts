import type { KafkaWorkerBuilder, KafkaWorkerOptions } from "./kafka-worker.js";
import { validatedCodec, type Codec } from "@spilne/perfect-core/connect";
import type { SchemaParser } from "@spilne/perfect-core/stream";
import { GroupId, TopicName } from "./brands.js";
import { KafkaTopic, type KafkaTopicConfig } from "./kafka-topic.js";
import type { KafkaClient, KafkaConsumerOptions } from "./kafka-types.js";

type RequiredSetting = "client" | "topic" | "group";
interface TopicSettings<T> {
  client: KafkaClient;
  topic: string;
  group: string;
  schema?: SchemaParser<T>;
}
export interface KafkaSchemaConfig<T> extends TopicSettings<T> {
  schema: SchemaParser<T>;
}
type Settings<T> = Partial<KafkaTopicConfig<T>> & { schema?: SchemaParser<T> };

export class KafkaConfigBuilder<T, Missing extends RequiredSetting = RequiredSetting> {
  declare protected readonly missing: Missing;
  constructor(private readonly settings: Settings<T> = {}) {}
  static forType<T>(): KafkaConfigBuilder<T> {
    return new KafkaConfigBuilder<T>();
  }

  client(kafka: KafkaClient) {
    return new KafkaConfigBuilder<T, Exclude<Missing, "client">>({ ...this.settings, kafka });
  }
  topic(topic: string) {
    return new KafkaConfigBuilder<T, Exclude<Missing, "topic">>({
      ...this.settings,
      topic: TopicName(topic),
    });
  }
  group(group: string) {
    return new KafkaConfigBuilder<T, Exclude<Missing, "group">>({
      ...this.settings,
      groupId: GroupId(group),
    });
  }
  codec(codec: Codec<T>) {
    return new KafkaConfigBuilder<T, Missing>({ ...this.settings, codec });
  }
  onMissingOffset(position: "earliest" | "latest") {
    return new KafkaConfigBuilder<T, Missing>({ ...this.settings, onMissingOffset: position });
  }
  batchEmit(batchEmit = true) {
    return new KafkaConfigBuilder<T, Missing>({ ...this.settings, batchEmit });
  }
  consumer(consumerOptions: Omit<KafkaConsumerOptions, "groupId">) {
    return new KafkaConfigBuilder<T, Missing>({ ...this.settings, consumerOptions });
  }

  toConfig(this: KafkaConfigBuilder<T, never>): KafkaTopicConfig<T> {
    const { schema, codec, ...settings } = this.settings;
    const { kafka, topic, groupId } = settings;
    if (!kafka) throw new TypeError("Kafka config requires a client");
    if (!topic?.trim()) throw new TypeError("Kafka config requires a topic");
    if (!groupId?.trim()) throw new TypeError("Kafka config requires a consumer group");
    return {
      ...settings,
      kafka,
      topic,
      groupId,
      codec: schema ? validatedCodec(schema, codec) : codec,
    };
  }
  worker(this: KafkaConfigBuilder<T, never>, options?: KafkaWorkerOptions): KafkaWorkerBuilder<T> {
    return this.build().worker(options);
  }
  build(this: KafkaConfigBuilder<T, never>): KafkaTopic<T> {
    return new KafkaTopic(this.toConfig());
  }
}

export function kafkaConfig<T>(config: TopicSettings<T>): KafkaConfigBuilder<T, never>;
export function kafkaConfig<T>(): KafkaConfigBuilder<T>;
export function kafkaConfig<T>(config?: TopicSettings<T>): KafkaConfigBuilder<T> {
  if (!config) return KafkaConfigBuilder.forType<T>();
  return new KafkaConfigBuilder<T>({ schema: config.schema })
    .client(config.client)
    .topic(config.topic)
    .group(config.group);
}
