import { describe, expect, it } from "bun:test";
import type { KafkaClient } from "../src/kafka-types";
import { kafkaConfig } from "../src/kafka-config-builder";

const client = {} as KafkaClient;

describe("KafkaConfigBuilder", () => {
  it("preserves worker timing and batch settings", () => {
    const config = kafkaConfig<{ id: string }>()
      .client(client)
      .topic("events")
      .group("workers")
      .consumer({ sessionTimeout: 30_000, heartbeatInterval: 3_000, rebalanceTimeout: 60_000 })
      .batchEmit()
      .toConfig();

    expect(config).toMatchObject({
      topic: "events",
      groupId: "workers",
      batchEmit: true,
      consumerOptions: {
        sessionTimeout: 30_000,
        heartbeatInterval: 3_000,
        rebalanceTimeout: 60_000,
      },
    });
  });

  it("reports missing required settings", () => {
    expect(() => kafkaConfig().topic("events").group("workers").toConfig()).toThrow(
      "requires a client",
    );
  });
});
