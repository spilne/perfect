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
      .onMissingOffset("earliest")
      .batchEmit()
      .toConfig();

    expect(config).toMatchObject({
      topic: "events",
      groupId: "workers",
      batchEmit: true,
      onMissingOffset: "earliest",
      consumerOptions: {
        sessionTimeout: 30_000,
        heartbeatInterval: 3_000,
        rebalanceTimeout: 60_000,
      },
    });
  });

  it("reports missing required settings", () => {
    // @ts-expect-error incomplete builders are also guarded at runtime for JS callers
    expect(() => kafkaConfig().topic("events").group("workers").toConfig()).toThrow(
      "requires a client",
    );
  });
});

it("infers schema output, validates wire data and keeps derived builders independent", () => {
  const config = kafkaConfig({
    client,
    topic: "orders",
    group: "primary",
    schema: {
      safeParse(value) {
        return typeof value === "string"
          ? { success: true, data: value.toUpperCase() }
          : { success: false, error: new TypeError("expected a string") };
      },
    },
  });
  const preview = config.group("preview").onMissingOffset("earliest");
  expect(config.toConfig().onMissingOffset).toBeUndefined();
  expect(preview.toConfig().onMissingOffset).toBe("earliest");
  expect(String(preview.toConfig().groupId)).toBe("preview");
  expect(String(config.toConfig().groupId)).toBe("primary");
  const decoded: string = config.toConfig().codec!.decode("ok");
  expect(decoded).toBe("OK");
  expect(() => config.toConfig().codec!.decode(42)).toThrow("expected a string");
});

it("defaults to one slot with partial options and validates before starting", () => {
  const orders = kafkaConfig<string>().client(client).topic("orders").group("worker");
  expect(() => orders.worker({ commitIntervalMs: 1000 })).not.toThrow();
  expect(() => orders.worker({ concurrency: 4, maxInFlight: 2 })).toThrow("maxInFlight");
  expect(() => orders.worker().recover({ times: -1 })).toThrow("recover.times");
  expect(() => orders.worker().monitor({ stallAfterMs: Infinity, onSample: () => {} })).toThrow(
    "monitor.stallAfterMs",
  );
});

it("object and fluent topic settings produce the same configuration", () => {
  const settings = { client, topic: "orders", group: "billing" };
  const orders = kafkaConfig<{ id: number }>(settings);
  expect(orders.toConfig()).toEqual(
    kafkaConfig<{ id: number }>().client(client).topic("orders").group("billing").toConfig(),
  );
});
