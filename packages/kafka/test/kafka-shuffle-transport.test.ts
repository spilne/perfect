import { expect, test } from "bun:test";
import { ChannelName, ConsumerGroup, JsonCodec } from "@spilne/perfect-core/connect";
import { KafkaShuffleTransport, type KafkaClient } from "../src";

test("disconnect closes the producers of every channel it handed out", async () => {
  let open = 0;
  const kafka = {
    producer: () => ({
      connect: async () => void open++,
      disconnect: async () => void open--,
      send: async () => {},
    }),
    admin: () => ({ connect: async () => {}, disconnect: async () => {} }),
  } as unknown as KafkaClient;
  const transport = new KafkaShuffleTransport({ kafka });
  const params = {
    name: ChannelName("orders-repartition"),
    group: ConsumerGroup("orders"),
    codec: JsonCodec,
  };

  // Two runners in one process can share a transport and a channel.
  for (let i = 0; i < 2; i++) {
    const channel = await transport.getOrCreateRepartitionChannel(params);
    await channel.sink.publish({ id: i }).orDie().run();
  }
  await transport.disconnect();

  expect(open).toBe(0);
});
