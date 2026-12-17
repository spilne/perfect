import { expect, spyOn, test } from "bun:test";
import { Kafka, logLevel } from "kafkajs";
import { GroupId } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "../src";

function startup() {
  const listeners = new Map<string, (event: { payload: unknown }) => void>();
  const driver = new Kafka({ brokers: ["localhost:9092"], logLevel: logLevel.NOTHING }).consumer({
    groupId: "test",
  });
  const { CRASH, GROUP_JOIN } = driver.events;
  const emit = (name: string, payload: unknown) => listeners.get(name)!({ payload });
  const spy = spyOn(Kafka.prototype, "consumer").mockReturnValue(
    Object.assign(driver, {
      on: (name: string, listener: (event: { payload: unknown }) => void) =>
        listeners.set(name, listener),
      run: async () => emit(CRASH, { restart: true, error: new Error("retrying") }),
      disconnect: async () => {},
    }),
  );
  try {
    const consumer = createKafkajsClient("localhost:9092").consumer({ groupId: GroupId("test") });
    return {
      consumer,
      join: () => emit(GROUP_JOIN, { memberAssignment: {} }),
      crash: (error: Error) => emit(CRASH, { restart: false, error }),
    };
  } finally {
    spy.mockRestore();
  }
}

test("a retriable startup crash cannot authorize a seek before group join", async () => {
  const { consumer, join } = startup();
  let ready = false;
  const running = consumer.run!({}).then(() => {
    ready = true;
  });
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(ready).toBe(false);
  join();
  await running;
  expect(ready).toBe(true);
  await consumer.disconnect();
});

test("disconnect and terminal failures release a pending group join", async () => {
  const first = startup();
  const running = first.consumer.run!({});
  const stopped = running.catch((cause: unknown) => cause);
  await first.consumer.disconnect();
  expect(await stopped).toMatchObject({
    message: "Disconnected before joining the consumer group",
  });
  const second = startup();
  const failure = second.consumer.run!({});
  second.crash(new Error("group rejected"));
  await expect(failure).rejects.toThrow("group rejected");
  await second.consumer.disconnect();
});
