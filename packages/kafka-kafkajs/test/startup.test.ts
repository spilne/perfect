import { expect, spyOn, test } from "bun:test";
import { Kafka, logLevel } from "kafkajs";
import { GroupId, PartitionId, TopicName, KafkaOffset } from "@spilne/perfect-kafka";
import { createKafkajsClient } from "../src";

function startup(restartOnCrash?: boolean) {
  const listeners = new Map<string, (event: { payload: unknown }) => void>();
  const driver = new Kafka({ brokers: ["localhost:9092"], logLevel: logLevel.NOTHING }).consumer({
    groupId: "test",
  });
  const { CRASH, GROUP_JOIN, COMMIT_OFFSETS } = driver.events;
  const emit = (name: string, payload: unknown) => listeners.get(name)!({ payload });
  let confirmed = false;
  const spy = spyOn(Kafka.prototype, "consumer").mockReturnValue(
    Object.assign(driver, {
      on: (name: string, listener: (event: { payload: unknown }) => void) => {
        listeners.set(name, listener);
        return () => listeners.delete(name);
      },
      commitOffsets: async () => {
        if (confirmed)
          emit(COMMIT_OFFSETS, {
            topics: [{ topic: "orders", partitions: [{ partition: 0, offset: "3" }] }],
          });
      },
      run: async () => emit(CRASH, { restart: true, error: new Error("retrying") }),
      disconnect: async () => {},
    }),
  );
  try {
    const consumer = createKafkajsClient("localhost:9092").consumer({
      groupId: GroupId("test"),
      restartOnCrash,
    });
    return {
      consumer,
      restart: spy.mock.calls[0]?.[0]?.retry?.restartOnFailure,
      join: () => emit(GROUP_JOIN, { memberAssignment: { orders: [0] } }),
      confirm: () => {
        confirmed = true;
      },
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

test("a rejoin without a rebalance event invalidates the previous deliveries", async () => {
  const { consumer, join } = startup();
  const transitions: string[] = [];
  consumer.onPartitionsAssigned!(() => {
    transitions.push("assigned");
  });
  consumer.onPartitionsRevoked!((event) => {
    transitions.push(event.lost ? "lost" : "revoked");
  });
  const run = consumer.run!({});
  join();
  await run;
  join();
  await consumer.disconnect();
  expect(transitions).toEqual(["assigned", "lost", "assigned", "revoked"]);
});

test("a stopped runner resolving commitOffsets without sending it cannot report success", async () => {
  const { consumer, join, confirm } = startup();
  const run = consumer.run!({});
  join();
  await run;
  const rows = [
    { topic: TopicName("orders"), partition: PartitionId(0), offset: KafkaOffset("3") },
  ];
  await expect(consumer.commitOffsets(rows)).rejects.toMatchObject({ retriable: true });
  confirm();
  await consumer.commitOffsets(rows);
  await consumer.disconnect();
});

test("worker-managed recovery prevents a second restart by the driver", async () => {
  const normal = startup();
  expect(normal.restart).toBeUndefined();
  await normal.consumer.disconnect();
  const managed = startup(false);
  expect(await managed.restart?.(new Error("lost broker"))).toBe(false);
  await managed.consumer.disconnect();
});

test("new consumers rotate bootstrap addresses without mutating caller configuration", async () => {
  const brokers = ["one:9092", "two:9092"];
  const connections: string[] = [];
  const client = createKafkajsClient({
    brokers,
    logLevel: logLevel.NOTHING,
    retry: { retries: 0 },
    socketFactory: ({ host }) => {
      connections.push(host);
      throw new Error("broken bootstrap");
    },
  });
  for (const expected of ["one", "two", "one"]) {
    const consumer = client.consumer({ groupId: GroupId("orders") });
    connections.length = 0;
    try {
      await expect(consumer.connect()).rejects.toThrow();
      expect(connections[0]).toBe(expected);
    } finally {
      await consumer.disconnect();
    }
  }
  expect(brokers).toEqual(["one:9092", "two:9092"]);
});
