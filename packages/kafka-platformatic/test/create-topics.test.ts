import { expect, spyOn, test } from "bun:test";
import { Admin, ResponseError } from "@platformatic/kafka";
import { TopicName } from "@spilne/perfect-kafka";
import { createPlatformaticClient } from "../src";

const CREATE_TOPICS = 19;

async function createWithBrokerError(code: number) {
  const spy = spyOn(Admin.prototype, "createTopics").mockImplementation(async () => {
    throw new ResponseError(CREATE_TOPICS, 7, { "/topics/0": [code, null] }, {});
  });
  const admin = createPlatformaticClient("localhost:9092").admin();
  try {
    await admin.createTopics!({
      topics: [{ topic: TopicName("repartition"), numPartitions: 1, replicationFactor: 1 }],
    });
  } finally {
    spy.mockRestore();
    await admin.disconnect();
  }
}

test("creating a topic that already exists succeeds", async () => {
  const TOPIC_ALREADY_EXISTS = 36;
  await expect(createWithBrokerError(TOPIC_ALREADY_EXISTS)).resolves.toBeUndefined();
});

test("other topic creation errors are reported", async () => {
  const TOPIC_AUTHORIZATION_FAILED = 29;
  await expect(createWithBrokerError(TOPIC_AUTHORIZATION_FAILED)).rejects.toBeInstanceOf(
    ResponseError,
  );
});
