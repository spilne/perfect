import { expect, test } from "bun:test";
import { fail, sleep, succeed } from "../src";
import { BrokerQueue, jetStreamQueue, rabbitQueue, sqsQueue } from "../src/connect";

const codec = {
  encode: (n: number) => n,
  decode: (raw: unknown) => {
    if (typeof raw !== "number") throw new TypeError("expected number");
    return raw;
  },
};

test("worker failure releases unacknowledged leases and stops polling", async () => {
  const released: number[] = [];
  let reads = 0;
  const q = new BrokerQueue({
    name: "test",
    codec,
    send: async () => {},
    receive: async (slots) => {
      expect(slots).toBe(2);
      reads++;
      return [1, 2].map((n) => ({
        body: String(n),
        metadata: {},
        ack: () => {
          throw new Error("unexpected ack");
        },
        nack: () => {
          released.push(n);
        },
      }));
    },
  });
  expect(() => q.worker({ concurrency: 0 })).toThrow("concurrency");
  const exit = await q
    .worker({ concurrency: 2 })
    .handle(() => fail("offline"))
    .runExit();
  expect(exit._tag).toBe("Failure");
  expect(reads).toBe(1);
  expect(released.sort()).toEqual([1, 2]);
});

test("SQS streams restart, use the current receipt once, and hide receipts from metadata", async () => {
  let reads = 0;
  const actions: string[] = [];
  const q = sqsQueue({
    queueUrl: "orders",
    codec,
    client: {
      sendMessage: async ({ MessageBody }) => actions.push(MessageBody),
      receiveMessage: async () => ({
        Messages: [{ Body: "42", ReceiptHandle: String(++reads), MessageId: "id" }],
      }),
      deleteMessage: async ({ ReceiptHandle }) => actions.push("ack" + ReceiptHandle),
      changeMessageVisibility: async ({ ReceiptHandle, VisibilityTimeout }) =>
        actions.push("release" + ReceiptHandle + "@" + VisibilityTimeout),
    },
  });
  await q.publish(42).orDie().run();
  const read = q.subscribeAck().take(1).toArray().orDie();
  const [first] = await read.run();
  expect(first!.metadata).toEqual({ messageId: "id" });
  await first!.nack().orDie().run();
  expect((await first!.ack().runExit())._tag).toBe("Failure");
  expect(await q.subscribe().take(1).toArray().orDie().run()).toEqual([42]);
  expect(actions).toEqual(["42", "release1@0", "ack2"]);
});

test("RabbitMQ rejects invalid payloads, requeues them and waits for publisher confirmation", async () => {
  let releases = 0;
  const q = rabbitQueue({
    queue: "billing",
    codec,
    channel: {
      sendToQueue: (_q, _body, _options, confirm) => {
        confirm(new Error("nack"));
        return true;
      },
      get: async () => ({
        content: Buffer.from('"oops"'),
        fields: { deliveryTag: 1, redelivered: false },
      }),
      ack: () => {
        throw new Error("unexpected ack");
      },
      nack: (_, all, requeue) => {
        expect([all, requeue]).toEqual([false, true]);
        releases++;
      },
    },
  });
  expect(await q.publish(1).runExit()).toMatchObject({
    _tag: "Failure",
    cause: { error: { operation: "publish" } },
  });
  expect(await q.subscribe().take(1).drain().runExit()).toMatchObject({
    _tag: "Failure",
    cause: { error: { operation: "receive" } },
  });
  expect(releases).toBe(1);
});

test("JetStream closes the batch and treats an unconfirmed ack as a worker failure", async () => {
  let closed = 0;
  const q = jetStreamQueue({
    subject: "jobs",
    codec,
    client: { publish: async () => {} },
    consumer: {
      fetch: async () => ({
        close: async () => {
          closed++;
        },
        async *[Symbol.asyncIterator]() {
          yield {
            seq: 7,
            subject: "jobs",
            string: () => "1",
            nak: () => {},
            working: () => {},
            ackAck: async () => false,
          };
        },
      }),
    },
  });
  const handle = q
    .worker()
    .drainWithin("2s")
    .handle(() => succeed(undefined))
    .start();
  expect((await handle.exit)._tag).toBe("Failure");
  expect(handle.metrics()).toMatchObject({ handled: 1, ackFailures: 1 });
  expect(closed).toBe(1);
});

test("quarantine must succeed before settling a malformed delivery", async () => {
  const actions: string[] = [];
  let reads = 0;
  const q = new BrokerQueue({
    name: "test",
    codec,
    send: async () => {},
    quarantine: async ({ body }) => {
      actions.push("saved:" + body);
    },
    receive: async () =>
      [reads++ === 0 ? "?" : "1"].map((body) => ({
        body,
        metadata: {},
        ack: () => {
          actions.push("ack");
        },
        nack: () => {
          actions.push("nack");
        },
      })),
  });
  const result = await q
    .records()
    .map((record) => record.value)
    .take(1)
    .toArray()
    .orDie()
    .run();
  expect(result).toEqual([1]);
  expect(actions.slice(0, 2)).toEqual(["saved:?", "ack"]);
  const rejected = new BrokerQueue({
    name: "test",
    codec,
    send: async () => {},
    quarantine: async () => {
      throw new Error("offline");
    },
    receive: async () => [
      {
        body: "?",
        metadata: {},
        ack: () => {
          actions.push("ack");
        },
        nack: () => {
          actions.push("nack");
        },
      },
    ],
  });
  expect(await rejected.records().take(1).drain().runExit()).toMatchObject({
    _tag: "Failure",
    cause: { error: { operation: "quarantine" } },
  });
  expect(actions.at(-1)).toBe("nack");
});

test("SQS renewal failure interrupts work and releases the same receipt without deleting it", async () => {
  const actions: string[] = [];
  const q = sqsQueue({
    queueUrl: "orders",
    codec,
    autoRenewSeconds: 1,
    client: {
      sendMessage: async () => {},
      receiveMessage: async ({ VisibilityTimeout }) => {
        actions.push("lease:" + VisibilityTimeout);
        return { Messages: [{ Body: "1", ReceiptHandle: "token" }] };
      },
      deleteMessage: async () => actions.push("delete"),
      changeMessageVisibility: async ({ ReceiptHandle, VisibilityTimeout }) => {
        actions.push(ReceiptHandle + ":" + VisibilityTimeout);
        if (VisibilityTimeout > 0) throw new Error("lost");
      },
    },
  });
  const result = await q
    .worker()
    .handle(() => sleep("1m"))
    .runExit({ signal: AbortSignal.timeout(4000) });
  expect(result).toMatchObject({ _tag: "Failure", cause: { error: { operation: "renew" } } });
  expect(actions).toEqual(["lease:1", "token:1", "token:0"]);
});
