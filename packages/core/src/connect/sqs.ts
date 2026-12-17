import { BrokerQueue } from "./broker-queue.js";
import type { Codec } from "./codec.js";
import { workerInteger } from "./worker-settings.js";

interface Receipt {
  QueueUrl: string;
  ReceiptHandle: string;
}
interface SqsClient {
  sendMessage(
    input: { QueueUrl: string; MessageBody: string },
    options: { abortSignal: AbortSignal },
  ): Promise<unknown>;
  receiveMessage(
    input: { QueueUrl: string; MaxNumberOfMessages: number; WaitTimeSeconds: number },
    options: { abortSignal: AbortSignal },
  ): Promise<{ Messages?: { Body?: string; MessageId?: string; ReceiptHandle?: string }[] }>;
  deleteMessage(input: Receipt): Promise<unknown>;
  changeMessageVisibility(input: Receipt & { VisibilityTimeout: number }): Promise<unknown>;
}

/** AWS SDK v3 aggregated SQS client, standard queues. */
export function sqsQueue<T>({
  client,
  queueUrl,
  codec,
  waitSeconds = 10,
}: {
  client: SqsClient;
  queueUrl: string;
  codec: Codec<T>;
  waitSeconds?: number;
}) {
  workerInteger("waitSeconds", waitSeconds, { min: 0, max: 20 });
  return new BrokerQueue({
    name: "SQS",
    codec,
    send: (body, abortSignal) =>
      client.sendMessage({ QueueUrl: queueUrl, MessageBody: body }, { abortSignal }),
    async receive(slots, abortSignal) {
      const { Messages = [] } = await client.receiveMessage(
        {
          QueueUrl: queueUrl,
          WaitTimeSeconds: waitSeconds,
          MaxNumberOfMessages: Math.min(10, slots),
        },
        { abortSignal },
      );
      return Messages.map(({ Body, MessageId, ReceiptHandle }) => {
        if (!ReceiptHandle || Body === undefined) throw new Error("Incomplete SQS delivery");
        const receipt = { QueueUrl: queueUrl, ReceiptHandle };
        return {
          body: Body,
          metadata: { messageId: MessageId },
          ack: () => client.deleteMessage(receipt),
          nack: () => client.changeMessageVisibility({ ...receipt, VisibilityTimeout: 0 }),
        };
      });
    },
  });
}
