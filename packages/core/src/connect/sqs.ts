import { type Quarantine, BrokerQueue } from "./broker-queue.js";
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
    input: {
      QueueUrl: string;
      MaxNumberOfMessages: number;
      VisibilityTimeout?: number;
      WaitTimeSeconds: number;
    },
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
  quarantine,
  waitSeconds = 10,
  autoRenewSeconds,
}: {
  client: SqsClient;
  queueUrl: string;
  codec: Codec<T>;
  quarantine?: Quarantine;
  waitSeconds?: number;
  autoRenewSeconds?: number;
}) {
  workerInteger("waitSeconds", waitSeconds, { min: 0, max: 20 });
  if (autoRenewSeconds !== undefined)
    workerInteger("autoRenewSeconds", autoRenewSeconds, { max: 43200 });
  return new BrokerQueue({
    renewEveryMs: autoRenewSeconds === undefined ? undefined : autoRenewSeconds * 500,
    name: "SQS",
    codec,
    quarantine,
    send: (body, abortSignal) =>
      client.sendMessage({ QueueUrl: queueUrl, MessageBody: body }, { abortSignal }),
    async receive(slots, abortSignal) {
      const { Messages = [] } = await client.receiveMessage(
        {
          QueueUrl: queueUrl,
          WaitTimeSeconds: waitSeconds,
          ...(autoRenewSeconds === undefined ? {} : { VisibilityTimeout: autoRenewSeconds }),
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
          renew:
            autoRenewSeconds === undefined
              ? undefined
              : () =>
                  client.changeMessageVisibility({
                    ...receipt,
                    VisibilityTimeout: autoRenewSeconds,
                  }),
          ack: () => client.deleteMessage(receipt),
          nack: () => client.changeMessageVisibility({ ...receipt, VisibilityTimeout: 0 }),
        };
      });
    },
  });
}
