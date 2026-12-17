import { type Quarantine, BrokerQueue } from "./broker-queue.js";
import type { Codec } from "./codec.js";

interface RabbitMessage {
  content: Uint8Array;
  fields: { deliveryTag: number; redelivered: boolean };
}
interface ConfirmChannel<M extends RabbitMessage> {
  get(queue: string, options: { noAck: false }): Promise<M | false>;
  ack(message: M): void;
  nack(message: M, allUpTo: boolean, requeue: boolean): void;
  sendToQueue(
    queue: string,
    body: Buffer,
    options: { persistent: true },
    callback: (error: unknown) => void,
  ): boolean;
}

/** Use a dedicated amqplib ConfirmChannel for an existing queue. */
export function rabbitQueue<T, M extends RabbitMessage>({
  channel,
  queue,
  codec,
  quarantine,
  idleMs,
}: {
  channel: ConfirmChannel<M>;
  queue: string;
  codec: Codec<T>;
  quarantine?: Quarantine;
  idleMs?: number;
}) {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  return new BrokerQueue({
    name: "RabbitMQ",
    codec,
    quarantine,
    idleMs,
    send: (body) =>
      new Promise<void>((resolve, reject) => {
        channel.sendToQueue(queue, Buffer.from(body), { persistent: true }, (error) =>
          error ? reject(error) : resolve(),
        );
      }),
    async receive(slots, signal) {
      const messages: M[] = [];
      try {
        while (messages.length < slots && !signal.aborted) {
          const message = await channel.get(queue, { noAck: false });
          if (!message) break;
          messages.push(message);
        }
        return messages.map((msg) => ({
          body: decoder.decode(msg.content),
          metadata: { deliveryTag: msg.fields.deliveryTag, redelivered: msg.fields.redelivered },
          ack: () => channel.ack(msg),
          nack: () => channel.nack(msg, false, true),
        }));
      } catch (error) {
        for (const msg of messages) channel.nack(msg, false, true);
        throw error;
      }
    },
  });
}
