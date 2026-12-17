import { BrokerQueue, type Delivery } from "./broker-queue.js";
import type { Codec } from "./codec.js";
import { workerInterval } from "./worker-settings.js";

interface Message {
  readonly subject: string;
  readonly seq: number;
  string(): string;
  ackAck(): Promise<boolean>;
  nak(): void;
}
interface PullConsumer {
  fetch(options: {
    max_messages: number;
    expires: number;
  }): Promise<AsyncIterable<Message> & { close(): Promise<unknown> }>;
}
export function jetStreamQueue<T>({
  client,
  subject,
  consumer,
  codec,
  expiresMs = 1000,
}: {
  client: { publish(subject: string, data: Uint8Array): Promise<unknown> };
  subject: string;
  consumer: PullConsumer;
  codec: Codec<T>;
  expiresMs?: number;
}) {
  workerInterval("expiresMs", expiresMs, 1000);
  const encoder = new TextEncoder();
  return new BrokerQueue({
    name: "JetStream",
    codec,
    send: (body) => client.publish(subject, encoder.encode(body)),
    async receive(slots, signal) {
      const batch = await consumer.fetch({ max_messages: slots, expires: expiresMs });
      const stop = () => void batch.close().catch(() => undefined);
      signal.addEventListener("abort", stop, { once: true });
      const deliveries: Delivery<{ subject: string; sequence: number }>[] = [];
      try {
        if (signal.aborted) return [];
        for await (const msg of batch) {
          deliveries.push({
            body: msg.string(),
            metadata: { subject: msg.subject, sequence: msg.seq },
            ack: async () => {
              if (!(await msg.ackAck()))
                throw new Error("JetStream did not confirm acknowledgement");
            },
            nack: () => msg.nak(),
          });
        }
        return deliveries;
      } catch (error) {
        for (const item of deliveries) item.nack();
        throw error;
      } finally {
        signal.removeEventListener("abort", stop);
        await batch.close();
      }
    },
  });
}
