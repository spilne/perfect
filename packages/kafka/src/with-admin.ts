import type { KafkaAdmin, KafkaClient } from "./kafka-types.js";

export async function withAdmin<A>(
  kafka: KafkaClient,
  use: (admin: KafkaAdmin) => Promise<A>,
): Promise<A> {
  const admin = kafka.admin();
  try {
    await admin.connect();
    return await use(admin);
  } finally {
    await admin.disconnect();
  }
}
