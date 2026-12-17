import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import { createKafkajsClient } from "@spilne/perfect-kafka-kafkajs";
import { migrate, ordersService } from "./service";

function env(key: string) {
  const value = process.env[key]?.trim();
  if (!value) throw new Error("Missing " + key);
  return value;
}
async function main() {
  const command = process.argv[2] ?? "run";
  if (command !== "run" && command !== "migrate") throw new Error("Use migrate or run");
  const pool = postgres(env("DATABASE_URL"), {
    max: 12,
    connect_timeout: 5,
    connection: { statement_timeout: 4000 },
  });
  try {
    const db = drizzle(pool);
    if (command === "migrate") return await migrate(db);
    const brokers = env("KAFKA_BROKERS")
      .split(",")
      .map((b) => b.trim());
    const client = createKafkajsClient({
      clientId: "perfect-orders",
      brokers,
      ssl: process.env.KAFKA_TLS !== "false",
      retry: { retries: 3 },
    });
    const service = ordersService({
      db,
      client,
      input: env("ORDERS_TOPIC"),
      output: env("ACCEPTED_TOPIC"),
    });
    const controller = new AbortController();
    const stop = () => controller.abort();
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
    try {
      await service.run(controller.signal);
    } finally {
      process.off("SIGINT", stop);
      process.off("SIGTERM", stop);
      await service.close();
    }
  } finally {
    await pool.end({ timeout: 5 });
  }
}

if (import.meta.main)
  main().catch((error) => {
    console.error(error instanceof Error ? error.message : "Order service failed");
    process.exitCode = 1;
  });
