// Run with DATABASE_URL set and the pgmq extension installed.
import { Cause, sync } from "@spilne/perfect-core";
import { pgmqConfig } from "../src/pgmq";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";

if (import.meta.main) {
  // >>> example: pgmq-worker
  const sql = postgres(process.env.DATABASE_URL!);
  const stop = new AbortController();
  process.once("SIGTERM", () => stop.abort());
  process.once("SIGINT", () => stop.abort());

  try {
    const jobs = await pgmqConfig<{ orderId: string }>({ db: drizzle(sql), queue: "order_jobs" })
      .consumer({ visibilityTimeoutSeconds: 60, ackMode: "archive" })
      .create();

    await jobs.publish({ orderId: "o-42" }).orDie().run();

    const app = jobs
      .worker({ concurrency: 4, autoRenew: true })
      .handle((job, { msgId, readCt }) =>
        sync(() => console.log("Processing", job.orderId, { msgId, readCt })),
      );

    const exit = await app.runExit({ signal: stop.signal });
    if (exit._tag === "Failure" && !Cause.isInterruptedOnly(exit.cause)) {
      throw Cause.squash(exit.cause);
    }
  } finally {
    await sql.end();
  }
  // <<< example
}
