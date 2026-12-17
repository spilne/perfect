import { metrics, trace } from "@opentelemetry/api";
import { fromPromise, Retry, type AppDiagnostics } from "@spilne/perfect-core";
import type { SchemaParser } from "@spilne/perfect-core/stream";
import { kafkaConfig, type KafkaClient } from "@spilne/perfect-kafka";
import {
  PgInbox,
  PgQueue,
  PgTransactor,
  PostgresError,
  type DrizzleDb,
} from "@spilne/perfect-postgres";
import { appTelemetry, workerMetrics } from "@spilne/perfect-otel";
import { sql } from "drizzle-orm";

export interface Order {
  eventId: string;
  orderId: string;
  amountCents: number;
}
export interface Accepted extends Order {
  kind: "OrderAccepted";
}

function validId(id: unknown): id is string {
  return typeof id === "string" && /^[A-Za-z0-9_-]{1,80}$/.test(id);
}
function isOrder(value: unknown): value is Order {
  return (
    typeof value === "object" &&
    value !== null &&
    "eventId" in value &&
    validId(value.eventId) &&
    "orderId" in value &&
    validId(value.orderId) &&
    "amountCents" in value &&
    typeof value.amountCents === "number" &&
    Number.isSafeInteger(value.amountCents) &&
    value.amountCents > 0
  );
}
export const schema: SchemaParser<Order> = {
  safeParse(value) {
    if (!isOrder(value))
      return { success: false, error: "Expected an order with a positive integer amount" };
    const { eventId, orderId, amountCents } = value;
    return { success: true, data: { eventId, orderId, amountCents } };
  },
};

const queue = "accepted_orders";
const consumer = "orders-v1";
export async function migrate(db: DrizzleDb) {
  await db.execute(sql`CREATE TABLE IF NOT EXISTS orders (
    order_id text PRIMARY KEY,event_id text NOT NULL UNIQUE,
    amount_cents bigint NOT NULL CHECK(amount_cents>0),
    accepted_at timestamptz NOT NULL DEFAULT now()
  )`);
  await PgInbox.create(db, consumer);
  await PgQueue.create<Accepted>(db, queue);
}

function telemetry(name: string) {
  const meter = metrics.getMeter("perfect.orders");
  const observer = appTelemetry({ name, meter, tracer: trace.getTracer("perfect.orders") });
  return {
    onSample: workerMetrics(meter, name).onSample,
    onState: (event: AppDiagnostics) => {
      console.info(
        JSON.stringify({
          name,
          state: event.state,
          status: event.status,
          elapsedMs: event.elapsedMs,
        }),
      );
      observer(event);
    },
  };
}

export function ordersService(options: {
  db: DrizzleDb;
  client: KafkaClient;
  input: string;
  output: string;
}) {
  const { db, client, input, output } = options;
  if (input.trim() === output.trim()) throw new Error("Input and output topics must differ");
  const orders = kafkaConfig({ client, topic: input, group: consumer, schema }).build();
  const accepted = kafkaConfig<Accepted>()
    .client(client)
    .topic(output)
    .group("accepted-audit")
    .build();
  const pg = PgTransactor.make({ db });
  const inbox = PgInbox.wrap(consumer);
  const outbox = PgQueue.wrap<Accepted>({
    db,
    queue,
    pollIntervalMs: 250,
    maxAttempts: 12,
    defaultVtSeconds: 90,
  });
  const save = (order: Order) =>
    pg.transact(function* () {
      const write = pg.withHandle(({ db: tx }) =>
        fromPromise(
          () =>
            tx.execute(sql`INSERT INTO orders(order_id,event_id,amount_cents)
        VALUES(${order.orderId},${order.eventId},${order.amountCents})`),
          (cause) => new PostgresError({ operation: "order.insert", cause }),
        ),
      );
      return yield* inbox.once(
        pg,
        order.eventId,
        write.flatMap(() => outbox.publishIn(pg, { ...order, kind: "OrderAccepted" })),
      );
    });

  const ingest = telemetry("order-ingest");
  const relay = telemetry("order-relay");
  const retry = Retry.exponential("100ms").limit(2).withFullJitter();
  const intake = orders
    .worker({ onMissingOffset: "earliest", commitIntervalMs: 500 })
    .parallel(4)
    .recover()
    .monitor({ onSample: ingest.onSample })
    .timeout("5s")
    .retry(retry)
    .drainWithin("25s")
    .handle(save);
  const publisher = outbox
    .worker()
    .parallel(4)
    .monitor({ onSample: relay.onSample })
    .timeout("10s")
    .retry(retry)
    .drainWithin("40s")
    .handle((event) => accepted.publish(event, { key: event.orderId }));

  async function run(signal: AbortSignal) {
    const reader = intake.start({ signal, onState: ingest.onState });
    const writer = publisher.start({ signal, onState: relay.onState });
    await Promise.race([reader.exit, writer.exit]);
    const outcomes = await Promise.all([reader.stop(), writer.stop()]);
    const errors = outcomes.flatMap((exit) => (exit._tag === "Failure" ? [exit.cause] : []));
    if (errors.length) throw new AggregateError(errors, "Order worker failure");
    if (!signal.aborted) throw new Error("Order worker ended unexpectedly");
  }
  async function close() {
    await Promise.all([orders.disconnect(), accepted.disconnect()]);
  }
  return { run, close, save, orders, accepted, outbox };
}
