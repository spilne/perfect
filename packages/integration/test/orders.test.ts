import { Kafka, logLevel } from "kafkajs";
import { GroupId } from "@spilne/perfect-kafka";
import { expect, test } from "bun:test";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import { createKafkajsClient, createKafkajsTopic } from "@spilne/perfect-kafka-kafkajs";
import { eventually, uniqueName, withAll } from "../src/infra";
import { migrate, ordersService, schema } from "../src/orders/service";

test("orders reject unsafe amounts and omit unrelated input fields", () => {
  const order = { eventId: "e1", orderId: "o1", amountCents: 200 };
  expect(schema.safeParse({ ...order, amountCents: NaN }).success).toBe(false);
  expect(schema.safeParse({ ...order, personal: "omitted" })).toEqual({
    success: true,
    data: order,
  });
});

withAll("order reference service", (ctx) => {
  test("rollback frees the inbox key and duplicate Kafka deliveries produce one outbox event", async () => {
    const pool = postgres(ctx.postgres.url);
    const db = drizzle(pool);
    const broker = ctx.kafka.broker;
    const input = uniqueName("orders");
    const output = uniqueName("accepted");
    const service = ordersService({ db, client: createKafkajsClient(broker), input, output });
    const stop = new AbortController();
    try {
      await migrate(db);
      await createKafkajsTopic(broker, input);
      await createKafkajsTopic(broker, output);
      const order = { eventId: "event1", orderId: "order1", amountCents: 199 };
      await pool`ALTER TABLE pgq_accepted_orders ADD CONSTRAINT reject_all CHECK(false)`;
      expect((await service.save(order).runExit())._tag).toBe("Failure");
      expect(await pool`SELECT * FROM orders`).toHaveLength(0);
      expect(await pool`SELECT * FROM perfect_inbox`).toHaveLength(0);
      await pool`ALTER TABLE pgq_accepted_orders DROP CONSTRAINT reject_all`;
      await service.orders
        .publishBatch([{ value: order }, { value: order }])
        .orDie()
        .run();
      const running = service.run(stop.signal);
      try {
        const events = await Promise.race([
          running,
          service.accepted
            .subscribeAck({ fromBeginning: true })
            .take(1)
            .toArray()
            .orDie()
            .run({ signal: AbortSignal.timeout(30000) }),
        ]);
        expect(events?.[0]?.value).toEqual({ ...order, kind: "OrderAccepted" });
        await eventually(async () => {
          expect(await service.outbox.metrics()).toMatchObject({ total: 0 });
          expect(await service.orders.getCommittedOffset({ group: GroupId("orders-v1") })).toBe(
            "2",
          );
        });
        expect(await pool`SELECT * FROM orders`).toHaveLength(1);
        expect(await pool`SELECT * FROM perfect_inbox`).toHaveLength(1);
        expect(await service.save(order).orDie().run()).toBe(false);
        const admin = new Kafka({ brokers: [broker], logLevel: logLevel.NOTHING }).admin();
        await admin.connect();
        try {
          expect(await admin.fetchTopicOffsets(output)).toMatchObject([
            { partition: 0, high: "1" },
          ]);
        } finally {
          await admin.disconnect();
        }
      } finally {
        stop.abort();
        await running;
      }
    } finally {
      await service.close();
      await pool.end();
    }
  }, 90000);
});
