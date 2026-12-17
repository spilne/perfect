import { expect, test } from "bun:test";
import { TestQueue } from "@spilne/perfect-core/connect";
import { orders } from "./main";

test("failed acknowledgement leaves processed work eligible for replay", async () => {
  const queue = new TestQueue(["order-1"]).failOnce("ack", 0);
  const processed = new Set<string>();
  const app = orders(queue, processed);
  const first = app.start();
  expect((await first.exit)._tag).toBe("Failure");
  expect(first.diagnostics().issues.some(({ code }) => code === "ack-failed")).toBe(true);
  expect(queue.pending).toEqual(["order-1"]);
  expect(processed.has("order-1")).toBe(true);

  await app.orDie().run();
  expect(queue.pending).toEqual([]);
  expect([...processed]).toEqual(["order-1"]);
});
