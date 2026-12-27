import { Retry, sync } from "@spilne/perfect-core";
import { TestQueue } from "@spilne/perfect-core/connect";

export function orders(queue: TestQueue<string>, processed: Set<string>) {
  return queue
    .worker()
    .parallel(2)
    .timeout("1s")
    .retry(Retry.exponential("50ms").limit(2))
    .drainWithin("5s")
    .handle((id) => sync(() => processed.add(id)));
}

if (import.meta.main) {
  const queue = new TestQueue(["order-1", "order-2"]);
  if (Bun.argv.includes("--fail-ack")) queue.failOnce("ack", 0);
  const processed = new Set<string>();
  const handle = orders(queue, processed).start();
  const exit = await handle.exit;
  console.log({
    processed: [...processed],
    pending: queue.pending,
    issues: handle.diagnostics().issues,
  });
  if (exit._tag === "Failure") process.exitCode = 1;
}
