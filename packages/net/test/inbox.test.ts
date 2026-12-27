import { expect, test } from "bun:test";
import { run } from "@spilne/perfect-core";
import { Inbox } from "../src/inbox";

test("pending reads receive messages in order and all finish on close", async () => {
  const inbox = new Inbox<number, never>(
    10,
    () => {},
    () => {},
  );
  const reads = [1, 2, 3].map(() => run(inbox.take, { signal: AbortSignal.timeout(500) }));
  await new Promise((resolve) => setTimeout(resolve, 0));
  inbox.push(1);
  inbox.end();
  expect(await Promise.all(reads)).toEqual([[1], undefined, undefined]);
});
