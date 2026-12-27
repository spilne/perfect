import { expect, spyOn, test } from "bun:test";
import { Consumer } from "@platformatic/kafka";
import { GroupId } from "@spilne/perfect-kafka";
import { PassThrough } from "node:stream";
import { createPlatformaticClient } from "../src";

test("a failed rejoin wakes a pending read and late rejoin errors cannot crash shutdown", async () => {
  const ready = Promise.withResolvers<Consumer>();
  const stream = Object.assign(new PassThrough({ objectMode: true }), {
    close: async () => {
      stream.destroy();
    },
  });
  const consume = async function (this: Consumer) {
    stream.once("resume", () => ready.resolve(this));
    return stream;
  };
  const spy = spyOn(Consumer.prototype, "consume").mockImplementation(
    consume as unknown as Consumer["consume"],
  );
  try {
    const client = createPlatformaticClient("localhost:9092").consumer({
      groupId: GroupId("test"),
    });
    const pending = client.stream!()[Symbol.asyncIterator]().next();
    const native = await ready.promise;
    const failure = Object.assign(new Error("connection closed"), { canRetry: true });
    native.emit("error", failure);
    await expect(pending).rejects.toBe(failure);
    expect(stream.destroyed).toBe(true);
    await client.disconnect();
    expect(() => native.emit("error", failure)).not.toThrow();
  } finally {
    spy.mockRestore();
  }
});
