import { closeIdleConnections, redisBlocking } from "../src/internal";
import { describe, expect, test } from "bun:test";
import { run, runExit, Exit } from "@spilne/perfect-core";
import { RedisQueue } from "../src/redis-queue";
import type { RedisClient } from "../src/redis-client";

// A fake Redis whose BRPOP times out (returns null) a few times before an
// item shows up, like an idle queue being polled.
function fakeRedis(emptyPolls: number) {
  let opened = 0;
  let closed = 0;
  let polls = 0;
  let next = 0;
  const connection = (): RedisClient =>
    ({
      brpop: async () => {
        polls++;
        if (polls % (emptyPolls + 1) !== 0) return null;
        return ["{jobs}:data", String(next++)];
      },
      disconnect() {
        closed++;
      },
    }) as Partial<RedisClient> as RedisClient;
  const redis = {
    duplicate: () => {
      opened++;
      return connection();
    },
    hget: async () => null, // the queue is not closed
  } as Partial<RedisClient> as RedisClient;
  return { redis, opened: () => opened, closed: () => closed };
}

describe("blocking Redis commands reuse their connection", () => {
  test("cancelling during connection acquisition skips the command and closes the late client", async () => {
    const pending = Promise.withResolvers<RedisClient>();
    const closed = Promise.withResolvers<void>();
    const redis = { duplicate: () => pending.promise } as RedisClient;
    let calls = 0;
    const controller = new AbortController();
    const exit = runExit(
      redisBlocking(redis, "take", async () => ++calls),
      { signal: controller.signal },
    );
    controller.abort();
    expect(Exit.isInterrupted(await exit)).toBe(true);
    pending.resolve({ disconnect: () => closed.resolve() } as RedisClient);
    await closed.promise;
    expect(calls).toBe(0);
  });

  test("interrupting an active command closes its connection only once", async () => {
    const started = Promise.withResolvers<void>();
    const result = Promise.withResolvers<number>();
    const returned = Promise.withResolvers<number>();
    let closes = 0;
    const redis = {
      duplicate: () => ({
        disconnect() {
          closes++;
        },
      }),
    } as RedisClient;
    const controller = new AbortController();
    const exit = runExit(
      redisBlocking(
        redis,
        "take",
        () => {
          started.resolve();
          return result.promise;
        },
        { giveBack: returned.resolve },
      ),
      { signal: controller.signal },
    );
    await started.promise;
    controller.abort();
    expect(Exit.isInterrupted(await exit)).toBe(true);
    result.resolve(7);
    expect(await returned.promise).toBe(7);
    expect(closes).toBe(1);
  });

  test("a take that polls several times opens one connection", async () => {
    const fake = fakeRedis(5);
    const queue = RedisQueue.make<number>({ redis: fake.redis, key: "jobs", pollIntervalMs: 1 });
    expect(await run(queue.take().orDie())).toBe(0);
    expect(fake.opened()).toBe(1);
    closeIdleConnections(fake.redis);
  });

  test("takes one after another share the connection", async () => {
    const fake = fakeRedis(0);
    const queue = RedisQueue.make<number>({ redis: fake.redis, key: "jobs", pollIntervalMs: 1 });
    for (let i = 0; i < 10; i++) expect(await run(queue.take().orDie())).toBe(i);
    expect(fake.opened()).toBe(1);
    closeIdleConnections(fake.redis);
    closeIdleConnections(fake.redis);
    expect(fake.closed()).toBe(1);
    expect(await run(queue.take().orDie())).toBe(10);
    expect(fake.opened()).toBe(2);
    closeIdleConnections(fake.redis);
  });

  test("an idle connection is closed after a short while", async () => {
    const fake = fakeRedis(0);
    const queue = RedisQueue.make<number>({ redis: fake.redis, key: "jobs", pollIntervalMs: 1 });
    await run(queue.take().orDie());
    expect(fake.closed()).toBe(0);
    await new Promise((r) => setTimeout(r, 1_100));
    expect(fake.closed()).toBe(1);
  });
});
