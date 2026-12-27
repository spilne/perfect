import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { fail } from "@spilne/perfect-core";
import { CheckpointName } from "@spilne/perfect-core/connect";
import Redis from "ioredis";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import {
  fromIoredis,
  RedisCacheStore,
  RedisChannel,
  RedisCircuitBreaker,
  RedisRateLimiter,
  RedisStateBackend,
  RedisSubscriptionRef,
  type RedisClient,
} from "../src";
import { runUnchecked } from "./run-unchecked";

const dockerAvailable = (() => {
  try {
    return Bun.spawnSync(["docker", "info"], { stdout: "ignore", stderr: "ignore" }).exitCode === 0;
  } catch {
    return false;
  }
})();

describe.skipIf(!dockerAvailable)("correctness — redis:7-alpine", () => {
  let container: StartedTestContainer;
  let driver: Redis;
  let redis: RedisClient;

  beforeAll(async () => {
    container = await new GenericContainer("redis:7-alpine")
      .withExposedPorts(6379)
      .withWaitStrategy(
        Wait.forAll([Wait.forLogMessage("Ready to accept connections"), Wait.forListeningPorts()]),
      )
      .withStartupTimeout(120_000)
      .start();
    driver = new Redis({ host: container.getHost(), port: container.getMappedPort(6379) });
    redis = fromIoredis(driver);
  }, 180_000);

  afterAll(async () => {
    driver?.disconnect();
    await container?.stop();
  });

  test("a probe abandoned by a crashed process does not leave the circuit stuck", async () => {
    const key = "breaker-abandoned";
    const breaker = RedisCircuitBreaker.make({
      redis,
      key,
      failureThreshold: 1,
      resetTimeoutMs: 0,
    });
    // What a process leaves behind when it dies while probing.
    await driver.hset(key, { state: "half-open", version: 2, probe: 1, probeAt: 1 });

    expect(await runUnchecked(breaker.protect(fail("probed")).either())).toMatchObject({
      left: "probed",
    });
  });

  test("cache clear treats glob characters in the prefix literally", async () => {
    const cache = RedisCacheStore.make<string, string>({ redis, prefix: "app[1]:" });
    await driver.set("app1:unrelated", "keep");
    await runUnchecked(cache.set("mine", "x"));

    expect(await runUnchecked(cache.size)).toBe(1);
    await runUnchecked(cache.clear());

    expect(await driver.get("app1:unrelated")).toBe("keep");
    expect(await driver.exists("app[1]:mine")).toBe(0);
  });

  test("checkpointing empty state replaces an older checkpoint of the same name", async () => {
    const state = new RedisStateBackend<number>({ redis, key: "empty-checkpoint" });
    const name = CheckpointName("cp");
    await state.put("stale", 1);
    await state.checkpoint({ name });
    await state.delete("stale");
    await state.checkpoint({ name });

    await state.restore({ name });

    expect(await state.get("stale")).toBeUndefined();
  });

  test("a channel subscription stream can be run again", async () => {
    const channel = RedisChannel.make<number>({ redis, channel: "rerun" });
    const stream = channel.subscribe();
    const receive = async () => {
      const next = stream
        .head()
        .orDie()
        .run({ signal: AbortSignal.timeout(3000) });
      let ended = false;
      void next.finally(() => (ended = true));
      while (!ended && (await runUnchecked(channel.subscriberCount())) === 0) await Bun.sleep(5);
      await runUnchecked(channel.publish(1));
      const value = await next;
      while ((await runUnchecked(channel.subscriberCount())) > 0) await Bun.sleep(5);
      return value;
    };

    expect(await receive()).toBe(1);
    expect(await receive()).toBe(1);
  }, 10_000);

  test("subscribers see the final value last when writers race", async () => {
    // The first writer's separate PUBLISH is delayed, as on a slow network.
    const slow: RedisClient = {
      ...redis,
      publish: async (channel, message) => {
        await Bun.sleep(100);
        return redis.publish(channel, message);
      },
    };
    const config = { key: "racing-ref", initial: 0 };
    const first = await runUnchecked(RedisSubscriptionRef.make({ redis: slow, ...config }));
    const second = await runUnchecked(RedisSubscriptionRef.make({ redis, ...config }));
    const seen: string[] = [];
    const watcher = driver.duplicate();
    watcher.on("message", (_channel, message) => seen.push(message));
    await watcher.subscribe("racing-ref:changes");

    const writeFirst = runUnchecked(first.set(1));
    await Bun.sleep(30);
    await runUnchecked(second.update(() => 2));
    await writeFirst;
    await Bun.sleep(50);
    watcher.disconnect();

    expect(seen.at(-1)).toBe(String(await runUnchecked(second.get)));
  });

  test("a fractional rate limit window does not fail or leak slots", async () => {
    const limiter = RedisRateLimiter.make({
      redis,
      key: "fractional",
      limit: 2,
      windowMs: 10_000 / 3,
    });

    expect(await runUnchecked(limiter.tryAcquire)).toBe(true);
    expect(await runUnchecked(limiter.tryAcquire)).toBe(true);
    expect(await runUnchecked(limiter.tryAcquire)).toBe(false);
  });
});
