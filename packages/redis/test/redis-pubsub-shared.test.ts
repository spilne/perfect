import { describe, expect, test } from "bun:test";
import { RedisPubSub } from "../src/redis-pubsub";
import type { RedisClient } from "../src/redis-client";
import { fakeListeners } from "./fake-listeners";
import { runUnchecked } from "./run-unchecked";

// A fake Redis that counts subscriber connections and SUBSCRIBE calls.
function fakeRedis() {
  let connections = 0;
  let closed = 0;
  const subscribeCalls: string[] = [];
  const unsubscribeCalls: string[] = [];
  const listeners = fakeListeners();
  const subscriber: Partial<RedisClient> = {
    async subscribe(channel) {
      subscribeCalls.push(channel);
    },
    async unsubscribe(channel) {
      unsubscribeCalls.push(channel);
    },
    on(event, listener) {
      listeners[event].add(listener);
    },
    off(event, listener) {
      listeners[event].delete(listener);
    },
    disconnect() {
      closed++;
    },
  };
  const client: Partial<RedisClient> = {
    duplicate() {
      connections++;
      return subscriber as RedisClient;
    },
    async publish(channel, message) {
      for (const listener of listeners.message) listener(channel, message);
      return 1;
    },
  };
  return {
    client: client as RedisClient,
    listeners,
    connections: () => connections,
    closed: () => closed,
    subscribeCalls,
    unsubscribeCalls,
  };
}

describe("RedisPubSub shares one subscriber connection", () => {
  test("many subscriptions open one connection and subscribe once", async () => {
    const fake = fakeRedis();
    const pubsub = RedisPubSub.make<number>({ redis: fake.client, channel: "events" });

    const streams = await Promise.all([1, 2, 3].map(() => runUnchecked(pubsub.subscribe)));
    const received = streams.map((stream) => runUnchecked(stream.take(1).toArray()));
    await runUnchecked(pubsub.publish(42));

    expect(await Promise.all(received)).toEqual([[42], [42], [42]]);
    expect(fake.connections()).toBe(1);
    expect(fake.subscribeCalls).toEqual(["events"]);
  });

  test("the channel stays subscribed until the last subscriber leaves", async () => {
    const fake = fakeRedis();
    const pubsub = RedisPubSub.make<number>({ redis: fake.client, channel: "events" });

    const first = await runUnchecked(pubsub.subscribe);
    const second = await runUnchecked(pubsub.subscribe);
    // The first subscriber takes one message and leaves.
    const firstDone = runUnchecked(first.take(1).toArray());
    const secondGot = runUnchecked(second.take(2).toArray());
    await runUnchecked(pubsub.publish(1));
    await firstDone;
    expect(fake.unsubscribeCalls).toEqual([]);

    // The second still receives, then leaves too: now Redis unsubscribes
    // and the connection is closed.
    await runUnchecked(pubsub.publish(2));
    expect(await secondGot).toEqual([1, 2]);
    expect(fake.unsubscribeCalls).toEqual(["events"]);
    expect(fake.closed()).toBe(1);
  });
});

test("a failed Redis connection releases listeners and late close cannot invalidate its replacement", async () => {
  const fake = fakeRedis();
  const bus = RedisPubSub.make<number>({ redis: fake.client, channel: "events" });
  const first = await runUnchecked(bus.subscribe);
  const [lateClose] = fake.listeners.close;
  for (const listener of fake.listeners.error) listener(new Error("network reset"));
  expect(fake.closed()).toBe(1);
  expect(fake.listeners.message.size).toBe(0);
  expect((await first.head().runExit())._tag).toBe("Failure");
  const second = await runUnchecked(bus.subscribe);
  lateClose!();
  const third = await runUnchecked(bus.subscribe);
  expect(fake.connections()).toBe(2);
  await runUnchecked(bus.publish(42));
  expect(await runUnchecked(second.head())).toBe(42);
  expect(await runUnchecked(third.head())).toBe(42);
  expect(fake.closed()).toBe(2);
});

test("shutdown during a pending duplicate closes the late connection without subscribing", async () => {
  const fake = fakeRedis();
  const opening = Promise.withResolvers<RedisClient>();
  const started = Promise.withResolvers<void>();
  const duplicate = fake.client.duplicate.bind(fake.client);
  fake.client.duplicate = () => {
    started.resolve();
    return opening.promise;
  };
  const bus = RedisPubSub.make<number>({ redis: fake.client, channel: "events" });
  const pending = runUnchecked(bus.subscribe);
  await started.promise;
  await runUnchecked(bus.shutdown());
  opening.resolve(await duplicate());
  const stream = await pending;
  expect(fake.subscribeCalls).toEqual([]);
  expect(fake.closed()).toBe(1);
  expect(await runUnchecked(stream.toArray())).toEqual([]);
});

test("cancelling during SUBSCRIBE releases the pending connection and listener", async () => {
  const fake = fakeRedis();
  const started = Promise.withResolvers<void>();
  const ready = Promise.withResolvers<void>();
  const client = await fake.client.duplicate();
  client.subscribe = () => {
    started.resolve();
    return ready.promise;
  };
  const bus = RedisPubSub.make<number>({ redis: fake.client, channel: "events" });
  const stop = new AbortController();
  const pending = bus.subscribe.runExit({ signal: stop.signal });
  await started.promise;
  stop.abort();
  try {
    expect((await pending)._tag).toBe("Failure");
    expect(fake.closed()).toBe(1);
    expect(fake.listeners.message.size).toBe(0);
  } finally {
    ready.resolve();
  }
});

test("shutdown closes the shared socket without waiting for queued unsubscribe commands", async () => {
  const fake = fakeRedis();
  const client = await fake.client.duplicate();
  client.psubscribe = async () => {};
  client.punsubscribe = async () => {
    throw new Error("socket unavailable");
  };
  const bus = RedisPubSub.make<number>({ redis: fake.client, channel: "events" });
  const channel = await runUnchecked(bus.subscribe);
  const pattern = await runUnchecked(bus.subscribePattern("events*"));
  await runUnchecked(bus.shutdown());
  expect(await runUnchecked(channel.toArray())).toEqual([]);
  expect(await runUnchecked(pattern.toArray())).toEqual([]);
  expect(fake.closed()).toBe(1);
  expect(fake.unsubscribeCalls).toEqual([]);
});
