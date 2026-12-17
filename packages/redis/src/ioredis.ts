import type { RedisClient } from "./redis-client.js";

export interface IoredisDriver extends Pick<
  RedisClient,
  | "get"
  | "del"
  | "exists"
  | "keys"
  | "lpush"
  | "rpush"
  | "brpop"
  | "llen"
  | "lrange"
  | "pexpire"
  | "hget"
  | "hgetall"
  | "hdel"
  | "hkeys"
  | "xack"
  | "xdel"
  | "publish"
  | "subscribe"
  | "unsubscribe"
  | "psubscribe"
  | "punsubscribe"
  | "on"
  | "eval"
> {
  duplicate(): IoredisDriver;
  disconnect(): void;
  off: NonNullable<RedisClient["off"]>;
  call(command: string, ...args: (string | number)[]): Promise<unknown>;
}

/** Borrow a client. Blocking reads and subscriptions own their duplicates. */
export function fromIoredis(driver: IoredisDriver): RedisClient {
  return {
    get: (key) => driver.get(key),
    set: (...args) => driver.call("SET", ...args),
    del: (...keys) => driver.del(...keys),
    exists: (key) => driver.exists(key),
    keys: (pattern) => driver.keys(pattern),
    async scan(...args) {
      const result = await driver.call("SCAN", ...args);
      if (
        !Array.isArray(result) ||
        typeof result[0] !== "string" ||
        !Array.isArray(result[1]) ||
        !result[1].every((k) => typeof k === "string")
      )
        throw new TypeError("Invalid SCAN response");
      return [result[0], result[1]];
    },
    lpush: (...args) => driver.lpush(...args),
    rpush: (...args) => driver.rpush(...args),
    brpop: (...args) => driver.brpop(...args),
    llen: (key) => driver.llen(key),
    lrange: (...args) => driver.lrange(...args),
    pexpire: (...args) => driver.pexpire(...args),
    async hset(key, ...args) {
      const fields = args.flatMap((a) => (typeof a === "string" ? [a] : Object.entries(a).flat()));
      const result = await driver.call("HSET", key, ...fields);
      if (typeof result !== "number") throw new TypeError("Invalid HSET response");
      return result;
    },
    hget: (...args) => driver.hget(...args),
    hgetall: (key) => driver.hgetall(key),
    hdel: (...args) => driver.hdel(...args),
    hkeys: (key) => driver.hkeys(key),
    async xadd(...args) {
      const id = await driver.call("XADD", ...args);
      if (id !== null && typeof id !== "string") throw new TypeError("Invalid XADD response");
      return id;
    },
    xgroup: (...args) => driver.call("XGROUP", ...args),
    xreadgroup: (...args) => driver.call("XREADGROUP", ...args),
    xack: (...args) => driver.xack(...args),
    xpending: (...args) => driver.call("XPENDING", ...args),
    xclaim: (...args) => driver.call("XCLAIM", ...args),
    xautoclaim: (...args) => driver.call("XAUTOCLAIM", ...args),
    xdel: (...args) => driver.call("XDEL", ...args).then(Number),
    xinfo: (...args) => driver.call("XINFO", ...args),
    publish: (...args) => driver.publish(...args),
    pubsub: (...args) => driver.call("PUBSUB", ...args),
    subscribe: (...args) => driver.subscribe(...args),
    unsubscribe: (...args) => driver.unsubscribe(...args),
    psubscribe: (...args) => driver.psubscribe(...args),
    punsubscribe: (...args) => driver.punsubscribe(...args),
    on: (event, listener) => driver.on(event, listener),
    off: (event, listener) => driver.off(event, listener),
    eval: (...args) => driver.eval(...args),
    duplicate: () => fromIoredis(driver.duplicate()),
    disconnect: () => driver.disconnect(),
  };
}
