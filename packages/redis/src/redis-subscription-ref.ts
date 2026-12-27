import { suspend, type Eff, type SubscriptionRef, type Throws } from "@spilne/perfect-core";
import type { Codec } from "@spilne/perfect-core/connect";
import { Stream } from "@spilne/perfect-core/stream";
import type { RedisClient } from "./redis-client.js";
import { RedisError } from "./redis-error.js";
import { RedisPubSub } from "./redis-pubsub.js";
import { RedisRef } from "./redis-ref.js";

export interface RedisSubscriptionRefConfig<A> {
  redis: RedisClient;
  key: string;
  initial: A;
  channel?: string;
  codec?: Codec<A>;
}

export class RedisSubscriptionRef<A> implements SubscriptionRef<A, Throws<RedisError>> {
  private stopped = false;

  private constructor(
    private readonly ref: RedisRef<A>,
    private readonly pubsub: RedisPubSub<A>,
    private readonly channel: string,
  ) {}

  static make<A>(
    config: RedisSubscriptionRefConfig<A>,
  ): Eff<RedisSubscriptionRef<A>, Throws<RedisError>> {
    const channel = config.channel ?? `${config.key}:changes`;
    return RedisRef.make(config).map(
      (ref) =>
        new RedisSubscriptionRef(
          ref,
          RedisPubSub.make({ redis: config.redis, channel, codec: config.codec }),
          channel,
        ),
    );
  }

  get get(): Eff<A, Throws<RedisError>> {
    return this.ref.get;
  }

  set(value: A): Eff<void, Throws<RedisError>> {
    return suspend(() =>
      this.stopped ? this.ref.set(value) : this.ref.setAndPublish(value, this.channel),
    );
  }

  update(f: (a: A) => A): Eff<void, Throws<RedisError>> {
    return suspend(() =>
      this.ref.modifyAndPublish(
        (current) => [undefined, f(current)],
        this.stopped ? "" : this.channel,
      ),
    );
  }

  get changes(): Eff<Stream<A, Throws<RedisError>>, Throws<RedisError>> {
    return this.pubsub.subscribe.flatMap((changes) =>
      this.ref.get.map((current) => Stream.of(current).concat(changes)),
    );
  }

  shutdown(): Eff<void, Throws<RedisError>> {
    return suspend(() => {
      this.stopped = true;
      return this.pubsub.shutdown();
    });
  }
}
