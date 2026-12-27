import { PgmqQueue, type PgmqQueueConfig, type PgmqWorkerOptions } from "./pgmq-queue.js";

export function pgmqConfig<T>(options: PgmqQueueConfig<T>): PgmqConfigBuilder<T> {
  return new PgmqConfigBuilder({ ...options });
}

export class PgmqConfigBuilder<T> {
  constructor(private readonly config: PgmqQueueConfig<T>) {}
  fifo(enabled = true): PgmqConfigBuilder<T> {
    return pgmqConfig({ ...this.config, fifo: enabled });
  }
  consumer(options: Omit<PgmqWorkerOptions, "concurrency" | "autoRenew">): PgmqConfigBuilder<T> {
    return pgmqConfig({
      ...this.config,
      defaultVt: options.visibilityTimeoutSeconds ?? this.config.defaultVt,
      defaultPollIntervalMs: options.pollIntervalMs ?? this.config.defaultPollIntervalMs,
      defaultAckMode: options.ackMode ?? this.config.defaultAckMode,
    });
  }
  build(): PgmqQueue<T> {
    return PgmqQueue.wrap({ ...this.config });
  }
  create(): Promise<PgmqQueue<T>> {
    const { db, queue, ...config } = this.config;
    return PgmqQueue.create(db, queue, config);
  }
  worker(options?: PgmqWorkerOptions): ReturnType<PgmqQueue<T>["worker"]> {
    return this.build().worker(options);
  }
}
