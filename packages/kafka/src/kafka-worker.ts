import {
  Cause,
  resolveMs,
  type DurationInput,
  RetryPolicy,
  retry,
  suspend,
  sync,
  type Eff,
  type Throws,
} from "@spilne/perfect-core";
import { KafkaError } from "./kafka-error.js";
import type { KafkaTopic, KafkaRecordMetadata, PartitionProcessingOptions } from "./kafka-topic.js";
import {
  workerInteger,
  workerInterval,
  WorkerDrain,
  WorkerPlan,
  type DrainingWorker,
  WorkerStats,
  type WorkerHealth,
} from "@spilne/perfect-core/connect";
import type { KafkaMonitorOptions, KafkaHealth } from "./subscription-monitor.js";

export interface KafkaRecoveryOptions {
  readonly times?: number;
  readonly initialDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly when?: (error: KafkaError) => boolean;
  readonly onRetry?: (event: { attempt: number; delayMs: number; error: KafkaError }) => void;
}

function transient(error: KafkaError): boolean {
  const cause = error.cause;
  if (!cause || typeof cause !== "object") return false;
  if ("retriable" in cause) return cause.retriable === true;
  if ("canRetry" in cause) return cause.canRetry === true;
  return (
    "code" in cause &&
    ["ETIMEDOUT", "ECONNRESET", "ECONNREFUSED", "EPIPE", "EAI_AGAIN"].includes(String(cause.code))
  );
}

export type KafkaWorkerOptions = Partial<
  Pick<
    PartitionProcessingOptions,
    "concurrency" | "maxInFlight" | "commitIntervalMs" | "onMissingOffset"
  >
>;

export type KafkaWorkerHealth = KafkaHealth & WorkerHealth;
export type KafkaWorkerMonitorOptions = Omit<KafkaMonitorOptions, "onSample"> & {
  onSample: (sample: KafkaWorkerHealth) => void | Promise<void>;
};

export class KafkaWorkerBuilder<T> {
  private recovery?: KafkaRecoveryOptions;
  private monitoring?: KafkaWorkerMonitorOptions;

  constructor(
    private readonly topic: KafkaTopic<T>,
    private readonly options: KafkaWorkerOptions,
  ) {
    const concurrency = workerInteger("concurrency", options.concurrency ?? 1);
    if (options.maxInFlight !== undefined)
      workerInteger("maxInFlight", options.maxInFlight, { min: concurrency });
    if (options.commitIntervalMs !== undefined)
      workerInterval("commitIntervalMs", options.commitIntervalMs);
  }

  monitor(options: KafkaWorkerMonitorOptions): this {
    if (options.intervalMs !== undefined) workerInterval("monitor.intervalMs", options.intervalMs);
    if (options.stallAfterMs !== undefined)
      workerInterval("monitor.stallAfterMs", options.stallAfterMs);
    this.monitoring = options;
    return this;
  }

  recover(options: KafkaRecoveryOptions = {}): this {
    workerInteger("recover.times", options.times ?? 5, { min: 0 });
    const delay = workerInterval("recover.initialDelayMs", options.initialDelayMs ?? 500);
    workerInterval("recover.maxDelayMs", options.maxDelayMs ?? 30000, delay);
    this.recovery = { ...options };
    return this;
  }

  /** Run up to this many partitions concurrently, preserving order within each. */
  parallel(concurrency: number) {
    const worker = new KafkaWorkerBuilder(this.topic, { ...this.options, concurrency });
    worker.recovery = this.recovery;
    worker.monitoring = this.monitoring;
    return worker;
  }
  private plan() {
    return WorkerPlan.from<T, Throws<KafkaError>, KafkaRecordMetadata>(this);
  }
  /** Retry individual records before advancing the partition offset. */
  retry(policy: RetryPolicy) {
    return this.plan().retry(policy);
  }
  /** Set a time limit per handler attempt. */
  timeout(input: DurationInput) {
    return this.plan().timeout(input);
  }
  /** Build an application that drains active records on shutdown. */
  drainWithin(input: DurationInput) {
    return this.plan().drainWithin(input);
  }
  drainOn(
    signal: AbortSignal,
    input: DurationInput,
  ): DrainingWorker<T, Throws<KafkaError>, KafkaRecordMetadata> {
    const timeoutMs = resolveMs(input);
    return {
      handle: (handler) =>
        WorkerDrain.run(signal, timeoutMs, (gate) => this.runWorker(handler, gate)),
    };
  }

  handle<B, S>(
    handler: (value: T, metadata: KafkaRecordMetadata) => Eff<B, S>,
  ): Eff<void, S | Throws<KafkaError>> {
    return this.runWorker(handler);
  }

  private runWorker<B, S>(
    handler: (value: T, metadata: KafkaRecordMetadata) => Eff<B, S>,
    gate?: WorkerDrain,
  ): Eff<void, S | Throws<KafkaError>> {
    const monitor = this.monitoring;
    const recovery = this.recovery;
    if (!monitor) return this.execute(handler, recovery, gate);
    return suspend(() => {
      const stats = new WorkerStats();
      return this.execute(
        (value, metadata) => stats.track(() => handler(value, metadata)),
        recovery,
        gate,
        {
          ...monitor,
          onSample: (sample) => {
            const partitions = sample.partitions;
            const lag =
              partitions.length && partitions.every((p) => p.lag !== null)
                ? partitions.reduce((sum, p) => sum + Number(p.lag), 0)
                : null;
            return monitor.onSample({
              ...sample,
              ...stats.snapshot(sample.closed),
              ackFailures: sample.commitFailures,
              backlog: Number.isSafeInteger(lag) ? lag : null,
            });
          },
        },
      );
    });
  }

  private execute<B, S>(
    handler: (value: T, metadata: KafkaRecordMetadata) => Eff<B, S>,
    recovery?: KafkaRecoveryOptions,
    gate?: WorkerDrain,
    monitor?: KafkaMonitorOptions,
  ): Eff<void, S | Throws<KafkaError>> {
    const options = { ...this.options, concurrency: this.options.concurrency ?? 1, monitor, gate };
    if (!recovery) return this.topic.processPartitioned(options, handler).drain();
    const {
      times = 5,
      initialDelayMs = 500,
      maxDelayMs = 30000,
      when = transient,
      onRetry,
    } = recovery;
    return suspend(() => {
      const handlerErrors = new Set<unknown>();
      const policy = RetryPolicy.fromConfig({
        times,
        delay: initialDelayMs,
        maxDelay: maxDelayMs,
        jitter: true,
        backoff: "exponential",
      })
        .whenCause((cause) => {
          if (cause._tag !== "Fail") return false;
          const error = cause.error;
          if (handlerErrors.has(error)) return false;
          return (
            error instanceof KafkaError &&
            (error.operation === "topic.subscribe" || error.operation === "topic.commit") &&
            when(error)
          );
        })
        .onRetry((details) =>
          sync(() => {
            const error = Cause.firstFail(details.input)?.value;
            if (!details.givingUp && error instanceof KafkaError) {
              onRetry?.({ attempt: details.attempts, delayMs: details.upcomingDelayMs, error });
            }
          }),
        );
      const attempt = suspend(() =>
        this.topic
          .processPartitioned(options, (value, metadata) =>
            handler(value, metadata).tapError((error) =>
              sync(() => {
                handlerErrors.add(error);
              }),
            ),
          )
          .drain(),
      );
      return retry(attempt, policy);
    });
  }
}
