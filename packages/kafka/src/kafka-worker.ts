import {
  Cause,
  resolveMs,
  type DurationInput,
  type RegisterMetrics,
  Retry,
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
  AdaptiveConcurrency,
  type AdaptiveOptions,
  type Sinkable,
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
  return error.operation === "topic.commit.fenced" || transientCause(error.cause);
}

function transientCause(cause: unknown): boolean {
  if (!cause || typeof cause !== "object") return false;
  if (cause instanceof Error && cause.name === "KafkaJSNumberOfRetriesExceeded") return true;
  if ("retriable" in cause) return cause.retriable === true;
  // Platformatic 2.14 labels stale fetch metadata during leader election a user error.
  if (
    cause instanceof Error &&
    "code" in cause &&
    cause.code === "PLT_KFK_USER" &&
    /^Cannot find broker with node id \d+$/.test(cause.message)
  )
    return true;
  if ("canRetry" in cause) return cause.canRetry === true;
  // KafkaJS 2.2.4 throws a plain Error during disconnected metadata lookups.
  if (cause instanceof Error && cause.message === "Broker not connected") return true;
  if (
    cause instanceof AggregateError &&
    "code" in cause &&
    (cause.code === "PLT_KFK_MULTIPLE" || cause.code === "PLT_KFK_RESPONSE")
  )
    return cause.errors.length > 0 && cause.errors.every(transientCause);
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

  private copy(options = this.options): KafkaWorkerBuilder<T> {
    const next = new KafkaWorkerBuilder(this.topic, options);
    next.recovery = this.recovery;
    next.monitoring = this.monitoring;
    return next;
  }

  monitor(options: KafkaWorkerMonitorOptions): KafkaWorkerBuilder<T> {
    if (options.intervalMs !== undefined) workerInterval("monitor.intervalMs", options.intervalMs);
    if (options.stallAfterMs !== undefined)
      workerInterval("monitor.stallAfterMs", options.stallAfterMs);
    const next = this.copy();
    next.monitoring = { ...options };
    return next;
  }

  recover(options: KafkaRecoveryOptions = {}): KafkaWorkerBuilder<T> {
    workerInteger("recover.times", options.times ?? 5, { min: 0 });
    const delay = workerInterval("recover.initialDelayMs", options.initialDelayMs ?? 500);
    workerInterval("recover.maxDelayMs", options.maxDelayMs ?? 30000, delay);
    const next = this.copy();
    next.recovery = { ...options };
    return next;
  }

  /** Run up to this many partitions concurrently, preserving order within each. */
  parallel(concurrency: number) {
    return this.copy({ ...this.options, concurrency });
  }
  adaptive(options: AdaptiveOptions) {
    const controller = new AdaptiveConcurrency(options);
    return WorkerPlan.from<T, Throws<KafkaError>, KafkaRecordMetadata>(
      this.parallel(options.max),
      controller,
    );
  }
  deadLetter<D>(sink: Pick<Sinkable<T, D>, "publish">) {
    return this.plan().deadLetter(sink);
  }
  private plan() {
    return WorkerPlan.from<T, Throws<KafkaError>, KafkaRecordMetadata>(this);
  }
  /** Retry individual records before advancing the partition offset. */
  retry(policy: Retry) {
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
    register?: RegisterMetrics,
  ): DrainingWorker<T, Throws<KafkaError>, KafkaRecordMetadata> {
    const timeoutMs = workerInterval("drainOn", resolveMs(input));
    return {
      handle: (handler) =>
        WorkerDrain.run(signal, timeoutMs, (gate) => this.runWorker(handler, gate, register)),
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
    register?: RegisterMetrics,
  ): Eff<void, S | Throws<KafkaError>> {
    const monitor = this.monitoring;
    const recovery = this.recovery;
    if (!monitor && !register) return this.execute(handler, recovery, gate);
    return suspend(() => {
      const stats = new WorkerStats(this.options.concurrency ?? 1);
      let latest: KafkaWorkerHealth | undefined;
      let closed = false;
      register?.(() => ({
        ...stats.snapshot(closed),
        kind: "worker",
        ackFailures: latest?.commitFailures ?? 0,
        commits: latest?.commits,
        rebalances: latest?.rebalances,
        rebalanceStorm: latest?.rebalanceStorm,
        stalled: latest?.partitions.some((p) => p.stalled),
        backlog: latest?.backlog ?? null,
        sampleError: latest?.sampleError,
      }));
      const tracked = (value: T, metadata: KafkaRecordMetadata) =>
        stats.track(() => handler(value, metadata));
      const finish = sync(() => {
        closed = true;
      });
      if (!monitor) return this.execute(tracked, recovery, gate).ensuring(finish);
      return this.execute(tracked, recovery, gate, {
        ...monitor,
        onSample: (sample) => {
          const partitions = sample.partitions;
          const lag =
            partitions.length && partitions.every((p) => p.lag !== null)
              ? partitions.reduce((sum, p) => sum + Number(p.lag), 0)
              : null;
          latest = {
            ...sample,
            ...stats.snapshot(sample.closed),
            ackFailures: sample.commitFailures,
            backlog: Number.isSafeInteger(lag) ? lag : null,
          };
          return monitor.onSample(latest);
        },
      }).ensuring(finish);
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
      const policy = Retry.fromConfig({
        times,
        delay: initialDelayMs,
        maxDelay: maxDelayMs,
        jitter: true,
        backoff: "exponential",
      })
        .whenCause((cause) => {
          if (Cause.hasDie(cause) || Cause.hasInterrupt(cause) || gate?.stopping) return false;
          // A broker outage can fail the commit and its final flush together.
          // Never replay a handler failure or restart on cleanup alone.
          const failures = Cause.failures(cause);
          return failures.every(
            (error, index) =>
              error instanceof KafkaError &&
              !handlerErrors.has(error) &&
              (error.operation === "topic.subscribe" ||
                error.operation === "topic.commit" ||
                error.operation === "topic.commit.fenced" ||
                (index > 0 && error.operation === "topic.unsubscribe")) &&
              when(error),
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
          .processPartitioned({ ...options, restartOnCrash: false }, (value, metadata) =>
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
