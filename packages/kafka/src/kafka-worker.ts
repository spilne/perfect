import {
  Cause,
  RetryPolicy,
  retry,
  suspend,
  sync,
  type Eff,
  type Throws,
} from "@spilne/perfect-core";
import { KafkaError } from "./kafka-error.js";
import type { KafkaTopic, KafkaRecordMetadata, PartitionProcessingOptions } from "./kafka-topic.js";
import type { KafkaMonitorOptions } from "./subscription-monitor.js";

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

export type KafkaWorkerOptions = Pick<
  PartitionProcessingOptions,
  "concurrency" | "maxInFlight" | "commitIntervalMs" | "onMissingOffset"
>;

export class KafkaWorkerBuilder<T> {
  private recovery?: KafkaRecoveryOptions;
  private monitoring?: KafkaMonitorOptions;

  constructor(
    private readonly topic: KafkaTopic<T>,
    private readonly options: KafkaWorkerOptions,
  ) {}

  monitor(options: KafkaMonitorOptions): this {
    this.monitoring = options;
    return this;
  }

  recover(options: KafkaRecoveryOptions = {}): this {
    this.recovery = options;
    return this;
  }

  handle<B, S>(
    handler: (value: T, metadata: KafkaRecordMetadata) => Eff<B, S>,
  ): Eff<void, S | Throws<KafkaError>> {
    const options = { ...this.options, monitor: this.monitoring };
    const recovery = this.recovery;
    if (!recovery) return this.topic.processPartitioned(options, handler).drain();
    const {
      times = 5,
      initialDelayMs = 500,
      maxDelayMs = 30000,
      when = transient,
      onRetry,
    } = recovery;
    if (
      !Number.isSafeInteger(times) ||
      times < 0 ||
      !Number.isSafeInteger(initialDelayMs) ||
      initialDelayMs < 1 ||
      !Number.isSafeInteger(maxDelayMs) ||
      maxDelayMs < initialDelayMs
    ) {
      throw new RangeError("Expected non-negative retries and 0 < initialDelayMs <= maxDelayMs");
    }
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
