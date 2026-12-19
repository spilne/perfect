import type { RegisterMetrics } from "../app.js";
import { AdaptiveConcurrency, type AdaptiveOptions } from "./adaptive-concurrency.js";
import { WorkerPlan } from "./worker-plan.js";
import { resolveMs, type DurationInput } from "../duration.js";
import { workerInteger, workerInterval } from "./worker-settings.js";
import { WorkerDrain, type DrainingWorker } from "./worker-policy.js";
import { forEachParDiscard } from "../combinators.js";
import { suspend, sync } from "../constructors.js";
import type { Eff } from "../eff.js";
import type { Stream } from "../stream/index.js";
import type { Envelope } from "./contracts.js";
import {
  WorkerStats,
  observeQueue,
  type QueueDepth,
  type WorkerMonitorOptions,
} from "./worker-health.js";

export interface QueueWorker<T, S, Context> extends Pick<
  WorkerPlan<T, S, Context>,
  "retry" | "timeout" | "drainWithin" | "deadLetter"
> {
  adaptive(options: AdaptiveOptions): WorkerPlan<T, S, Context>;
  /** Bound concurrent deliveries and the number leased per read. */
  parallel(slots: number): QueueWorker<T, S, Context>;
  drainOn(
    signal: AbortSignal,
    timeoutMs: DurationInput,
    register?: RegisterMetrics,
  ): DrainingWorker<T, S, Context>;
  monitor(options: WorkerMonitorOptions): QueueWorker<T, S, Context>;
  handle<B, H>(handler: (value: T, context: Context) => Eff<B, H>): Eff<void, S | H>;
}

/** For independently acknowledged queues. Ordered logs need a partition scheduler. */
export function queueWorker<S, D extends Envelope<unknown, S>, M>(options: {
  source: Stream<D, S> | ((slots: number) => Stream<D, S>);
  context: (delivery: D) => M;
  concurrency?: number;
  depth?: () => Promise<QueueDepth>;
  renew?: (delivery: D) => Eff<never, S>;
}): QueueWorker<D["value"], S, M> {
  const { context, renew } = options;
  const slots = workerInteger("concurrency", options.concurrency ?? 1);
  const build = (
    monitor?: WorkerMonitorOptions,
    gate?: WorkerDrain,
    concurrency = slots,
    register?: RegisterMetrics,
  ): QueueWorker<D["value"], S, M> => ({
    parallel(slots) {
      return build(monitor, gate, workerInteger("concurrency", slots));
    },
    adaptive(options) {
      const controller = new AdaptiveConcurrency(options);
      return WorkerPlan.from<D["value"], S, M>(this.parallel(options.max), controller);
    },
    deadLetter(sink) {
      return WorkerPlan.from<D["value"], S, M>(this).deadLetter(sink);
    },
    retry(policy) {
      return WorkerPlan.from<D["value"], S, M>(this).retry(policy);
    },
    timeout(input) {
      return WorkerPlan.from<D["value"], S, M>(this).timeout(input);
    },
    drainWithin(input) {
      return WorkerPlan.from<D["value"], S, M>(this).drainWithin(input);
    },
    drainOn(signal, input, observe) {
      const timeoutMs = workerInterval("drainOn", resolveMs(input));
      return {
        handle: (handler) =>
          WorkerDrain.run(signal, timeoutMs, (drain) =>
            build(monitor, drain, concurrency, observe).handle(handler),
          ),
      };
    },
    monitor(settings) {
      workerInterval("monitor.intervalMs", settings.intervalMs ?? 10000);
      return build(settings, gate, concurrency);
    },
    handle(handler) {
      const source =
        typeof options.source === "function" ? options.source(concurrency) : options.source;
      const execute = (stats?: WorkerStats) => {
        const performDelivery = (delivery: D) => {
          if (!stats && !renew)
            return handler(delivery.value, context(delivery)).flatMap(() => delivery.ack());
          const perform = () => {
            const work = handler(delivery.value, context(delivery));
            return renew ? work.race(renew(delivery)) : work;
          };
          const handled = stats ? stats.track(perform) : perform();
          return handled.flatMap(() =>
            stats
              ? delivery.ack().tapError(() =>
                  sync(() => {
                    stats.ackFailures++;
                  }),
                )
              : delivery.ack(),
          );
        };
        const process = gate
          ? (delivery: D) => gate.admit(() => performDelivery(delivery))
          : performDelivery;
        if (concurrency === 1) return source.forEach(process);
        // The lease starts at read time. Don't prefetch another batch while slots are busy.
        return source.forEachChunk((batch) =>
          batch.length === 1
            ? process(batch.get(0))
            : forEachParDiscard(batch, process, { concurrency }),
        );
      };
      if (!monitor && !register) return execute();
      return suspend(() => {
        const stats = new WorkerStats(concurrency);
        let latest: import("./worker-health.js").WorkerHealth | undefined;
        let closed = false;
        register?.(() => ({
          ...stats.snapshot(closed),
          kind: "worker",
          backlog: latest?.backlog ?? null,
          oldestAgeMs: latest?.oldestAgeMs ?? null,
          sampleError: latest?.sampleError,
        }));
        const stop = monitor
          ? observeQueue(
              stats,
              {
                ...monitor,
                onSample: (sample) => {
                  latest = sample;
                  return monitor.onSample(sample);
                },
              },
              options.depth,
            )
          : undefined;
        const close = () => {
          closed = true;
          stop?.();
        };
        return execute(stats).ensuring(sync(close));
      });
    },
  });
  return build();
}
