import type { Meter } from "@opentelemetry/api";
import { workerInterval, type WorkerHealth } from "@spilne/perfect-core/connect";

interface Sample extends WorkerHealth {
  readonly partitions?: readonly { partition: number; lag: string | null; stalled: boolean }[];
  readonly rebalances?: number;
  readonly rebalanceStorm?: boolean;
  readonly heartbeat?: "unknown" | "ok" | "error" | "stalled";
  readonly sampleError?: unknown;
}

interface Topology {
  metrics(): {
    itemsProcessed: number;
    activeWindows: number;
    lateRecords: number;
    watermarkLagMs: number | null;
  };
}

/** Per-worker instruments. Supply a stable service label, never a message ID. */
export function workerMetrics(meter: Meter, worker: string) {
  const labels = { worker };
  const active = meter.createGauge("perfect.worker.in_flight");
  const rate = meter.createGauge("perfect.worker.handled_per_second");
  const backlog = meter.createGauge("perfect.worker.backlog");
  const failures = meter.createGauge("perfect.worker.handler_failures");
  const ackFailures = meter.createGauge("perfect.worker.ack_failures");
  const lag = meter.createGauge("perfect.kafka.partition_lag");
  const stalled = meter.createGauge("perfect.kafka.stalled");
  const saturated = meter.createGauge("perfect.worker.saturated_ms", { unit: "ms" });
  const storm = meter.createGauge("perfect.kafka.rebalance_storm");
  const rebalances = meter.createGauge("perfect.kafka.rebalances");
  const heartbeatFault = meter.createGauge("perfect.kafka.heartbeat_fault");
  const sampleFailed = meter.createGauge("perfect.kafka.sample_failed");
  const stalledPartitions = new Set<number>();
  const retries = meter.createCounter("perfect.worker.retries");
  const retryDelay = meter.createHistogram("perfect.worker.retry_delay", { unit: "ms" });
  const processed = meter.createGauge("perfect.topology.processed");
  const windows = meter.createGauge("perfect.topology.active_windows");
  const late = meter.createGauge("perfect.topology.late_records");
  const watermark = meter.createGauge("perfect.topology.watermark_lag", { unit: "ms" });

  return {
    onSample(sample: Sample) {
      active.record(sample.inFlight, labels);
      saturated.record(sample.closed ? 0 : (sample.saturatedMs ?? 0), labels);
      if (sample.rebalanceStorm !== undefined)
        storm.record(Number(!sample.closed && sample.rebalanceStorm), labels);
      rate.record(sample.handledPerSecond, labels);
      failures.record(sample.handlerFailures, labels);
      ackFailures.record(sample.ackFailures, labels);
      if (sample.backlog !== null) backlog.record(sample.backlog, labels);
      if (sample.rebalances !== undefined) rebalances.record(sample.rebalances, labels);
      if (sample.heartbeat !== undefined) {
        heartbeatFault.record(
          Number(
            !sample.closed && (sample.heartbeat === "error" || sample.heartbeat === "stalled"),
          ),
          labels,
        );
        sampleFailed.record(Number(!sample.closed && sample.sampleError !== undefined), labels);
      }
      // Last-value exporters retain a stale alarm when a partition moves away.
      const partitions = sample.closed ? [] : (sample.partitions ?? []);
      if (stalledPartitions.size) {
        for (const p of partitions) stalledPartitions.delete(p.partition);
        for (const id of stalledPartitions) stalled.record(0, { worker, partition: id });
        stalledPartitions.clear();
      }
      for (const p of partitions) {
        if (p.stalled) stalledPartitions.add(p.partition);
        const attrs = { worker, partition: p.partition };
        stalled.record(Number(p.stalled), attrs);
        if (p.lag !== null && Number.isSafeInteger(Number(p.lag))) lag.record(Number(p.lag), attrs);
      }
    },
    onRetry({ delayMs }: { delayMs: number }) {
      retries.add(1, labels);
      retryDelay.record(delayMs, labels);
    },
    observeTopology(topology: Topology, intervalMs = 10000) {
      workerInterval("topology.intervalMs", intervalMs);
      const collect = () => {
        const snapshot = topology.metrics();
        processed.record(snapshot.itemsProcessed, labels);
        windows.record(snapshot.activeWindows, labels);
        late.record(snapshot.lateRecords, labels);
        if (snapshot.watermarkLagMs !== null) watermark.record(snapshot.watermarkLagMs, labels);
      };
      collect();
      const timer = setInterval(collect, intervalMs);
      return () => clearInterval(timer);
    },
  };
}

/** Pass to app.start({onState}). Emit short spans so long-running jobs export transitions promptly. */
export function appTelemetry(options: {
  name: string;
  meter: Meter;
  tracer: import("@opentelemetry/api").Tracer;
}) {
  const transitions = options.meter.createCounter("perfect.app.transitions");
  const elapsed = options.meter.createHistogram("perfect.app.lifetime", { unit: "ms" });
  return (event: import("@spilne/perfect-core").AppDiagnostics) => {
    const attributes = { app: options.name, state: event.state };
    const span = options.tracer.startSpan("perfect.app." + event.state, { attributes });
    try {
      if (event.issues?.length)
        span.setAttribute(
          "perfect.app.issues",
          event.issues.map(({ code }) => code),
        );
      transitions.add(1, attributes);
      if (event.state === "failed") span.setStatus({ code: 2 });
      if (event.state !== "running" && event.state !== "stopping")
        elapsed.record(event.elapsedMs, attributes);
    } finally {
      span.end();
    }
  };
}
