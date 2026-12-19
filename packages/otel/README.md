# @spilne/perfect-otel

OpenTelemetry bridge for `@spilne/perfect-core` observability.
`OtelTracer` implements core's `Tracer` service on top of an OTel tracer, so
every `withSpan` in your program becomes a real OTel span (with correct
parentage); `OtelMetricsExporter` pushes `MetricsRegistry` snapshots into
OTel instruments. `workerMetrics` exports worker and topology health.

This is the general bridge — it knows nothing about HTTP. For HTTP-specific
client tracing (CLIENT spans per request, `traceparent` propagation on
`@spilne/perfect-http`), use `@spilne/perfect-http-otel`.

## Install

```bash
bun add @spilne/perfect-otel @opentelemetry/api
```

## Quickstart

### Tracing

```ts
import { trace } from "@opentelemetry/api";
import { provide, succeed, withSpan, Tracer } from "@spilne/perfect-core";
import { OtelTracer } from "@spilne/perfect-otel";

const program = withSpan(
  succeed(21).map((n) => n * 2),
  "handle",
  { "app.tenant": "acme" },
);

const tracer = new OtelTracer(trace.getTracer("my-app"));
await provide(program, Tracer, tracer).run();
```

Span parentage carries over: core's `withSpan` passes the enclosing Perfect
span as the parent, and the bridge maps it back to its OTel span — traces
nest identically in both worlds. Typed failures set span status to ERROR and
record the exception; interruption sets ERROR with a `perfect.interrupted`
attribute. When no tracer is provided, `withSpan` is zero-cost.

### Metrics

```ts
import { metrics } from "@opentelemetry/api";
import { defaultMetricsRegistry } from "@spilne/perfect-core";
import { OtelMetricsExporter } from "@spilne/perfect-otel";

const exporter = new OtelMetricsExporter(metrics.getMeter("my-app"), defaultMetricsRegistry);

// Call on your export cadence — a Stream.tick loop, a
// PeriodicExportingMetricReader callback, a shutdown hook.
exporter.export();
```

Counters are exported as deltas between calls, so repeated exports don't
double-count; gauges are absolute. `export()` is safe to call repeatedly and
returns the snapshot it exported.

Histogram values don't wait for `export()`: each value is forwarded to OTel
as it is recorded, with the same bucket boundaries, so OTel sees the real
distribution. Values recorded before the exporter existed are not forwarded.
Call `exporter.close()` to stop.

## Features

- `OtelTracer` — core `Tracer` service backed by any `@opentelemetry/api`
  tracer; parentage, error status, exception recording, interruption marking
- `OtelMetricsExporter` — `Counter` / `Gauge` / `Histogram` from core's
  `MetricsRegistry` mapped to OTel instruments, labels preserved,
  delta-correct on repeat export, exact histogram values

## Links

- Repo: https://github.com/spilne/perfect
- Core observability APIs (`Log`, `withSpan`, `Metrics`):
  [`documentation/15-observability.md`](../../documentation/15-observability.md)
- HTTP client tracing: `@spilne/perfect-http-otel`

## Monitor a worker and a topology

```ts
import { metrics } from "@opentelemetry/api";
import { workerMetrics } from "@spilne/perfect-otel";

const telemetry = workerMetrics(metrics.getMeter("orders"), "billing");
const worker = orders
  .worker()
  .recover({ onRetry: telemetry.onRetry })
  .monitor(telemetry)
  .handle(saveOrder);

const stop = telemetry.observeTopology(handle, 10_000);
try {
  await worker.orDie().run({ signal });
} finally {
  stop();
}
```

Use a separate label per worker role. The observer reads the topology
immediately and then on the configured interval. Call its stop function
before releasing the topology. Pass `onRetry` to `withWorkerPolicy` to
record handler retries as well as Kafka recovery attempts.

## Observe application transitions

```ts
import { appTelemetry, workerMetrics } from "@spilne/perfect-otel";

const name = "order-import";
const metrics = workerMetrics(meter, name);
const app = orders
  .worker()
  .monitor({ onSample: metrics.onSample })
  .drainWithin("15s")
  .handle(saveOrder);
const handle = app.start({ onState: appTelemetry({ name, meter, tracer }) });
```

Use stable names. Each transition emits a short span and a counter increment.
Terminal transitions record the lifetime. No payload or error text becomes
a label. `handle.health()` reports lifecycle and sampled degradation,
`handle.metrics()` reads local counters and `handle.diagnostics()` combines
them with elapsed time. These reads issue no network requests. Broker lag,
stalls and backlog require a configured monitor. Plain effects have null metrics.

`perfect.worker.saturated_ms` measures how long all configured handler slots
have been continuously occupied. It resets when a slot frees up. After one
minute the app reports `capacity-stalled`. Compare this with backlog, expected
handler duration and pool wait times. `perfect.kafka.rebalance_storm` is 1
when a subscription reports at least three rebalances in the last minute.
These are diagnostic signals. Neither triggers an automatic restart.
