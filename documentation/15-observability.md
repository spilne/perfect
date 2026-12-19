# Observability

Use a metric to see whether checkout latency is rising, a trace to find
the slow call, and a structured log to inspect one failed order. Put
order IDs in log fields or span attributes. Keep metric labels bounded
with values such as the operation name and outcome.

Perfect exposes logging, tracing, and metrics as core services. The default
runtime includes a console logger, a no-op tracer, and an in-memory metrics
registry; application code can replace any of them with `provide` or `Layer`.

## Check a log without a collector

Run this in a test to check what the application recorded without
intercepting global console calls.

```ts
import { Log, Logger, TestLogger, provide } from "@spilne/perfect-core";

const logger = new TestLogger();
await provide(Log.warn("slow checkout", { elapsedMs: 900 }), Logger, logger).run();
console.log(logger.messages); // ["slow checkout"]
```

## Check a running application

The next example assumes an order queue, a `saveOrder` handler and an
`AbortController` named `stop`. Start diagnostics before starting the workers you want to observe. If an
order queue stops moving, check whether producers are blocked on a full
queue, handlers are waiting for the pool, or cleanup is holding up shutdown.

```ts
import { FiberDiagnostics } from "@spilne/perfect-core";

const monitor = FiberDiagnostics.start({
  waitAfter: "30s",
  finalizerAfter: "5s",
  maxScopeFinalizers: 1000,
  interval: "1s",
  onIssue: ({ reason, fiber }) => console.warn(reason, fiber.id, fiber.wait),
});
try {
  const app = orders.worker().drainWithin("15s").handle(saveOrder);
  const exit = await app.runExit({ signal: stop.signal });
  if (exit._tag === "Failure") console.error(exit.cause);
} finally {
  monitor.stop();
}
```

The callback receives each continuous issue once per fiber and reason.
Omit it to inspect `monitor.issues()` on demand without a timer.
`queue-backpressure` means a blocked offer and `pool-wait` means a pending
acquisition. `long-wait` excludes sleep and idle queue takes. Inspect all
waits with `monitor.waitingFor("10s")`, longest first. Use `monitor.dump()`
for the parent tree and cleanup durations.

Check a `slow-finalizer` against your shutdown deadline. A `scope-growth`
alert counts pending releases. A long-lived scope may legitimately hold
many resources, so check whether the count falls as work finishes.
Diagnostics never cancel work. Sampling requires a responsive event loop.

A supervisor can read local counters from the same handle it uses for
shutdown. For a topology, the runner owns branch lifetimes and checkpoints.

```ts
import { TopologyRunner, ConsumerGroup } from "@spilne/perfect-topology";

const app = TopologyRunner.app(topology, { group: ConsumerGroup("analytics") });
const handle = app.start({ signal: stop.signal });
const timer = setInterval(() => {
  const { status, issues } = handle.diagnostics();
  for (const { code, hint } of issues) console.warn({ status, code, hint });
}, 10000);
try {
  const result = await handle.exit;
  if (result._tag === "Failure") throw new Error("Analytics failed", { cause: result.cause });
} finally {
  clearInterval(timer);
}
```

Use `handle.health()` for lifecycle status and `handle.metrics()` for
processing counters. Metrics can be null before startup or for plain effects.
A draining worker exposes handler counts. Configure its monitor to include
sampled broker lag and stalls. A running state alone cannot prove that a
dependency is available. The final snapshot remains readable after shutdown.

Read `handle.diagnostics().issues` after exit as well, since a short-lived
failure may fall between polls. Each entry has a stable code and a hint.
Use these fields for logs. Raw metrics can include a private `sampleError`.

| Code | What to check |
| --- | --- |
| `stalled` | Compare partition progress with in-flight work and downstream timeouts. |
| `ack-failed` | Inspect commits and verify replay is safe before restarting. |
| `sample-failed` | Check the monitor's access to broker or queue statistics. |
| `metrics-unavailable` | A metrics reader threw. Health stays degraded while it keeps failing. |
| `typed-failure` | Inspect the exit cause for an unhandled domain error. |
| `missing-service` | Check the exit cause for the service tag and supply its implementation with `app.provide`. |
| `defect` | Check unexpected exceptions, including finalizer failures. |

Use `appTelemetry({ name, meter, tracer })` from `@spilne/perfect-otel` as
the `onState` option to emit short transition spans, counters and a lifetime
histogram. Transition spans include issue codes in `perfect.app.issues` when present.
Choose a stable name like `order-ingest` to bound label cardinality.

## Structured logging

`Log` creates effects, so timestamps come from `Clock` and annotations follow
the effect context across fibers.

```ts
import { Log } from "@spilne/perfect-core";

const program = Log.annotated(
  Log.info("order accepted", { amount: 42 }),
  { requestId: "req-7", tenant: "acme" },
);

await program.run();
```

`ConsoleLogger` writes readable lines, `JsonLogger` writes one JSON object per
line, and [`TestLogger` captures entries in memory](#check-a-log-without-a-collector).

The available levels are `trace`, `debug`, `info`, `warn`, `error`, and
`fatal`. Logger filtering happens before reading the clock or allocating an
entry.

## Tracing

`withSpan(effect, name, attributes?)` scopes a span around an effect. Nested
spans inherit their parent through the effect context; success, typed failure,
defect, and interruption all end the span exactly once.

```ts
import { TestTracer, Tracer, provide, succeed, withSpan } from "@spilne/perfect-core";

const tracer = new TestTracer();
const program = withSpan(
  withSpan(succeed(42), "load-user", { "user.id": "u-1" }),
  "request",
);

await provide(program, Tracer, tracer).run();
console.log(tracer.finished.map((span) => span.name));
// ["load-user", "request"] — children end first
```

The default tracer is a no-op, and `withSpan` returns the original effect
without creating a span when tracing is disabled.

## Metrics

Counters, gauges, and histograms are cheap mutable instruments obtained once
from the `Metrics` service. Mutation is synchronous; snapshots are effects.

```ts
import { Metrics, eff } from "@spilne/perfect-core";

const program = eff(function* () {
  const requests = yield* Metrics.counter("requests", { route: "/users" });
  const inflight = yield* Metrics.gauge("inflight");
  const latency = yield* Metrics.histogram("latency_seconds");

  requests.inc();
  inflight.adjust(1);
  latency.record(0.018);
  inflight.adjust(-1);

  return yield* Metrics.snapshot;
});
```

Histogram buckets are cumulative and include an implicit `+Inf` bucket.
Labels are sorted before registry lookup, so label insertion order does not
create duplicate instruments.

## OpenTelemetry bridge

Install the general bridge when Perfect spans and metrics should feed an OTel
SDK:

```bash
bun add @spilne/perfect-otel @opentelemetry/api
```

- `OtelTracer` implements the core `Tracer` interface with an OTel tracer.
- `OtelMetricsExporter` exports counters (as deltas between `export()` calls)
  and gauges (absolute). Histogram values are forwarded to OTel as they are
  recorded, with the same bucket boundaries, so OTel percentiles are exact.
  Call `close()` to stop forwarding.
- `@spilne/perfect-http-otel` separately supplies HTTP client spans and W3C
  `traceparent` propagation.

See the [`@spilne/perfect-otel` package guide](../packages/otel/README.md) and
[HTTP OpenTelemetry](./14-http-otel.md).

## Next

- [Messaging contracts and Kafka](./16-messaging.md)
- [Testing](./10-testing.md)
