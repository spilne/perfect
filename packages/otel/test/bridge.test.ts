import { describe, test, expect } from "bun:test";
import {
  succeed,
  fail,
  provide,
  run,
  runExit,
  Tracer,
  withSpan,
  MetricsRegistry,
} from "@spilne/perfect-core";
import type { Meter, Tracer as OtelApiTracer } from "@opentelemetry/api";
import { appTelemetry, workerMetrics, OtelTracer, OtelMetricsExporter } from "../src";

// ── Fakes over the otel API surface we touch ───────────────────────

interface FakeSpanRecord {
  name: string;
  attributes: Record<string, unknown>;
  status: { code: number; message?: string } | null;
  ended: boolean;
  exceptions: unknown[];
}

function makeFakeOtelTracer() {
  const spans: FakeSpanRecord[] = [];
  const tracer = {
    startSpan(name: string, options?: { attributes?: Record<string, unknown> }) {
      const record: FakeSpanRecord = {
        name,
        attributes: { ...options?.attributes },
        status: null,
        ended: false,
        exceptions: [],
      };
      spans.push(record);
      return {
        setAttribute(k: string, v: unknown) {
          record.attributes[k] = v;
        },
        setStatus(s: { code: number; message?: string }) {
          record.status = s;
        },
        recordException(e: unknown) {
          record.exceptions.push(e);
        },
        end() {
          record.ended = true;
        },
        spanContext: () => ({ traceId: "t", spanId: "s", traceFlags: 1 }),
        isRecording: () => true,
      };
    },
  };
  // only the span methods the bridge calls are faked
  return { tracer: tracer as unknown as OtelApiTracer, spans };
}

function makeFakeMeter() {
  const counters = new Map<string, Array<{ value: number; labels: unknown }>>();
  const gauges = new Map<string, Array<{ value: number; labels: unknown }>>();
  const histograms = new Map<string, Array<{ value: number; labels: unknown }>>();
  const recordInto =
    (map: Map<string, Array<{ value: number; labels: unknown }>>, name: string) =>
    (value: number, labels: unknown) => {
      if (!map.has(name)) map.set(name, []);
      map.get(name)!.push({ value, labels });
    };
  const meter = {
    createCounter: (name: string) => ({ add: recordInto(counters, name) }),
    createGauge: (name: string) => ({ record: recordInto(gauges, name) }),
    createHistogram: (name: string) => ({ record: recordInto(histograms, name) }),
    createUpDownCounter: (name: string) => ({ add: recordInto(counters, name) }),
  };
  // only the instrument factories the exporter calls are faked
  return { meter: meter as unknown as Meter, counters, gauges, histograms };
}

// ── OtelTracer ─────────────────────────────────────────────────────

describe("OtelTracer bridge", () => {
  test("success span gets OK status, attributes, and ends", async () => {
    const { tracer, spans } = makeFakeOtelTracer();
    const program = withSpan(succeed(1), "op", { route: "/x" });
    await run(provide(program, Tracer, new OtelTracer(tracer)));

    expect(spans.length).toBe(1);
    expect(spans[0]!.name).toBe("op");
    expect(spans[0]!.attributes["route"]).toBe("/x");
    expect(spans[0]!.status?.code).toBe(1); // SpanStatusCode.OK
    expect(spans[0]!.ended).toBe(true);
  });

  test("failure span gets ERROR status with message and exception", async () => {
    const { tracer, spans } = makeFakeOtelTracer();
    const err = new Error("kaput");
    const program = withSpan(fail(err), "failing");
    await runExit(provide(program, Tracer, new OtelTracer(tracer)));

    expect(spans[0]!.status?.code).toBe(2); // SpanStatusCode.ERROR
    expect(spans[0]!.status?.message).toBe("kaput");
    expect(spans[0]!.exceptions).toEqual([err]);
    expect(spans[0]!.ended).toBe(true);
  });

  test("nested spans both end", async () => {
    const { tracer, spans } = makeFakeOtelTracer();
    const program = withSpan(withSpan(succeed(2), "child"), "parent");
    await run(provide(program, Tracer, new OtelTracer(tracer)));

    expect(spans.map((s) => s.name).sort()).toEqual(["child", "parent"]);
    expect(spans.every((s) => s.ended)).toBe(true);
  });
});

// ── OtelMetricsExporter ────────────────────────────────────────────

describe("OtelMetricsExporter", () => {
  test("counters export deltas across repeated exports", () => {
    const registry = new MetricsRegistry();
    const { meter, counters } = makeFakeMeter();
    const exporter = new OtelMetricsExporter(meter, registry);

    registry.counter("reqs", { route: "/a" }).inc(3);
    exporter.export();
    registry.counter("reqs", { route: "/a" }).inc(2);
    exporter.export();
    exporter.export(); // no change → no export

    const recorded = counters.get("reqs")!;
    expect(recorded.map((r) => r.value)).toEqual([3, 2]);
    expect(recorded[0]!.labels).toEqual({ route: "/a" });
  });

  test("gauges export absolute values", () => {
    const registry = new MetricsRegistry();
    const { meter, gauges } = makeFakeMeter();
    const exporter = new OtelMetricsExporter(meter, registry);

    registry.gauge("pool").set(7);
    exporter.export();
    registry.gauge("pool").set(4);
    exporter.export();

    expect(gauges.get("pool")!.map((r) => r.value)).toEqual([7, 4]);
  });

  test("histograms forward every recorded value, exactly", () => {
    const registry = new MetricsRegistry();
    const { meter, histograms } = makeFakeMeter();
    new OtelMetricsExporter(meter, registry);

    const h = registry.histogram("lat", { buckets: [10, 100], labels: { route: "/a" } });
    h.record(10);
    h.record(20);

    const recorded = histograms.get("lat")!;
    expect(recorded.map((r) => r.value)).toEqual([10, 20]);
    expect(recorded[0]!.labels).toEqual({ route: "/a" });
  });

  test("close stops forwarding histogram values", () => {
    const registry = new MetricsRegistry();
    const { meter, histograms } = makeFakeMeter();
    const exporter = new OtelMetricsExporter(meter, registry);

    const h = registry.histogram("lat");
    h.record(1);
    exporter.close();
    h.record(2);

    expect(histograms.get("lat")!.map((r) => r.value)).toEqual([1]);
  });

  test("instruments are created once per metric", () => {
    const registry = new MetricsRegistry();
    const { meter } = makeFakeMeter();
    let created = 0;
    const counting = {
      ...meter,
      createCounter: (...args: Parameters<typeof meter.createCounter>) => {
        created++;
        return meter.createCounter(...args);
      },
    } as typeof meter;
    const exporter = new OtelMetricsExporter(counting, registry);

    for (let i = 0; i < 5; i++) {
      registry.counter("reqs").inc();
      exporter.export();
    }
    expect(created).toBe(1);
  });
});

describe("label keys with special characters", () => {
  test("a value with ',' and '=' stays one label", () => {
    const registry = new MetricsRegistry();
    const { meter, counters } = makeFakeMeter();
    const exporter = new OtelMetricsExporter(meter, registry);

    registry.counter("reqs", { a: "x,b=y" }).inc();
    registry.counter("reqs", { a: "x", b: "y" }).inc(2);
    exporter.export();

    const recorded = counters.get("reqs")!;
    expect(recorded).toHaveLength(2);
    expect(recorded.map((r) => r.labels)).toContainEqual({ a: "x,b=y" });
    expect(recorded.map((r) => r.labels)).toContainEqual({ a: "x", b: "y" });
  });
});

test("counter baselines reset when the registry is cleared between exports", () => {
  const registry = new MetricsRegistry();
  const { meter, counters } = makeFakeMeter();
  const exporter = new OtelMetricsExporter(meter, registry);
  for (const n of [3, 3, 1]) {
    registry.counter("reqs").inc(n);
    exporter.export();
    registry.clear();
  }
  expect(counters.get("reqs")!.map((r) => r.value)).toEqual([3, 3, 1]);
});

test("worker instruments report retries, safe partition lag and topology snapshots", async () => {
  const { meter, counters, gauges, histograms } = makeFakeMeter();
  const metrics = workerMetrics(meter, "billing");
  const { TestQueue, withWorkerPolicy } = await import("@spilne/perfect-core/connect");
  const result = await new TestQueue([1])
    .worker()
    .monitor(metrics)
    .handle(
      withWorkerPolicy(() => fail("offline"), { retry: { times: 2 }, onRetry: metrics.onRetry }),
    )
    .runExit();
  expect(result._tag).toBe("Failure");
  expect(counters.get("perfect.worker.retries")?.length).toBe(2);
  expect(histograms.get("perfect.worker.retry_delay")?.length).toBe(2);
  expect(gauges.get("perfect.worker.handler_failures")?.[0]?.value).toBe(1);
  const sample = {
    closed: false,
    inFlight: 1,
    handled: 1,
    handledPerSecond: 2,
    handlerFailures: 0,
    ackFailures: 0,
    lastHandlerMs: 5,
    oldestAgeMs: null,
    backlog: null,
    partitions: [
      { partition: 3, lag: "99", stalled: true },
      { partition: 4, lag: "9007199254740993", stalled: false },
    ],
  };
  metrics.onSample({
    ...sample,
    saturatedMs: 60400,
    rebalanceStorm: true,
    heartbeat: "stalled",
    sampleError: new Error("down"),
  });
  metrics.onSample({ ...sample, rebalanceStorm: false, heartbeat: "ok", partitions: [] });
  expect(
    gauges
      .get("perfect.worker.saturated_ms")
      ?.slice(-2)
      .map((x) => x.value),
  ).toEqual([60400, 0]);
  expect(gauges.get("perfect.kafka.rebalance_storm")?.map((x) => x.value)).toEqual([1, 0]);
  for (const key of ["heartbeat_fault", "sample_failed", "stalled"])
    expect(gauges.get("perfect.kafka." + key)?.map((x) => x.value)).toEqual(
      key === "stalled" ? [1, 0, 0] : [1, 0],
    );
  expect(gauges.get("perfect.kafka.partition_lag")).toEqual([
    { value: 99, labels: { worker: "billing", partition: 3 } },
  ]);
  const stop = metrics.observeTopology({
    metrics: () => ({ itemsProcessed: 5, activeWindows: 2, lateRecords: 1, watermarkLagMs: 25 }),
  });
  stop();
  expect(gauges.get("perfect.topology.watermark_lag")?.[0]?.value).toBe(25);
});

test("lifecycle telemetry ends spans and records one terminal duration", async () => {
  const { meter, counters, histograms } = makeFakeMeter();
  const { tracer, spans } = makeFakeOtelTracer();
  const onState = appTelemetry({ name: "orders", meter, tracer });
  await fail("private").app().runExit({ onState });
  expect(spans.map((span) => [span.name, span.ended])).toEqual([
    ["perfect.app.running", true],
    ["perfect.app.failed", true],
  ]);
  expect(spans.at(-1)?.status?.code).toBe(2);
  expect(spans.at(-1)?.attributes["perfect.app.issues"]).toEqual(["typed-failure"]);
  expect(counters.get("perfect.app.transitions")).toHaveLength(2);
  expect(histograms.get("perfect.app.lifetime")).toHaveLength(1);
  expect(JSON.stringify(spans)).not.toContain("private");
});
