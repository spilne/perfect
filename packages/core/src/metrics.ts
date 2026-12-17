// Metrics — Counter / Gauge / Histogram over an in-process registry.
//
// Deliberately minimal (anti-goal: no metrics in the hot path). Instruments
// are plain objects with SYNC mutation methods — grab one once, mutate
// cheaply. The registry is a service so tests and exporters (e.g.
// @spilne/perfect-otel) can swap it; `Metrics.*` effects read it from context.
//
//   const program = Metrics.counter("requests").flatMap((c) =>
//     handler.tap(() => sync(() => c.inc())),
//   );
//   registry.snapshot()  // → { counters, gauges, histograms }

import { type Eff, Suspend, Op } from "./eff.js";
import { service, type ServiceTag } from "./service.js";

export type Labels = Record<string, string>;

// Keys look like `requests{method=GET,route=/a}`. Characters that have a
// meaning there (\ , = { }) are escaped with a backslash, so a label value
// like "x,b=y" can't produce the same key as two separate labels.
function escapeLabelPart(text: string): string {
  return text.replace(/[\\,={}]/g, (ch) => `\\${ch}`);
}

function labelKey(name: string, labels?: Labels): string {
  if (!labels) return name;
  const parts = Object.keys(labels)
    .sort()
    .map((k) => `${escapeLabelPart(k)}=${escapeLabelPart(labels[k]!)}`);
  return parts.length === 0 ? name : `${name}{${parts.join(",")}}`;
}

// ── Instruments ────────────────────────────────────────────────────

export class Counter {
  private _value = 0;

  constructor(
    readonly name: string,
    readonly labels?: Labels,
  ) {}

  inc(n = 1): void {
    this._value += n;
  }

  get value(): number {
    return this._value;
  }
}

export class Gauge {
  private _value = 0;

  constructor(
    readonly name: string,
    readonly labels?: Labels,
  ) {}

  set(value: number): void {
    this._value = value;
  }

  adjust(delta: number): void {
    this._value += delta;
  }

  get value(): number {
    return this._value;
  }
}

export const DEFAULT_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] as const;

/** Called with every value a histogram records (see onHistogramRecord). */
export type HistogramRecordListener = (histogram: Histogram, value: number) => void;

export class Histogram {
  private _counts: number[];
  private _sum = 0;
  private _count = 0;

  constructor(
    readonly name: string,
    readonly buckets: readonly number[] = DEFAULT_BUCKETS,
    readonly labels?: Labels,
    // Set by the registry, so exporters can see each value as it arrives.
    private readonly onRecord?: HistogramRecordListener,
  ) {
    this._counts = new Array(buckets.length + 1).fill(0); // +1 for +Inf
  }

  record(value: number): void {
    this._sum += value;
    this._count++;
    let bucket = 0;
    while (bucket < this.buckets.length && value > this.buckets[bucket]!) bucket++;
    this._counts[bucket]!++; // the last slot is the +Inf bucket
    this.onRecord?.(this, value);
  }

  get sum(): number {
    return this._sum;
  }

  get count(): number {
    return this._count;
  }

  /** Cumulative count per bucket boundary (last entry = +Inf = total). */
  get bucketCounts(): number[] {
    const cumulative: number[] = [];
    let acc = 0;
    for (const c of this._counts) {
      acc += c;
      cumulative.push(acc);
    }
    return cumulative;
  }
}

// ── Registry ───────────────────────────────────────────────────────

export interface MetricsSnapshot {
  counters: Record<string, number>;
  gauges: Record<string, number>;
  histograms: Record<string, { sum: number; count: number; bucketCounts: number[] }>;
}

export class MetricsRegistry {
  private resets = 0;
  get generation(): number {
    return this.resets;
  }

  private counters = new Map<string, Counter>();
  private gauges = new Map<string, Gauge>();
  private histograms = new Map<string, Histogram>();
  private readonly recordListeners = new Set<HistogramRecordListener>();
  private readonly notifyRecord: HistogramRecordListener = (histogram, value) => {
    for (const listener of this.recordListeners) listener(histogram, value);
  };

  /**
   * Get every value any histogram in this registry records, as it is
   * recorded. Returns a function that stops it. Exporters that need exact
   * values (like OpenTelemetry, whose histograms take one value at a time)
   * use this instead of rebuilding values from snapshots.
   */
  onHistogramRecord(listener: HistogramRecordListener): () => void {
    this.recordListeners.add(listener);
    return () => this.recordListeners.delete(listener);
  }

  counter(name: string, labels?: Labels): Counter {
    const key = labelKey(name, labels);
    let c = this.counters.get(key);
    if (!c) {
      c = new Counter(name, labels);
      this.counters.set(key, c);
    }
    return c;
  }

  gauge(name: string, labels?: Labels): Gauge {
    const key = labelKey(name, labels);
    let g = this.gauges.get(key);
    if (!g) {
      g = new Gauge(name, labels);
      this.gauges.set(key, g);
    }
    return g;
  }

  histogram(name: string, opts?: { buckets?: readonly number[]; labels?: Labels }): Histogram {
    const key = labelKey(name, opts?.labels);
    let h = this.histograms.get(key);
    if (!h) {
      h = new Histogram(name, opts?.buckets ?? DEFAULT_BUCKETS, opts?.labels, this.notifyRecord);
      this.histograms.set(key, h);
    }
    return h;
  }

  snapshot(): MetricsSnapshot {
    const counters: Record<string, number> = {};
    for (const [k, c] of this.counters) counters[k] = c.value;
    const gauges: Record<string, number> = {};
    for (const [k, g] of this.gauges) gauges[k] = g.value;
    const histograms: MetricsSnapshot["histograms"] = {};
    for (const [k, h] of this.histograms) {
      histograms[k] = { sum: h.sum, count: h.count, bucketCounts: h.bucketCounts };
    }
    return { counters, gauges, histograms };
  }

  clear(): void {
    this.resets++;
    this.counters.clear();
    this.gauges.clear();
    this.histograms.clear();
  }
}

export const Metrics: ServiceTag<MetricsRegistry, "Metrics"> & {
  counter: (name: string, labels?: Labels) => Eff<Counter, never>;
  gauge: (name: string, labels?: Labels) => Eff<Gauge, never>;
  histogram: (
    name: string,
    opts?: { buckets?: readonly number[]; labels?: Labels },
  ) => Eff<Histogram, never>;
  snapshot: Eff<MetricsSnapshot, never>;
} = (() => {
  const tag = service<MetricsRegistry>()("Metrics");
  const registryEff: Eff<MetricsRegistry, never> = new Suspend(Op.GetCtx, tag.key, null) as Eff<
    MetricsRegistry,
    never
  >;
  const withRegistry = <A>(f: (r: MetricsRegistry) => A): Eff<A, never> =>
    new Suspend(
      Op.FlatMap,
      registryEff,
      (r: MetricsRegistry) => new Suspend(Op.Sync, () => f(r), null),
    ) as Eff<A, never>;

  return {
    ...tag,
    counter: (name: string, labels?: Labels) => withRegistry((r) => r.counter(name, labels)),
    gauge: (name: string, labels?: Labels) => withRegistry((r) => r.gauge(name, labels)),
    histogram: (name: string, opts?: { buckets?: readonly number[]; labels?: Labels }) =>
      withRegistry((r) => r.histogram(name, opts)),
    snapshot: withRegistry((r) => r.snapshot()),
  };
})();

export const defaultMetricsRegistry = new MetricsRegistry();
