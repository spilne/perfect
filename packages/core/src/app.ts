import type { WorkerHealth } from "./connect/worker-health.js";
import type { ServiceTag, ProvidedService } from "./service.js";
import { Cause } from "./cause.js";
import { suspend } from "./constructors.js";
import type { Eff, EffectCheck, ErrorsOf, ExcludeTags, ExitErrors, Throws } from "./eff.js";
import { Exit } from "./exit.js";
import { runExit, type RunOptions } from "./runtime.js";

export type AppState = "running" | "stopping" | "succeeded" | "failed" | "interrupted";

export type AppMetrics =
  | ({ kind: "worker"; stalled?: boolean; commits?: number; rebalances?: number } & WorkerHealth)
  | {
      kind: "topology";
      itemsProcessed: number;
      activeWindows: number;
      lateRecords: number;
      watermarkLagMs: number | null;
      deadLetters: number;
    };
export type RegisterMetrics = (read: () => AppMetrics) => void;
export interface AppHealth {
  state: AppState;
  status: "running" | "degraded" | "stopping" | "stopped" | "failed";
}
export interface AppDiagnostics extends AppHealth {
  elapsedMs: number;
  metrics: AppMetrics | null;
}
export interface AppOptions extends RunOptions {
  /** Synchronous lifecycle observer. An observer exception never changes the outcome. */
  onState?: (event: AppDiagnostics) => void;
}
type Factory<A, S> = (signal: AbortSignal, register?: RegisterMetrics) => Eff<A, S>;

export interface AppHandle<A, E = unknown> {
  readonly state: AppState;
  /** Lifecycle and sampled processing health. This does not probe external dependencies. */
  health(): AppHealth;
  metrics(): AppMetrics | null;
  diagnostics(): AppDiagnostics;
  readonly exit: Promise<Exit<E, A>>;
  /** Request shutdown once and wait for finalizers. */
  stop(): Promise<Exit<E, A>>;
}

type Ready<S> = EffectCheck<Exclude<S, Throws<unknown>>>;

/** A reusable entry point. Each start owns an independent cancellation signal. */
export class App<A, S> {
  private constructor(
    private readonly make: Factory<A, S>,
    private readonly drain: boolean,
  ) {}

  static instrumented<A, S>(make: Factory<A, S>): App<A, S> {
    return new App(make, false);
  }

  static from<A, S>(effect: Eff<A, S>): App<A, S> {
    return new App(() => effect, false);
  }

  /** The supplied effect owns shutdown and must respond to the signal. */
  static draining<A, S>(make: Factory<A, S>): App<A, S> {
    return new App(make, true);
  }

  /** Supply a service to every run, including graceful shutdown. */
  provide<T, Name extends string>(
    tag: ServiceTag<T, Name>,
    impl: NoInfer<T>,
  ): App<A, ProvidedService<S, T, Name>> {
    return new App(
      (signal, register) => this.make(signal, register).provide(tag, impl),
      this.drain,
    );
  }

  /** Handle typed failures at the application boundary. */
  catch<B, H>(
    handler: (error: ErrorsOf<S>) => Eff<B, H>,
  ): App<A | B, Exclude<S, Throws<unknown>> | H> {
    return new App((signal, register) => this.make(signal, register).catch(handler), this.drain);
  }

  /** Recover one tagged failure while preserving the remaining errors. */
  catchTag<Tag extends Extract<ErrorsOf<S>, { readonly _tag: string }>["_tag"], B, H>(
    tag: Tag,
    handler: (error: Extract<ErrorsOf<S>, { readonly _tag: Tag }>) => Eff<B, H>,
  ): App<A | B, ExcludeTags<S, Tag> | H> {
    return new App(
      (signal, register) => this.make(signal, register).catchTag(tag, handler),
      this.drain,
    );
  }

  orDie(): App<A, Exclude<S, Throws<unknown>>> {
    return new App((signal, register) => this.make(signal, register).orDie(), this.drain);
  }

  /** Start immediately. The handle reports lifecycle state, including shutdown in progress. */
  start(this: App<A, S> & Ready<S>, options?: AppOptions): AppHandle<A, ExitErrors<S>> {
    return this.launch(options, true);
  }

  runExit(this: App<A, S> & Ready<S>, options?: AppOptions): Promise<Exit<ExitErrors<S>, A>> {
    return this.launch(options).exit;
  }

  async run(this: App<A, S> & EffectCheck<S>, options?: AppOptions): Promise<A> {
    const exit = await this.launch(options).exit;
    if (exit._tag === "Failure") throw Cause.squash(exit.cause);
    return exit.value;
  }

  private launch(
    { signal, scheduler, onState }: AppOptions = {},
    observe = false,
  ): AppHandle<A, ExitErrors<S>> {
    const controller = new AbortController();
    let state: AppState = "running";
    const started = performance.now();
    let finished: number | undefined;
    let read: (() => AppMetrics) | undefined;
    let last: AppMetrics | null = null;
    const metrics = (): AppMetrics | null => {
      if (read)
        try {
          last = read();
        } catch {
          return null;
        }
      return last ? { ...last } : null;
    };
    const health = (sample = metrics()): AppHealth => {
      const degraded =
        sample?.kind === "worker" &&
        (sample.stalled || sample.sampleError !== undefined || sample.ackFailures > 0);
      const status =
        state === "running"
          ? degraded
            ? "degraded"
            : "running"
          : state === "failed" || state === "stopping"
            ? state
            : "stopped";
      return { state, status };
    };
    const diagnostics = (): AppDiagnostics => {
      const sample = metrics();
      return {
        ...health(sample),
        elapsedMs: (finished ?? performance.now()) - started,
        metrics: sample,
      };
    };
    const notify = () => {
      try {
        onState?.(diagnostics());
      } catch {
        /* Telemetry must not prevent shutdown. */
      }
    };
    const register: RegisterMetrics = (reader) => {
      read = reader;
    };
    const abort = () => {
      if (state !== "running") return;
      state = "stopping";
      controller.abort();
      notify();
    };
    notify();
    if (signal?.aborted) abort();
    else signal?.addEventListener("abort", abort, { once: true });
    const effect = suspend(() =>
      this.make(controller.signal, observe || onState ? register : undefined),
    );
    const exit = runExit(
      effect,
      this.drain ? scheduler : { scheduler, signal: controller.signal },
    ).then((result) => {
      signal?.removeEventListener("abort", abort);
      state =
        result._tag === "Success"
          ? "succeeded"
          : Exit.isInterrupted(result)
            ? "interrupted"
            : "failed";
      finished = performance.now();
      metrics();
      read = undefined;
      notify();
      return result;
    });
    return {
      get state() {
        return state;
      },
      exit,
      health,
      metrics,
      diagnostics,
      stop() {
        abort();
        return exit;
      },
    };
  }
}
