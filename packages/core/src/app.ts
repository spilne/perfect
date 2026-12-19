import type { WorkerHealth } from "./connect/worker-health.js";
import { MissingServiceDefect, type ServiceTag, type ProvidedService } from "./service.js";
import { Cause } from "./cause.js";
import { suspend } from "./constructors.js";
import type {
  Eff,
  EffectCheck,
  ExitCheck,
  ErrorsOf,
  ExcludeTags,
  ExitErrors,
  Throws,
} from "./eff.js";
import { Exit } from "./exit.js";
import { runExitUnchecked, type RunOptions } from "./runtime.js";

export type AppState = "running" | "stopping" | "succeeded" | "failed" | "interrupted";

export type AppMetrics =
  | ({
      kind: "worker";
      stalled?: boolean;
      commits?: number;
      rebalances?: number;
      rebalanceStorm?: boolean;
    } & WorkerHealth)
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
const hints = {
  "rebalance-storm": "Check group membership, deployments and heartbeat gaps.",
  "capacity-stalled":
    "Every worker slot has been occupied for a minute. Check connection pools and handler deadlines.",
  stalled: "Check partition progress, in-flight work and downstream deadlines.",
  "ack-failed": "Check acknowledgement or commit errors. Replayed work must be idempotent.",
  "sample-failed": "Check the worker monitor and its access to queue or broker statistics.",
  "metrics-unavailable": "Check the registered metrics reader for exceptions.",
  "typed-failure": "Inspect the exit cause and handle expected errors with catchTag or catch.",
  "missing-service":
    "Inspect the exit cause for the missing service and supply it with app.provide(tag, implementation).",
  defect: "Inspect the exit cause for unexpected exceptions, including finalizer failures.",
} as const;

export interface AppIssue {
  readonly code: keyof typeof hints;
  readonly hint: string;
}

const issue = (code: AppIssue["code"]): AppIssue => ({ code, hint: hints[code] });
const noIssues: readonly AppIssue[] = Object.freeze([]);

export interface AppDiagnostics extends AppHealth {
  readonly issues: readonly AppIssue[];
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
  start(this: App<A, S> & ExitCheck<S>, options?: AppOptions): AppHandle<A, ExitErrors<S>> {
    return this.launch(options, true);
  }

  runExit(this: App<A, S> & ExitCheck<S>, options?: AppOptions): Promise<Exit<ExitErrors<S>, A>> {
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
    let readerFailed = false;
    let typedFailure = false;
    let defect = false;
    let missing = false;
    const metrics = (): AppMetrics | null => {
      if (read)
        try {
          last = read();
          readerFailed = false;
        } catch {
          readerFailed = true;
          last = null;
        }
      return last ? { ...last } : null;
    };
    const issues = (sample: AppMetrics | null): readonly AppIssue[] => {
      let problems: AppIssue[] | undefined;
      if (readerFailed) problems = [issue("metrics-unavailable")];
      if (sample?.kind === "worker") {
        if (sample.rebalanceStorm) (problems ??= []).push(issue("rebalance-storm"));
        if ((sample.saturatedMs ?? 0) >= 60000) (problems ??= []).push(issue("capacity-stalled"));
        if (sample.stalled) (problems ??= []).push(issue("stalled"));
        if (sample.ackFailures > 0) (problems ??= []).push(issue("ack-failed"));
        if (sample.sampleError !== undefined) (problems ??= []).push(issue("sample-failed"));
      }
      if (typedFailure) (problems ??= []).push(issue("typed-failure"));
      if (missing) (problems ??= []).push(issue("missing-service"));
      if (defect) (problems ??= []).push(issue("defect"));
      return problems ?? noIssues;
    };
    const health = (problems = issues(metrics())): AppHealth => {
      if (state === "running") return { state, status: problems.length ? "degraded" : "running" };
      if (state === "failed" || state === "stopping") return { state, status: state };
      return { state, status: "stopped" };
    };
    const diagnostics = (): AppDiagnostics => {
      const sample = metrics();
      const problems = issues(sample);
      return {
        ...health(problems),
        issues: problems,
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
    const exit = runExitUnchecked(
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
      if (state === "failed" && result._tag === "Failure" && (observe || onState)) {
        typedFailure = Cause.hasFail(result.cause);
        if (Cause.hasDie(result.cause)) {
          for (const reason of Cause.defects(result.cause)) {
            if (reason instanceof MissingServiceDefect) missing = true;
            else defect = true;
          }
        }
      }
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
