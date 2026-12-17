import type { ServiceTag, ProvidedService } from "./service.js";
import { Cause } from "./cause.js";
import { suspend } from "./constructors.js";
import type { Eff, EffectCheck, ErrorsOf, ExcludeTags, ExitErrors, Throws } from "./eff.js";
import { Exit } from "./exit.js";
import { runExit, type RunOptions } from "./runtime.js";

export type AppState = "running" | "stopping" | "succeeded" | "failed" | "interrupted";

export interface AppHandle<A, E = unknown> {
  readonly state: AppState;
  readonly exit: Promise<Exit<E, A>>;
  /** Request shutdown once and wait for finalizers. */
  stop(): Promise<Exit<E, A>>;
}

type Ready<S> = EffectCheck<Exclude<S, Throws<unknown>>>;

/** A reusable entry point. Each start owns an independent cancellation signal. */
export class App<A, S> {
  private constructor(
    private readonly make: (signal: AbortSignal) => Eff<A, S>,
    private readonly drain: boolean,
  ) {}

  static from<A, S>(effect: Eff<A, S>): App<A, S> {
    return new App(() => effect, false);
  }

  /** The supplied effect owns shutdown and must respond to the signal. */
  static draining<A, S>(make: (signal: AbortSignal) => Eff<A, S>): App<A, S> {
    return new App(make, true);
  }

  /** Supply a service to every run, including graceful shutdown. */
  provide<T, Name extends string>(
    tag: ServiceTag<T, Name>,
    impl: NoInfer<T>,
  ): App<A, ProvidedService<S, T, Name>> {
    return new App((signal) => this.make(signal).provide(tag, impl), this.drain);
  }

  /** Handle typed failures at the application boundary. */
  catch<B, H>(
    handler: (error: ErrorsOf<S>) => Eff<B, H>,
  ): App<A | B, Exclude<S, Throws<unknown>> | H> {
    return new App((signal) => this.make(signal).catch(handler), this.drain);
  }

  /** Recover one tagged failure while preserving the remaining errors. */
  catchTag<Tag extends Extract<ErrorsOf<S>, { readonly _tag: string }>["_tag"], B, H>(
    tag: Tag,
    handler: (error: Extract<ErrorsOf<S>, { readonly _tag: Tag }>) => Eff<B, H>,
  ): App<A | B, ExcludeTags<S, Tag> | H> {
    return new App((signal) => this.make(signal).catchTag(tag, handler), this.drain);
  }

  orDie(): App<A, Exclude<S, Throws<unknown>>> {
    return new App((signal) => this.make(signal).orDie(), this.drain);
  }

  /** Start immediately. The handle reports lifecycle state, including shutdown in progress. */
  start(this: App<A, S> & Ready<S>, options?: RunOptions): AppHandle<A, ExitErrors<S>> {
    return this.launch(options);
  }

  runExit(this: App<A, S> & Ready<S>, options?: RunOptions): Promise<Exit<ExitErrors<S>, A>> {
    return this.launch(options).exit;
  }

  async run(this: App<A, S> & EffectCheck<S>, options?: RunOptions): Promise<A> {
    const exit = await this.launch(options).exit;
    if (exit._tag === "Failure") throw Cause.squash(exit.cause);
    return exit.value;
  }

  private launch({ signal, scheduler }: RunOptions = {}): AppHandle<A, ExitErrors<S>> {
    const controller = new AbortController();
    let state: AppState = "running";
    const abort = () => {
      if (state !== "running") return;
      state = "stopping";
      controller.abort();
    };
    if (signal?.aborted) abort();
    else signal?.addEventListener("abort", abort, { once: true });
    const effect = suspend(() => this.make(controller.signal));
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
      return result;
    });
    return {
      get state() {
        return state;
      },
      exit,
      stop() {
        abort();
        return exit;
      },
    };
  }
}
