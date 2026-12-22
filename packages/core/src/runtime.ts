import { drive, type EffGen } from "./generator-driver.js";
import { recordWait, recordCleanup } from "./fiber-diagnostics.js";
import { Cause, mapCauseLeaves } from "./cause.js";
import {
  type Eff,
  type EffectCheck,
  type ExitCheck,
  type ErrorsOf,
  type ExitErrors,
  Suspend,
  Cont,
  Op,
} from "./eff.js";
import { MissingServiceDefect, type Context, emptyContext, mergeContexts } from "./service.js";
import {
  Fiber,
  FiberState,
  type FiberResult,
  IN_CALLBACK,
  VALUE_IN_FLIGHT,
  notifyFiberStart,
} from "./fiber.js";
import { Scope } from "./scope.js";
import { suspend } from "./constructors.js";
import { type Scheduler, SyncScheduler, DEFAULT_BUDGET, getDefaultScheduler } from "./scheduler.js";
import { Clock, realClock } from "./clock.js";
import { Random, realRandom } from "./random.js";
import { Console, realConsole } from "./console.js";
import { ConfigProvider, envConfigProvider } from "./config.js";
import { Logger, defaultLogger, LOG_ANNOTATIONS_KEY } from "./logger.js";
import { FIBER_LOCALS_KEY } from "./fiber-local.js";
import { Tracer, noopTracer, CURRENT_SPAN_KEY, NO_SPAN } from "./tracing.js";
import { Metrics, defaultMetricsRegistry } from "./metrics.js";
import { Exit } from "./exit.js";

// Seed the default context once — real Clock/Random/Console are always
// available so sleep() / Random.next / Console.log etc. work without an
// explicit provide(). Tests override via provide(eff, Clock|Random|Console, testImpl).
if (!emptyContext.has(Clock.key)) emptyContext.set(Clock.key, realClock);
if (!emptyContext.has(Random.key)) emptyContext.set(Random.key, realRandom);
if (!emptyContext.has(Console.key)) emptyContext.set(Console.key, realConsole);
if (!emptyContext.has(ConfigProvider.key)) emptyContext.set(ConfigProvider.key, envConfigProvider);
if (!emptyContext.has(Logger.key)) emptyContext.set(Logger.key, defaultLogger);
if (!emptyContext.has(LOG_ANNOTATIONS_KEY)) emptyContext.set(LOG_ANNOTATIONS_KEY, {});
if (!emptyContext.has(FIBER_LOCALS_KEY)) emptyContext.set(FIBER_LOCALS_KEY, new Map());
if (!emptyContext.has(Tracer.key)) emptyContext.set(Tracer.key, noopTracer);
if (!emptyContext.has(CURRENT_SPAN_KEY)) emptyContext.set(CURRENT_SPAN_KEY, NO_SPAN);
if (!emptyContext.has(Metrics.key)) emptyContext.set(Metrics.key, defaultMetricsRegistry);

type ExitFinalizer = (
  exit: Exit<unknown, unknown>,
  fiber: Fiber<unknown> | undefined,
) => Suspend | null;

function succeedAfterFinalizer(finalizer: Suspend, value: unknown): Suspend {
  return new Suspend(
    Op.CatchAll,
    new Suspend(Op.FlatMap, finalizer, () => new Suspend(Op.Succeed, value, null)),
    (cause: Cause) => new Suspend(Op.Fail, cause, null),
  );
}

// The finalizer's outcome is reified BEFORE the original cause is rethrown —
// rethrowing inside the finalizer's own CatchAll would re-catch it and
// compose the cause with itself.
function failAfterFinalizer(finalizer: Suspend, cause: Cause): Suspend {
  return new Suspend(
    Op.FlatMap,
    new Suspend(
      Op.CatchAll,
      new Suspend(Op.FlatMap, finalizer, () => new Suspend(Op.Succeed, null, null)),
      (finalizerCause: Cause) => new Suspend(Op.Succeed, finalizerCause, null),
    ),
    (finalizerCause: Cause | null) =>
      new Suspend(
        Op.Fail,
        finalizerCause === null ? cause : Cause.then(cause, finalizerCause),
        null,
      ),
  );
}

// Masks interruption for a finalizer the walk is about to run. Flipping the
// flag here, rather than through an Op.SetInterruptible node, leaves no step
// between popping the finalizer's frame and masking: an interrupt pending at
// the top of the loop, or delivered while an op-budget pause has the node
// queued, would otherwise replace the node and drop the finalizer.
function enterUninterruptible(fiber: Fiber<unknown>, k: Cont | null): Cont {
  const frame = new Cont(Op.SetInterruptible, fiber.interruptible, k);
  recordCleanup(frame);
  fiber.interruptible = false;
  return frame;
}

function withInterrupt(cause: Cause): Cause {
  return Cause.hasInterrupt(cause) ? cause : Cause.then(cause, Cause.interrupt());
}

// The cause that continues past an error handler an interrupting fiber
// bypassed. Its typed failures are dropped: the handler would have consumed or
// mapped them, so keeping them would surface errors the effect's type says
// were handled. Defects and the interrupt stay.
function bypassHandler(cause: Cause): Cause {
  const kept = mapCauseLeaves(cause, (leaf) => (leaf._tag === "Fail" ? null : leaf));
  return kept === null ? Cause.interrupt() : withInterrupt(kept);
}

// An Op.Ensuring finalizer is an effect, or a function of the body's Exit
// (onExit) that returns null when it has nothing to run. A finalizer that is a
// plain succeed(...) has nothing to run either, and is skipped outright.
// Internal finalizers also receive the fiber that runs them, to tell a body
// that was interrupted from one that failed with an interruption of its own.
function exitFinalizer(
  finalizer: unknown,
  exit: Exit<unknown, unknown>,
  fiber: Fiber<unknown> | undefined,
): Suspend | null {
  try {
    return (finalizer as ExitFinalizer)(exit, fiber);
  } catch (e) {
    return new Suspend(Op.Fail, Cause.die(e), null);
  }
}

// The interpreter. Owns resumable execution: saves the continuation on
// suspension, honors interruption, and yields through the scheduler for
// cooperative fairness. Finalizers and scope cleanup run here too (there used
// to be a second, smaller loop just for closing the fiber-level scope).
//
// Every run starts from a Ready fiber and consumes that state. A run that
// finds the fiber in any other state is a duplicate (see Fiber.interrupt) and
// does nothing.
function runFiberLoop(fiber: Fiber<unknown>): void {
  if (fiber.state !== FiberState.Ready) return;
  fiber.state = FiberState.Running;
  // A value handed over by an async resume is delivered once this run starts.
  fiber.handoffDiscard = null;
  fiber.opCount = 0;

  let cur: unknown = fiber.current;
  let k: Cont | null = fiber.stack;
  let context: Context = fiber.context!;
  const budget = DEFAULT_BUDGET;

  loop: while (true) {
    // check interruption
    if ((fiber.state as FiberState) === FiberState.Done) {
      return;
    }

    // honour any pending interrupt at the next effect step in interruptible
    // mode; a failure already on its way keeps its cause. A value, or an
    // Op.Succeed holding one, first reaches the next frame's continuation: a
    // primitive's fast path (a queue take, say) returns what it removed that
    // way, and an op-budget pause may separate the two (see Fiber.interrupt).
    if (
      fiber.interruptible &&
      fiber.interruptPending &&
      cur instanceof Suspend &&
      cur.op !== Op.Succeed
    ) {
      fiber.interruptPending = false;
      fiber.interrupting = true;
      cur =
        cur instanceof Suspend && cur.op === Op.Fail
          ? new Suspend(Op.Fail, withInterrupt(cur.a as Cause), null)
          : new Suspend(Op.Fail, Cause.interrupt(), null);
    }

    // op budget — yield to scheduler. Every step counts, so a long unwind of
    // values through already-pushed frames still yields.
    if (++fiber.opCount > budget) {
      fiber.current = cur;
      fiber.stack = k;
      fiber.context = context;
      fiber.state = FiberState.Ready;
      if (!(cur instanceof Suspend) || cur.op === Op.Succeed)
        fiber.handoffDiscard = VALUE_IN_FLIGHT;
      fiber.scheduleRun();
      return;
    }

    // pure value fast path
    if (!(cur instanceof Suspend)) {
      while (k !== null) {
        const frame = k;
        k = frame.next;
        switch (frame.op) {
          case Op.Generator: {
            cur = drive(frame.fn as EffGen, cur, null);
            continue loop;
          }
          case Op.FlatMap: {
            // a throwing continuation (user callback in .map/.flatMap) is a
            // defect, not an interpreter crash
            try {
              cur = (frame.fn as (a: unknown) => unknown)(cur);
            } catch (e) {
              cur = new Suspend(Op.Fail, Cause.die(e), null);
            }
            continue loop;
          }
          case Op.Catch:
          case Op.Retry:
          case Op.CatchAll: {
            continue;
          }
          case Op.Provide: {
            context = frame.fn as Context;
            continue;
          }
          case Op.SetInterruptible: {
            fiber.interruptible = frame.fn as unknown as boolean;
            // An uninterruptible region that handled an earlier interrupt
            // cannot resume normal execution past its end.
            if (fiber.interruptible && (fiber.interruptPending || fiber.interrupting)) {
              fiber.interruptPending = false;
              fiber.interrupting = true;
              cur = new Suspend(Op.Fail, Cause.interrupt(), null);
              continue loop;
            }
            continue;
          }
          case Op.EnsuringFrame: {
            const value = cur;
            const finalizer =
              typeof frame.fn === "function"
                ? exitFinalizer(frame.fn, { _tag: "Success", value }, fiber)
                : (frame.fn as Suspend);
            if (finalizer === null || finalizer.op === Op.Succeed) continue;
            k = enterUninterruptible(fiber, k);
            cur = succeedAfterFinalizer(finalizer, value);
            continue loop;
          }
          case Op.ScopeFrame: {
            // Body succeeded. Close scope (uninterruptibly), restore old
            // scope, then yield the value.
            const { scope, oldScope } = frame.fn as { scope: Scope; oldScope: Scope | null };
            const value = cur;
            fiber.scope = oldScope;
            k = enterUninterruptible(fiber, k);
            cur = succeedAfterFinalizer(scope.close(), value);
            continue loop;
          }
        }
      }
      // The fiber-level scope (resources acquired outside any `scoped`)
      // closes like any finalizer region around the whole body: here in the
      // same loop, with interrupts masked, and an interrupt that arrives
      // while it closes is raised once it has closed.
      const scope = fiber.scope;
      if (scope !== null && !scope.isClosed) {
        fiber.scope = null;
        k = enterUninterruptible(fiber, null);
        cur = succeedAfterFinalizer(scope.close(), cur);
        continue loop;
      }
      fiber.complete({ ok: true, value: cur });
      return;
    }

    if (cur.op === Op.Succeed) {
      cur = cur.a;
      continue loop;
    }

    switch (cur.op) {
      case Op.Sync: {
        try {
          cur = (cur.a as () => unknown)();
        } catch (e) {
          cur = new Suspend(Op.Fail, Cause.die(e), null);
        }
        continue loop;
      }

      case Op.Fail: {
        let cause = cur.a as Cause;
        while (k !== null) {
          const frame = k;
          k = frame.next;
          // An interrupting fiber runs no error handler while interruptible:
          // recovering would resume normal execution after the interrupt.
          // Handlers inside uninterruptible regions (finalizers) still run.
          if (frame.op === Op.Catch) {
            const f = Cause.firstFail(cause);
            if (f) {
              if (fiber.interrupting && fiber.interruptible) {
                cause = bypassHandler(cause);
                continue;
              }
              try {
                cur = (frame.fn as (e: unknown) => unknown)(f.value);
              } catch (e) {
                cur = new Suspend(Op.Fail, Cause.die(e), null);
              }
              continue loop;
            }
          }
          if (frame.op === Op.Generator) {
            if (fiber.interrupting && fiber.interruptible) continue;
            cur = drive(frame.fn as EffGen, undefined, cause);
            continue loop;
          }
          if (frame.op === Op.CatchAll || frame.op === Op.Retry) {
            if (fiber.interrupting && fiber.interruptible) {
              // A retry preserves the error channel. Skipping another attempt
              // must still report failures from the interrupted attempt's cleanup.
              if (frame.op !== Op.Retry) cause = bypassHandler(cause);
              continue;
            }
            try {
              cur = (frame.fn as (cause: Cause) => unknown)(cause);
            } catch (e) {
              cur = new Suspend(Op.Fail, Cause.die(e), null);
            }
            continue loop;
          }
          if (frame.op === Op.Provide) {
            context = frame.fn as Context;
            continue;
          }
          if (frame.op === Op.SetInterruptible) {
            fiber.interruptible = frame.fn as unknown as boolean;
            // Deliver an interrupt that arrived during the region into the
            // propagating failure, keeping its typed errors and defects. Left
            // pending, the top-of-loop check would replace the next finalizer
            // this walk starts.
            if (fiber.interruptible && (fiber.interruptPending || fiber.interrupting)) {
              fiber.interruptPending = false;
              fiber.interrupting = true;
              cause = withInterrupt(cause);
            }
            continue;
          }
          if (frame.op === Op.EnsuringFrame) {
            const finalizer =
              typeof frame.fn === "function"
                ? exitFinalizer(frame.fn, { _tag: "Failure", cause }, fiber)
                : (frame.fn as Suspend);
            if (finalizer === null || finalizer.op === Op.Succeed) continue;
            k = enterUninterruptible(fiber, k);
            cur = failAfterFinalizer(finalizer, cause);
            continue loop;
          }
          if (frame.op === Op.ScopeFrame) {
            const { scope, oldScope } = frame.fn as { scope: Scope; oldScope: Scope | null };
            fiber.scope = oldScope;
            k = enterUninterruptible(fiber, k);
            cur = failAfterFinalizer(scope.close(), cause);
            continue loop;
          }
        }
        // Same as on success: close the fiber-level scope first.
        const scope = fiber.scope;
        if (scope !== null && !scope.isClosed) {
          fiber.scope = null;
          k = enterUninterruptible(fiber, null);
          cur = failAfterFinalizer(scope.close(), cause);
          continue loop;
        }
        fiber.complete({ ok: false, cause });
        return;
      }

      case Op.FlatMap: {
        k = new Cont(Op.FlatMap, cur.b, k);
        cur = cur.a;
        continue loop;
      }

      case Op.Catch: {
        k = new Cont(Op.Catch, cur.b, k);
        cur = cur.a;
        continue loop;
      }

      case Op.Generator:
      case Op.Retry:
      case Op.CatchAll: {
        k = new Cont(cur.op, cur.b, k);
        cur = cur.a;
        continue loop;
      }

      case Op.Async: {
        const register = cur.a as (
          resume: (value: unknown, onDiscard?: () => void) => void,
        ) => (() => void) | void;

        fiber.stack = k;
        fiber.context = context;
        fiber.state = FiberState.Suspended;
        recordWait(fiber, typeof cur.b === "string" ? cur.b : "async");
        const token = ++fiber.asyncToken;

        let resumed = false;
        // While register() runs, an interrupt() it makes leaves completing the
        // fiber to this loop, so an error it throws afterwards is kept.
        fiber.interruptHandle = IN_CALLBACK;
        try {
          const cancel = register((value: unknown, onDiscard?: () => void) => {
            if (resumed || fiber.asyncToken !== token || fiber.state === FiberState.Done) {
              // Nothing waits for this value any more: hand it back.
              if (typeof onDiscard === "function") onDiscard();
              return;
            }
            resumed = true;
            fiber.interruptHandle = null;
            fiber.current = value;
            fiber.handoffDiscard = typeof onDiscard === "function" ? onDiscard : null;
            fiber.state = FiberState.Ready;
            fiber.scheduleRun();
          });
          if (fiber.interruptHandle === IN_CALLBACK) fiber.interruptHandle = null;
          if (cancel && !resumed) {
            // A mismatch means register() interrupted this fiber before the
            // canceler could be installed.
            if (fiber.asyncToken === token) {
              fiber.interruptHandle = cancel;
            } else {
              fiber.interruptHandle = IN_CALLBACK;
              try {
                cancel();
              } catch (error) {
                fiber.failInterruptedWait(error);
              }
              if (fiber.interruptHandle === IN_CALLBACK) fiber.interruptHandle = null;
            }
          }
        } catch (error) {
          if (fiber.interruptHandle === IN_CALLBACK) fiber.interruptHandle = null;
          if (resumed) return;
          if (fiber.asyncToken !== token) {
            fiber.failInterruptedWait(error);
            return;
          }
          resumed = true;
          fiber.state = FiberState.Running;
          cur = new Suspend(Op.Fail, Cause.die(error), null);
          continue loop;
        }
        return;
      }

      case Op.Provide: {
        k = new Cont(Op.Provide, context, k);
        context = mergeContexts(context, cur.b as Context);
        cur = cur.a;
        continue loop;
      }

      case Op.GetCtx: {
        const key = cur.a as symbol;
        const val = context.get(key);
        if (val === undefined) {
          cur = new Suspend(
            Op.Fail,
            Cause.die(new MissingServiceDefect(key.description ?? "unknown")),
            null,
          );
        } else {
          cur = val;
        }
        continue loop;
      }

      case Op.AllSettled:
      case Op.All: {
        const settled = cur.op === Op.AllSettled;
        const effects = cur.a as Suspend[];
        const len = effects.length;
        if (len === 0) {
          cur = [];
          continue loop;
        }

        // Inspect literal nodes only. Running callbacks speculatively would
        // repeat side effects if a later child forced the fiber path.
        let literal = true;
        for (let i = 0; i < len; i++) {
          const child = effects[i]!;
          if (child.op !== Op.Succeed && !(settled && child.op === Op.Fail)) {
            literal = false;
            break;
          }
        }
        if (literal) {
          const fastResults = new Array(len);
          for (let i = 0; i < len; i++) {
            const child = effects[i]!;
            if (!settled) fastResults[i] = child.a;
            else if (child.op === Op.Succeed) fastResults[i] = Exit.succeed(child.a);
            else fastResults[i] = Exit.failure(child.a as Cause);
          }
          cur = fastResults;
          continue loop;
        }

        recordWait(fiber, settled ? "allSettled" : "all");
        // Slow path: full fiber-per-element parallel.
        const results = new Array(len);
        const group: ChildGroup = new ChildGroup(fiber, k, context, (result, index) => {
          if (settled && !group.interrupted) {
            results[index] = result.ok ? Exit.succeed(result.value) : Exit.failure(result.cause);
          } else if (result.ok) results[index] = result.value;
          else group.addFailure(result.cause);
          if (!group.idle()) return;
          if (group.failure === null) group.resume(results);
          else group.fail(group.failure);
        });
        for (let i = 0; i < len && !group.stopped; i++) group.start(effects[i], i, false);
        return;
      }

      case Op.ForEachPar: {
        recordWait(fiber, "forEachPar");
        const outcome = startForEachPar(fiber, cur, k, context);
        if (outcome === PARKED) return;
        cur = outcome;
        continue loop;
      }

      case Op.Fork: {
        const child = makeChild(fiber, cur.a, context);
        runChild(child);
        cur = child;
        continue loop;
      }

      case Op.Race: {
        const effects = cur.a as Suspend[];
        if (effects.length === 0) {
          cur = new Suspend(Op.Fail, Cause.die(new Error("race: empty input")), null);
          continue loop;
        }
        // The first child to settle wins, and the rest are interrupted.
        let won = false;
        let value: unknown;
        recordWait(fiber, "race");
        const group: ChildGroup = new ChildGroup(fiber, k, context, (result) => {
          if (!result.ok) group.addFailure(result.cause);
          else if (!group.stopped) {
            won = true;
            value = result.value;
            group.stop();
          }
          if (!group.idle()) return;
          if (!won) group.fail(group.failure!);
          else if (group.teardown === null) group.resume(value);
          else group.fail(null);
        });
        for (let i = 0; i < effects.length && !group.stopped; i++) {
          group.start(effects[i], i, false);
        }
        return;
      }

      case Op.Ensuring: {
        // Push a frame; body runs on the same fiber. When the frame is popped
        // (success-path or fail-walk), we run the finalizer then propagate the
        // body's outcome.
        k = new Cont(Op.EnsuringFrame, cur.b /* finalizer */, k);
        cur = cur.a; /* body */
        continue loop;
      }

      case Op.AcqRel: {
        const acquire = cur.a;
        const release = cur.b as (a: unknown) => Eff<void, unknown>;

        // acquire, then register release on the innermost active scope.
        // Without an enclosing scoped(), fall back to a lazily-created
        // fiber-level scope — closed when the fiber completes (success,
        // failure, or interrupt paths all close fiber.scope). A finalizer
        // must never be silently dropped.
        // The release runs later, outside any provide() around this node, so
        // it takes the services of this point with it.
        const acquiredIn = context;
        k = new Cont(
          Op.FlatMap,
          (resource: unknown) => {
            if (!fiber.scope) fiber.scope = new Scope();
            fiber.scope.addFinalizer(
              () =>
                new Suspend(
                  Op.Provide,
                  suspend(() => release(resource)),
                  acquiredIn,
                ) as Eff<void, unknown>,
            );
            return new Suspend(Op.Succeed, resource, null);
          },
          k,
        );
        cur = acquire;
        continue loop;
      }

      case Op.GetScope: {
        if (!fiber.scope) fiber.scope = new Scope();
        cur = fiber.scope;
        continue loop;
      }

      case Op.Scoped: {
        // Set a fresh scope for the duration of the body, run on same fiber.
        // ScopeFrame stores both the new scope (to close on pop) and the prior
        // scope (to restore).
        const scope = new Scope();
        const oldScope = fiber.scope;
        fiber.scope = scope;
        k = new Cont(Op.ScopeFrame, { scope, oldScope }, k);
        cur = cur.a; /* body */
        continue loop;
      }

      case Op.SetInterruptible: {
        const newValue = cur.b as boolean;
        const prev = fiber.interruptible;
        k = new Cont(Op.SetInterruptible, prev, k);
        fiber.interruptible = newValue;
        // An interruptible region entered after an interrupt (inside a
        // finalizer, say) is interrupted at once.
        if (newValue && !prev && fiber.interrupting) fiber.interruptPending = true;
        cur = cur.a;
        // uninterruptibleMask: the body is built from the interruptibility
        // the region was entered with.
        if (typeof cur === "function") {
          try {
            cur = cur(prev);
          } catch (e) {
            cur = new Suspend(Op.Fail, Cause.die(e), null);
          }
        }
        continue loop;
      }

      case Op.YieldNow: {
        fiber.current = new Suspend(Op.Succeed, undefined, null);
        fiber.stack = k;
        fiber.context = context;
        fiber.state = FiberState.Ready;
        fiber.scheduleRun();
        return;
      }

      case Op.ForkDaemon: {
        const child = makeChild(fiber, cur.a, context, /* structured */ false);
        runChild(child);
        cur = child;
        continue loop;
      }
    }
  }
}

const PARKED: unique symbol = Symbol("spilne/for-each-par-parked");

// Op.ForEachPar. Returns the outcome when the traversal settles before this
// call returns (no scheduler hop), or PARKED once the fiber is suspended and
// will be resumed by a child completion or an interrupt.
//
// The fiber parks on a ChildGroup, like all() and race(), so an interrupt or a
// failure waits for every running child and causes compose the same way.
// Children start inline, so a slot freed by a completion is refilled in the
// same turn and synchronous children cost no scheduling. Once a turn has spent
// the op budget, the rest of the fill moves to the next scheduler turn.
function startForEachPar(
  fiber: Fiber<unknown>,
  node: Suspend,
  k: Cont | null,
  context: Context,
): unknown {
  const source = node.a as Iterable<unknown>;
  const { f, limit, discard } = node.b as {
    f: (item: unknown, index: number) => Suspend;
    limit: number;
    discard: boolean;
  };
  const array = Array.isArray(source) ? (source as readonly unknown[]) : null;
  const length = array === null ? 0 : array.length;
  if (array !== null && length === 0) return discard ? undefined : [];
  let iterator: Iterator<unknown> | null = null;
  if (array === null) {
    try {
      iterator = source[Symbol.iterator]();
    } catch (e) {
      return new Suspend(Op.Fail, Cause.die(e), null);
    }
  }

  const results: unknown[] | undefined = discard ? undefined : new Array(length);
  let next = 0;
  let sourceDone = false;
  let busy = false;
  let budget = 0;
  let refillScheduled = false;
  let inline = true;
  let finished = false;
  let outcome: unknown;

  const group: ChildGroup = new ChildGroup(
    fiber,
    k,
    context,
    (result, index) => {
      if (!result.ok) group.addFailure(result.cause);
      else if (results && !group.stopped) results[index] = result.value;
      advance();
    },
    true,
  );
  // Stopping closes the iterator, so a failure or an interrupt pulls nothing
  // more.
  group.onStop = () => {
    if (iterator === null || sourceDone) return;
    sourceDone = true;
    try {
      iterator.return?.();
    } catch (e) {
      group.addFailure(Cause.die(e));
    }
  };

  const scheduleRefill = (): void => {
    if (refillScheduled) return;
    refillScheduled = true;
    fiber.scheduler.schedule(() => {
      refillScheduled = false;
      advance();
    });
  };

  const fill = (): void => {
    while (!group.stopped && !sourceDone && group.running < limit) {
      if (budget <= 0) {
        scheduleRefill();
        return;
      }
      // Reading the next item runs user code throughout: next(), and the
      // `done`, `value` and index getters an iterator or array may define. A
      // throw anywhere in it is a defect of the traversal, which then stops
      // pulling, as a `for..of` loop leaves an iterator that threw alone.
      let item: unknown;
      try {
        if (array !== null) {
          if (next >= length) {
            sourceDone = true;
            return;
          }
          item = array[next];
        } else {
          const step = iterator!.next();
          if (step.done === true) {
            sourceDone = true;
            return;
          }
          item = step.value;
        }
      } catch (e) {
        sourceDone = true;
        group.addFailure(Cause.die(e));
        return;
      }
      const index = next++;
      let eff: Suspend;
      try {
        eff = f(item, index);
      } catch (e) {
        group.addFailure(Cause.die(e));
        return;
      }
      // Each item costs a step, so a long run of calls to f yields too.
      budget--;
      if (eff instanceof Suspend && eff.op === Op.Succeed) {
        if (results) results[index] = eff.a;
      } else if (eff instanceof Suspend && eff.op === Op.Fail) {
        group.addFailure(eff.a as Cause);
      } else {
        const child = group.start(eff, index, true);
        budget -= child.opCount;
      }
    }
  };

  // Nested calls (a child completing inside start) fall through to the
  // outermost call, which re-checks the group before settling.
  const advance = (): void => {
    if (busy) return;
    busy = true;
    budget = DEFAULT_BUDGET;
    fill();
    busy = false;
    if (!group.idle()) return;
    if (finished || (group.failure === null && !sourceDone)) return;
    finished = true;
    if (inline) {
      outcome =
        group.failure === null ? results : new Suspend(Op.Fail, group.compose(group.failure), null);
      return;
    }
    if (group.failure === null) group.resume(results);
    else group.fail(group.failure);
  };

  advance();
  inline = false;
  if (group.interrupted || !finished) return PARKED;
  group.unpark();
  return outcome;
}

// Structured children of a fiber parked in all(), race() or forEachPar(). The
// fiber resumes only once every child has settled, on success, on a child
// failure and on interrupt, so no child is still running its finalizers when
// the fiber's own continuation or finalizers run.
//
// The parked stack is SetInterruptible(false) -> CatchAll(onCause) ->
// SetInterruptible(caller's flag) -> k. While parked the fiber keeps the
// caller's interruptibility: interrupt() reaches it and its handle interrupts
// the children at once. A failure leaving the wait passes the `false` restore
// frame before onCause, so onCause runs even for an interrupted fiber under
// sticky interruption: it waits for the children, and the interrupt is raised
// again when the region ends.
//
// Causes: the failure that stopped the group comes first; non-interrupt
// failures of children torn down after that (a finalizer that dies, say) are
// joined with Cause.both; an interrupt of the parked fiber goes in front of
// both.
class ChildGroup {
  running = 0;
  stopped = false;
  interrupted = false;
  // Set while stop() interrupts the children and runs the stop hook.
  private stopping = false;
  failure: Cause | null = null;
  teardown: Cause | null = null;
  // Called once, after the running children were interrupted.
  onStop: (() => void) | null = null;
  private delivered: Cause | null = null;
  private drained: (() => void) | null = null;
  // Running children. With `recycleSlots` (forEachPar) freed slots are reused,
  // so the table stays as small as the peak number of running children. all()
  // and race() start every child at once and skip the bookkeeping.
  private readonly slots: Array<Fiber<unknown> | null> = [];
  private readonly freeSlots: number[] | null;
  private readonly token: number;

  constructor(
    private readonly fiber: Fiber<unknown>,
    k: Cont | null,
    private readonly context: Context,
    // Called when a child settles, after it stopped counting as running.
    private readonly onChild: (result: FiberResult<unknown>, index: number) => void,
    recycleSlots = false,
  ) {
    this.freeSlots = recycleSlots ? [] : null;
    this.token = ++fiber.asyncToken;
    fiber.stack = new Cont(
      Op.SetInterruptible,
      false,
      new Cont(Op.CatchAll, this.parked, new Cont(Op.SetInterruptible, fiber.interruptible, k)),
    );
    fiber.context = context;
    fiber.state = FiberState.Suspended;
    fiber.interruptHandle = this.parked;
  }

  // Starts a child for `effect`; `index` is passed back to onChild. An inline
  // child runs its first slice now instead of on the next scheduler turn.
  start(effect: unknown, index: number, inline: boolean): Fiber<unknown> {
    const child = makeChild(this.fiber, effect, this.context);
    const free = this.freeSlots;
    const slot = free !== null && free.length > 0 ? free.pop()! : this.slots.length;
    this.slots[slot] = child;
    this.running++;
    child.onComplete((result) => {
      this.slots[slot] = null;
      if (free !== null) free.push(slot);
      this.running--;
      this.onChild(result, index);
    });
    if (inline) {
      child.state = FiberState.Ready;
      notifyFiberStart(child);
      runFiberLoop(child);
    } else {
      runChild(child);
    }
    if (this.stopped) child.interrupt();
    return child;
  }

  stop(): void {
    if (this.stopped) return;
    this.stopped = true;
    // A child can settle while it is interrupted, and its callback would
    // deliver the group's outcome before the stop hook (forEachPar closing its
    // iterator) has run. The group stays busy until the hook has finished, so
    // a failure the hook raises still joins the cause.
    this.stopping = true;
    try {
      const slots = this.slots;
      for (let i = 0; i < slots.length; i++) slots[i]?.interrupt();
      const onStop = this.onStop;
      if (onStop !== null) {
        try {
          onStop();
        } catch (e) {
          this.addFailure(Cause.die(e));
        }
      }
    } finally {
      this.stopping = false;
    }
  }

  // The first failure stops the group; a later one is teardown, where the
  // interrupt it was stopped with is expected.
  addFailure(cause: Cause): void {
    if (!this.stopped) {
      this.failure = cause;
      this.stop();
      return;
    }
    const extra = Cause.stripInterrupts(cause);
    if (extra !== null)
      this.teardown = this.teardown === null ? extra : Cause.both(this.teardown, extra);
  }

  // True when no child is running and the group should deliver its outcome.
  // A wait for the children to drain after an interrupt is resumed instead.
  idle(): boolean {
    if (this.running > 0 || this.stopping) return false;
    const drained = this.drained;
    if (drained !== null) {
      this.drained = null;
      drained();
      return false;
    }
    return (
      !this.interrupted &&
      this.fiber.asyncToken === this.token &&
      this.fiber.state !== FiberState.Done
    );
  }

  // `first` (null when a race winner succeeded) joined with the teardown.
  compose(first: Cause | null): Cause {
    const teardown = this.teardown;
    return first === null ? teardown! : teardown === null ? first : Cause.both(first, teardown);
  }

  resume(value: unknown): void {
    const fiber = this.fiber;
    fiber.interruptHandle = null;
    fiber.current = value;
    fiber.state = FiberState.Ready;
    fiber.scheduleRun();
  }

  fail(first: Cause | null): void {
    const cause = this.compose(first);
    this.delivered = cause;
    this.resume(new Suspend(Op.Fail, cause, null));
  }

  // The group settled before its fiber left the op that started it: the
  // fiber continues in the same run with its original stack.
  unpark(): void {
    this.fiber.interruptHandle = null;
    this.fiber.state = FiberState.Running;
  }

  // The parked fiber's interrupt handle, called with no argument, and its
  // CatchAll handler, called with the cause. One closure serves both, so a
  // group allocates one instead of two.
  private readonly parked = (cause?: Cause): Suspend | undefined => {
    if (cause === undefined) {
      this.interruptChildren();
      return undefined;
    }
    return this.onCause(cause);
  };

  private interruptChildren(): void {
    this.interrupted = true;
    this.stop();
  }

  private settledCause(cause: Cause): Suspend {
    let combined = cause;
    if (this.failure !== null) combined = Cause.both(combined, this.failure);
    if (this.teardown !== null) combined = Cause.both(combined, this.teardown);
    return new Suspend(Op.Fail, combined, null);
  }

  private onCause(cause: Cause): Suspend {
    // Once the group delivered a failure every child has settled. An interrupt
    // that reached the fiber before it ran joined that failure; it gets the
    // same shape as an interrupt that arrives while the group waits.
    if (this.delivered !== null) {
      return cause === this.delivered
        ? new Suspend(Op.Fail, cause, null)
        : this.settledCause(Cause.interrupt());
    }
    this.interruptChildren();
    if (this.running === 0) return this.settledCause(cause);
    return new Suspend(
      Op.Async,
      (resume: (value: Suspend) => void) => {
        // Checked again here, so a child that settled in between cannot leave
        // the wait without a drain signal.
        if (this.running === 0) resume(this.settledCause(cause));
        else this.drained = () => resume(this.settledCause(cause));
      },
      null,
    );
  }
}

// ── Public API ─────────────────────────────────��───────────────────

// Allocate + bootstrap a fiber ready to be scheduled. Shared by every runner.
/**
 * The "literal-leaf fast path" — used by run/runSync/runExit/runSafe and
 * the thenable shim — always inlines the same two-line check:
 *
 *   if (node.op === Op.Succeed) → resolve with node.a
 *   if (node.op === Op.Fail)    → reject with Cause.squash(node.a)
 *
 * Why not factor it into a helper? Each callsite formats the result
 * differently (Promise, throw, {data, error}, Exit) and a generic helper
 * would either allocate (slow) or use mutable globals (yuck). Hot path
 * stays inline; this comment is the single source of intent.
 *
 * The restriction to literal leaves matches Op.All's fast-path: anything
 * richer might run Op.Sync callbacks then bail on a downstream async op,
 * leaking side effects that the slow path then re-executes.
 */

function bootstrapFiber<A>(eff: Eff<A, unknown>, scheduler?: Scheduler): Fiber<A> {
  const fiber = new Fiber<A>();
  fiber.current = eff;
  fiber.context = emptyContext;
  fiber.scheduler = scheduler ?? getDefaultScheduler();
  fiber.state = FiberState.Ready;
  fiber._resume = () => runFiberLoop(fiber);
  return fiber;
}

// Create a child fiber — used by every op that spawns (All, Fork, Race,
// ForkDaemon). Doesn't schedule; caller attaches
// onComplete/scope/etc., then calls runChild(child).
function makeChild(
  parent: Fiber<unknown>,
  eff: unknown,
  context: Context,
  structured = true,
): Fiber<unknown> {
  const child = new Fiber();
  child.current = eff;
  child.context = context;
  child.scheduler = parent.scheduler;
  child._resume = () => runFiberLoop(child);
  if (structured) parent.addChild(child);
  return child;
}

function runChild(child: Fiber): void {
  child.state = FiberState.Ready;
  notifyFiberStart(child);
  child.scheduleRun();
}

// Start a bootstrapped fiber and wrap its completion in a Promise. Callers
// decide how to map the FiberResult into the Promise outcome.
/** How to run an effect: on which scheduler, and what can stop it. */
export interface RunOptions {
  readonly scheduler?: Scheduler;
  /** Interrupt the effect when this signal aborts. */
  readonly signal?: AbortSignal;
}

function runOptions(options: Scheduler | RunOptions | undefined): RunOptions {
  if (options === undefined) return {};
  // A scheduler passed directly, as before RunOptions existed.
  return typeof (options as Scheduler).schedule === "function"
    ? { scheduler: options as Scheduler }
    : (options as RunOptions);
}

function startFiberPromise<A, T>(
  eff: Eff<A, unknown>,
  options: RunOptions,
  settle: (
    r: { ok: true; value: A } | { ok: false; cause: Cause },
    resolve: (v: T) => void,
    reject: (e: unknown) => void,
  ) => void,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const fiber = bootstrapFiber(eff, options.scheduler);
    const { signal } = options;
    const onAbort = () => fiber.interrupt();
    fiber.onComplete((r) => {
      signal?.removeEventListener("abort", onAbort);
      settle(r, resolve, reject);
    });
    // Before the signal can interrupt: an already aborted one ends the fiber
    // right away, and supervisors must see it start before it ends.
    notifyFiberStart(fiber);
    if (signal) {
      if (signal.aborted) fiber.interrupt();
      else signal.addEventListener("abort", onAbort, { once: true });
    }
    // Run the loop synchronously instead of going through scheduler.schedule.
    // Saves one microtask hop. If the fiber completes inline, the onComplete
    // listener fires synchronously and the Promise resolves on the next
    // microtask anyway (per Promise spec). If the fiber suspends on an
    // async op, runFiberLoop registers the resume callback and returns.
    runFiberLoop(fiber);
  });
}

export function run<A, S>(
  eff: Eff<A, S> & EffectCheck<S>,
  options?: Scheduler | RunOptions,
): Promise<A> {
  // Literal-leaf fast path — see top-of-file comment for rationale.
  const node: Suspend = eff;
  if (node.op === Op.Succeed) return Promise.resolve(node.a as A);
  if (node.op === Op.Fail) return Promise.reject(Cause.squash(node.a as Cause));
  return startFiberPromise<A, A>(eff, runOptions(options), (r, resolve, reject) => {
    if (r.ok) resolve(r.value);
    else reject(Cause.squash(r.cause));
  });
}

export function runSync<A, S = never>(eff: Eff<A, S> & EffectCheck<S>): A {
  // Literal-leaf fast path — see top-of-file comment for rationale.
  const node: Suspend = eff;
  if (node.op === Op.Succeed) return node.a as A;
  if (node.op === Op.Fail) throw Cause.squash(node.a as Cause);

  let result: A | undefined;
  let error: Cause | undefined;
  let done = false;

  const scheduler = new SyncScheduler();
  const fiber = bootstrapFiber<A>(eff, scheduler);
  fiber.onComplete((r) => {
    done = true;
    if (r.ok) result = r.value;
    else error = r.cause;
  });
  fiber.scheduleRun();
  scheduler.flush();

  if (!done) {
    // Nothing flushes this scheduler again, so the fiber could never go on.
    // Interrupting it cancels its wait and runs its finalizers.
    fiber.interrupt();
    scheduler.flush();
    throw new Error("runSync: effect did not complete synchronously");
  }
  if (error !== undefined) throw Cause.squash(error);
  return result as A;
}

export function runFiber<A, S>(
  eff: Eff<A, S> & EffectCheck<S>,
  scheduler?: Scheduler,
): Fiber<A, ErrorsOf<S>> {
  const fiber = bootstrapFiber<A>(eff, scheduler);
  notifyFiberStart(fiber);
  fiber.scheduleRun();
  return fiber as Fiber<A, ErrorsOf<S>>;
}

/**
 * Run an effect and return its Exit. Never throws — on failure the Cause is
 * wrapped as `{ _tag: "Failure", cause }`, on success as `{ _tag: "Success", value }`.
 *
 * Use this when you want to pattern-match on success vs every flavour of
 * failure (typed error, defect, interrupt) and inspect the full Cause tree.
 */
export function runExit<A, S>(
  // A low-level runner can also inspect an explicitly erased program (e.g.
  // a heterogeneous topology). Its resulting error type stays unknown.
  eff: Eff<A, S> & (unknown extends S ? unknown : ExitCheck<S>),
  options?: Scheduler | RunOptions,
): Promise<Exit<ExitErrors<S>, A>> {
  return runExitUnchecked(eff, options);
}

/** @internal For runners which provide or validate their own dependencies. */
export function runExitUnchecked<A, S>(
  eff: Eff<A, S>,
  options?: Scheduler | RunOptions,
): Promise<Exit<ExitErrors<S>, A>>;
export function runExitUnchecked<A>(
  eff: Eff<A, unknown>,
  options?: Scheduler | RunOptions,
): Promise<Exit<unknown, A>> {
  // Literal-leaf fast path — see top-of-file comment for rationale.
  const node: Suspend = eff;
  if (node.op === Op.Succeed)
    return Promise.resolve({ _tag: "Success" as const, value: node.a as A });
  if (node.op === Op.Fail)
    return Promise.resolve({ _tag: "Failure" as const, cause: node.a as Cause });
  return startFiberPromise<A, Exit<unknown, A>>(eff, runOptions(options), (r, resolve) => {
    resolve(r.ok ? { _tag: "Success", value: r.value } : { _tag: "Failure", cause: r.cause });
  });
}

/**
 * Run an effect and return a discriminated `{ data, error }` pair. Never
 * throws for typed failures.
 *
 * By default, only typed errors (Cause.Fail leaves) go into `error`; defects
 * (Cause.Die) and interrupts still throw. Pass `{ catchDefects: true }` to
 * also catch defects — they'll be squashed into the `error` field.
 *
 * @example
 *   const { data, error } = await runSafe(mayFail)
 *   if (error) handle(error); else use(data)
 *
 *   const { data, error } = await runSafe(mayFail, { catchDefects: true })
 *   // error is now typed | unknown (defects as well)
 */
export function runSafe<A, S>(
  eff: Eff<A, S> & ExitCheck<S>,
  opts: { catchDefects: true },
  scheduler?: Scheduler,
): Promise<{ data: A; error: null } | { data: null; error: unknown }>;
export function runSafe<A, S>(
  eff: Eff<A, S> & ExitCheck<S>,
  opts?: { catchDefects?: false },
  scheduler?: Scheduler,
): Promise<{ data: A; error: null } | { data: null; error: ExitErrors<S> }>;
export function runSafe<A>(
  eff: Eff<A, unknown>,
  opts: { catchDefects?: boolean } = {},
  scheduler?: Scheduler,
): Promise<{ data: A; error: null } | { data: null; error: unknown }> {
  // Literal-leaf fast path — see top-of-file comment for rationale.
  const node: Suspend = eff;
  if (node.op === Op.Succeed) return Promise.resolve({ data: node.a as A, error: null });
  if (node.op === Op.Fail) {
    const cause = node.a as Cause;
    const typedFail = Cause.firstFail(cause);
    if (typedFail !== null) return Promise.resolve({ data: null, error: typedFail.value });
    if (opts.catchDefects) return Promise.resolve({ data: null, error: Cause.squash(cause) });
    return Promise.reject(Cause.squash(cause));
  }
  return startFiberPromise<A, { data: A; error: null } | { data: null; error: unknown }>(
    eff,
    { scheduler },
    (r, resolve, reject) => {
      if (r.ok) return resolve({ data: r.value, error: null });
      const typedFail = Cause.firstFail(r.cause);
      if (typedFail !== null) {
        return resolve({ data: null, error: typedFail.value });
      }
      if (opts.catchDefects) {
        return resolve({ data: null, error: Cause.squash(r.cause) });
      }
      reject(Cause.squash(r.cause));
    },
  );
}
