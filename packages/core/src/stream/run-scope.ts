import { Op, Suspend, type Eff } from "../eff.js";
import { succeed, suspend } from "../constructors.js";
import { emptyContext } from "../service.js";
import { Stream, type Step } from "./stream.js";

// Pulls and cleanup may run in different fibers. Children inherit the same
// token, while each terminal execution and independent branch gets its own.
const key = Symbol.for("spilne/stream/run");
if (!emptyContext.has(key)) emptyContext.set(key, {});
const token = new Suspend(Op.GetCtx, key, null) as Eff<object, never>;

export function withStreamRun<A, S>(effect: Eff<A, S>): Eff<A, S> {
  return suspend(() => new Suspend(Op.Provide, effect, new Map([[key, {}]])) as Eff<A, S>);
}

// Only internal operator construction belongs here. It must be safe to build
// the operator solely to finalize an unpulled source (for example take(0)).
export function perRun<A, S>(build: () => Stream<A, S>): Stream<A, S> {
  const active = new WeakMap<object, Stream<A, S>>();
  return new Stream<A, S>(
    token.flatMap((id) => {
      let instance = active.get(id);
      if (!instance) {
        instance = build();
        active.set(id, instance);
      }
      return instance.step;
    }),
    token.flatMap((id) => {
      const instance = active.get(id) ?? build();
      active.delete(id);
      return instance._finalizer ?? succeed(undefined);
    }),
  );
}

// Two inputs can share a resourceful source even when their maps differ.
export function independent<A, S>(source: Stream<A, S>): Stream<A, S> {
  if (!source._finalizer) return source;
  return perRun(() => {
    const context = new Map([[key, {}]]);
    const pull = (stream: Stream<A, unknown>): Stream<A, unknown> =>
      new Stream(
        (new Suspend(Op.Provide, stream.step, context) as Eff<Step<A>, unknown>).map(
          (step): Step<A> => (step._tag === "Done" ? step : { ...step, next: pull(step.next) }),
        ),
      );
    return new Stream(
      pull(source).step as Eff<Step<A>, S>,
      new Suspend(Op.Provide, source._finalizer, context) as Eff<void, unknown>,
    );
  });
}
