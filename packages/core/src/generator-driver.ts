import { type Eff, Suspend, Op } from "./eff.js";
import { succeed, die, failCause } from "./constructors.js";
import { Cause } from "./cause.js";

// A running generator body, with its value and effect types erased.
export type EffGen = Generator<Eff<unknown, unknown>, unknown, unknown>;

// A finally block can yield before JavaScript rethrows the original failure.
// Keep that cause off the successful bind path and release it with the iterator.
const pending = new WeakMap<EffGen, { thrown: unknown; cause: Cause }>();

export function drive(
  gen: EffGen,
  input: unknown,
  errorCause: Cause | null,
): Eff<unknown, unknown> {
  let step: IteratorResult<Eff<unknown, unknown>, unknown>;
  const thrown = errorCause !== null ? Cause.squash(errorCause) : undefined;
  try {
    step = errorCause !== null ? gen.throw(thrown) : gen.next(input);
  } catch (e) {
    const original = errorCause === null ? pending.get(gen) : { thrown, cause: errorCause };
    return original && Object.is(e, original.thrown) ? failCause(original.cause) : die(e);
  }
  if (errorCause !== null && !step.done) pending.set(gen, { thrown, cause: errorCause });
  if (step.done) {
    const v = step.value;
    return v != null && v instanceof Suspend ? (v as Eff<unknown, unknown>) : succeed(v);
  }
  return new Suspend(Op.Generator, step.value, gen) as Eff<unknown, unknown>;
}
