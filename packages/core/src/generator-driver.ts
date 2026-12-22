import { type Eff, Suspend, Op } from "./eff.js";
import { succeed, die, failCause } from "./constructors.js";
import { Cause } from "./cause.js";

// A running generator body, with its value and effect types erased.
export type EffGen = Generator<Eff<unknown, unknown>, unknown, unknown>;

// A finally block can yield before JavaScript rethrows the original failure.
// Keep that cause off the successful bind path and release it with the iterator.
// Cleanup may catch a later failure and still rethrow an earlier one, so error
// objects are remembered one by one, and primitives only for the latest one.
interface Failures {
  thrown: unknown;
  cause: Cause;
  readonly objects: WeakMap<object, Cause>;
}
const pending = new WeakMap<EffGen, Failures>();

const isObject = (value: unknown): value is object =>
  (typeof value === "object" && value !== null) || typeof value === "function";

function causeOf(gen: EffGen, error: unknown): Cause | undefined {
  const failures = pending.get(gen);
  if (failures === undefined) return undefined;
  if (isObject(error)) return failures.objects.get(error);
  return Object.is(error, failures.thrown) ? failures.cause : undefined;
}

function remember(gen: EffGen, thrown: unknown, cause: Cause): void {
  let failures = pending.get(gen);
  if (failures === undefined) {
    failures = { thrown, cause, objects: new WeakMap() };
    pending.set(gen, failures);
  }
  failures.thrown = thrown;
  failures.cause = cause;
  if (isObject(thrown)) failures.objects.set(thrown, cause);
}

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
    const original = errorCause !== null && Object.is(e, thrown) ? errorCause : causeOf(gen, e);
    return original === undefined ? die(e) : failCause(original);
  }
  if (errorCause !== null && !step.done) remember(gen, thrown, errorCause);
  if (step.done) {
    const v = step.value;
    return v != null && v instanceof Suspend ? (v as Eff<unknown, unknown>) : succeed(v);
  }
  return new Suspend(Op.Generator, step.value, gen) as Eff<unknown, unknown>;
}
