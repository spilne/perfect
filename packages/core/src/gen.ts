import { setField } from "./internal/record.js";
import type { Eff, Needs, Throws } from "./eff.js";
import { currentRandom, Random, realRandom, TestRandom } from "./random.js";
import { toward, removals, type Shrink } from "./internal/shrink.js";
import { fail, succeed, suspend, ensuring, sync } from "./constructors.js";
import { provide } from "./service.js";
import "./syntax/monad.js";
import "./syntax/functor.js";

type Sample<A> = Eff<A, Needs<Random, "Random">>;

export interface Gen<A> {
  readonly generate: Sample<A>;
}

type Generated<G> = G extends Gen<infer A> ? A : never;
type Values<T> = { [K in keyof T]: Generated<T[K]> };

const ALPHANUM = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

// Keep Gen covariant: a shrinker only consumes values sampled by its own generator.
const shrinkers = new WeakMap<object, Shrink<unknown>>();

function mk<A>(generate: Sample<A>, shrink?: Shrink<A>): Gen<A> {
  const gen = { generate };
  if (shrink) shrinkers.set(gen, shrink as Shrink<unknown>);
  return gen;
}

function shrinker<A>(gen: Gen<A>): Shrink<A> | undefined {
  return shrinkers.get(gen) as Shrink<A> | undefined;
}

function withShrink<A>(gen: Gen<A>, shrink: Shrink<NoInfer<A>>): Gen<A> {
  return mk(gen.generate, shrink);
}

function intGen(min: number, max: number): Gen<number> {
  if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || max <= min) {
    throw new RangeError(`Gen.int: expected safe integers with min < max (got ${min}, ${max})`);
  }
  const target = Math.max(min, Math.min(0, max - 1));
  return mk(
    Random.get.flatMap((r) => r.nextRange(min, max)),
    (value) => toward(value, target),
  );
}

const boolGen = mk(
  Random.get.flatMap((r) => r.nextBool()),
  (value) => (value ? [false] : []),
);

function charGen(alphabet = ALPHANUM): Gen<string> {
  if (!alphabet.length) throw new Error("Gen.char: alphabet must be non-empty");
  return mk(
    Random.get.flatMap((r) => r.nextInt(alphabet.length).map((i) => alphabet[i]!)),
    (value) => (value === alphabet[0] ? [] : [alphabet[0]!]),
  );
}

interface LengthOptions {
  length?: number;
  minLength?: number;
  maxLength?: number;
}

function checkCount(n: number, name: string): void {
  if (!Number.isSafeInteger(n) || n < 0) {
    throw new RangeError(`${name} must be a non-negative safe integer (got ${n})`);
  }
}

function sampleLength(opts: LengthOptions, defaultMax: number): (r: Random) => Eff<number, never> {
  const { length, minLength = 0, maxLength = defaultMax } = opts;
  if (length !== undefined) {
    checkCount(length, "length");
    const fixed = succeed(length);
    return () => fixed;
  }
  checkCount(minLength, "minLength");
  checkCount(maxLength, "maxLength");
  if (minLength > maxLength) throw new RangeError("minLength must be <= maxLength");
  return (r) => r.nextRange(minLength, maxLength + 1);
}

function stringGen(opts: LengthOptions & { alphabet?: string } = {}): Gen<string> {
  const { alphabet = ALPHANUM } = opts;
  if (!alphabet.length) throw new Error("Gen.string: alphabet must be non-empty");
  const length = sampleLength(opts, 32);
  const minimum = opts.length ?? opts.minLength ?? 0;
  return mk(
    Random.get.flatMap((r) =>
      length(r).flatMap((n) => {
        if (!n) return succeed("");
        let result = "";
        let remaining = n;
        const draw: Sample<string> = r.nextInt(alphabet.length).flatMap((i) => {
          result += alphabet[i]!;
          return --remaining === 0 ? succeed(result) : draw;
        });
        return draw;
      }),
    ),
    function* (value) {
      for (const [start, end] of removals(value.length, minimum)) {
        yield value.slice(0, start) + value.slice(end);
      }
      for (let i = 0; i < value.length; i++) {
        if (value[i] !== alphabet[0]) yield value.slice(0, i) + alphabet[0]! + value.slice(i + 1);
      }
    },
  );
}

function choiceGen<A>(...items: A[]): Gen<A> {
  if (!items.length) throw new Error("Gen.choice: at least one item required");
  return mk(Random.get.flatMap((r) => r.choice(items)));
}

function arrayGen<A>(item: Gen<A>, opts: LengthOptions = {}): Gen<A[]> {
  const length = sampleLength(opts, 16);
  const minimum = opts.length ?? opts.minLength ?? 0;
  return mk(
    Random.get.flatMap(length).flatMap((n) => {
      const result: A[] = [];
      const draw: Sample<A[]> = item.generate.flatMap((value) =>
        result.push(value) === n ? succeed(result) : draw,
      );
      return n === 0 ? succeed(result) : draw;
    }),
    function* (value) {
      for (const [start, end] of removals(value.length, minimum)) {
        yield value.slice(0, start).concat(value.slice(end));
      }
      const smaller = shrinker(item);
      if (!smaller) return;
      for (let i = 0; i < value.length; i++) {
        for (const candidate of smaller(value[i]!)) {
          const copy = value.slice();
          copy[i] = candidate;
          yield copy;
        }
      }
    },
  );
}

function objectGen<T extends Record<keyof T, Gen<unknown>>>(shape: T): Gen<Values<T>> {
  const keys = Reflect.ownKeys(shape) as (keyof T)[];
  return mk(
    suspend(() => {
      const result: Record<PropertyKey, unknown> = {};
      const collect = (i: number): Sample<Values<T>> => {
        if (i === keys.length) return succeed(result as Values<T>);
        const key = keys[i]!;
        return shape[key]!.generate.flatMap((value) => {
          setField(result, key, value);
          return collect(i + 1);
        });
      };
      return collect(0);
    }),
    function* (value) {
      for (const key of keys) {
        const smaller = shrinker(shape[key]!);
        if (!smaller) continue;
        for (const candidate of smaller(value[key])) yield { ...value, [key]: candidate };
      }
    },
  );
}

function oneOfGen<A>(...gens: Gen<A>[]): Gen<A>;
function oneOfGen<T extends readonly Gen<unknown>[]>(...gens: T): Gen<Generated<T[number]>>;
function oneOfGen(...gens: Gen<unknown>[]): Gen<unknown> {
  if (!gens.length) throw new Error("Gen.oneOf: at least one generator required");
  return mk(Random.get.flatMap((r) => r.nextInt(gens.length)).flatMap((i) => gens[i]!.generate));
}

function constantGen<A>(value: A): Gen<A> {
  return mk(succeed(value));
}

function mapGen<A, B>(g: Gen<A>, f: (a: A) => B): Gen<B> {
  return mk(g.generate.map(f));
}

function flatMapGen<A, B>(g: Gen<A>, f: (a: A) => Gen<B>): Gen<B> {
  return mk(g.generate.flatMap((a) => f(a).generate));
}

function tupleGen<T extends readonly Gen<unknown>[]>(...gens: T): Gen<Values<T>> {
  return mk(
    suspend(() => {
      const result: unknown[] = [];
      const collect = (): Sample<Values<T>> => {
        if (result.length === gens.length) return succeed(result as Values<T>);
        return gens[result.length]!.generate.flatMap((value) => {
          result.push(value);
          return collect();
        });
      };
      return collect();
    }),
    function* (value) {
      for (let i = 0; i < gens.length; i++) {
        const smaller = shrinker(gens[i]!);
        if (!smaller) continue;
        for (const candidate of smaller(value[i])) {
          const copy = value.slice();
          copy[i] = candidate;
          yield copy as Values<T>;
        }
      }
    },
  );
}

export const Gen = {
  withShrink,
  int: intGen,
  bool: boolGen,
  char: charGen,
  string: stringGen,
  choice: choiceGen,
  array: arrayGen,
  object: objectGen,
  tuple: tupleGen,
  oneOf: oneOfGen,
  constant: constantGen,
  map: mapGen,
  flatMap: flatMapGen,
} as const;

export interface PropertyFailure<A> {
  readonly value: A;
  readonly attempt: number;
  /** Supply this seed to forAll to repeat the same draws. */
  readonly seed?: number;
  readonly reason: string;
  readonly originalValue?: A;
  readonly shrinkAttempts?: number;
}

export interface PropertyOptions {
  /** A fresh, isolated generator is created on every execution. */
  readonly seed?: number;
  /** Defaults to 100 for boolean checks and 0 for effectful checks. */
  readonly maxShrinks?: number;
}

function counterexample<A>(
  value: A,
  attempt: number,
  predicate: (value: A) => boolean | Sample<boolean>,
  smaller: Shrink<A> | undefined,
  maxShrinks: number | undefined,
  effectful: boolean,
  seed: number | undefined,
): Eff<never, Needs<Random, "Random"> | Throws<PropertyFailure<A>>> {
  let best = value;
  let tried = 0;
  const finish = () =>
    fail({
      value: best,
      ...(seed === undefined ? {} : { seed }),
      attempt,
      reason: `property failed for ${attemptStringify(best)}`,
      ...(tried ? { originalValue: value, shrinkAttempts: tried } : {}),
    });
  const limit = maxShrinks ?? (effectful ? 0 : 100);
  if (!smaller || !limit) return finish();
  let candidates = smaller(best)[Symbol.iterator]();
  const step = (): Eff<never, Needs<Random, "Random"> | Throws<PropertyFailure<A>>> => {
    if (tried >= limit) return finish();
    const next = candidates.next();
    if (next.done) return finish();
    tried++;
    const result = predicate(next.value);
    if (typeof result !== "boolean" && maxShrinks === undefined) return finish();
    const check = (ok: boolean) => {
      if (!ok && !Object.is(best, next.value)) {
        best = next.value;
        if (tried === limit) return finish();
        candidates.return?.();
        candidates = smaller(best)[Symbol.iterator]();
      }
      return suspend(step);
    };
    return typeof result === "boolean" ? check(result) : result.flatMap(check);
  };
  return ensuring(
    suspend(step),
    sync(() => {
      candidates.return?.();
    }),
  );
}

/** Check samples in order using the ambient Random, stopping at the first counterexample. */
export function forAll<A>(
  gen: Gen<A>,
  count: number,
  predicate: (value: A) => boolean | Sample<boolean>,
  options: PropertyOptions = {},
): Eff<void, Throws<PropertyFailure<A>>> {
  checkCount(count, "forAll count");
  const { maxShrinks, seed: requested } = options;
  if (requested !== undefined && !Number.isSafeInteger(requested))
    throw new RangeError("forAll seed must be a safe integer");
  if (maxShrinks !== undefined) checkCount(maxShrinks, "maxShrinks");
  const done = succeed(undefined);
  if (!count) return done;

  return currentRandom.flatMap((ambient) => {
    const seed =
      requested ??
      (ambient === realRandom ? Math.floor(Math.random() * 0xffffffff) + 1 : undefined);
    const random = seed === undefined ? ambient : new TestRandom(seed);
    const replaySeed = seed ?? (random instanceof TestRandom ? random.replaySeed : undefined);
    // Each execution owns its counter and reuses one draw node across attempts.
    let attempt = 0;
    const draw: Eff<void, Needs<Random, "Random"> | Throws<PropertyFailure<A>>> =
      gen.generate.flatMap((value) => {
        attempt++;
        const result = predicate(value);
        const check = (ok: boolean) => {
          if (ok) return attempt === count ? done : draw;
          return counterexample(
            value,
            attempt,
            predicate,
            shrinker(gen),
            maxShrinks,
            typeof result !== "boolean",
            replaySeed,
          );
        };
        return typeof result === "boolean" ? check(result) : result.flatMap(check);
      });
    return provide(draw, Random, random);
  });
}

function attemptStringify(v: unknown): string {
  try {
    return JSON.stringify(v) ?? String(v);
  } catch {
    return String(v);
  }
}
