import type { Eff, Needs, Throws } from "./eff.js";
import { currentRandom, Random } from "./random.js";
import { fail, succeed, suspend } from "./constructors.js";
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

function mk<A>(generate: Sample<A>): Gen<A> {
  return { generate };
}

function intGen(min: number, max: number): Gen<number> {
  if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || max <= min) {
    throw new RangeError(`Gen.int: expected safe integers with min < max (got ${min}, ${max})`);
  }
  return mk(Random.get.flatMap((r) => r.nextRange(min, max)));
}

const boolGen = mk(Random.get.flatMap((r) => r.nextBool()));

function charGen(alphabet = ALPHANUM): Gen<string> {
  if (!alphabet.length) throw new Error("Gen.char: alphabet must be non-empty");
  return mk(Random.get.flatMap((r) => r.nextInt(alphabet.length).map((i) => alphabet[i]!)));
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
  );
}

function choiceGen<A>(...items: A[]): Gen<A> {
  if (!items.length) throw new Error("Gen.choice: at least one item required");
  return mk(Random.get.flatMap((r) => r.choice(items)));
}

function arrayGen<A>(item: Gen<A>, opts: LengthOptions = {}): Gen<A[]> {
  const length = sampleLength(opts, 16);
  return mk(
    Random.get.flatMap(length).flatMap((n) => {
      const result: A[] = [];
      const draw: Sample<A[]> = item.generate.flatMap((value) =>
        result.push(value) === n ? succeed(result) : draw,
      );
      return n === 0 ? succeed(result) : draw;
    }),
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
          if (key === "__proto__") {
            Object.defineProperty(result, key, {
              value,
              enumerable: true,
              writable: true,
              configurable: true,
            });
          } else {
            result[key] = value;
          }
          return collect(i + 1);
        });
      };
      return collect(0);
    }),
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
  );
}

export const Gen = {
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
  readonly reason: string;
}

/** Check samples in order using the ambient Random, stopping at the first counterexample. */
export function forAll<A>(
  gen: Gen<A>,
  count: number,
  predicate: (value: A) => boolean | Sample<boolean>,
): Eff<void, Throws<PropertyFailure<A>>> {
  checkCount(count, "forAll count");
  const done = succeed(undefined);
  if (!count) return done;

  return currentRandom.flatMap((random) => {
    // Each execution owns its counter and reuses one draw node across attempts.
    let attempt = 0;
    const draw: Eff<void, Needs<Random, "Random"> | Throws<PropertyFailure<A>>> =
      gen.generate.flatMap((value) => {
        attempt++;
        const result = predicate(value);
        const check = (ok: boolean) => {
          if (ok) return attempt === count ? done : draw;
          return fail({ value, attempt, reason: `property failed for ${attemptStringify(value)}` });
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
