import { describe, test, expect } from "bun:test";
import {
  Gen,
  forAll,
  succeed,
  provide,
  run,
  runSync,
  Random,
  TestRandom,
  type Eff,
  type Needs,
  type PropertyFailure,
} from "../src";

const withSeed = <A>(seed: number, eff: Eff<A, Needs<Random, "Random">>): A =>
  runSync(provide(eff, Random, new TestRandom(seed)));

describe("Gen — primitive generators", () => {
  test("rejects invalid lengths and empty alphabets", () => {
    expect(() => Gen.string({ alphabet: "" })).toThrow();
    expect(() => Gen.string({ length: Infinity })).toThrow(RangeError);
    expect(() => Gen.array(Gen.bool, { minLength: 4, maxLength: 3 })).toThrow(RangeError);
    expect(() => Gen.array(Gen.bool, { length: -1 })).toThrow(RangeError);
  });

  test("int rejects non-integer and unbounded endpoints", () => {
    expect(() => Gen.int(0.5, 1)).toThrow(RangeError);
    expect(() => Gen.int(1, Infinity)).toThrow(RangeError);
  });

  test("int respects bounds", () => {
    const g = Gen.int(10, 20);
    for (let s = 1; s < 50; s++) {
      const v = withSeed<number>(s, g.generate);
      expect(v).toBeGreaterThanOrEqual(10);
      expect(v).toBeLessThan(20);
    }
  });

  test("bool produces booleans", () => {
    const v = withSeed<boolean>(7, Gen.bool.generate);
    expect(typeof v).toBe("boolean");
  });

  test("string respects length and uses default alphanumeric alphabet", () => {
    const g = Gen.string({ length: 8 });
    const v = withSeed<string>(3, g.generate);
    expect(v.length).toBe(8);
    expect(/^[A-Za-z0-9]+$/.test(v)).toBe(true);
  });

  test("string with custom alphabet", () => {
    const g = Gen.string({ length: 12, alphabet: "AB" });
    const v = withSeed<string>(11, g.generate);
    expect(v.length).toBe(12);
    expect(/^[AB]+$/.test(v)).toBe(true);
  });

  test("choice picks from the given items", () => {
    const items = ["x", "y", "z"];
    for (let s = 1; s < 30; s++) {
      const v = withSeed<string>(s, Gen.choice(...items).generate);
      expect(items).toContain(v);
    }
  });

  test("constant always returns the value", () => {
    const v = withSeed<number>(1, Gen.constant(42).generate);
    expect(v).toBe(42);
  });

  test("array respects length", () => {
    const g = Gen.array(Gen.int(0, 100), { length: 5 });
    const v = withSeed<number[]>(99, g.generate);
    expect(v.length).toBe(5);
    expect(v.every((n) => n >= 0 && n < 100)).toBe(true);
  });

  test("object generates the declared shape", () => {
    const g = Gen.object({
      name: Gen.string({ length: 4 }),
      age: Gen.int(0, 150),
      ok: Gen.bool,
    });
    const v = withSeed<{ name: string; age: number; ok: boolean }>(5, g.generate);
    expect(typeof v.name).toBe("string");
    expect(v.name.length).toBe(4);
    expect(typeof v.age).toBe("number");
    expect(typeof v.ok).toBe("boolean");
  });

  test("object keeps symbol and __proto__ fields as own data", () => {
    const id = Symbol("id");
    const g = Gen.object({ [id]: Gen.constant(42), ["__proto__"]: Gen.constant("field") });
    const sample = withSeed(1, g.generate);
    expect(sample[id]).toBe(42);
    expect(sample["__proto__"]).toBe("field");
    expect(Object.getPrototypeOf(sample)).toBe(Object.prototype);
  });

  test("array and string accept zero lengths and repeat independently", () => {
    const g = Gen.tuple(Gen.array(Gen.bool, { length: 0 }), Gen.string({ length: 0 }));
    const first = withSeed(1, g.generate);
    expect(first).toEqual([[], ""]);
    expect(withSeed(1, g.generate)[0]).not.toBe(first[0]);
  });

  test("tuple generates fixed-arity tuples", () => {
    const g = Gen.tuple(Gen.int(0, 10), Gen.bool, Gen.constant("x"));
    const v = withSeed<[number, boolean, string]>(2, g.generate);
    expect(v.length).toBe(3);
    expect(typeof v[0]).toBe("number");
    expect(typeof v[1]).toBe("boolean");
    expect(v[2]).toBe("x");
  });

  test("oneOf picks from one of the supplied generators", () => {
    const g = Gen.oneOf(Gen.constant("a"), Gen.constant("b"), Gen.constant("c"));
    for (let s = 1; s < 30; s++) {
      expect(["a", "b", "c"]).toContain(withSeed<string>(s, g.generate));
    }
  });

  test("map transforms generated values", () => {
    const g = Gen.map(Gen.int(0, 100), (n) => n * 2);
    const v = withSeed<number>(8, g.generate);
    expect(v % 2).toBe(0);
    expect(v).toBeGreaterThanOrEqual(0);
  });

  test("flatMap chains generators", () => {
    const g = Gen.flatMap(Gen.int(1, 5), (n) => Gen.array(Gen.constant(n), { length: n }));
    const v = withSeed<number[]>(13, g.generate);
    expect(v.length).toBe(v[0]!);
    expect(v.every((x) => x === v[0])).toBe(true);
  });
});

describe("forAll", () => {
  test("checks exactly the requested samples in draw order", () => {
    const random = new TestRandom();
    random.setNextValues([0.1, 0.4, 0.2, 0.9]);
    const seen: number[] = [];
    const check = forAll(Gen.int(0, 10), 3, (n) => {
      seen.push(n);
      return true;
    });
    runSync(provide(check.orDie(), Random, random));
    expect(seen).toEqual([1, 4, 2]);
    expect(random.queuedCount).toBe(1);
  });

  test("fails with the counterexample when the property breaks", async () => {
    const r = new TestRandom(42);
    let failure: PropertyFailure<number> | null = null;

    const program = provide(
      forAll(Gen.int(0, 1000), 200, (n) => n < 500).catch((f: PropertyFailure<number>) => {
        failure = f;
        return succeed(undefined);
      }),
      Random,
      r,
    );

    await run(program);
    expect(failure).not.toBeNull();
    expect(failure!.value).toBeGreaterThanOrEqual(500);
    expect(failure!.attempt).toBeGreaterThan(0);
    expect(failure!.reason).toContain("property failed");
  });

  test("generator and predicate share the provided Random in draw order", () => {
    const random = new TestRandom();
    random.setNextValues([0.1, 0.2, 0.3, 0.4]);
    const check = forAll(Gen.int(0, 10), 2, (n) =>
      Random.get.flatMap((r) => r.nextInt(10)).map((m) => m === n + 1),
    );
    runSync(provide(check.orDie(), Random, random));
    expect(random.queuedCount).toBe(0);
  });

  test("uses the default Random and restarts the count on each run", () => {
    let calls = 0;
    const check = forAll(Gen.bool, 3, () => {
      calls++;
      return Random.get.map(() => true);
    }).orDie();
    runSync(check);
    runSync(check);
    expect(calls).toBe(6);
  });

  test("rejects invalid counts before sampling", () => {
    for (const n of [-1, 0.5, Infinity, NaN]) {
      expect(() => forAll(Gen.bool, n, () => true)).toThrow(RangeError);
    }
    runSync(forAll(Gen.bool, 0, () => false).orDie());
  });

  test("stops at the first failed effectful check", () => {
    const random = new TestRandom();
    random.setNextValues([0.1, 0.9, 0.1]);
    const check = forAll(Gen.constant("x"), 3, () => Random.get.flatMap((r) => r.nextBool()));
    const failure = runSync(
      provide(
        check.catch((error) => succeed(error)),
        Random,
        random,
      ),
    );
    expect(failure).toEqual({ value: "x", attempt: 2, reason: 'property failed for "x"' });
    expect(random.queuedCount).toBe(1);
  });

  test("the same seed replays the original failure and shrink path", () => {
    const check = forAll(Gen.int(0, 1000), 5, (n) => n < 200).either();
    const first = withSeed(11, check);
    expect(first).toMatchObject({ _tag: "Left", left: { value: 200 } });
    expect(withSeed(11, check)).toEqual(first);
  });
});

describe("shrinking", () => {
  test("a default failure records a seed that replays the full run", () => {
    const property = (seed?: number) => {
      const seen: number[] = [];
      const check = forAll(
        Gen.int(0, 1000),
        5,
        (n) => {
          seen.push(n);
          return seen.length < 3;
        },
        { seed },
      );
      const result = runSync(check.either());
      if (result._tag !== "Left") throw new Error("expected a counterexample");
      return { seen, failure: result.left };
    };
    const first = property();
    expect(typeof first.failure.seed).toBe("number");
    expect(property(first.failure.seed)).toEqual(first);
    expect(() => forAll(Gen.bool, 1, () => true, { seed: NaN })).toThrow(RangeError);
  });
  test("a provided random with forced values never advertises an invalid seed", () => {
    const random = new TestRandom();
    random.setNextValues([0.7]);
    const result = runSync(provide(forAll(Gen.bool, 1, () => false).either(), Random, random));
    expect(result._tag).toBe("Left");
    if (result._tag === "Left") expect(result.left.seed).toBeUndefined();
  });
  test("minimizes a failing integer while retaining the sample and attempt", () => {
    const random = new TestRandom();
    random.setNextValues([0.02, 0.91, 0.99]);
    const result = runSync(
      provide(forAll(Gen.int(0, 100), 5, (n) => n < 7).either(), Random, random),
    );
    expect(result).toMatchObject({
      _tag: "Left",
      left: { attempt: 2, originalValue: 91, value: 7 },
    });
    expect(random.queuedCount).toBe(1);
  });

  test("shrinks structured inputs and respects positive, negative and fixed bounds", () => {
    const gen = Gen.object({
      nums: Gen.array(Gen.int(4, 40), { length: 2 }),
      nested: Gen.tuple(Gen.int(-99, -2), Gen.string({ alphabet: "ab", length: 3 }), Gen.bool),
    });
    const failure = withSeed(42, forAll(gen, 1, () => false).either());
    expect(failure).toMatchObject({
      _tag: "Left",
      left: { value: { nums: [4, 4], nested: [-3, "aaa", false] } },
    });
  });

  test("reduces a variable collection without crossing minLength", () => {
    const random = new TestRandom();
    random.setNextValues(Array(17).fill(0.99));
    const gen = Gen.array(Gen.string({ minLength: 2, maxLength: 3, alphabet: "xyz" }), {
      minLength: 2,
      maxLength: 4,
    });
    const check = forAll(gen, 1, () => false).either();
    expect(runSync(provide(check, Random, random))).toMatchObject({
      _tag: "Left",
      left: { originalValue: ["zzz", "zzz", "zzz", "zzz"], value: ["xx", "xx"] },
    });
  });

  test("shrinks characters within the chosen alphabet", () => {
    expect(() => Gen.char("")).toThrow(/alphabet/);
    const random = new TestRandom();
    random.setNextValues([0.9]);
    const check = forAll(Gen.char("za"), 1, () => false).either();
    expect(runSync(provide(check, Random, random))).toMatchObject({
      _tag: "Left",
      left: { originalValue: "a", value: "z" },
    });
  });

  test("non-JSON counterexamples retain their typed failure", () => {
    const check = forAll(Gen.constant(42n), 1, () => false).either();
    expect(runSync(check)).toMatchObject({
      _tag: "Left",
      left: { value: 42n, reason: "property failed for 42" },
    });
  });

  test("custom shrinking is bounded, closes iterators, and can be disabled", () => {
    let closed = 0;
    const g = Gen.withShrink(Gen.constant(10), function* (n) {
      try {
        while (true) yield n - 1;
      } finally {
        closed++;
      }
    });
    const result = runSync(forAll(g, 1, () => false, { maxShrinks: 3 }).either());
    expect(result).toMatchObject({
      _tag: "Left",
      left: { value: 7, originalValue: 10, shrinkAttempts: 3 },
    });
    expect(closed).toBe(3);
    const disabled = runSync(forAll(g, 1, () => false, { maxShrinks: 0 }).either());
    expect(disabled).toMatchObject({ _tag: "Left", left: { value: 10 } });
    expect(() => forAll(g, 1, () => false, { maxShrinks: Infinity })).toThrow(RangeError);
  });

  test("only repeats effectful checks when explicitly requested", () => {
    const gen = Gen.withShrink(Gen.constant(5), (n) => (n > 0 ? [n - 1] : []));
    const predicate = (n: number) => succeed(n < 2);
    expect(withSeed(42, forAll(gen, 1, predicate).either())).toMatchObject({ left: { value: 5 } });
    expect(withSeed(42, forAll(gen, 1, predicate, { maxShrinks: 20 }).either())).toMatchObject({
      left: { value: 2 },
    });
  });
});
