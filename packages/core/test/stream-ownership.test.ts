import { expect, test } from "bun:test";
import { Stream, sync, sleep } from "../src";

function resources() {
  let count = 0;
  const closed: number[] = [];
  const source = Stream.bracket(
    sync(() => ++count),
    (id) =>
      sync(() => {
        closed.push(id);
      }),
  );
  return { source, closed };
}

const variants = {
  bracket: (s: Stream<number>) => s,
  suspend: (s: Stream<number>) => Stream.suspend(() => s.map((x) => x)),
  flatMap: (s: Stream<number>) => Stream.of(1).flatMap(() => s),
  recover: (s: Stream<number>) => Stream.fail("offline").catch(() => s),
  retryFrom: (s: Stream<number>) => Stream.retryFrom(() => s, { times: 1 }),
  buffer: (s: Stream<number>) => s.buffer(1),
};

for (const [name, build] of Object.entries(variants)) {
  test(name + " releases each iterator's own resource on early return", async () => {
    const { source, closed } = resources();
    const iterable = build(source).toAsyncIterable();
    const left = iterable[Symbol.asyncIterator]();
    const right = iterable[Symbol.asyncIterator]();
    try {
      expect((await left.next()).value).toBe(1);
      expect((await right.next()).value).toBe(2);
      await left.return!();
      expect(closed).toEqual([1]);
    } finally {
      await Promise.all([left.return!(), right.return!()]);
    }
    expect(closed).toEqual([1, 2]);
  });
}

test("parallel uses of the same terminal effect release both acquisitions", async () => {
  const { source, closed } = resources();
  const read = source.evalMap((id) => sleep(2).map(() => id)).toArray();
  expect(await Promise.all([read.run(), read.run()])).toEqual([[1], [2]]);
  expect(closed.sort()).toEqual([1, 2]);
});

test("shared branches release both acquisitions", async () => {
  for (const mode of ["merge", "join", "zip"]) {
    const { source, closed } = resources();
    const inner = source.evalMap((id) => sleep(2).map(() => id));
    const merged =
      mode === "merge"
        ? inner.merge(inner)
        : mode === "zip"
          ? inner.zip(inner).flatMap((pair) => Stream.fromArray(pair))
          : Stream.of(inner, inner).parJoinUnbounded();
    expect((await merged.toArray().run()).sort()).toEqual([1, 2]);
    expect(closed.sort()).toEqual([1, 2]);
  }
});

test("a nested acquisition of the same source releases inside out", async () => {
  const { source, closed } = resources();
  expect(
    await source
      .flatMap(() => source)
      .toArray()
      .run(),
  ).toEqual([2]);
  expect(closed).toEqual([2, 1]);
});

test("cancelling one active push stream never cancels its sibling", async () => {
  const callbacks: ((n: number) => unknown)[] = [];
  const stopped: number[] = [];
  const source = Stream.async<number, never>((emit) =>
    sync(() => {
      const id = callbacks.push(emit);
      return () => {
        stopped.push(id);
      };
    }),
  ).buffer(1);
  const stop = new AbortController();
  const first = source.take(1).toArray().runExit({ signal: stop.signal });
  const second = source
    .take(1)
    .toArray()
    .run({ signal: AbortSignal.timeout(2000) });
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(callbacks.length).toBe(2);
  stop.abort();
  expect((await first)._tag).toBe("Failure");
  expect(stopped).toEqual([1]);
  callbacks[1]!(42);
  expect(await second).toEqual([42]);
  expect(stopped).toEqual([1, 2]);
});
