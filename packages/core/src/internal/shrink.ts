export type Shrink<A> = (value: A) => Iterable<A>;

export function* toward(value: number, target: number): Iterable<number> {
  if (value === target) return;
  yield target;
  for (let delta = Math.trunc((value - target) / 2); delta; delta = Math.trunc(delta / 2)) {
    yield value - delta;
  }
}

export function* removals(length: number, minimum: number): Iterable<[number, number]> {
  for (let size = length - minimum; size > 0; size = Math.floor(size / 2)) {
    for (let i = 0; i + size <= length; i += size) yield [i, i + size];
  }
}
