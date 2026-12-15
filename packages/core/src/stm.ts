import type { Eff, WithError } from "./eff.js";
import { async, die, fail, succeed, suspend, sync } from "./constructors.js";

class Cell {
  version = 0;
  readonly waiters = new Set<() => void>();
  constructor(public value: unknown) {}
}

class Journal {
  readonly reads = new Map<Cell, number>();
  readonly writes = new Map<Cell, unknown>();

  read(cell: Cell): unknown {
    if (this.writes.has(cell)) return this.writes.get(cell);
    this.reads.set(cell, cell.version);
    return cell.value;
  }

  publish(): void {
    if (!this.writes.size) return;
    const wake = new Set<() => void>();
    for (const [cell, value] of this.writes) {
      if (Object.is(cell.value, value)) continue;
      cell.value = value;
      cell.version++;
      for (const listener of cell.waiters) wake.add(listener);
    }
    for (const listener of wake) listener();
  }

  awaitChange(): Eff<void> {
    this.writes.clear();
    const reads = this.reads;
    if (!reads.size) return die(new Error("STM.retry requires a prior read"));
    return async<void>((resume) => {
      // Registration may run on a later scheduler turn than the failed check.
      for (const [cell, version] of reads) {
        if (cell.version !== version) return resume(succeed(undefined));
      }
      const remove = () => {
        for (const cell of reads.keys()) cell.waiters.delete(wake);
      };
      const wake = () => {
        remove();
        resume(succeed(undefined));
      };
      for (const cell of reads.keys()) cell.waiters.add(wake);
      return remove;
    }, "STM.retry");
  }
}

const retry = Symbol("retry");
class Abort {
  constructor(readonly error: unknown) {}
}

type Bind = {
  source: STM<unknown, unknown>;
  next: (value: unknown) => STM<unknown, unknown>;
};
type ErrorOf<T> = T extends STM<unknown, infer E> ? E : never;
let evaluating = false;

/** A synchronous, replayable in-memory transaction. Use immutable values and pure callbacks. */
export class STM<A, E = never> {
  declare readonly _error: E;
  private constructor(private readonly op: ((journal: Journal) => A) | Bind) {}

  private evaluate(journal: Journal): A {
    if (typeof this.op === "function") return this.op(journal);
    const stack: Bind["next"][] = [];
    let current: STM<unknown, unknown> = this;
    for (;;) {
      const op = current.op;
      if (typeof op !== "function") {
        stack.push(op.next);
        current = op.source;
        continue;
      }
      const value = op(journal);
      const next = stack.pop();
      if (!next) return value as A;
      current = next(value);
    }
  }

  static succeed<A>(value: A): STM<A> {
    return new STM(() => value);
  }

  static fail<E>(error: E): STM<never, E> {
    return new STM(() => {
      throw new Abort(error);
    });
  }

  static readonly retry = new STM<never>(() => {
    throw retry;
  });

  static check(condition: boolean): STM<void> {
    return condition ? STM.succeed(undefined) : STM.retry;
  }

  static gen<Y extends STM<unknown, unknown>, A>(
    body: () => Generator<Y, A, unknown>,
  ): STM<A, ErrorOf<Y>> {
    return new STM((journal) => {
      const generator = body();
      let step = generator.next();
      try {
        while (!step.done) step = generator.next(step.value.evaluate(journal));
        return step.value;
      } finally {
        if (!step.done) generator.return(undefined as A);
      }
    });
  }

  *[Symbol.iterator](): Generator<this, A, unknown> {
    return (yield this) as A;
  }

  map<B>(f: (value: A) => B): STM<B, E> {
    return this.flatMap((value) => STM.succeed(f(value)));
  }

  flatMap<B, E2>(f: (value: A) => STM<B, E2>): STM<B, E | E2> {
    return new STM<B, E | E2>({ source: this, next: (value) => f(value as A) });
  }

  commit(): Eff<A, WithError<never, E>> {
    return STM.atomically(this);
  }

  static atomically<A, E>(transaction: STM<A, E>): Eff<A, WithError<never, E>> {
    const attempt = (): Eff<A, WithError<never, E>> => {
      if (evaluating) return die(new Error("Nested STM commit: compose the transactions first"));
      const journal = new Journal();
      let value: A;
      // A single JS turn covers evaluation and publication. No user effects
      // can suspend in the middle or observe a partially applied write set.
      evaluating = true;
      try {
        value = transaction.evaluate(journal);
      } catch (error) {
        if (error === retry) return journal.awaitChange().flatMap(attempt);
        if (error instanceof Abort)
          return fail(error.error as E) as Eff<never, WithError<never, E>>;
        return die(error);
      } finally {
        evaluating = false;
      }
      journal.publish();
      return succeed(value);
    };
    return suspend(attempt);
  }

  /** @internal */
  static reference<A>(initial: A): TRef<A> {
    const cell = new Cell(initial);
    const read = new STM((journal) => journal.read(cell) as A);
    const set = (value: A): STM<void> =>
      new STM((journal) => {
        journal.writes.set(cell, value);
      });
    return {
      get: read,
      set,
      update: (f) => read.flatMap((value) => set(f(value))),
      modify: (f) =>
        read.flatMap((value) => {
          const [result, next] = f(value);
          return set(next).map(() => result);
        }),
    };
  }
}

export interface TRef<A> {
  readonly get: STM<A>;
  readonly set: (value: A) => STM<void>;
  readonly update: (f: (value: A) => A) => STM<void>;
  readonly modify: <B>(f: (value: A) => readonly [B, A]) => STM<B>;
}

export const TRef = {
  make<A>(initial: A): Eff<TRef<A>> {
    return sync(() => STM.reference(initial));
  },
};
