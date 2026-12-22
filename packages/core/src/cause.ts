export type Cause<E = unknown> =
  | { readonly _tag: "Fail"; readonly error: E }
  | { readonly _tag: "Die"; readonly defect: unknown }
  | { readonly _tag: "Interrupt" }
  | { readonly _tag: "Both"; readonly left: Cause<E>; readonly right: Cause<E> }
  | { readonly _tag: "Then"; readonly left: Cause<E>; readonly right: Cause<E> };

type FailNode<E> = { readonly _tag: "Fail"; readonly error: E };
type DieNode = { readonly _tag: "Die"; readonly defect: unknown };

// Folds the tree bottom-up, left before right. It keeps its own stack because
// a cause can be far deeper than the call stack allows: every failing sibling
// or finalizer adds a level.
function foldTree<E, B>(
  cause: Cause<E>,
  leaf: (leaf: Cause<E>) => B,
  node: (node: Cause<E> & { readonly left: Cause<E> }, left: B, right: B) => B,
): B {
  if (cause._tag !== "Both" && cause._tag !== "Then") return leaf(cause);
  const todo: Array<{ cause: Cause<E>; childrenDone: boolean }> = [{ cause, childrenDone: false }];
  const results: B[] = [];
  while (todo.length > 0) {
    const { cause: next, childrenDone } = todo.pop()!;
    if (next._tag !== "Both" && next._tag !== "Then") results.push(leaf(next));
    else if (childrenDone) {
      const right = results.pop()!;
      const left = results.pop()!;
      results.push(node(next, left, right));
    } else {
      todo.push(
        { cause: next, childrenDone: true },
        { cause: next.right, childrenDone: false },
        { cause: next.left, childrenDone: false },
      );
    }
  }
  return results[0]!;
}

/**
 * @internal Rebuild a cause leaf by leaf. A leaf mapped to null is dropped;
 * null comes back when nothing is left.
 */
export function mapCauseLeaves<E, E2>(
  cause: Cause<E>,
  f: (leaf: Cause<E>) => Cause<E2> | null,
): Cause<E2> | null {
  return foldTree<E, Cause<E2> | null>(cause, f, (node, left, right) => {
    if (left === null) return right;
    if (right === null) return left;
    const unchanged =
      left === (node.left as unknown) && right === (node as { right?: unknown }).right;
    return unchanged ? (node as unknown as Cause<E2>) : { _tag: node._tag as "Both", left, right };
  });
}

// The first leaf, left to right, that `pick` accepts.
function findLeaf<E, B>(cause: Cause<E>, pick: (leaf: Cause<E>) => B | null): B | null {
  const todo: Cause<E>[] = [cause];
  while (todo.length > 0) {
    const next = todo.pop()!;
    if (next._tag === "Both" || next._tag === "Then") todo.push(next.right, next.left);
    else {
      const found = pick(next);
      if (found !== null) return found;
    }
  }
  return null;
}

function forEachLeaf<E>(cause: Cause<E>, visit: (leaf: Cause<E>) => void): void {
  findLeaf<E, never>(cause, (leaf) => {
    visit(leaf);
    return null;
  });
}

export const Cause = {
  fail: <E>(error: E): Cause<E> => ({ _tag: "Fail", error }),
  die: (defect: unknown): Cause<never> => ({ _tag: "Die", defect }),
  interrupt: (): Cause<never> => ({ _tag: "Interrupt" }),

  both: <E>(left: Cause<E>, right: Cause<E>): Cause<E> => ({ _tag: "Both", left, right }),

  then: <E>(left: Cause<E>, right: Cause<E>): Cause<E> => ({ _tag: "Then", left, right }),

  // leaf predicates (kept for back-compat — match only the top tag)
  isFailure: <E>(c: Cause<E>): c is FailNode<E> => c._tag === "Fail",
  isDie: <E>(c: Cause<E>): c is DieNode => c._tag === "Die",
  isInterrupt: <E>(c: Cause<E>): boolean => c._tag === "Interrupt",

  // tree queries
  failures: <E>(c: Cause<E>): E[] => {
    const out: E[] = [];
    forEachLeaf(c, (leaf) => {
      if (leaf._tag === "Fail") out.push(leaf.error);
    });
    return out;
  },

  defects: <E>(c: Cause<E>): unknown[] => {
    const out: unknown[] = [];
    forEachLeaf(c, (leaf) => {
      if (leaf._tag === "Die") out.push(leaf.defect);
    });
    return out;
  },

  hasFail: <E>(c: Cause<E>): boolean => Cause.firstFail(c) !== null,

  hasDie: <E>(c: Cause<E>): boolean => Cause.firstDie(c) !== null,

  hasInterrupt: <E>(c: Cause<E>): boolean =>
    findLeaf(c, (leaf) => (leaf._tag === "Interrupt" ? true : null)) !== null,

  // True iff the only leaves are Interrupt.
  isInterruptedOnly: <E>(c: Cause<E>): boolean =>
    findLeaf(c, (leaf) => (leaf._tag === "Interrupt" ? null : true)) === null,

  // Drop Interrupt leaves; returns null if the whole tree collapses to interrupts.
  stripInterrupts: <E>(c: Cause<E>): Cause<E> | null =>
    mapCauseLeaves<E, E>(c, (leaf) => (leaf._tag === "Interrupt" ? null : leaf)),

  // First Fail error, searching left-first.
  firstFail: <E>(c: Cause<E>): { value: E } | null =>
    findLeaf(c, (leaf) => (leaf._tag === "Fail" ? { value: leaf.error } : null)),

  // First Die defect, searching left-first.
  firstDie: <E>(c: Cause<E>): { value: unknown } | null =>
    findLeaf(c, (leaf) => (leaf._tag === "Die" ? { value: leaf.defect } : null)),

  // Produce a single value representing the cause — for throwing from run().
  // Preference: first Fail > first Die > Interrupt.
  squash: <E>(c: Cause<E>): unknown => {
    const f = Cause.firstFail(c);
    if (f) return f.value;
    const d = Cause.firstDie(c);
    if (d) return d.value;
    return new Error("Interrupted");
  },

  /**
   * Compact one-line representation. Useful for log lines.
   *   Fail(boom)       — typed failure
   *   Die(...)         — defect (uncaught throw)
   *   Interrupt        — fiber cancellation
   *   (a & b)          — parallel composite (Both branches failed)
   *   (a ; b)          — sequential composite (Then composition)
   */
  pretty: <E>(c: Cause<E>): string =>
    foldTree<E, string>(c, prettyLeaf, (node, left, right) =>
      node._tag === "Both" ? `(${left} & ${right})` : `(${left} ; ${right})`,
    ),

  /**
   * Multi-line indented representation with structure preserved. For
   * human-readable error reports. Includes Error stack traces under Die.
   */
  prettyMultiline: <E>(c: Cause<E>): string => prettyMultilineInner(c, ""),
} as const;

function prettyLeaf<E>(c: Cause<E>): string {
  if (c._tag === "Fail") return `Fail(${formatValue(c.error)})`;
  if (c._tag === "Die") return `Die(${formatValue(c.defect)})`;
  return "Interrupt";
}

function formatValue(v: unknown): string {
  if (v instanceof Error) return `${v.name}: ${v.message}`;
  if (v === null) return "null";
  if (v === undefined) return "undefined";
  if (typeof v === "object") {
    try {
      return JSON.stringify(v);
    } catch {
      return String(v);
    }
  }
  return String(v);
}

function prettyMultilineInner<E>(c: Cause<E>, indent: string): string {
  switch (c._tag) {
    case "Fail":
      return `${indent}Fail: ${formatValue(c.error)}`;
    case "Die": {
      const d = c.defect;
      if (d instanceof Error && d.stack) {
        const stack = d.stack
          .split("\n")
          .map((l) => `${indent}  ${l}`)
          .join("\n");
        return `${indent}Die: ${d.name}: ${d.message}\n${stack}`;
      }
      return `${indent}Die: ${formatValue(d)}`;
    }
    case "Interrupt":
      return `${indent}Interrupt`;
    case "Both":
    case "Then": {
      const label = c._tag === "Both" ? "Both:" : "Then:";
      const child = `${indent}      `;
      return [
        `${indent}${label}`,
        `${indent}  ├── ${prettyMultilineInner(c.left, child).trimStart()}`,
        `${indent}  └── ${prettyMultilineInner(c.right, child).trimStart()}`,
      ].join("\n");
    }
  }
}
