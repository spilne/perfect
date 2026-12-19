export interface PlaygroundScenario {
  readonly id: string;
  readonly title: string;
  readonly description: string;
  readonly source: string;
}

export const scenarios: readonly PlaygroundScenario[] = [
  {
    id: "paid-orders",
    title: "First paid orders",
    description: "Change .take(2) to .take(3) and run again. Which order joins the result?",
    source: `const orders = [
  { id: 101, paid: true },
  { id: 102, paid: false },
  { id: 103, paid: true },
  { id: 104, paid: true },
  { id: 105, paid: false },
  { id: 106, paid: true },
];

return Stream.fromArray(orders)
  .filter((order) => order.paid)
  .map((order) => order.id)
  .take(2);`,
  },
  {
    id: "concurrency",
    title: "Concurrent map",
    description: "Evaluate twelve jobs on four fibers while retaining input order.",
    source: `return Stream.range(1, 13).parEvalMap(4, (input) =>
  delay(40 + (input % 4) * 20, {
    input,
    square: input * input,
  }),
);`,
  },
  {
    id: "typed-errors",
    title: "Typed failures",
    description: "Materialize a terminal typed error as a Left value without throwing.",
    source: `return Stream.of(12, 6, 0, 3)
  .rechunk(1)
  .evalMap((divisor) =>
    divisor === 0
      ? fail({ _tag: "DivideByZero", dividend: 12 })
      : succeed({ divisor, quotient: 12 / divisor }),
  )
  .either();`,
  },
  {
    id: "recover-record",
    title: "Recover one record",
    description:
      "Change the minimum quantity. Rejected orders become values so later orders still run.",
    source: `const minimum = 1;

return Stream.of(4, 0, 2).evalMap((quantity) => {
  const order = quantity >= minimum
    ? succeed({ status: "accepted", quantity })
    : fail({ _tag: "TooSmall", quantity });

  return order.catchTag("TooSmall", (error) =>
    succeed({ status: "rejected", quantity: error.quantity }),
  );
});`,
  },
  {
    id: "retry",
    title: "Source retry",
    description: "Finalize and reacquire a flaky source until its third attempt succeeds.",
    source: `let attempts = 0;

return Stream.retryFrom(
  () => {
    attempts += 1;
    return attempts < 3
      ? Stream.fail({ _tag: "ConnectionLost", attempt: attempts })
      : Stream.of({ status: "connected", attempt: attempts });
  },
  { times: 3, delay: 60, backoff: "exponential", maxDelay: 300 },
);`,
  },
  {
    id: "state",
    title: "Stateful scan",
    description: "Carry count and total state through a stream of observations.",
    source: `return Stream.of(3, 1, 4, 1, 5, 9).scan(
  { count: 0, total: 0 },
  (state, value) => ({
    count: state.count + 1,
    total: state.total + value,
  }),
);`,
  },
  {
    id: "cancellation",
    title: "Take until",
    description: "Stop a ticking source when a second stream emits its first value.",
    source: `const source = Stream.tick(70).scan(
  0,
  (count) => count + 1,
);
const stop = Stream.tick(330);

return source.takeUntil(stop);`,
  },
  {
    id: "observe",
    title: "Single-pass observe",
    description: "Batch a reliable side branch without subscribing to the source twice.",
    source: `const batches = [];
const values = await Stream.range(1, 10)
  .observe((stream) =>
    stream.grouped(3).tap((chunk) => {
      batches.push(Array.from(chunk));
    }),
  )
  .toArray()
  .run();

return { values, batches };`,
  },
  {
    id: "switch-map",
    title: "Switch to latest",
    description: "Cancel stale inner work whenever the outer stream produces a newer request.",
    source: `const requests = Stream.tick(60)
  .scan(0, (request) => request + 1)
  .take(3);

return requests.switchMap((request) =>
  Stream.tick(40)
    .scan(0, (step) => step + 1)
    .take(3)
    .map((step) => ({ request, step })),
);`,
  },
  {
    id: "combine-latest",
    title: "Combine latest",
    description: "React whenever either input changes after both streams have produced a value.",
    source: `const temperature = Stream.tick(80)
  .scan(19, (value) => value + 1)
  .take(2);
const humidity = Stream.tick(50)
  .scan(39, (value) => value + 1)
  .take(3);

return temperature
  .combineLatest(humidity)
  .map(([celsius, percent]) => ({ celsius, percent }));`,
  },
];
