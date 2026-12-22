// This file is NOT a test that runs — it's a type-level test.
// Each line marked @ts-expect-error should produce a helpful error message.
// Run: bunx tsc --noEmit test/type-errors.ts

import {
  Transactor,
  TRef,
  STM,
  Gen,
  Random,
  forAll,
  type Commits,
  eff,
  type Eff,
  type Throws,
  type ErrorsOf,
  type Needs,
  type Ref,
  type Deferred,
  type Queue,
  type Semaphore,
  type CircuitBreaker,
  type CircuitOpen,
  Singleflight,
  type RateLimiter,
  type RateLimitExceeded,
  type Pool,
  type PoolClosed,
  QueueClosed,
  succeed,
  async,
  fail,
  acquireRelease,
  service,
  provide,
  run,
  runSync,
  all,
  allSettled,
  type Exit,
  scoped,
  cached,
  RequestResolver,
  Config,
  type ConfigError,
  type Secret,
  interrupt,
  validate,
  retry,
  Pipes,
  ensuring,
  sync,
  Layer,
  forEachPar,
  forEachParDiscard,
  race,
  fork,
  join,
  type Fiber,
  forkDaemon,
  Retry,
  Stream,
  StreamDeadlineError,
  Chunk,
  Sinks,
} from "../src";

{
  const Left = service<{ value: number }>()("IteratorLeft");
  const Right = service<{ value: string }>()("IteratorRight");
  const program = eff(function* () {
    const left = yield* Left.get;
    const right = yield* Right.get;
    // @ts-expect-error yield* retains the service value type
    const wrong: string = left.value;
    void wrong;
    return left.value + right.value.length;
  });
  const typed: Eff<
    number,
    Needs<{ value: number }, "IteratorLeft"> | Needs<{ value: string }, "IteratorRight">
  > = program;
  // @ts-expect-error both service requirements remain until provided
  const missing: Eff<number, never> = program;
  const flattened: Eff<number, never> = eff(function* () {
    return succeed(42);
  });
  const failure = eff(function* () {
    return yield* fail("failure");
  });
  // @ts-expect-error yielded failures remain in the effect channel
  const unhandled: Eff<never, never> = failure;
  void [typed, missing, flattened, unhandled];
}
import {
  AckError,
  autoCommitBatchWithin,
  LeaseEpoch,
  Partition,
  SourceRecordId,
  StageId,
  StateCheckpointId,
  TopologyId,
  TopologyInstanceId,
  type Acknowledgeable,
  type Envelope,
  type StatePartitionScope,
  type Streamable,
} from "../src/connect";

class NotFound {
  readonly _tag = "NotFound" as const;
}

{
  const dependency = service<{ read(): number }>()("ForkDependency");
  const child = dependency.get.map((value) => value.read());
  // @ts-expect-error fork must preserve missing services
  run(fork(child));
  // @ts-expect-error daemon fork must preserve missing services
  run(forkDaemon(child));
  // @ts-expect-error fluent fork must preserve missing services
  run(child.fork());
  // @ts-expect-error fluent daemon fork must preserve missing services
  run(child.forkDaemon());
  const tapped = Stream.of(1)
    .tapEffectFork(() => child)
    .drain();
  // @ts-expect-error fire-and-forget stream taps still require services
  run(tapped);
  run(provide(fork(child), dependency, { read: () => 42 }));
  run(fork(fail("child failure")));
}
class Forbidden {
  readonly _tag = "Forbidden" as const;
}
class Unauthorized {
  readonly _tag = "Unauthorized" as const;
}

class BackendFailure {
  readonly _tag = "BackendFailure" as const;
}
class RetryableDefect extends Error {}

// ── Durable topology identifiers ──────────────────────────────────

{
  const topologyId = TopologyId("orders");
  const stageId = StageId("totals");
  const ownerId = TopologyInstanceId("worker-a");
  const sourceId = SourceRecordId("orders:0:1");
  const checkpointId = StateCheckpointId("checkpoint-1");
  const partition = Partition(0);
  const epoch = LeaseEpoch(1);
  const scope: StatePartitionScope = { topologyId, stageId, partition };

  // @ts-expect-error stage identity cannot be used as topology identity
  const _swappedScope: StatePartitionScope = { topologyId: stageId, stageId, partition };
  // @ts-expect-error checkpoint identity cannot be used as source-record identity
  const _swappedRecord: SourceRecordId = checkpointId;
  // @ts-expect-error partition identity cannot be used as a lease epoch
  const _swappedEpoch: typeof epoch = partition;

  void [ownerId, sourceId, scope, _swappedScope, _swappedRecord, _swappedEpoch];
}

// ── Pluggable primitive backend effects ───────────────────────────

{
  type Backend = Throws<BackendFailure>;

  const ref = null as unknown as Ref<number, Backend>;
  const _refGet: Eff<number, Backend> = ref.get;
  const _refUpdate: Eff<void, Backend> = ref.update((n) => n + 1);
  const _refHandled: Eff<number, never> = ref.get.catchTag("BackendFailure", () => succeed(0));
  // @ts-expect-error backend failure cannot be dropped
  const _refUnsafe: Eff<number, never> = ref.get;
  const _ensured: Eff<number, Backend> = succeed(1).ensuring(ref.set(2));
  const _managed: Eff<string, Backend> = acquireRelease(succeed("resource"), () => ref.set(0));

  const deferred = null as unknown as Deferred<number, Forbidden, Backend>;
  const _deferredAwait: Eff<number, Backend | Throws<Forbidden>> = deferred.await;

  const queue = null as unknown as Queue<number, Backend>;
  const _queueTake: Eff<number, Backend | Throws<QueueClosed>> = queue.take();
  const _queueStream: Stream<number, Backend> = Stream.fromQueue(queue);
  // @ts-expect-error queue backend failures cannot be dropped by Stream.fromQueue
  const _queueStreamUnsafe: Stream<number, never> = Stream.fromQueue(queue);

  const semaphore = null as unknown as Semaphore<Backend>;
  const _withPermit: Eff<string, Backend | Throws<Forbidden>> = semaphore.withPermit(
    fail(new Forbidden()),
  );

  const breaker = null as unknown as CircuitBreaker<Forbidden, Backend>;
  const _breakerState: Eff<"closed" | "open" | "half-open", Backend> = breaker.state;
  const _protected: Eff<number, Backend | Throws<Forbidden | CircuitOpen>> = breaker.protect(
    fail(new Forbidden()),
  );

  const singleflight = null as unknown as Singleflight<Backend>;
  const _singleflight: Eff<number, Backend | Throws<Forbidden>> = singleflight.do(
    "key",
    fail(new Forbidden()),
  );

  const limiter = null as unknown as RateLimiter<Backend>;
  const _limited: Eff<string, Backend | Throws<Forbidden> | Throws<RateLimitExceeded>> =
    limiter.withLimit(fail(new Forbidden()));

  const pool = null as unknown as Pool<string, Backend>;
  const _pooled: Eff<number, Backend | Throws<Forbidden> | Throws<PoolClosed>> = pool.use(() =>
    fail(new Forbidden()),
  );

  const envelopes = null as unknown as Stream<Envelope<number, Throws<AckError>>, Backend>;
  const _acked: Stream<number, Backend | Throws<AckError>> = envelopes.through(
    autoCommitBatchWithin<number, Throws<AckError>>(10, 1000),
  );
  const _chunkSource: Stream<number, Backend> = Stream.asyncChunks((emit) =>
    ref.get.map((value) => {
      emit(Chunk.single(value));
    }),
  );
  const source = null as unknown as Streamable<number, Backend>;
  const _sourceStream: Stream<number, Backend> = source.subscribe();
  // @ts-expect-error connector backend failures cannot be dropped
  const _unsafeSourceStream: Stream<number, never> = source.subscribe();
  const ackSource = null as unknown as Acknowledgeable<number, Backend>;
  const _ackStream: Stream<Envelope<number, Backend>, Backend> = ackSource.subscribeAck();

  void [
    _refGet,
    _refUpdate,
    _refHandled,
    _refUnsafe,
    _ensured,
    _managed,
    _deferredAwait,
    _queueTake,
    _queueStream,
    _queueStreamUnsafe,
    _withPermit,
    _breakerState,
    _protected,
    _singleflight,
    _limited,
    _pooled,
    _acked,
    _chunkSource,
    _sourceStream,
    _unsafeSourceStream,
    _ackStream,
  ];
}
interface UserRepo {
  find(id: string): Eff<string, Throws<NotFound>>;
}
interface Logger {
  info(msg: string): Eff<void, never>;
}
const UserRepo = service<UserRepo>()("UserRepo");
const Logger = service<Logger>()("Logger");

{
  interface Db {
    query(): number;
  }
  const Db = service<Db>()("Db");
  const OtherDb = service<Db>()("OtherDb");
  const impl: Db = { query: () => 42 };
  const wrongLayer = succeed({ WrongName: impl });
  // @ts-expect-error matching implementation types do not supply the right service name
  run(Db.get.with(wrongLayer));
  // @ts-expect-error provideTo must preserve dependencies not supplied by name
  run(wrongLayer.provideTo(Db.get.map((db) => ({ Result: db.query() }))));
  // @ts-expect-error same-shaped tags with different names are distinct dependencies
  run(provide(Db.get, OtherDb, impl));
  // @ts-expect-error fluent provide must distinguish service names
  run(Db.get.provide(OtherDb, impl));
  // @ts-expect-error providing one service cannot discharge another same-shaped service
  run(Db.get.flatMap(() => OtherDb.get).with(succeed({ Db: impl })));
  // @ts-expect-error layer implementation must satisfy the service contract
  run(Db.get.with(succeed({ Db: { query: () => "wrong type" } })));
  // @ts-expect-error tag inference must not widen to accept an incompatible implementation
  provide(Db.get, Db, { query: () => "wrong type" });
  const dynamicLayer = succeed<Record<string, Db>>({ WrongName: impl });
  // @ts-expect-error a string index signature does not guarantee a named service exists
  run(Db.get.with(dynamicLayer));
  const selectedTag = Math.random() < 0.5 ? Db : OtherDb;
  // @ts-expect-error a runtime choice of tag cannot guarantee either named dependency
  run(provide(Db.get, selectedTag, impl));
  run(Db.get.with(succeed({ Db: impl })));
  run(succeed({ Db: impl }).provideTo(Db.get.map((db) => ({ Result: db.query() }))));
  run(Db.get.flatMap(() => OtherDb.get).with(succeed({ Db: impl, OtherDb: impl })));
}

// ── Reactive stream requirement propagation ──────────────────────

{
  const numbers = null as unknown as Stream<number, Throws<NotFound>>;
  const strings = null as unknown as Stream<string, Throws<Forbidden>>;

  const _combined: Stream<[number, string], Throws<NotFound> | Throws<Forbidden>> =
    numbers.combineLatest(strings);
  const _withLatest: Stream<[number, string], Throws<NotFound> | Throws<Forbidden>> =
    numbers.withLatest(strings);
  const _switched: Stream<string, Throws<NotFound> | Throws<Forbidden>> = numbers.switchMap(
    () => strings,
  );
  const _exhausted: Stream<string, Throws<NotFound> | Throws<Forbidden>> = numbers.exhaustMap(
    () => strings,
  );
  const _sampled: Stream<number, Throws<NotFound>> = numbers.sample(100);
  const _audited: Stream<number, Throws<NotFound>> = numbers.audit(100);
  const _async: Stream<number, Throws<BackendFailure>> = Stream.fromAsyncIterable(
    null as unknown as AsyncIterable<number>,
    () => new BackendFailure(),
  );
  const _broadcast: Stream<number | string, Throws<NotFound> | Throws<Forbidden>> =
    numbers.broadcastThrough(
      (stream) => stream,
      (stream) =>
        stream.evalMap((value) => (value > 0 ? succeed(String(value)) : fail(new Forbidden()))),
    );
  const _emptyBroadcast: Stream<number, Throws<NotFound>> = numbers.broadcastThrough();
  const controlled = null as unknown as Stream<
    number,
    Needs<Logger> | Throws<NotFound | Forbidden>
  >;
  const _caughtTag: Stream<number | string, Needs<Logger> | Throws<Forbidden>> =
    controlled.catchTag("NotFound", () => Stream.succeed("missing"));
  const _caughtAll: Stream<number | string, Needs<Logger>> = controlled.catch(() =>
    Stream.succeed("recovered"),
  );
  const _attempted: Stream<
    | { readonly _tag: "Right"; readonly right: number }
    | { readonly _tag: "Left"; readonly left: NotFound | Forbidden },
    Needs<Logger>
  > = controlled.attempt();
  const _until: Stream<number, Throws<NotFound> | Throws<Forbidden>> = numbers.takeUntil(strings);
  const _observed: Stream<number, Throws<NotFound> | Throws<Forbidden>> = numbers.observe(
    (stream) => stream.evalMap(() => fail(new Forbidden())),
  );
  const _retried: Stream<number, Throws<NotFound>> = Stream.retryFrom(
    () => numbers,
    Retry.recurs(3),
  );
  const _deadline: Stream<number, Throws<NotFound> | Throws<StreamDeadlineError>> =
    numbers.deadline(100);
  const _trapped: Stream<number, Throws<NotFound> | Throws<RetryableDefect>> =
    numbers.trapError(RetryableDefect);
  const _mergedAll: Stream<number | string, Throws<NotFound> | Throws<Forbidden>> = Stream.mergeAll(
    numbers,
    strings,
  );
  const _repeated: Stream<number, Throws<NotFound>> = Stream.repeatForever(() => numbers);
  const _forkTapped: Stream<number, Throws<NotFound>> = numbers.tapEffectFork(() =>
    fail(new Forbidden()),
  );
  const nested = null as unknown as Stream<
    Stream<number, Throws<NotFound>> | Stream<string, Needs<Logger>>,
    Throws<Forbidden>
  >;
  const _joined: Stream<number | string, Throws<Forbidden> | Throws<NotFound> | Needs<Logger>> =
    nested.parJoin(4);
  const _joinedUnbounded: Stream<
    number | string,
    Throws<Forbidden> | Throws<NotFound> | Needs<Logger>
  > = nested.parJoinUnbounded();
  const _concurrentFlatMap: Stream<string, Throws<NotFound> | Throws<Forbidden>> = numbers
    .map(() => strings)
    .parJoin(2);

  // @ts-expect-error either source may fail
  const _unsafeCombined: Stream<[number, string], never> = numbers.combineLatest(strings);
  // @ts-expect-error iterator failures cannot be dropped
  const _unsafeAsync: Stream<number, never> = _async;
  // @ts-expect-error a broadcast branch failure cannot be dropped
  const _unsafeBroadcast: Stream<number | string, Throws<NotFound>> = _broadcast;
  // @ts-expect-error catch must preserve non-error requirements
  const _unsafeCaught: Stream<number | string, never> = _caughtAll;
  // @ts-expect-error the takeUntil signal may fail
  const _unsafeUntil: Stream<number, Throws<NotFound>> = _until;
  // @ts-expect-error the observer may fail
  const _unsafeObserved: Stream<number, Throws<NotFound>> = _observed;
  // @ts-expect-error parJoin flattens only a stream of streams
  const _joinedFlat = numbers.parJoin(2);
  // @ts-expect-error inner stream effects cannot be dropped
  const _unsafeJoined: Stream<number | string, Throws<Forbidden>> = nested.parJoinUnbounded();

  void [
    _combined,
    _withLatest,
    _switched,
    _exhausted,
    _sampled,
    _audited,
    _async,
    _broadcast,
    _emptyBroadcast,
    _caughtTag,
    _caughtAll,
    _attempted,
    _until,
    _observed,
    _retried,
    _deadline,
    _trapped,
    _mergedAll,
    _repeated,
    _forkTapped,
    _joined,
    _joinedUnbounded,
    _concurrentFlatMap,
    _unsafeCombined,
    _unsafeAsync,
    _unsafeBroadcast,
    _unsafeCaught,
    _unsafeUntil,
    _unsafeObserved,
    _joinedFlat,
    _unsafeJoined,
  ];
}

// ── Stream async-iteration boundary ─────────────────────────────

{
  const failing = null as unknown as Stream<number, Throws<NotFound>>;
  const needing = null as unknown as Stream<number, Needs<Logger> | Throws<NotFound>>;

  const _plain: AsyncIterable<number> = Stream.of(1, 2, 3).toAsyncIterable();
  const _orDied: Stream<number, never> = failing.orDie();
  const _iterable: AsyncIterable<number> = failing.orDie().toAsyncIterable();
  const _keepsNeeds: Stream<number, Needs<Logger>> = needing.orDie();

  // @ts-expect-error unhandled typed errors must be caught or orDie'd before iterating
  failing.toAsyncIterable();
  // @ts-expect-error missing services cannot be iterated
  needing.orDie().toAsyncIterable();
  // @ts-expect-error orDie removes typed errors but not service requirements
  const _unsafeOrDie: Stream<number, never> = needing.orDie();
  // @ts-expect-error a Stream is not itself an AsyncIterable
  const _notIterable: AsyncIterable<number> = Stream.of(1);

  void [_plain, _orDied, _iterable, _keepsNeeds, _unsafeOrDie, _notIterable];
}

// ── These should compile fine ──────────────────────────────────────

// Fully handled: no effects remaining
const _ok1 = run(succeed(42));
const _ok2 = runSync(succeed("hello"));
const _ok3 = run(provide(UserRepo.get, UserRepo, { find: (id) => succeed(`user-${id}`) }));
const _ok4: Eff<string | number, never> = race([
  succeed("ok"),
  fail(new NotFound()).catchTag("NotFound", () => succeed(1)),
]);
const _ok5: Eff<readonly [number, string], never> = all([succeed(1), succeed("two")] as const);
const _ok6: Eff<{ a: number; b: string }, never> = all({ a: succeed(1), b: succeed("two") });
const _okForEachPar1: Eff<string[], never> = forEachPar(
  [1, 2],
  (n, index) => succeed(`${n}:${index}`),
  { concurrency: 2 },
);
const _okForEachPar2: Eff<(number | string)[], Throws<NotFound> | Throws<Forbidden>> = forEachPar(
  new Set(["a", "b", "c"]),
  (s) =>
    s === "a"
      ? succeed(1)
      : s === "b"
        ? succeed("two")
        : s === "c"
          ? fail(new NotFound())
          : fail(new Forbidden()),
);
const _ok7: Eff<number[], never> = Stream.of(1, 2, 3).runSink(Sinks.collectAll());
const _ok8: Eff<number | undefined, never> = Stream.of(1, 2, 3).runSink(Sinks.head());
const _okSink1: Eff<number[], never> = Stream.of(1, 2, 3).runSink(Sinks.collectN(2));
const _okSink2: Eff<number, never> = Stream.of(1, 2, 3).runSink(
  Sinks.foldEffect(0, (acc, n) => succeed(acc + n)),
);
const _okSink3: Eff<void, never> = Stream.of(1, 2, 3).runSink(
  Sinks.forEachWhile((n) => succeed(n < 2)),
);
const _okSink4: Eff<string, never> = Stream.of(1, 2, 3).runSink(Sinks.drainWith(succeed("done")));
// Without an annotation the result type is still exact, so .run() accepts it
// (it used to infer `unknown` errors, which .run() refused).
const _okSinkRun = () => Stream.of(1, 2, 3).runSink(Sinks.collectAll()).run();
// A sink's own error stays in the result.
const _okSinkError: Eff<number, Throws<NotFound>> = Stream.of(1, 2, 3).runSink(
  Sinks.foldEffect(0, (acc, n) => (n > 2 ? fail(new NotFound()) : succeed(acc + n))),
);
// @ts-expect-error the sink's error must be handled before run()
const _badSinkRun = () => _okSinkError.run();
// A cached effect is still a normal effect: it can be run, passed to all(),
// and assigned to Eff.
const _cachedNumber = cached(succeed(1));
const _okCachedRun = () => _cachedNumber.run();
const _okCachedAll: Eff<readonly number[], never> = all([_cachedNumber, _cachedNumber]);
const _okCachedEff: Eff<number, never> = _cachedNumber;
const _okSink5: Eff<number, never> = Stream.of(1, 2, 3).runSink(Sinks.fromEffect(succeed(42)));
const _okSink6: Eff<string, never> = Stream.of("a", "bb").runSink(
  Sinks.fold(0, (acc: number, n: number) => acc + n)
    .contramap((s: string) => s.length)
    .map((n) => `total:${n}`),
);
const _okLayerMemo: Eff<{ UserRepo: UserRepo }, never> = succeed({
  UserRepo: { find: (id: string) => succeed(id) } as UserRepo,
}).memoize();

type Many =
  | Throws<NotFound>
  | Throws<Forbidden>
  | Throws<Unauthorized>
  | Throws<{ readonly _tag: "E4" }>
  | Throws<{ readonly _tag: "E5" }>
  | Throws<{ readonly _tag: "E6" }>
  | Throws<{ readonly _tag: "E7" }>
  | Throws<{ readonly _tag: "E8" }>
  | Throws<{ readonly _tag: "E9" }>
  | Throws<{ readonly _tag: "E10" }>;
const _largeUnion: Eff<number, Many> = fail(new NotFound());
const _largeUnionHandled = _largeUnion
  .catchTag("NotFound", () => succeed(1))
  .catchTag("Forbidden", () => succeed(2))
  .catchTag("Unauthorized", () => succeed(3))
  .catch(() => succeed(4));
const _ok9: Eff<number, never> = _largeUnionHandled;

// ── These should show HELPFUL errors ───────────────────────────────

// Missing service → "Missing services — use provide() to supply": UserRepo
// @ts-expect-error
const _err1 = run(UserRepo.get.flatMap((repo) => repo.find("1")));

// Unhandled error → "Unhandled errors — use .catch(), .catchTag() or .runExit()": NotFound
// @ts-expect-error
const _err2 = run(fail(new NotFound()));

// Both missing service AND unhandled error
// @ts-expect-error
const _err3 = run(UserRepo.get.flatMap((repo) => repo.find("1")));

// Multiple missing services
const _err4 = run(
  // @ts-expect-error
  UserRepo.get.flatMap((repo) =>
    Logger.get.flatMap((log) => log.info("hello").flatMap(() => repo.find("1"))),
  ),
);

// all() preserves unhandled failures
// @ts-expect-error
const _err5 = run(all([succeed(1), fail(new Forbidden())] as const));

// forEachPar() preserves unhandled failures from the mapper
const _errForEachPar1 = run(
  // @ts-expect-error
  forEachPar([1, 2], (n) => (n > 1 ? fail(new Forbidden()) : succeed(n))),
);

// forEachPar() collects exactly the mapper's value type
// @ts-expect-error
const _errForEachPar2: Eff<number[], never> = forEachPar(["a"], (s) => succeed(s));

// forEachPar() only accepts a count or "unbounded"
// @ts-expect-error
const _errForEachPar3 = forEachPar([1], succeed, { concurrency: "all" });

// race() preserves unhandled failures from either branch
// @ts-expect-error
const _err6 = run(race([succeed(1) as Eff<number, Throws<Forbidden>>, fail(new Forbidden())]));

// Stream terminal effects preserve unhandled failures
// @ts-expect-error
const _err7 = run(Stream.fail(new Forbidden()).runSink(Sinks.collectAll()));

// Sinks.forEach contributes its own effect requirements
const _err8 = run(
  // @ts-expect-error
  Stream.of("1").runSink(
    Sinks.forEach((id) => UserRepo.get.flatMap((repo) => repo.find(id)).as(undefined)),
  ),
);

// ── Eff variance (regression: phantom collapse) ────────────────────
// Suspend used to declare `_A: never`, collapsing every Eff<A, S> into one
// structural type — any Eff was assignable to any other. These assertions
// pin the fixed behavior.
{
  const effNum: Eff<number, never> = succeed(1);

  // @ts-expect-error a produced number is not a string
  const _wrongA: Eff<string, never> = effNum;

  const effFails: Eff<number, Throws<"boom">> = effNum;
  // @ts-expect-error requirements cannot be dropped — Throws<"boom"> ⊄ never
  const _dropReq: Eff<number, never> = effFails;

  // covariance positives — these must stay legal:
  const _widenS: Eff<number, Throws<"boom"> | Needs<{ db: true }>> = effFails;
  const _widenA: Eff<number | string, never> = effNum;
  const _bottom: Eff<never, never> = null as unknown as Eff<never, never>;
  const _bottomAnywhere: Eff<number, Throws<"x">> = _bottom;
  void [_widenS, _widenA, _bottomAnywhere];
}

// ── catch-family stripping (regression: union-split inference) ─────
// The old `this: Eff<A, S | Throws<E>>` signatures could not actually
// split a union across two inference variables, so stripping silently
// failed. These pin the whole-S formulations.
{
  const many: Eff<number, Many> = null as unknown as Eff<number, Many>;

  const _optStrips: Eff<number | undefined, never> = many.option();
  const _eitherStrips: Eff<unknown, never> = many.either();
  const _rethrowRestores: Eff<number, Throws<ErrorsOf<Many>>> = many.either().rethrow();
  const _rethrowExitRestores: Eff<number, Throws<ErrorsOf<Many>>> = many.exit().rethrow();
  // @ts-expect-error — rethrow puts the typed errors back
  const _rethrowNotTotal: Eff<number, never> = many.either().rethrow();
  const _redeemStrips: Eff<string, never> = many.redeem(
    () => "e",
    (n) => String(n),
  );
  const _mapErrorReplaces: Eff<number, Throws<"wrapped">> = many.mapError(() => "wrapped" as const);
  void [_optStrips, _eitherStrips, _redeemStrips, _mapErrorReplaces];

  // catchTag removes exactly one tag, keeps the rest
  const two: Eff<number, Throws<{ readonly _tag: "A" }> | Throws<{ readonly _tag: "B" }>> =
    null as unknown as never;
  const afterTag = two.catchTag("A", () => succeed(0));
  const _keepsB: Eff<number, Throws<{ readonly _tag: "B" }>> = afterTag;
  // @ts-expect-error B is still unhandled
  const _notNever: Eff<number, never> = afterTag;
  void [_keepsB];
}

// Stream.filter with a type guard narrows the element type.
{
  const mixed = null as unknown as Stream<number | string, never>;
  const _numbers: Stream<number, never> = mixed.filter((v): v is number => typeof v === "number");
  // @ts-expect-error — a plain boolean predicate does not narrow
  const _notNarrowed: Stream<number, never> = mixed.filter((v) => String(v).length > 0);
}

// async<A> with no error type has no error channel.
{
  const _noErrors: Eff<number, never> = async<number>((resume) => resume(succeed(1)));
}

// A fiber carries its effect's typed errors; join puts them back.
{
  const failing = null as unknown as Eff<number, Throws<"db down">>;
  const _joined: Eff<number, Throws<"db down">> = fork(failing).flatMap(join);
  const _plain: Eff<Fiber<number>, never> = fork(failing);
  // @ts-expect-error — the error is not dropped
  const _dropped: Eff<number, never> = fork(failing).flatMap(join);
}

// Layer.build: a requirement met by another layer in the same build is gone
// from the result; one that nothing in the build provides stays.
{
  const BuildDb = service<{ name: string }>()("BuildDb");
  const BuildLog = service<{ line: string }>()("BuildLog");
  const DbLive = Layer.describe({ provides: ["BuildDb"] }, succeed({ BuildDb: { name: "pg" } }));
  const CacheLive = Layer.describe(
    { provides: ["BuildCache"], requires: ["BuildDb"] },
    BuildDb.get.map((db) => ({ BuildCache: { backedBy: db.name } })),
  );
  const CacheWithLog = BuildDb.get
    .flatMap(() => BuildLog.get)
    .map(() => ({ BuildCache: { backedBy: "x" } }));
  const _built: Eff<{ BuildDb: { name: string } } & { BuildCache: { backedBy: string } }, never> =
    Layer.build(CacheLive, DbLive);
  // @ts-expect-error BuildLog is not provided by any layer in the build
  const _stillNeedsLog: Eff<unknown, never> = Layer.build(CacheWithLog, DbLive);
}

// ── Typing gaps found by type-checking the tests ───────────────────
{
  // An effect whose only error type is Throws<never> can't fail, so run()
  // accepts it (a Deferred<A> that can't fail, failCause(interrupt)).
  const _okDeferred = (d: Deferred<number>) => run(d.await);
  // Singleflight.do with an effect that can't fail can't fail either.
  const _okSingleflight = () => run(Singleflight.make().do("k", succeed(1)));
  // @ts-expect-error a real error still has to be handled
  const _badSingleflight = () => run(Singleflight.make().do("k", fail("boom")));
  // interrupt() takes any fiber.
  const _okInterrupt = (f: Fiber<string, never>) => interrupt(f);
  // Empty lists have no effects.
  const _okValidate = () => run(validate([]));
  const _okMerge = () => run(succeed(1).with(Layer.merge()));
  // retry's `when` gets the effect's real error type.
  const busy: Eff<number, Throws<"busy" | "gone">> = succeed(1);
  const _okWhen = retry(busy, { times: 3, when: (e) => e === "busy" });
  // @ts-expect-error "nope" is not one of this effect's errors
  const _badWhen = retry(busy, { times: 3, when: (e) => e === "nope" });
  // Passing Pipes.csv itself to through() keeps the row type and adds no effects.
  const _okCsv: Stream<string[], never> = Stream.of("a,b\n").through(Pipes.csv);
  // Fluent runFiber has the same type as runFiber().
  const _okFiber: Fiber<number, never> = succeed(1).runFiber();
  // Finalizers can return any value; it is thrown away.
  const log: string[] = [];
  const _okEnsuring = ensuring(
    succeed(1),
    sync(() => log.push("done")),
  );
  const _okRelease = acquireRelease(succeed(1), () => sync(() => log.push("released")));
  const _okOnFinalize = Stream.of(1).onFinalize(sync(() => log.push("closed")));
}

// ── eff(($) => ...) types ──────────────────────────────────────────
{
  // Effects that can't fail need nothing extra; the value is the return type.
  const _okDollar: Eff<number, never> = eff(($) => {
    const a = $(succeed(1));
    const b = $(succeed(2));
    return a + b;
  });
  // @ts-expect-error binding an effect that can fail needs its error declared
  const _badDollar = eff(($) => $(fail("boom")));
  // Declared up front, it type-checks and the error stays in the type.
  const _okDeclared: Eff<number, Throws<"boom">> = eff<number, Throws<"boom">>(($) => {
    const a = $(succeed(1));
    $(fail("boom" as const));
    return a;
  });
  // @ts-expect-error the declared error has to be handled before run()
  const _badRun = () => _okDeclared.run();
  // Generator functions still pick the generator overloads.
  const _okGen: Eff<number, never> = eff(function* () {
    return (yield* succeed(1)) + 1;
  });
}

// ── Config ─────────────────────────────────────────────────────────
{
  const settings = Config.all({
    port: Config.number("PORT"),
    env: Config.oneOf("ENV", ["dev", "prod"]),
    apiKey: Config.optional(Config.secret("API_KEY")),
  });
  const _okConfig: Eff<
    { port: number; env: "dev" | "prod"; apiKey: Secret | undefined },
    Throws<ConfigError>
  > = settings;
  // @ts-expect-error a missing or invalid setting has to be handled
  const _badConfigRun = () => settings.run();
}

// ── RequestResolver ────────────────────────────────────────────────
{
  const resolver = RequestResolver.make({
    load: (_ids: readonly string[]) =>
      fail("db down" as const).flatMap(() => succeed(new Map<string, number>())),
  });
  // The value may be missing, and the load's error is the caller's error.
  const _okGet: Eff<number | undefined, Throws<"db down">> = resolver.get("a");
  // @ts-expect-error the load's error has to be handled
  const _badGetRun = () => resolver.get("a").run();
}

// ── Commits ────────────────────────────────────────────────────────
{
  const committing = succeed(1) as Eff<number, Commits<"pg">>;
  // run() accepts an effect whose only leftover tag is Commits.
  void run(committing);
  // @ts-expect-error Commits<"pg"> is not assignable to never
  const _notNever: Eff<number, never> = committing;
}

// ── Transactions: one resource per transaction ─────────────────────
{
  const driver = {
    begin: succeed({}),
    commit: () => succeed(undefined),
    rollback: () => succeed(undefined),
  };
  const a = Transactor.make({ kind: "a", driver });
  const b = Transactor.make({ kind: "b", driver });
  const useA = a.withHandle(() => succeed(1));
  const useB = b.withHandle(() => succeed(2));

  // @ts-expect-error Tx<"b"> needed inside an "a" transaction
  a.transact(useA.flatMap(() => useB));
  // @ts-expect-error a finished "b" transaction nested inside an "a" transaction
  a.transact(useA.flatMap(() => b.transact(useB)));
  // @ts-expect-error Tx<"b"> needed inside an "a" transaction (generator form)
  a.transact(function* () {
    yield* useA;
    yield* useB;
  });
  // @ts-expect-error a "b" transaction nested inside an "a" transaction (generator form)
  a.transact(function* () {
    yield* useA;
    yield* b.transact(useB);
  });
  // The generator form accepts its own resource.
  a.transact(function* () {
    return yield* useA;
  });

  // One after the other is fine, and both commits show in the type.
  const _sequential: Eff<number, Commits<"a"> | Commits<"b">> = a
    .transact(useA)
    .flatMap(() => b.transact(useB));

  // @ts-expect-error a store call outside any transaction is a missing service
  const _outside = () => useA.run();
}

// ── Transactions: Commits survives combinators ────────────────────
{
  const { transactor: m, table } = Transactor.memory();
  const rows = table<number>("rows");
  const b = Transactor.make({
    kind: "b",
    driver: {
      begin: succeed({}),
      commit: () => succeed(undefined),
      rollback: () => succeed(undefined),
    },
  });
  const inMemory = m.transact(rows.set("x", 1));
  const inB = b.transact(b.withHandle(() => succeed(1)));
  const useRows = rows.get("x");

  // The mark is kept in the result type.
  const _all: Eff<unknown, Commits<"memory">> = all([inMemory, inMemory]);
  const _race: Eff<unknown, Commits<"memory">> = race([inMemory, inMemory]);
  const _forEachPar: Eff<unknown, Commits<"memory">> = forEachPar([1, 2], () => inMemory);
  const _retry: Eff<unknown, Commits<"memory">> = retry(inMemory, { times: 2 });
  const _scoped: Eff<unknown, Commits<"memory">> = scoped(inMemory);
  const _fork: Eff<unknown, Commits<"memory">> = fork(inMemory);
  const _catchTag: Eff<unknown, Commits<"memory">> = inMemory
    .flatMap(() => fail({ _tag: "X" as const }))
    .catchTag("X", () => succeed(0));

  // A "b" transaction hidden inside a combinator is still refused.
  // @ts-expect-error through all
  m.transact(useRows.flatMap(() => all([inB])));
  // @ts-expect-error through race
  m.transact(useRows.flatMap(() => race([inB, inB])));
  // @ts-expect-error through forEachPar
  m.transact(useRows.flatMap(() => forEachPar([1], () => inB)));
  // @ts-expect-error through retry
  m.transact(useRows.flatMap(() => retry(inB, { times: 2 })));
  // @ts-expect-error through scoped
  m.transact(useRows.flatMap(() => scoped(inB)));
  // @ts-expect-error through fork
  m.transact(useRows.flatMap(() => fork(inB)));
  const inBCaught = inB.flatMap(() => fail({ _tag: "Y" as const })).catchTag("Y", () => succeed(0));
  // @ts-expect-error through catchTag
  m.transact(useRows.flatMap(() => inBCaught));
}

const generated = Gen.oneOf(Gen.bool, Gen.int(0, 10));
const _mixedDraw: Eff<boolean | number, Needs<Random, "Random">> = generated.generate;
// @ts-expect-error either branch can be sampled
const _onlyBoolean: Eff<boolean, Needs<Random, "Random">> = generated.generate;
// @ts-expect-error sampling directly requires Random
runSync(Gen.bool.generate);
runSync(forAll(generated, 10, () => Random.get.flatMap((r) => r.nextBool())).orDie());
const unrelated = service<Random>()("OtherRandom");
// @ts-expect-error forAll supplies only the named Random service
forAll(Gen.bool, 1, () => unrelated.get.map(() => true));
// @ts-expect-error symbol fields must be generators too
Gen.object({ [Symbol.iterator]: 123 });

const _mixedExits: Eff<[Exit<never, number>, Exit<string, never>]> = allSettled([
  succeed(1),
  fail("missing"),
] as const);
const _namedExits: Eff<{ count: Exit<never, number>; error: Exit<number, never> }> = allSettled({
  count: succeed(1),
  error: fail(404),
});
const _legacyExits: Eff<Exit<string, number>[]> = allSettled<number, Throws<string>>([
  succeed(1),
  fail("bad"),
]);
// @ts-expect-error settling a failure cannot satisfy a service dependency
run(allSettled({ random: Random.get }));
// @ts-expect-error symbol values must also be effects
all({ [Symbol.iterator]: 123 });
const otherWrite = Transactor.memory({ kind: "other" }).transactor.transact(succeed(1));
// @ts-expect-error settling does not erase the kind of an inner transaction
Transactor.memory().transactor.transact(allSettled({ write: otherWrite }));

const _discard: Eff<void, Needs<Random, "Random">> = forEachParDiscard([1], () => Random.get);
// @ts-expect-error discard only removes the output
run(forEachParDiscard([1], () => fail("failed")));
// @ts-expect-error discarded values cannot be collected
const _discardedValues: Eff<number[]> = forEachParDiscard([1], succeed);

const stockRef = runSync(TRef.make(2));
const order = STM.gen(function* () {
  const n = yield* stockRef.get;
  if (n < 1) return yield* STM.fail("empty" as const);
  yield* stockRef.set(n - 1);
  return n;
});
const _atomic: Eff<number, Throws<"empty">> = order.commit();
// @ts-expect-error handle the error before running
run(order.commit());
// @ts-expect-error a normal effect cannot be retried as part of STM
STM.gen(function* () {
  yield* succeed(1);
});
// @ts-expect-error mutable references cannot be widened
const _unsafeRef: TRef<number | string> = stockRef;
// @ts-expect-error shrinkers must preserve the generated type
Gen.withShrink(Gen.bool, () => [0]);

declare const needsBilling: Eff<number, Needs<{ pay(): void }, "Billing"> | Throws<"declined">>;
// @ts-expect-error runExit allows failures but still requires Billing
needsBilling.app().runExit();
// @ts-expect-error converting errors to defects cannot supply Billing
needsBilling.app().orDie().start();
// @ts-expect-error run requires explicit handling of typed errors
fail("declined").app().run();
fail("declined").app().runExit();

import { runExit as checkedExit, runSafe as checkedSafe } from "../src";
// @ts-expect-error capturing errors doesn't provide missing dependencies
needsBilling.runExit();
// @ts-expect-error standalone runner also requires Billing
checkedExit(needsBilling);
// @ts-expect-error safe execution still needs dependencies
checkedSafe(needsBilling);
const safeResult: Promise<{ data: never; error: null } | { data: null; error: "declined" }> =
  checkedSafe(fail("declined" as const));
void safeResult;

import { versionedCodec, type Codec } from "../src/connect";
declare const idCodec: Codec<string>;
declare const orderCodec: Codec<{ id: string }>;
const history = versionedCodec({ version: 1, codec: idCodec });
const latest = history.upgrade({ version: 2, codec: orderCodec, migrate: (id) => ({ id }) });
const _version: 2 = latest.encode({ id: "1" }).version;
// @ts-expect-error new messages must use the current payload
latest.encode("1");
// @ts-expect-error migration must produce the new payload
history.upgrade({ version: 2, codec: orderCodec, migrate: (id) => id });

// Recovering from failures does not supply the services the effect needs.
{
  const Db = service<number>()("type-errors/Db");
  // @ts-expect-error — catchAllCause keeps Needs
  void run(Db.get.catchAllCause(() => succeed(0)));
  // @ts-expect-error — orElse keeps Needs
  void run(Db.get.orElse(() => succeed(0)));
}
