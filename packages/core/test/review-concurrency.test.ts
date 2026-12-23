import { describe, expect, test } from "bun:test";
import {
  Actor,
  Barrier,
  Bulkhead,
  CacheStore,
  CircuitBreaker,
  Clock,
  Cron,
  Deferred,
  Entities,
  Fiber,
  Latch,
  RateLimiter,
  RequestResolver,
  Schedule,
  SubscriptionRef,
  TestClock,
  WorkerPool,
  cached,
  cachedBy,
  fail,
  interrupt,
  join,
  provide,
  retryWith,
  runFiber,
  runSync,
  succeed,
  suspend,
  sync,
  yieldNow,
  type Eff,
} from "../src";
import { SyncScheduler } from "../src/scheduler";
import { StepScheduler } from "./step-scheduler";
import { runUnchecked, runFiberUnchecked } from "./run-unchecked";

const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

const settle = async (fiber: Fiber<unknown>): Promise<string> => {
  for (let i = 0; i < 20 && fiber.status !== "done"; i++) await tick();
  return fiber.status;
};

// Interrupts a fiber at the op-budget pause, with the pause swept over every
// step of `target`.
function interruptAtEveryStep(
  setup: () => { target: Eff<unknown, unknown>; check: (at: string) => void },
): void {
  const probe = 200;
  let chain: Eff<unknown, never> = succeed(0);
  for (let i = 0; i < probe; i++) chain = chain.flatMap((x) => succeed(x));
  const sizing = new SyncScheduler();
  const sized = runFiber(chain, sizing);
  sizing.flush();
  const center = Math.round((2048 * probe) / sized.opCount);
  for (let length = center - 16; length <= center + 2; length++) {
    for (let pad = 0; pad < 3; pad++) {
      const { target, check } = setup();
      let body: Eff<unknown, never> = succeed(0);
      for (let i = 0; i < pad; i++) body = succeed(body) as Eff<unknown, never>;
      for (let i = 0; i < length; i++) body = body.flatMap((x) => succeed(x));
      const scheduler = new StepScheduler();
      const fiber = runFiberUnchecked(
        body.flatMap(() => target),
        scheduler,
      );
      scheduler.step();
      if (fiber.status !== "done") fiber.interrupt();
      scheduler.flush();
      check(`length ${length} pad ${pad}`);
    }
  }
}

const run = <A, S>(eff: Eff<A, S>): A => runSync(eff as Eff<A, never>);

describe("interrupts between claiming and registering the release", () => {
  test("Bulkhead never keeps a slot or a place in line", () => {
    for (const busy of [false, true]) {
      interruptAtEveryStep(() => {
        const bulkhead = Bulkhead.make({ maxConcurrent: 1, maxQueued: 5 });
        const gate = run(Deferred.make<void>());
        const scheduler = new SyncScheduler();
        if (busy) runFiberUnchecked(bulkhead.protect(gate.await), scheduler);
        scheduler.flush();
        return {
          target: bulkhead.protect(succeed(1)),
          check: (at) => {
            run(gate.succeed(undefined));
            scheduler.flush();
            expect({ at, running: run(bulkhead.running), queued: run(bulkhead.queued) }).toEqual({
              at,
              running: 0,
              queued: 0,
            });
          },
        };
      });
    }
  });

  test("Latch fires once its count reaches zero", () => {
    interruptAtEveryStep(() => {
      const latch = run(Latch.make({ count: 1 }));
      return {
        target: latch.countDown,
        check: (at) => {
          const fiber = runFiber(latch.await, new SyncScheduler());
          fiber.scheduler.flush();
          const fired = fiber.status === "done";
          expect({ at, fired }).toEqual({ at, fired: run(latch.remaining) === 0 });
        },
      };
    });
  });

  test("Barrier opens once every party is counted", () => {
    interruptAtEveryStep(() => {
      const barrier = run(Barrier.make({ parties: 2 }));
      const scheduler = new SyncScheduler();
      const first = runFiber(barrier.await, scheduler);
      scheduler.flush();
      return {
        target: barrier.await,
        check: (at) => {
          scheduler.flush();
          const opened = first.status === "done";
          expect({ at, opened }).toEqual({ at, opened: run(barrier.arrived) === 2 });
        },
      };
    });
  });

  test("an interrupted cache leader does not strand later callers", () => {
    interruptAtEveryStep(() => {
      const value = cached(succeed(1));
      return {
        target: value,
        check: (at) => {
          const fiber = runFiber(value, new SyncScheduler());
          fiber.scheduler.flush();
          expect({ at, status: fiber.status }).toEqual({ at, status: "done" });
        },
      };
    });
  });

  test("an interrupted RequestResolver caller does not strand its batch", async () => {
    const resolvers: { at: string; fiber: Fiber<unknown> }[] = [];
    interruptAtEveryStep(() => {
      const resolver = RequestResolver.make({
        load: (keys: readonly number[]) => succeed(new Map(keys.map((key) => [key, key]))),
      });
      return {
        target: resolver.get(1),
        check: (at) => void resolvers.push({ at, fiber: runFiberUnchecked(resolver.get(2)) }),
      };
    });
    for (const { at, fiber } of resolvers) {
      expect({ at, status: await settle(fiber) }).toEqual({ at, status: "done" });
    }
  });

  test("SubscriptionRef publishes every value it stores", () => {
    interruptAtEveryStep(() => {
      const ref = run(SubscriptionRef.make(0));
      const seen: number[] = [];
      const scheduler = new SyncScheduler();
      const stream = run(ref.changes);
      runFiberUnchecked(stream.tap((n: number) => void seen.push(n)).drain(), scheduler);
      scheduler.flush();
      return {
        target: ref.set(1),
        check: (at) => {
          scheduler.flush();
          expect({ at, last: seen.at(-1) }).toEqual({ at, last: run(ref.get) });
        },
      };
    });
  });
});

describe("Bulkhead", () => {
  test("never runs more than maxConcurrent when a caller pauses before claiming", () => {
    const probe = 200;
    let chain: Eff<unknown, never> = succeed(0);
    for (let i = 0; i < probe; i++) chain = chain.flatMap((x) => succeed(x));
    const sizing = new SyncScheduler();
    const sized = runFiber(chain, sizing);
    sizing.flush();
    const center = Math.round((2048 * probe) / sized.opCount);
    for (let length = center - 16; length <= center + 2; length++) {
      for (let pad = 0; pad < 3; pad++) {
        const bulkhead = Bulkhead.make({ maxConcurrent: 1, maxQueued: 5 });
        const gate = run(Deferred.make<void>());
        let running = 0;
        let peak = 0;
        const work = suspend(() => {
          peak = Math.max(peak, ++running);
          return gate.await.map(() => void running--);
        });
        let body: Eff<unknown, never> = succeed(0);
        for (let i = 0; i < pad; i++) body = succeed(body) as Eff<unknown, never>;
        for (let i = 0; i < length; i++) body = body.flatMap((x) => succeed(x));
        const scheduler = new StepScheduler();
        runFiberUnchecked(
          body.flatMap(() => bulkhead.protect(work)),
          scheduler,
        );
        runFiberUnchecked(bulkhead.protect(work), scheduler);
        scheduler.flush();
        run(gate.succeed(undefined));
        scheduler.flush();
        expect({ length, pad, peak }).toEqual({ length, pad, peak: 1 });
      }
    }
  });
});

describe("SubscriptionRef", () => {
  test("a change made while subscribing is not lost", () => {
    const probe = 200;
    let chain: Eff<unknown, never> = succeed(0);
    for (let i = 0; i < probe; i++) chain = chain.flatMap((x) => succeed(x));
    const sizing = new SyncScheduler();
    const sized = runFiber(chain, sizing);
    sizing.flush();
    const center = Math.round((2048 * probe) / sized.opCount);
    for (let length = center - 16; length <= center + 2; length++) {
      const ref = run(SubscriptionRef.make(0));
      let body: Eff<unknown, never> = succeed(0);
      for (let i = 0; i < length; i++) body = body.flatMap((x) => succeed(x));
      const seen: number[] = [];
      const scheduler = new StepScheduler();
      runFiberUnchecked(
        body
          .flatMap(() => ref.changes)
          .flatMap((stream) => stream.tap((n: number) => void seen.push(n)).drain()),
        scheduler,
      );
      scheduler.step();
      const setter = runFiberUnchecked(ref.set(1), new SyncScheduler());
      setter.scheduler.flush();
      scheduler.flush();
      setter.scheduler.flush();
      scheduler.flush();
      expect({ length, last: seen.at(-1) }).toEqual({ length, last: 1 });
    }
  });
});

describe("CircuitBreaker", () => {
  const setup = () => {
    const clock = new TestClock();
    const breaker = CircuitBreaker.make<string>({ failureThreshold: 1, resetTimeoutMs: 100 });
    const scheduler = new SyncScheduler();
    const start = (eff: Eff<unknown, unknown>) => {
      const fiber = runFiberUnchecked(
        provide(breaker.protect(eff as never), Clock, clock),
        scheduler,
      );
      scheduler.flush();
      return fiber;
    };
    return { clock, breaker, scheduler, start };
  };

  test("a success from before the trip does not close an open breaker", () => {
    const { breaker, scheduler, start } = setup();
    const slow = run(Deferred.make<void>());
    start(slow.await);
    start(fail("down"));
    run(slow.succeed(undefined));
    scheduler.flush();
    expect(run(breaker.state)).toBe("open");
  });

  test("a failure from before the trip does not restart the open timer", () => {
    const { clock, breaker, scheduler, start } = setup();
    const slow = run(Deferred.make<void, string>());
    start(slow.await);
    start(fail("down"));
    clock.advance(90);
    run(slow.fail("late"));
    scheduler.flush();
    clock.advance(10);
    expect(run(breaker.state)).toBe("half-open");
  });
});

describe("cache invalidation", () => {
  test("cached: invalidate during a load discards that load", async () => {
    const gate = run(Deferred.make<void>());
    let loads = 0;
    const value = cached(
      suspend(() => {
        const n = ++loads;
        return n === 1 ? gate.await.map(() => n) : succeed(n);
      }),
    );
    const first = runFiberUnchecked(value);
    await tick();
    run(value.invalidate);
    const second = runFiberUnchecked(value);
    await tick();
    run(gate.succeed(undefined));
    await tick();
    expect(first.result).toEqual({ ok: true, value: 1 });
    expect(second.result).toEqual({ ok: true, value: 2 });
    expect(run(value.current)).toBe(2);
  });

  test("cachedBy: invalidate and invalidateAll during a load discard that load", async () => {
    for (const all of [false, true]) {
      const gate = run(Deferred.make<void>());
      let loads = 0;
      const cache = cachedBy((_: string) =>
        suspend(() => {
          const n = ++loads;
          return n === 1 ? gate.await.map(() => n) : succeed(n);
        }),
      );
      runFiberUnchecked(cache.get("a"));
      await tick();
      run(all ? cache.invalidateAll : cache.invalidate("a"));
      run(gate.succeed(undefined));
      await tick();
      expect(await runUnchecked(cache.get("a"))).toBe(2);
    }
  });
});

describe("CacheStore", () => {
  const at =
    (clock: TestClock) =>
    <A>(eff: Eff<A, never>) =>
      run(provide(eff, Clock, clock));

  test("an entry is expired once its ttl has passed", () => {
    const clock = new TestClock();
    const store = CacheStore.memory<string, number>({ ttlMs: 10 });
    at(clock)(store.set("a", 1));
    clock.advance(10);
    expect(at(clock)(store.get("a"))).toBeUndefined();
    at(clock)(store.set("b", 1, 0));
    expect(at(clock)(store.has("b"))).toBe(false);
  });

  test("expired entries that are never read again are dropped", () => {
    const clock = new TestClock();
    const store = CacheStore.memory<number, number>({ ttlMs: 1 });
    for (let i = 0; i < 1000; i++) {
      at(clock)(store.set(i, i));
      clock.advance(5);
    }
    expect(at(clock)(store.size)).toBeLessThan(100);
  });
});

describe("RequestResolver", () => {
  test("a load that throws fails its callers", async () => {
    const resolver = RequestResolver.make<number, number, never>({
      load: () => {
        throw new Error("boom");
      },
    });
    const fiber = runFiberUnchecked(resolver.get(1));
    expect(await settle(fiber)).toBe("done");
    expect(fiber.result?.ok).toBe(false);
  });
});

describe("RateLimiter", () => {
  const withTime = (time: { now: number }) => {
    const clock: Clock = { now: () => time.now, sleep: () => succeed(undefined) };
    return <A, S>(eff: Eff<A, S>) => run(provide(eff, Clock, clock));
  };

  test("token bucket survives the wall clock moving backwards", () => {
    const time = { now: 100_000 };
    const at = withTime(time);
    const limiter = at(RateLimiter.tokenBucket({ limit: 2, windowMs: 100 }));
    at(limiter.tryAcquire);
    time.now -= 60_000;
    expect(at(limiter.tryAcquire)).toBe(true);
  });

  test("fixed window reports a full limit as reset now", () => {
    const time = { now: 0 };
    const at = withTime(time);
    const limiter = at(RateLimiter.fixedWindow({ limit: 1, windowMs: 100 }));
    expect(at(limiter.resetAt)).toBe(0);
    at(limiter.tryAcquire);
    time.now = 500;
    expect(at(limiter.resetAt)).toBe(500);
  });
});

describe("retry", () => {
  test("retryWith does not retry an interrupted join", async () => {
    let attempts = 0;
    const eff = suspend(() => {
      attempts++;
      return Deferred.make<void>().flatMap((never) =>
        never.await.fork().flatMap((fiber) => interrupt(fiber).flatMap(() => join(fiber))),
      );
    });
    await settle(runFiberUnchecked(retryWith(eff, Schedule.recurs(3))));
    expect(attempts).toBe(1);
  });
});

describe("Cron", () => {
  test("untilNext does not wake before the matching time", async () => {
    let now = 0;
    const clock: Clock = {
      now: () => now,
      sleep: (ms) =>
        sync(() => {
          now += Math.max(1, ms - 1);
        }),
    };
    await runUnchecked(provide(Cron.parse("* * * * *", { utc: true }).untilNext, Clock, clock));
    expect(now).toBe(60_000);
  });

  test("Schedule.cron does not repeat a time when the timer fires early", () => {
    const schedule = Schedule.cron("* * * * *", { utc: true });
    const first = schedule.step(undefined, schedule.initial, 0);
    if (first._tag !== "Continue") throw new Error("expected Continue");
    expect(schedule.step(undefined, first.state, 59_999)).toMatchObject({ output: 120_000 });
  });

  test("a range with more than two ends is rejected", () => {
    expect(() => Cron.parse("1-5-7 * * * *")).toThrow(SyntaxError);
  });
});

describe("Actor", () => {
  test("an ask being handled when the scope ends is failed", async () => {
    const never = run(Deferred.make<void>());
    let asker: Fiber<unknown> | undefined;
    await runUnchecked(
      Actor.make({ initial: 0, receive: (n: number, _: () => void) => never.await.map(() => n) })
        .flatMap((actor) =>
          sync(() => {
            asker = runFiberUnchecked(actor.ask((reply) => () => void reply));
          }).flatMap(() => Clock.get.flatMap((clock) => clock.sleep(5))),
        )
        .scoped() as never,
    );
    expect(await settle(asker!)).toBe("done");
  });

  test("an idle sweep does not stop an entity that is still handling a message", async () => {
    const clock = new TestClock();
    const gate = run(Deferred.make<void>());
    const scheduler = new SyncScheduler();
    const holder = run(Deferred.make<void>());
    let handled = 0;
    let count = -1;
    const fiber = runFiberUnchecked(
      provide(
        Entities.make({
          idleMs: 100,
          behavior: () => ({
            initial: 0,
            receive: (n: number, _: string) => gate.await.map(() => (handled++, n)),
          }),
        }).flatMap((entities) =>
          entities
            .tell("a", "one")
            .flatMap(() => entities.tell("a", "two"))
            .flatMap(() => holder.await)
            .flatMap(() => entities.count)
            .map((n) => void (count = n)),
        ),
        Clock,
        clock,
      ).scoped(),
      scheduler,
    );
    scheduler.flush();
    for (let i = 0; i < 6; i++) {
      clock.advance(50);
      scheduler.flush();
    }
    run(gate.succeed(undefined));
    scheduler.flush();
    run(holder.succeed(undefined));
    scheduler.flush();
    expect(fiber.status).toBe("done");
    expect({ handled, count }).toEqual({ handled: 2, count: 1 });
  });

  test("an ask is answered or failed whenever the scope ends", async () => {
    for (let turns = 0; turns < 12; turns++) {
      let asker: Fiber<unknown> | undefined;
      await runUnchecked(
        Actor.make({
          initial: 0,
          receive: (n: number, reply: () => Eff<void, never>) => reply().map(() => n),
        })
          .flatMap((actor) => {
            let body: Eff<unknown, unknown> = sync(() => {
              asker = runFiberUnchecked(actor.ask((reply) => () => reply(undefined)));
            });
            for (let i = 0; i < turns; i++) body = body.flatMap(() => yieldNow);
            return body;
          })
          .scoped(),
      );
      expect({ turns, status: await settle(asker!) }).toEqual({ turns, status: "done" });
    }
  });

  test("a receive that throws fails the ask", async () => {
    const fiber = runFiberUnchecked(
      Actor.make({
        initial: 0,
        receive: (_: number, _message: () => void): Eff<number, never> => {
          throw new Error("boom");
        },
      })
        .flatMap((actor) => actor.ask((reply) => () => void reply))
        .scoped(),
    );
    expect(await settle(fiber)).toBe("done");
  });

  test("an entity stopped by a defect is replaced on the next message", async () => {
    const result = await runUnchecked(
      Entities.make({
        behavior: () => ({
          initial: 0,
          receive: (
            n: number,
            message: { boom?: boolean; reply: (v: number) => Eff<void, never> },
          ) => {
            if (message.boom) throw new Error("boom");
            return message.reply(n + 1).map(() => n + 1);
          },
        }),
      })
        .flatMap((entities) =>
          entities
            .ask("a", (reply) => ({ boom: true, reply }))
            .either()
            .flatMap(() => entities.ask("a", (reply) => ({ reply }))),
        )
        .scoped() as never,
    );
    expect(result).toBe(1 as never);
  });

  test("entities cannot be started after their scope ended", async () => {
    let started = 0;
    const entities = await runUnchecked(
      Entities.make({
        behavior: () => {
          started++;
          return { initial: 0, receive: (n: number, _: string) => succeed(n) };
        },
      }).scoped(),
    );
    const fiber = runFiberUnchecked(entities.tell("a", "late"));
    expect(await settle(fiber)).toBe("done");
    expect(fiber.result?.ok).toBe(false);
    expect(started).toBe(0);
  });
});

describe("WorkerPool", () => {
  test("an argument that cannot be posted fails its task and frees the worker", async () => {
    const pool = await runUnchecked(WorkerPool.make(1, { tasksPerWorker: 1 }));
    const bad = runFiberUnchecked(
      pool.execute(
        (x: unknown) => x,
        () => 1,
      ),
    );
    await settle(bad);
    const good = await Promise.race([
      runUnchecked(pool.execute((x: number) => x + 1, 1)),
      new Promise((resolve) => setTimeout(() => resolve("stuck"), 1000)),
    ]);
    await runUnchecked(pool.shutdown());
    expect(bad.result).toMatchObject({ ok: false, cause: { _tag: "Fail" } });
    expect(good).toBe(2);
  });
});
