import { describe, test, expect } from "bun:test";
import {
  Cause,
  Config,
  Exit,
  FiberDiagnostics,
  Log,
  RealFileSystem,
  TestConfigProvider,
  ConfigProvider,
  TestLogger,
  Logger,
  createGracefulShutdown,
  die,
  eff,
  ensuring,
  fail,
  raceSuccess,
  run,
  runExit,
  runSync,
  service,
  sleep,
  sync,
  tryPromise,
  acquireRelease,
  scoped,
  type Eff,
  type Throws,
} from "../src";

class Boom {
  readonly _tag = "Boom";
}
class Other {
  readonly _tag = "Other";
}

const failThenDie = ensuring(fail(new Boom()), die("cleanup")) as Eff<never, Throws<Boom | Other>>;

async function causeOf(effect: Eff<unknown, unknown>): Promise<string> {
  const exit = await runExit(effect);
  return exit._tag === "Failure" ? Cause.pretty(exit.cause) : "success";
}

describe("generator: cleanup that swallows its own failure", () => {
  test("rethrowing the first error keeps it typed", async () => {
    const program = eff(function* () {
      try {
        yield* fail("first");
      } catch (e) {
        try {
          yield* fail("second");
        } catch {
          // ignored
        }
        throw e;
      }
    });
    const exit = await runExit(program);
    expect(exit).toEqual(Exit.fail("first"));
  });
});

describe("handlers that do not handle an error keep the whole cause", () => {
  const original = '(Fail({"_tag":"Boom"}) ; Die(cleanup))';

  test("catchTag with another tag", async () => {
    expect(await causeOf(failThenDie.catchTag("Other", () => sync(() => 1)))).toBe(original);
  });

  test("catchTags without the tag", async () => {
    expect(await causeOf(failThenDie.catchTags({ Other: () => sync(() => 1) }))).toBe(original);
  });

  test("catchSome returning undefined", async () => {
    expect(await causeOf(failThenDie.catchSome(() => undefined))).toBe(original);
  });

  test("tapError", async () => {
    expect(await causeOf(failThenDie.tapError(() => sync(() => 1)))).toBe(original);
  });

  test("mapError replaces only the typed error", async () => {
    expect(await causeOf(failThenDie.mapError(() => "mapped"))).toBe(
      "(Fail(mapped) ; Die(cleanup))",
    );
  });
});

describe("causes with very many leaves", () => {
  test("can be inspected without overflowing the stack", async () => {
    const exit = await runExit(raceSuccess(Array.from({ length: 200_000 }, () => fail(1))));
    if (exit._tag !== "Failure") throw new Error("expected failure");
    const { cause } = exit;
    expect(Cause.failures(cause)).toHaveLength(200_000);
    expect(Cause.hasInterrupt(cause)).toBe(false);
    expect(Cause.squash(cause)).toBe(1);
    expect(Cause.firstDie(cause)).toBeNull();
    expect(Cause.stripInterrupts(cause)).not.toBeNull();
    expect(Cause.pretty(cause).startsWith("(")).toBe(true);
    expect(Exit.mapError(exit, (n) => n)._tag).toBe("Failure");
  });
});

describe("sleep", () => {
  test("longer than the timer limit does not fire early", async () => {
    const controller = new AbortController();
    let woke = false;
    const done = runExit(
      sleep("30d").map(() => {
        woke = true;
      }),
      { signal: controller.signal },
    );
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(woke).toBe(false);
    controller.abort();
    await done;
  });
});

describe("tryPromise", () => {
  const thrower = () => {
    throw new Error("mapper");
  };

  test("a throwing onReject is a defect, not a hang", async () => {
    const exit = await runExit(tryPromise(() => Promise.reject("x"), thrower).map((v) => v));
    expect(exit._tag === "Failure" && Cause.hasDie(exit.cause)).toBe(true);
  }, 500);

  test("also when the promise takes a signal", async () => {
    const exit = await runExit(tryPromise((_signal) => Promise.reject("x"), thrower));
    expect(exit._tag === "Failure" && Cause.hasDie(exit.cause)).toBe(true);
  }, 500);
});

describe("an already aborted signal", () => {
  test("does not leave the fiber tracked as live", async () => {
    using diagnostics = FiberDiagnostics.start();
    await runExit(
      sync(() => 1),
      { signal: AbortSignal.abort() },
    );
    expect(diagnostics.snapshot()).toEqual([]);
  });
});

describe("runSync on an effect that suspends", () => {
  test("interrupts it, so resources are released and nothing runs later", async () => {
    const events: string[] = [];
    const program = scoped(
      acquireRelease(
        sync(() => events.push("acquire")),
        () => sync(() => events.push("release")),
      ).flatMap(() => sleep(5).map(() => events.push("after"))),
    );
    expect(() => runSync(program)).toThrow("did not complete synchronously");
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(events).toEqual(["acquire", "release"]);
  });
});

describe("release runs with the services of its acquire", () => {
  const Db = service<{ close: () => void }>()("review/Db");

  test("when provided inside the scope", async () => {
    let closed = 0;
    const resource = acquireRelease(
      sync(() => 1),
      () => Db.get.map((db) => db.close()),
    );
    await run(scoped(resource.provide(Db, { close: () => closed++ })));
    expect(closed).toBe(1);
  });

  test("without a scope", async () => {
    let closed = 0;
    const resource = acquireRelease(
      sync(() => 1),
      () => Db.get.map((db) => db.close()),
    );
    await run(resource.provide(Db, { close: () => closed++ }));
    expect(closed).toBe(1);
  });

  test("including log annotations", async () => {
    const logger = new TestLogger();
    const resource = acquireRelease(
      sync(() => 1),
      () => Log.info("release"),
    );
    await run(scoped(Log.annotated(resource, { request: "r1" })).provide(Logger, logger));
    expect(logger.entries[0]!.annotations).toEqual({ request: "r1" });
  });
});

describe("Config", () => {
  const provider = new TestConfigProvider({ BLANK: "   " });

  test("a blank number is invalid, not 0", async () => {
    const exit = await runExit(Config.number("BLANK").provide(ConfigProvider, provider));
    expect(exit._tag).toBe("Failure");
  });

  test("an undefined default does not make a Secret of undefined", async () => {
    const exit = await runExit(
      Config.secret("MISSING", { default: undefined }).provide(ConfigProvider, provider),
    );
    expect(exit._tag).toBe("Failure");
  });

  test("an undefined default does not succeed with undefined", async () => {
    const exit = await runExit(
      Config.string("MISSING", { default: undefined }).provide(ConfigProvider, provider),
    );
    expect(exit._tag).toBe("Failure");
  });
});

describe("GracefulShutdown", () => {
  test("a teardown registered during shutdown runs and is awaited", async () => {
    const shutdown = createGracefulShutdown();
    const closed: string[] = [];
    shutdown.onShutdown(async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      shutdown.onShutdown(async () => {
        await new Promise((resolve) => setTimeout(resolve, 5));
        closed.push("late");
      });
    });
    shutdown.signal.addEventListener("abort", () => {
      shutdown.onShutdown(async () => {
        closed.push("on-abort");
      });
    });
    await shutdown.run();
    expect(closed.sort()).toEqual(["late", "on-abort"]);
  });

  test("a teardown registered after shutdown runs at once", async () => {
    const shutdown = createGracefulShutdown();
    await shutdown.run();
    let closed = false;
    shutdown.onShutdown(async () => {
      closed = true;
    });
    await Promise.resolve();
    await Promise.resolve();
    expect(closed).toBe(true);
  });
});

describe("RealFileSystem.watch", () => {
  test("ends the stream when the watcher cannot start", async () => {
    const events = await new RealFileSystem().watch("/nonexistent/review-watch").toArray().run();
    expect([...events]).toEqual([]);
  }, 1000);
});
