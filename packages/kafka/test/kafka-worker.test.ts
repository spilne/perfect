import { expect, test } from "bun:test";
import { Retry, fail, run, runExit, sync } from "@spilne/perfect-core";
import {
  kafkaConfig,
  KafkaError,
  KafkaOffset,
  PartitionId,
  TopicName,
  type KafkaWorkerHealth,
  type KafkaClient,
  type KafkaConsumer,
} from "../src";

const topic = TopicName("orders");
const transient = Object.assign(new Error("connection reset"), { code: "ECONNRESET" });
function setup(
  failures: number,
  options: {
    startupFailure?: Error;
    failCommit?: boolean;
    firstCommitError?: Error;
    live?: boolean;
    closeFailure?: Error;
  } = {},
) {
  const restartSettings: (boolean | undefined)[] = [];
  const events: string[] = [];
  const disconnected = Promise.withResolvers<void>();
  const kafka: KafkaClient = {
    admin() {
      throw new Error("monitoring disabled");
    },
    producer() {
      throw new Error("consumer only");
    },
    consumer(config): KafkaConsumer {
      restartSettings.push(config.restartOnCrash);
      return {
        async connect() {
          events.push("open");
          if (failures-- > 0) throw options.startupFailure ?? transient;
        },
        async disconnect() {
          events.push("close");
          disconnected.resolve();
          if (options.closeFailure && events.length === 2) throw options.closeFailure;
        },
        async subscribe(params) {
          expect(params.fromBeginning).toBe(true);
        },
        async commitOffsets(rows) {
          events.push("commit " + rows[0]!.offset);
          if (options.firstCommitError && restartSettings.length === 1)
            throw options.firstCommitError;
          if (options.failCommit) throw transient;
        },
        async *stream() {
          yield {
            topic,
            partition: PartitionId(0),
            message: { key: null, value: '{"id":42}', offset: KafkaOffset("5"), timestamp: "0" },
          };
          if (options.live || options.firstCommitError) await disconnected.promise;
        },
      };
    },
  };
  return {
    events,
    restartSettings,
    worker: kafkaConfig<{ id: number }>()
      .client(kafka)
      .topic(topic)
      .group("billing")
      .worker({
        concurrency: 2,
        onMissingOffset: "earliest",
        commitIntervalMs: options.firstCommitError ? 5 : undefined,
      }),
  };
}

test("recovery closes the failed consumer before a new attempt and only commits successful work", async () => {
  const { events, worker, restartSettings } = setup(1);
  const job = worker
    .recover({
      times: 2,
      initialDelayMs: 1,
      onRetry: ({ attempt }) => {
        events.push("retry " + attempt);
      },
    })
    .handle(({ id }, { partition }) =>
      sync(() => {
        events.push(id + " @ " + partition);
      }),
    );
  await run(job.orDie());
  expect(restartSettings).toEqual([false, false]);
  expect(events).toEqual(["open", "close", "retry 1", "open", "42 @ 0", "commit 6", "close"]);
});

test("recovery stops at its retry budget", async () => {
  const { events, worker } = setup(10);
  const result = await runExit(
    worker.recover({ times: 2, initialDelayMs: 1 }).handle(() => sync(() => {})),
  );
  expect(result._tag).toBe("Failure");
  expect(events).toEqual(["open", "close", "open", "close", "open", "close"]);
});

test("a Kafka failure returned by the handler is not a subscription restart", async () => {
  const { events, worker } = setup(0);
  const result = await runExit(
    worker.recover({ initialDelayMs: 1 }).handle(() =>
      fail(
        new KafkaError({
          topic,
          operation: "topic.subscribe",
          cause: transient,
        }),
      ),
    ),
  );
  expect(result._tag).toBe("Failure");
  expect(events).toEqual(["open", "close"]);
});

test("a short-lived worker reports the shutdown commit before its first sampling interval", async () => {
  const { worker, events } = setup(0);
  const samples: KafkaWorkerHealth[] = [];
  const job = worker
    .monitor({
      intervalMs: 60000,
      onSample(sample) {
        samples.push(sample);
      },
    })
    .handle((order) => sync(() => order.id));
  await run(job.orDie());
  expect(events).toEqual(["open", "commit 6", "close"]);
  expect(samples).toHaveLength(1);
  expect(samples[0]).toMatchObject({
    closed: true,
    handled: 1,
    handlerFailures: 0,
    inFlight: 0,
    ackFailures: 0,
    commits: 1,
    commitFailures: 0,
    partitions: [],
  });
  expect(typeof samples[0]?.lastCommitMs).toBe("number");
});

test("draining waits for the in-flight write before the last offset flush", async () => {
  const { events, worker } = setup(0);
  const stop = new AbortController();
  const result = await runExit(
    worker.drainOn(stop.signal, 1000).handle(() =>
      sync(() => {
        stop.abort();
        events.push("written");
      }),
    ),
  );
  expect(result._tag).toBe("Success");
  expect(events).toEqual(["open", "written", "commit 6", "close"]);
});

test("drain reports a failed final offset flush", async () => {
  const { worker, events } = setup(0, { failCommit: true, live: true });
  const samples: KafkaWorkerHealth[] = [];
  const monitored = worker.monitor({
    onSample: (sample) => {
      samples.push(sample);
    },
  });
  const stop = new AbortController();
  const handle = monitored
    .parallel(2)
    .drainWithin("1s")
    .handle(() => sync(() => stop.abort()))
    .start({ signal: stop.signal });
  const result = await handle.exit;
  expect(handle.state).toBe("failed");
  expect(events).toEqual(["open", "commit 6", "close"]);
  expect(samples.at(-1)?.recentEvents.at(-1)).toMatchObject({
    kind: "commit-failed",
    partitions: [0],
    code: "ECONNRESET",
  });
  expect(result._tag).toBe("Failure");
});

test("retrying one delivery keeps the consumer and commits once after success", async () => {
  const { worker, events } = setup(0);
  let attempts = 0;
  const app = worker
    .parallel(3)
    .retry(Retry.recurs(1))
    .timeout("2s")
    .drainWithin("1s")
    .handle(({ id }) => {
      events.push("save " + id);
      return attempts++ === 0 ? fail("busy") : sync(() => {});
    });
  await app.orDie().run();
  expect(events).toEqual(["open", "save 42", "save 42", "commit 6", "close"]);
});

test("the lifecycle handle retains final broker and delivery counters", async () => {
  const { worker } = setup(0);
  const handle = worker
    .monitor({ onSample: () => {} })
    .drainWithin("1s")
    .handle(({ id }) => sync(() => id))
    .start();
  await handle.exit;
  expect(handle.health()).toEqual({ state: "succeeded", status: "stopped" });
  expect(handle.metrics()).toMatchObject({ kind: "worker", closed: true, commits: 1, handled: 1 });
});

test("recovery checks both the original fault and the failed unsubscribe", async () => {
  for (const error of [transient, new Error("invalid credentials")]) {
    const { worker, events } = setup(1, { closeFailure: error });
    const result = await runExit(
      worker.recover({ times: 1, initialDelayMs: 1 }).handle(() => sync(() => {})),
    );
    expect(result._tag).toBe(error === transient ? "Success" : "Failure");
    expect(events.filter((e) => e === "open")).toHaveLength(error === transient ? 2 : 1);
  }
});

test("retry exhausted driver operations only when their underlying faults are transient", async () => {
  const aggregate = (...errors: Error[]) =>
    Object.assign(new AggregateError(errors, "fetch failed"), { code: "PLT_KFK_MULTIPLE" });
  const timeout = Object.assign(new Error("request timed out"), { canRetry: true });
  const userError = (message: string) =>
    Object.assign(new Error(message), { code: "PLT_KFK_USER", canRetry: false });
  const response = (...errors: Error[]) =>
    Object.assign(new AggregateError(errors, "fetch response"), { code: "PLT_KFK_RESPONSE" });
  const fenced = Object.assign(new Error("stale leader epoch"), {
    code: "PLT_KFK_PROTOCOL",
    apiId: "FENCED_LEADER_EPOCH",
    canRetry: true,
  });
  const missingBroker = userError("Cannot find broker with node id 2");
  for (const [startupFailure, retry] of [
    [aggregate(response(fenced, fenced), timeout, missingBroker), true],
    [response(fenced, userError("unauthorized")), false],
    [response(), false],
    [aggregate(timeout, missingBroker), true],
    [aggregate(missingBroker, userError("Invalid group")), false],
    [new Error(missingBroker.message), false],
    [aggregate(timeout, aggregate(timeout)), true],
    [aggregate(timeout, new Error("unauthorized")), false],
    [aggregate(), false],
    [new Error("Broker not connected"), true],
    [new Error("Invalid metadata"), false],
  ] as const) {
    const { worker } = setup(1, { startupFailure });
    const result = await runExit(
      worker.recover({ times: 1, initialDelayMs: 1 }).handle(() => sync(() => {})),
    );
    expect(result._tag).toBe(retry ? "Success" : "Failure");
  }
});

test("a fenced periodic commit replays on a new consumer only", async () => {
  const firstCommitError = Object.assign(new Error("illegal generation"), {
    type: "ILLEGAL_GENERATION",
    code: 22,
    retriable: false,
  });
  const { worker, events } = setup(0, { firstCommitError });
  const result = await worker
    .recover({ times: 1, initialDelayMs: 1, onRetry: ({ error }) => events.push(error.operation) })
    .handle(({ id }) => sync(() => events.push("save " + id)))
    .runExit({ signal: AbortSignal.timeout(3000) });
  expect(result._tag).toBe("Success");
  expect(events).toEqual([
    "open",
    "save 42",
    "commit 6",
    "close",
    "topic.commit.fenced",
    "open",
    "save 42",
    "commit 6",
    "close",
  ]);
});

test("a fenced final commit is observable and never restarts a draining app", async () => {
  const rejected = Object.assign(new Error("generation changed"), {
    code: "PLT_KFK_PROTOCOL",
    apiId: "ILLEGAL_GENERATION",
    canRetry: false,
  });
  const firstCommitError = Object.assign(new AggregateError([rejected]), {
    code: "PLT_KFK_RESPONSE",
  });
  const { worker, events } = setup(0, { firstCommitError });
  const stop = new AbortController();
  const samples: KafkaWorkerHealth[] = [];
  const app = worker
    .monitor({
      onSample(sample) {
        samples.push(sample);
      },
    })
    .recover({ times: 1, initialDelayMs: 1 })
    .drainWithin("1s")
    .handle(() => sync(() => stop.abort()));
  const exit = await app.start({ signal: stop.signal }).exit;
  expect(exit).toMatchObject({
    _tag: "Failure",
    cause: { _tag: "Fail", error: { operation: "topic.commit.fenced", cause: firstCommitError } },
  });
  expect(events).toEqual(["open", "commit 6", "close"]);
  expect(samples.at(-1)).toMatchObject({ closed: true, commits: 0, commitFailures: 1 });
  expect(samples.at(-1)?.recentEvents.at(-1)?.kind).toBe("lost");
});

test("monitoring and recovery on one branch leave the shared worker unchanged", async () => {
  const { worker, restartSettings } = setup(0);
  const samples: KafkaWorkerHealth[] = [];
  const tracked = worker
    .monitor({
      onSample: (sample) => {
        samples.push(sample);
      },
    })
    .recover();
  await worker
    .handle(() => sync(() => {}))
    .orDie()
    .run();
  expect(samples).toHaveLength(0);
  await tracked
    .parallel(2)
    .handle(() => sync(() => {}))
    .orDie()
    .run();
  expect(samples).toHaveLength(1);
  expect(restartSettings).toEqual([undefined, false]);
  expect(() => worker.drainOn(new AbortController().signal, 0)).toThrow(/drainOn/);
});
