// Check the emitted declarations because TypeScript erases private field types.
import {
  kafkaConfig,
  type KafkaClient,
  type KafkaError,
  type KafkaEnvelope,
} from "../packages/kafka/dist/types/index.js";
import {
  eff,
  succeed,
  runSafe,
  Retry,
  type Eff,
  type Exit,
  type Needs,
  type Throws,
  type Stream,
} from "../packages/core/dist/types/index.js";
import {
  AdaptiveConcurrency,
  type DrainTimeout,
  type HandlerTimeout,
} from "../packages/core/dist/types/connect/index.js";

declare const client: KafkaClient;
const typed = kafkaConfig<{ id: number }>({ client, topic: "orders", group: "workers" }).build();
typed.publish({ id: 1 });
// @ts-expect-error an explicit payload type also applies to schema-free object configuration
typed.publish({ id: "1" });
const partial = kafkaConfig<string>().topic("orders").client(client);
// @ts-expect-error a missing consumer group must prevent execution
partial.worker();
partial.group("workers").onMissingOffset("earliest").worker();
// @ts-expect-error choosing a fallback leaves the required group unset
partial.onMissingOffset("latest").build();
// @ts-expect-error replay positions cannot serve as missing-offset defaults
partial.onMissingOffset("beginning");

const orders = kafkaConfig({
  client,
  topic: "orders",
  group: "workers",
  schema: { safeParse: (value) => ({ success: true, data: String(value) }) },
}).build();
orders.publish("order");
// @ts-expect-error schema output constrains the publisher
orders.publish(123);
// @ts-expect-error a replay must name its consumer group
orders.replayFrom({ offset: { type: "earliest" } });

declare const save: (order: string) => Eff<number, Throws<"offline">>;
const limit = new AdaptiveConcurrency({ min: 1, max: 4, targetMs: 100 });
const bounded = limit.wrap(save);
const saved: Eff<number, Throws<"offline">> = bounded("order");
// @ts-expect-error wrapping a handler preserves its argument type
bounded(1);
// @ts-expect-error the typed write failure must still be handled
saved.run();
orders.worker({ commitIntervalMs: 1000 }).handle(bounded);

const plan = orders.worker().parallel(8).retry(Retry.exponential("100ms").limit(3)).timeout("3s");
const app = plan.drainWithin("15s").handle(save);
app.start().stop();
app.runExit();
// @ts-expect-error typed delivery, timeout and transport failures must be handled
app.run();
declare const needsDb: (order: string) => Eff<void, Needs<{ write(): void }, "Db">>;
// @ts-expect-error the worker application still needs Db
plan.drainWithin("5s").handle(needsDb).start();

const _result: Promise<Exit<"offline" | KafkaError | DrainTimeout | HandlerTimeout, void>> =
  app.start().exit;
// @ts-expect-error a failed save is still a possible exit
const _missingSaveFailure: Promise<Exit<KafkaError | DrainTimeout | HandlerTimeout, void>> =
  app.runExit();

// @ts-expect-error unknown error tags cannot silently miss their handler
app.catchTag("HandlerTimout", () => save("order"));

const records: Stream<KafkaEnvelope<string>, Throws<KafkaError>> = orders.records();
const partitions: Stream<
  Stream<KafkaEnvelope<string>>,
  Throws<KafkaError>
> = orders.partitionedRecords();
const joined = partitions
  .map((lane) => lane.evalMap((record) => save(record.value).flatMap(() => record.ack())))
  .parJoinUnbounded();
const _processed: Eff<void, Throws<KafkaError> | Throws<"offline">> = joined.drain();
// @ts-expect-error joining partitions must preserve handler failures
const _missingFailure: Eff<void, Throws<KafkaError>> = joined.drain();
// @ts-expect-error mapping to a value discards the delivery's acknowledgement
records.map((item) => item.value).evalMap((value) => value.ack());

declare const review: { publish(value: string): Eff<void, Throws<"review-down">> };
const recovered = plan.deadLetter(review).drainWithin("5s").handle(save);
const _recoveredExit: Promise<Exit<KafkaError | DrainTimeout | "review-down", void>> =
  recovered.runExit();
// @ts-expect-error failed publication still fails the worker
const _missingReview: Promise<Exit<KafkaError | DrainTimeout, void>> = recovered.runExit();
// @ts-expect-error handling failures does not supply services
plan.deadLetter(review).drainWithin("5s").handle(needsDb).start();

const checkout = eff(function* () {
  const customer = yield* succeed({ email: "checkout@example.com" });
  yield* save(customer.email);
  return customer.email;
});
const _safe: Promise<{ data: string; error: null } | { data: null; error: "offline" }> =
  runSafe(checkout);
// @ts-expect-error runSafe must report the actual failure
const _wrongSafe: Promise<{ data: string; error: null }> = runSafe(checkout);
