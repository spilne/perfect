// Type-check consumer code against the published declarations.
import { service, succeed, fail, Retry, type Eff, type Throws } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import type { KafkaTopic, KafkaError } from "@spilne/perfect-kafka";
import type { PgQueue, PostgresError } from "@spilne/perfect-postgres";
import { StreamTopology, type BuiltTopology } from "@spilne/perfect-topology";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type Check<T extends true> = T;
interface Order {
  id: string;
  amount: number;
}
const Tax = service<{ rate: number }>()("Tax");
const total = Tax.get.map((tax) => tax.rate * 10).provide(Tax, { rate: 1.2 });
type _Total = Check<Equal<typeof total, Eff<number, never>>>;
// @ts-expect-error the service is still required
Tax.get.run();
const lookup = (id: string) => (id ? succeed(id) : fail({ _tag: "Missing" as const, id }));
const retried = lookup("1").retry(Retry.exponential(100).limit(2));
type _Lookup = Check<Equal<typeof retried, Eff<string, Throws<{ _tag: "Missing"; id: string }>>>>;
const recovered = retried.catchTag("Missing", (e) => succeed(e.id));
type _Recovered = Check<Equal<typeof recovered, Eff<string, never>>>;
declare const orders: KafkaTopic<Order>;
declare const jobs: PgQueue<Order>;
const enqueue = jobs.publish({ id: "1", amount: 99 });
type _Enqueue = Check<Equal<typeof enqueue, Eff<void, Throws<PostgresError>>>>;
const sent = orders.publish({ id: "1", amount: 99 }, { key: "1" });
type _Sent = Check<Equal<typeof sent, Eff<void, Throws<KafkaError>>>>;
// @ts-expect-error a partial record is unsafe
orders.publish({ id: "1" });
const ids = Stream.fromArray([{ id: "a", amount: 2 }])
  .map((order) => order.id)
  .toArray();
type _Ids = Check<Equal<typeof ids, Eff<string[], never>>>;
const graph = StreamTopology.source(orders)
  .keyBy((order) => order.id)
  .tumbling(1000)
  .count()
  .map((row) => ({ id: row.key, amount: row.count }))
  .to(jobs);
type _Graph = Check<Equal<typeof graph, BuiltTopology>>;

type Core = typeof import("@spilne/perfect-core");
type _CanonicalExports = Check<
  Equal<
    Extract<
      keyof Core,
      "RetryPolicy" | "raceAll" | "raceFirst" | "fromPromise" | "QueueShutdown" | "BunScheduler"
    >,
    never
  >
>;
type _CanonicalStream = Check<Equal<Extract<keyof typeof Stream, "repeatWith">, never>>;
type _CanonicalRetry = Check<Equal<Extract<keyof Retry, "withMaxRetries">, never>>;
