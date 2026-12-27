// Only application dependencies omitted by the short guide fragments belong here.
import type { Eff, Throws, PropertyFailure } from "@spilne/perfect-core";
import type { Stream, SchemaParser } from "@spilne/perfect-core/stream";
import type { PartitionedStateBackend } from "@spilne/perfect-core/connect";
import type { KafkaTopic, KafkaClient, KafkaRecordMetadata } from "@spilne/perfect-kafka";
import type { RedisClient } from "@spilne/perfect-redis";
import type { DrizzleDb, PgQueue, PgTransactor } from "@spilne/perfect-postgres";
import type {
  BuiltTopology,
  DeadLetter,
  KeyedTopology,
  ProcessSpec,
} from "@spilne/perfect-topology";
import type { Address, BinaryCodec } from "@spilne/perfect-net";

export declare const request: Request;
export declare const stop: AbortController;
export declare const id: string;
export declare function buildReport(id: string): Eff<string, never>;
export interface User {
  name: string;
}
export interface NotFound {
  _tag: "NotFound";
}
export declare const input: string;
export declare function parseId(input: string): Eff<number, never>;
export declare function findUser(id: number): Eff<User, Throws<NotFound>>;
export declare function openDb(): { query: (sql: string) => string };
export declare const program: Eff<void, never>;
export declare const taskA: Eff<number, never>;
export declare const taskB: Eff<number, never>;
export declare const releaseA: Eff<void, never>;
export declare const releaseB: Eff<void, never>;
export declare const slots: number[];
export declare const waitForPermit: Eff<number, never>;
export declare const releasePermit: Eff<void, never>;
export declare const criticalCleanup: Eff<void, never>;
export type Report = Uint8Array;
export declare const address: Address;
export declare const codec: BinaryCodec<Report>;
export declare const openA: Eff<string, never>;
export declare const openB: Eff<number, never>;
export declare const openC: Eff<User, never>;
export declare function closeA(a: string): Eff<void, never>;
export declare function closeB(b: number): Eff<void, never>;
export declare function closeC(c: User): Eff<void, never>;
export declare const openDatabase: Eff<{ query(sql: string): Promise<void> }, never>;
export declare const path: string;
export declare const fs: typeof import("node:fs/promises");
export declare function toError(error: unknown): Error;
export declare const checkJobStatus: Eff<"done" | "waiting", never>;
export declare const registrations: Stream<{ everyMs: number; id: string }, never>;
export type Message = { sessionId: string; logout: boolean };
export declare const events: KafkaTopic<Message>;
export declare const csvText: Stream<string, never>;
export declare const kafkaTopic: KafkaTopic<string>;
export declare function writeAnalytics(values: Iterable<Message>): Eff<void, never>;
export declare function writeArchive(values: Iterable<Message>): Eff<void, never>;
export declare function isAnomaly(value: Message): boolean;
export declare function sendAlert(value: Message): Eff<void, never>;
export declare function enrich(value: Message): Eff<Message, never>;
export declare function subscribe(cb: (message: Message) => Promise<void>): () => void;
export declare const check: Eff<void, Throws<PropertyFailure<number>>>;
export declare const myEff: Eff<number, never>;
export declare const redis: RedisClient;
export declare const opts: Parameters<typeof import("@spilne/perfect-http").httpStream>[0];
export interface Order {
  id: string;
  total: number;
  eventId: string;
}
export declare const orders: KafkaTopic<Order>;
export declare const audit: KafkaTopic<Order>;
export declare const review: KafkaTopic<Order>;
export declare const orderTopic: KafkaTopic<Order>;
export declare const failedOrders: KafkaTopic<{ order: Order; reason: string }>;
export declare const jobs: PgQueue<Order>;
export declare const source: KafkaTopic<Order>;
export declare function saveOrder(value: Order): Eff<void, Throws<Error>>;
export declare function saveOrderAsync(
  value: Order,
  params: { idempotencyKey: string },
): Promise<void>;
export declare function handle(value: Order): Eff<void, never>;
export declare function persistOrder(
  value: Order,
  metadata: KafkaRecordMetadata,
): Eff<void, Throws<Error>>;
export declare const OrderSchema: SchemaParser<Order>;
export declare const db: DrizzleDb;
export declare function saveOrderIn(
  pg: ReturnType<typeof PgTransactor.make<"pg">>,
  order: Order,
): Eff<void, import("@spilne/perfect-core").Tx<"pg", import("@spilne/perfect-postgres").PgTx>>;
export declare const clicks: KafkaTopic<{ userId: string; occurredAt: string }>;
export declare const readings: KafkaTopic<{ sensorId: string; temperature: number }>;
export declare const output: KafkaTopic<{ sensorId: string; average: number }>;
export declare const counts: KafkaTopic<number>;
export declare const topology: BuiltTopology;
export declare const kafka: KafkaClient;
export declare const state: PartitionedStateBackend<unknown>;
export declare const deadLetterTopic: KafkaTopic<DeadLetter>;
export declare const keyed: KeyedTopology<string, number>;
export declare const other: KeyedTopology<string, number>;
export declare const spec: ProcessSpec<number, number, number>;
export declare const gossipAddress: Address;
export declare const ordersAddress: Address;
export declare const seeds: Address[];
