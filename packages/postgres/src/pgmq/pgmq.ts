// ---------------------------------------------------------------------------
// pgmq — low-level SQL operations against the pgmq extension
// Matches pgmq 1.11 SQL API: https://pgmq.github.io/pgmq/api/sql/functions/
// ---------------------------------------------------------------------------

import { sql } from "drizzle-orm";
import { execRaw as exec, stringColumn } from "../lib/drizzle-db.js";
import type { DrizzleDb } from "../lib/drizzle-db.js";
import type { PgmqMessage, PgmqRecord, ReadMode } from "./types.js";

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

type Row = Record<string, unknown>;

/** A timestamp column: drivers return a Date or an ISO string. */
const toDate = (value: unknown): Date => (value instanceof Date ? value : new Date(String(value)));

// Converting an out-of-range bigint to number can point an ack at a different row.
function deliveryId(raw: unknown): number {
  const id = Number(raw);
  if (raw == null || !Number.isSafeInteger(id))
    throw new RangeError("PGMQ message ID is outside the safe integer range");
  return id;
}

function parseRecords<T>(rows: readonly Row[]): PgmqRecord<T>[] {
  return rows.map((r) => ({
    msgId: deliveryId(r.msg_id),
    readCt: Number(r.read_ct),
    enqueuedAt: toDate(r.enqueued_at),
    vt: toDate(r.vt),
    // The JSON this queue was sent, so the caller's type.
    message: r.message as T,
    headers: r.headers
      ? ((typeof r.headers === "string" ? JSON.parse(r.headers) : r.headers) as Record<
          string,
          unknown
        >)
      : undefined,
  }));
}

// ---------------------------------------------------------------------------
// Queue management
// ---------------------------------------------------------------------------

export async function createQueue(db: DrizzleDb, queue: string): Promise<void> {
  await exec(db, sql`SELECT pgmq.create(${queue})`);
}

export async function createUnloggedQueue(db: DrizzleDb, queue: string): Promise<void> {
  await exec(db, sql`SELECT pgmq.create_unlogged(${queue})`);
}

export async function createPartitionedQueue(
  db: DrizzleDb,
  queue: string,
  params?: { partitionInterval?: string; retentionInterval?: string },
): Promise<void> {
  const pi = params?.partitionInterval ?? "10000";
  const ri = params?.retentionInterval ?? "100000";
  await exec(db, sql`SELECT pgmq.create_partitioned(${queue}, ${pi}, ${ri})`);
}

export async function dropQueue(db: DrizzleDb, queue: string): Promise<boolean> {
  const [row] = await exec(db, sql`SELECT pgmq.drop_queue(${queue}) as dropped`);
  return row?.dropped === true;
}

export async function listQueues(
  db: DrizzleDb,
): Promise<{ queueName: string; createdAt: Date; isPartitioned: boolean; isUnlogged: boolean }[]> {
  const rows = await exec(db, sql`SELECT * FROM pgmq.list_queues()`);
  return rows.map((r) => ({
    queueName: String(r.queue_name),
    createdAt: toDate(r.created_at),
    isPartitioned: r.is_partitioned === true,
    isUnlogged: r.is_unlogged === true,
  }));
}

// ---------------------------------------------------------------------------
// Send
// ---------------------------------------------------------------------------

export async function send<T>(db: DrizzleDb, queue: string, msg: PgmqMessage<T>): Promise<number> {
  const json = JSON.stringify(msg.data);
  const delay = msg.delay ?? 0;
  const headers = msg.headers ? JSON.stringify(msg.headers) : null;

  if (headers) {
    const [row] = await exec(
      db,
      sql`SELECT * FROM pgmq.send(${queue}::text, ${json}::jsonb, ${headers}::jsonb, ${delay}::integer)`,
    );
    return Number(row?.send ?? row?.msg_id);
  }
  const [row] = await exec(
    db,
    sql`SELECT * FROM pgmq.send(${queue}::text, ${json}::jsonb, ${delay}::integer)`,
  );
  return Number(row?.send ?? row?.msg_id);
}

export async function sendBatch<T>(
  db: DrizzleDb,
  queue: string,
  messages: PgmqMessage<T>[],
): Promise<number[]> {
  if (messages.length === 0) return [];
  // pgmq.send_batch takes one delay for the whole batch. When the messages
  // don't agree on it, send them one by one instead.
  const delay = messages[0]!.delay ?? 0;
  if (messages.some((msg) => (msg.delay ?? 0) !== delay)) {
    const ids: number[] = [];
    for (const msg of messages) ids.push(await send(db, queue, msg));
    return ids;
  }

  // One round trip for the whole batch. The arrays go in as one JSON
  // parameter each and are turned into jsonb[] in SQL.
  const bodies = sql`(SELECT array_agg(m) FROM jsonb_array_elements(${JSON.stringify(
    messages.map((msg) => msg.data),
  )}::jsonb) AS m)`;
  const hasHeaders = messages.some((msg) => msg.headers !== undefined);
  const rows = hasHeaders
    ? await exec(
        db,
        sql`SELECT * FROM pgmq.send_batch(${queue}::text, ${bodies}, (SELECT array_agg(h) FROM jsonb_array_elements(${JSON.stringify(
          messages.map((msg) => msg.headers ?? null),
        )}::jsonb) AS h), ${delay}::integer)`,
      )
    : await exec(
        db,
        sql`SELECT * FROM pgmq.send_batch(${queue}::text, ${bodies}, ${delay}::integer)`,
      );
  return rows.map((row) => Number(row.send_batch ?? row.msg_id));
}

// ---------------------------------------------------------------------------
// Read
// ---------------------------------------------------------------------------

export async function read<T>(
  db: DrizzleDb,
  queue: string,
  mode: ReadMode,
): Promise<PgmqRecord<T>[]> {
  let rows: Row[];

  switch (mode._tag) {
    case "standard":
      rows = await exec(db, sql`SELECT * FROM pgmq.read(${queue}, ${mode.vt}, ${mode.qty})`);
      break;

    case "poll":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_with_poll(${queue}, ${mode.vt}, ${mode.qty}, ${mode.maxPollSeconds ?? 5}, ${mode.pollIntervalMs ?? 100})`,
      );
      break;

    case "grouped":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_grouped(${queue}, ${mode.vt}, ${mode.qty})`,
      );
      break;

    case "grouped-poll":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_grouped_with_poll(${queue}, ${mode.vt}, ${mode.qty}, ${mode.maxPollSeconds ?? 5}, ${mode.pollIntervalMs ?? 100})`,
      );
      break;

    case "grouped-round-robin":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_grouped_rr(${queue}, ${mode.vt}, ${mode.qty})`,
      );
      break;

    case "grouped-round-robin-poll":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_grouped_rr_with_poll(${queue}, ${mode.vt}, ${mode.qty}, ${mode.maxPollSeconds ?? 5}, ${mode.pollIntervalMs ?? 100})`,
      );
      break;

    case "grouped-head":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_grouped_head(${queue}, ${mode.vt}, ${mode.qty})`,
      );
      break;

    case "grouped-head-poll":
      rows = await exec(
        db,
        sql`SELECT * FROM pgmq.read_grouped_head_with_poll(${queue}, ${mode.vt}, ${mode.qty}, ${mode.maxPollSeconds ?? 5}, ${mode.pollIntervalMs ?? 100})`,
      );
      break;
  }

  return parseRecords<T>(rows);
}

/** Pop (read + immediate delete) up to `qty` messages. */
export async function pop<T>(
  db: DrizzleDb,
  queue: string,
  qty: number = 1,
): Promise<PgmqRecord<T>[]> {
  const rows = await exec(db, sql`SELECT * FROM pgmq.pop(${queue}, ${qty})`);
  return parseRecords<T>(rows);
}

// ---------------------------------------------------------------------------
// Delete / Archive
// ---------------------------------------------------------------------------

export async function deleteMessage(db: DrizzleDb, queue: string, msgId: number): Promise<boolean> {
  const [row] = await exec(
    db,
    sql`SELECT pgmq.delete(${queue}::text, ${BigInt(msgId)}::bigint) as deleted`,
  );
  return row?.deleted === true;
}

export async function deleteBatch(
  db: DrizzleDb,
  queue: string,
  msgIds: number[],
): Promise<number[]> {
  const arr = msgIds.map(BigInt);
  const rows = await exec(db, sql`SELECT * FROM pgmq.delete(${queue}, ${arr}::bigint[])`);
  return rows.map((r) => Number(r.delete));
}

export async function archive(db: DrizzleDb, queue: string, msgId: number): Promise<boolean> {
  const [row] = await exec(
    db,
    sql`SELECT pgmq.archive(${queue}::text, ${BigInt(msgId)}::bigint) as archived`,
  );
  return row?.archived === true;
}

export async function archiveBatch(
  db: DrizzleDb,
  queue: string,
  msgIds: number[],
): Promise<number[]> {
  const arr = msgIds.map(BigInt);
  const rows = await exec(db, sql`SELECT * FROM pgmq.archive(${queue}, ${arr}::bigint[])`);
  return rows.map((r) => Number(r.archive));
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

export async function purgeQueue(db: DrizzleDb, queue: string): Promise<number> {
  const [row] = await exec(db, sql`SELECT pgmq.purge_queue(${queue}) as count`);
  return Number(row?.count ?? 0);
}

export async function setVt<T>(
  db: DrizzleDb,
  queue: string,
  msgId: number,
  vtSeconds: number,
): Promise<PgmqRecord<T> | null> {
  const rows = await exec(
    db,
    sql`SELECT * FROM pgmq.set_vt(${queue}::text, ${BigInt(msgId)}::bigint, ${vtSeconds}::integer)`,
  );
  const parsed = parseRecords<T>(rows);
  return parsed[0] ?? null;
}

export async function metrics(
  db: DrizzleDb,
  queue: string,
): Promise<{
  queueName: string;
  queueLength: number;
  newestMsgAgeSec: number | null;
  oldestMsgAgeSec: number | null;
  totalMessages: number;
}> {
  const [row] = await exec(db, sql`SELECT * FROM pgmq.metrics(${queue})`);
  if (!row) throw new Error(`No metrics returned for queue ${queue}`);
  return {
    queueName: stringColumn(row, "queue_name"),
    queueLength: Number(row.queue_length),
    newestMsgAgeSec: row.newest_msg_age_sec != null ? Number(row.newest_msg_age_sec) : null,
    oldestMsgAgeSec: row.oldest_msg_age_sec != null ? Number(row.oldest_msg_age_sec) : null,
    totalMessages: Number(row.total_messages),
  };
}

/** Enable NOTIFY on message insert for LISTEN-based consumers. */
export async function enableNotify(
  db: DrizzleDb,
  queue: string,
  throttleIntervalMs: number = 250,
): Promise<void> {
  await exec(db, sql`SELECT pgmq.enable_notify_insert(${queue}, ${throttleIntervalMs})`);
}

export async function disableNotify(db: DrizzleDb, queue: string): Promise<void> {
  await exec(db, sql`SELECT pgmq.disable_notify_insert(${queue})`);
}

/** Create FIFO index for grouped reads. */
export async function createFifoIndex(db: DrizzleDb, queue: string): Promise<void> {
  await exec(db, sql`SELECT pgmq.create_fifo_index(${queue})`);
}
