// ---------------------------------------------------------------------------
// PgSingleflight — Postgres-backed distributed singleflight (request dedup)
//
// Implements @spilne/perfect-core's Singleflight contract (`do(key, eff)`), backed
// by a status row per key: the winner runs the effect and stores the
// JSON-serialized result; concurrent callers (in any process) poll for it.
//
// Bridge notes vs the in-process Singleflight:
//   - Results cross a process boundary as JSON — `A` must be
//     JSON-serializable.
//   - Error fidelity: the local winner (and local joiners sharing its
//     promise) re-throw the original typed error. REMOTE followers see the
//     stored message rehydrated as `Error(message)` — the `E` type is a
//     claim, not a guarantee, across processes.
// ---------------------------------------------------------------------------

import { Cause, tryPromise, runExit } from "@spilne/perfect-core";
import type { Eff, Throws, Singleflight } from "@spilne/perfect-core";
import { sql } from "drizzle-orm";
import { type DrizzleDb, execRaw } from "./drizzle-db.js";
import { PostgresError, toPostgresError } from "./postgres-error.js";

export interface PgSingleflightConfig {
  db: DrizzleDb;
  pollIntervalMs?: number;
  table?: string;
  /**
   * How long a winner may go without renewing its claim before another caller
   * takes the key over. A running winner renews it, so this does not limit how
   * long the effect may take. Default: 30 000.
   */
  ttlMs?: number;
}

type FlightStatus = "running" | "done" | "error";

interface FlightRow {
  key: string;
  gen: number;
  status: FlightStatus;
  result: string | null;
  error: string | null;
  expired: boolean;
}

function flightRow(row: Record<string, unknown> | undefined): FlightRow {
  if (
    !row ||
    typeof row.key !== "string" ||
    typeof row.gen !== "number" ||
    (row.status !== "running" && row.status !== "done" && row.status !== "error") ||
    (row.result !== null && typeof row.result !== "string") ||
    (row.error !== null && typeof row.error !== "string")
  ) {
    throw new TypeError("Invalid singleflight row");
  }
  return {
    key: row.key,
    gen: row.gen,
    status: row.status,
    result: row.result,
    error: row.error,
    expired: row.status === "running" && row.expired === true,
  };
}

class UserEffectError extends Error {
  constructor(readonly value: unknown) {
    super("Singleflight user effect failed");
  }
}

export class PgSingleflight implements Singleflight<Throws<PostgresError>> {
  private readonly db: DrizzleDb;
  private readonly pollIntervalMs: number;
  private readonly table: string;
  private readonly ttlMs: number;
  private readonly _localFlights = new Map<string, Promise<unknown>>();
  private setupPromise: Promise<void> | null = null;

  constructor(config: PgSingleflightConfig) {
    this.db = config.db;
    this.pollIntervalMs = config.pollIntervalMs ?? 50;
    this.table = config.table ?? "perfect_singleflight";
    this.ttlMs = config.ttlMs ?? 30_000;
    this.setupPromise = this._setup();
    this.setupPromise.catch(() => {});
  }

  static async make(config: PgSingleflightConfig): Promise<PgSingleflight> {
    const sf = new PgSingleflight(config);
    await sf._ensureReady();
    return sf;
  }

  private async _setup(): Promise<void> {
    await this.db.transaction(async (tx) => {
      // Concurrent first boots would collide in the catalog otherwise.
      await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtext(${this.table}))`);
      await tx.execute(
        sql.raw(`
          CREATE TABLE IF NOT EXISTS ${this.table} (
            key TEXT PRIMARY KEY,
            gen INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'running',
            result TEXT,
            error TEXT
          )
        `),
      );
      // The default also covers rows written before the column existed.
      await tx.execute(
        sql.raw(`
          ALTER TABLE ${this.table}
          ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ NOT NULL
          DEFAULT now() + interval '30 seconds'
        `),
      );
    });
  }

  private async _ensureReady(): Promise<void> {
    if (this.setupPromise) {
      await this.setupPromise;
      this.setupPromise = null;
    }
  }

  // ---------------------------------------------------------------------------
  // Singleflight (Eff-typed contract)
  // ---------------------------------------------------------------------------

  do<A, E = never>(key: string, eff: Eff<A, Throws<E>>): Eff<A, Throws<E> | Throws<PostgresError>> {
    // run() rejects with the squashed cause — for a typed failure that is
    // the original error value, so the winner path preserves `E`.
    return tryPromise(
      () =>
        this.doAsync(key, () =>
          runExit(eff).then((exit) => {
            if (exit._tag === "Success") return exit.value;
            // The effect's own failure (squashed as run() would): kept apart
            // from the store's errors, so it comes back as `E`.
            throw new UserEffectError(Cause.squash(exit.cause));
          }),
        ),
      (e) =>
        e instanceof UserEffectError ? (e.value as E) : toPostgresError("singleflight.do", e),
    ) as Eff<A, Throws<E> | Throws<PostgresError>>;
  }

  /** Promise-facing variant — dedupe an async thunk by key. */
  async doAsync<T>(key: string, fn: () => Promise<T>): Promise<T> {
    await this._ensureReady();

    // In-process dedup: if we already have a local promise, join it
    const existing = this._localFlights.get(key);
    if (existing) return existing as Promise<T>;

    const p = this._doRemote(key, fn);
    this._localFlights.set(key, p as Promise<unknown>);
    try {
      const result = await p;
      return result;
    } finally {
      this._localFlights.delete(key);
    }
  }

  private async _doRemote<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const table = this.table;
    const MAX_RETRIES = 10;

    for (let attempt = 0; attempt < MAX_RETRIES; attempt++) {
      // Try to become winner or join as loser
      let isWinner = false;
      let loserGen = 0;

      let gen = 0;
      const expiresAt = sql`clock_timestamp() + ${this.ttlMs}::int * interval '1 millisecond'`;

      await this.db.transaction(async (tx) => {
        const db = tx as DrizzleDb;

        // Inserting first: of several callers racing on a new key, one gets
        // the row and the others find it below.
        const inserted = await execRaw(
          db,
          sql`INSERT INTO ${sql.raw(table)} (key, gen, status, expires_at) VALUES (${key}, 1, 'running', ${expiresAt}) ON CONFLICT (key) DO NOTHING RETURNING gen`,
        );
        if (inserted.length > 0) {
          gen = 1;
          isWinner = true;
          return;
        }

        // Lock the row
        const rows = await execRaw(
          db,
          sql`SELECT key, gen, status, result, error, expires_at <= clock_timestamp() AS expired FROM ${sql.raw(table)} WHERE key = ${key} FOR UPDATE`,
        );
        // Deleted in between: the poll below sees that and starts over.
        if (rows.length === 0) return;

        const row = flightRow(rows[0]);
        if (row.status === "running" && !row.expired) {
          // Another process is running — be a loser
          loserGen = row.gen;
        } else {
          // Previous run finished, or its winner died — start a new generation
          gen = row.gen + 1;
          await execRaw(
            db,
            sql`UPDATE ${sql.raw(table)} SET gen = ${gen}, status = 'running', result = NULL, error = NULL, expires_at = ${expiresAt} WHERE key = ${key}`,
          );
          isWinner = true;
        }
      });

      if (isWinner) {
        const mine = sql`key = ${key} AND gen = ${gen}`;
        const heartbeat = setInterval(
          () => {
            execRaw(
              this.db,
              sql`UPDATE ${sql.raw(table)} SET expires_at = ${expiresAt} WHERE ${mine} AND status = 'running'`,
            ).catch(() => {});
          },
          Math.max(1, Math.floor(this.ttlMs / 3)),
        );
        // Clean up row after a short delay (don't await)
        const cleanUpLater = () =>
          setTimeout(() => {
            execRaw(
              this.db,
              sql`DELETE FROM ${sql.raw(table)} WHERE ${mine} AND status != 'running'`,
            ).catch(() => {});
          }, 1000);

        // Run fn and store result
        try {
          const result = await fn();
          await execRaw(
            this.db,
            sql`UPDATE ${sql.raw(table)} SET status = 'done', result = ${JSON.stringify(result) ?? null} WHERE ${mine}`,
          );
          cleanUpLater();
          return result;
        } catch (err) {
          const cause = err instanceof UserEffectError ? err.value : err;
          const errMsg = cause instanceof Error ? cause.message : String(cause);
          await execRaw(
            this.db,
            sql`UPDATE ${sql.raw(table)} SET status = 'error', error = ${errMsg} WHERE ${mine}`,
          );
          cleanUpLater();
          throw err;
        } finally {
          clearInterval(heartbeat);
        }
      } else {
        // Poll until the flight completes or the generation changes
        while (true) {
          await new Promise<void>((r) => setTimeout(r, this.pollIntervalMs));

          const rows = await execRaw(
            this.db,
            sql`SELECT key, gen, status, result, error, expires_at <= clock_timestamp() AS expired FROM ${sql.raw(table)} WHERE key = ${key}`,
          );

          if (rows.length === 0) {
            // Row was deleted — might have succeeded, try outer loop
            break;
          }

          const row = flightRow(rows[0]);

          if (row.gen !== loserGen || row.expired) {
            // New generation, or the winner died — restart outer loop
            break;
          }

          if (row.status === "done") {
            return (row.result === null ? undefined : JSON.parse(row.result)) as T;
          }

          if (row.status === "error") {
            throw new Error(row.error ?? "Unknown error");
          }

          // status === "running" — keep polling
        }
        // Loop back to outer for retry
      }
    }

    throw new Error(`PgSingleflight: max retries exceeded for key "${key}"`);
  }
}
