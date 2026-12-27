import { sql } from "drizzle-orm";
import {
  acquireRelease,
  race,
  resolveMs,
  scoped,
  sleep,
  succeed,
  suspend,
  TaggedError,
  tryPromise,
  uninterruptibleMask,
  type DurationInput,
  type Eff,
  type Throws,
} from "@spilne/perfect-core";
import { execRaw, type DrizzleDb, stringColumn } from "./drizzle-db.js";
import { toPostgresError, type PostgresError } from "./postgres-error.js";

export interface PgLeasePoolConfig {
  db: DrizzleDb;
  key: string;
  /** One slot elects a leader. Multiple slots form a distributed semaphore. */
  permits?: number;
  ttl?: DurationInput;
  pollInterval?: DurationInput;
}

export class LeaseLost extends TaggedError("LeaseLost")<{
  readonly key: string;
  readonly slot: number;
  readonly token: bigint;
}>() {}

type DbError = Throws<PostgresError>;
type LeaseError = Throws<PostgresError | LeaseLost>;

export interface PgLease {
  readonly key: string;
  readonly slot: number;
  /** Strictly increasing within one (key, slot). */
  readonly token: bigint;
  renew(): Eff<void, LeaseError>;
  release(): Eff<void, DbError>;
  /** Lock and check the lease in the same transaction as the protected write. */
  guarded<A>(write: (tx: DrizzleDb) => Promise<A>): Eff<A, LeaseError>;
}

function duration(value: DurationInput, min: number) {
  const ms = resolveMs(value);
  if (!Number.isSafeInteger(ms) || ms < min || ms > 2147483647)
    throw new RangeError("Invalid lease duration");
  return ms;
}

export class PgLeasePool {
  private constructor(
    private readonly db: DrizzleDb,
    readonly key: string,
    readonly permits: number,
    private readonly ttl: number,
    private readonly poll: number,
  ) {}

  static async create({
    db,
    key,
    permits = 1,
    ttl = "30s",
    pollInterval = "100ms",
  }: PgLeasePoolConfig): Promise<PgLeasePool> {
    if (!key.trim() || !Number.isSafeInteger(permits) || permits < 1 || permits > 2147483647)
      throw new RangeError("Invalid lease key or capacity");
    const pool = new PgLeasePool(db, key, permits, duration(ttl, 3), duration(pollInterval, 1));
    await db.transaction(async (tx) => {
      // Serialize concurrent first boots, including the CREATE TABLE catalog entries.
      await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtext('perfect_lease_slots'))`);
      await tx.execute(sql`CREATE TABLE IF NOT EXISTS perfect_lease_slots (
        key text NOT NULL, slot integer NOT NULL, token bigint NOT NULL DEFAULT 0,
        expires_at timestamptz NOT NULL DEFAULT '-infinity', PRIMARY KEY(key,slot)
      )`);
      const [row] = await execRaw(
        tx,
        sql`SELECT count(*)::int AS capacity FROM perfect_lease_slots WHERE key=${key}`,
      );
      if (row?.capacity === 0) {
        await tx.execute(sql`INSERT INTO perfect_lease_slots(key,slot)
          SELECT ${key},generate_series(1,${permits}::int)`);
      } else if (row?.capacity !== permits)
        throw new RangeError("Lease capacity differs from existing pool");
    });
    return pool;
  }

  tryAcquire(): Eff<PgLease | null, DbError> {
    return tryPromise(
      async () => {
        const [row] = await execRaw(
          this.db,
          sql`UPDATE perfect_lease_slots SET
        token=token+1, expires_at=clock_timestamp()+${this.ttl}::int * interval '1 millisecond'
        WHERE key=${this.key} AND slot=(
          SELECT slot FROM perfect_lease_slots WHERE key=${this.key} AND expires_at<=clock_timestamp()
          ORDER BY slot LIMIT 1 FOR UPDATE SKIP LOCKED
        ) RETURNING slot,token::text AS fence`,
        );
        if (!row) return null;
        if (typeof row.slot !== "number") throw new TypeError("Invalid lease slot");
        return this.lease(row.slot, BigInt(stringColumn(row, "fence")));
      },
      (cause) => toPostgresError("lease.acquire", cause),
    );
  }

  private lease(slot: number, token: bigint): PgLease {
    const { key, db, ttl } = this;
    const owner = sql`key=${key} AND slot=${slot} AND token=${String(token)}::bigint`;
    const active = sql`${owner} AND expires_at>clock_timestamp()`;
    const lost = () => new LeaseLost({ key, slot, token });
    return Object.freeze({
      key,
      slot,
      token,
      renew: () =>
        tryPromise(
          async () => {
            const rows = await execRaw(
              db,
              sql`UPDATE perfect_lease_slots SET
          expires_at=clock_timestamp()+${ttl}::int * interval '1 millisecond'
          WHERE ${active} RETURNING slot`,
            );
            if (!rows.length) throw lost();
          },
          (e) => (e instanceof LeaseLost ? e : toPostgresError("lease.renew", e)),
        ),
      release: () =>
        tryPromise(
          async () => {
            await db.execute(
              sql`UPDATE perfect_lease_slots SET expires_at='-infinity' WHERE ${owner}`,
            );
          },
          (e) => toPostgresError("lease.release", e),
        ),
      guarded: <A>(write: (tx: DrizzleDb) => Promise<A>) =>
        tryPromise(
          () =>
            db.transaction(async (tx) => {
              const check = async () => {
                const rows = await execRaw(
                  tx,
                  sql`SELECT slot FROM perfect_lease_slots WHERE ${active} FOR UPDATE`,
                );
                if (!rows.length) throw lost();
              };
              await check();
              const result = await write(tx);
              await check();
              return result;
            }),
          (e) => (e instanceof LeaseLost ? e : toPostgresError("lease.guarded", e)),
        ),
    });
  }

  /** Wait for a slot, renew while work runs and release on every exit. */
  withPermit<A, S>(work: (lease: PgLease) => Eff<A, S>): Eff<A, S | LeaseError> {
    const acquire = uninterruptibleMask((restore) => {
      const wait = (): Eff<PgLease, DbError> =>
        this.tryAcquire().flatMap((lease) =>
          lease ? succeed(lease) : restore(sleep(this.poll)).flatMap(wait),
        );
      return acquireRelease(wait(), (lease) => lease.release());
    });
    return scoped(
      acquire.flatMap((lease) => {
        const heartbeat = (): Eff<never, LeaseError> =>
          sleep(Math.floor(this.ttl / 3))
            .flatMap(() => lease.renew())
            .flatMap(heartbeat);
        // A stalled event loop may resume completed work before its renewal timer.
        return race([suspend(() => work(lease)), heartbeat()]).flatMap((result) =>
          lease.renew().map(() => result),
        );
      }),
    );
  }
}
