import { sql } from "drizzle-orm";
import {
  fromPromise,
  succeed,
  type Eff,
  type Throws,
  type Transactor,
  type Tx,
} from "@spilne/perfect-core";
import { execRaw, type DrizzleDb } from "./drizzle-db.js";
import { toPostgresError, type PostgresError } from "./postgres-error.js";
import type { PgQueue } from "./pg-queue.js";
import type { PgTx } from "./pg-transactor.js";

/** Store the deduplication key in the same transaction as the business write. */
export class PgInbox {
  private constructor(private readonly consumer: string) {}

  static async create(db: DrizzleDb, consumer: string): Promise<PgInbox> {
    const inbox = PgInbox.wrap(consumer);
    await db.execute(sql`CREATE TABLE IF NOT EXISTS perfect_inbox (
      consumer text NOT NULL, event_id text NOT NULL,
      processed_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (consumer, event_id)
    )`);
    return inbox;
  }

  static wrap(consumer: string) {
    if (!consumer.trim()) throw new TypeError("Expected a consumer name");
    return new PgInbox(consumer);
  }

  /** Claim the input and enqueue the business write's result in the caller's transaction. */
  onceAndPublish<K extends string, T, S>(
    pg: Transactor<K, PgTx, Throws<PostgresError>>,
    params: {
      eventId: string;
      work: Eff<T, S>;
      outbox: PgQueue<T>;
    },
  ) {
    return this.once(
      pg,
      params.eventId,
      params.work.flatMap((value) => params.outbox.publishIn(pg, value)),
    );
  }

  once<K extends string, S>(
    pg: Transactor<K, PgTx, Throws<PostgresError>>,
    eventId: string,
    work: Eff<unknown, S>,
  ): Eff<boolean, Tx<K, PgTx> | Throws<PostgresError> | S> {
    if (!eventId.trim()) throw new TypeError("Expected an event ID");
    return pg
      .withHandle(({ db }) =>
        fromPromise(
          () =>
            execRaw(
              db,
              sql`INSERT INTO perfect_inbox (consumer,event_id)
        VALUES (${this.consumer},${eventId}) ON CONFLICT (consumer,event_id) DO NOTHING RETURNING event_id`,
            ),
          (cause) => toPostgresError("inbox.claim", cause),
        ),
      )
      .flatMap((rows) => (rows.length ? work.map(() => true) : succeed(false)));
  }
}
