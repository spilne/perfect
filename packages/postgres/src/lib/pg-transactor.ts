// PgTransactor — Postgres transactions as effects (see core's transaction.ts).
//
//   const pg = PgTransactor.make({ db });
//   pg.transact(function* () {
//     yield* pg.withHandle(({ db }) => fromPromise(() => db.insert(payments).values(row), ...));
//     yield* queue.publishIn(pg, message);
//   });
//
// A second database gets its own kind, so the two can never be mixed in one
// transaction: `PgTransactor.make({ db: billingDb, kind: "billing" })`.

import { Transactor, type Throws } from "@spilne/perfect-core";
import type { DrizzleDb } from "./drizzle-db.js";
import { type PostgresError, toPostgresError } from "./postgres-error.js";

/** An open Postgres transaction: run Drizzle queries on `db` to run them inside it. */
export interface PgTx {
  readonly db: DrizzleDb;
}

export const PgTransactor = {
  make<const K extends string = "pg">(params: {
    db: DrizzleDb;
    kind?: K;
  }): Transactor<K, PgTx, Throws<PostgresError>> {
    return Transactor.fromCallback<K, PgTx, PostgresError>({
      kind: (params.kind ?? "pg") as K,
      transaction: (work) =>
        params.db.transaction((tx) => work({ db: tx as unknown as DrizzleDb })),
      onError: (phase, cause) => toPostgresError(`pg.${phase}`, cause),
    });
  },
};
