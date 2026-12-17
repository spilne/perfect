# Process orders with Kafka and PostgreSQL

The [service](./service.ts) consumes order events and emits an OrderAccepted
event. A stable eventId identifies a logical delivery across retries. The
order insert, inbox claim and outbox write share one PostgreSQL transaction.
A separate worker publishes the outbox entry with orderId as the Kafka key.
The source offset advances after the database transaction succeeds.

## Run a local example

Start in the repository root with Bun and Docker. These containers bind only
to loopback. Use separate databases, credentials and TLS for deployment.

```sh
bun install --frozen-lockfile
cd packages/integration/src/orders
docker compose up -d --wait
docker compose exec -T broker rpk topic create orders accepted -p 4 -r 1 -X brokers=localhost:29092
export DATABASE_URL=postgres://orders:local-dev-only@127.0.0.1:55432/orders
export KAFKA_BROKERS=localhost:29092 KAFKA_TLS=false
export ORDERS_TOPIC=orders ACCEPTED_TOPIC=accepted
bun main.ts migrate
bun main.ts run
```

From a second terminal in the same directory, send the same event twice.

```sh
event='{"eventId":"evt-1","orderId":"order-1","amountCents":199}'
printf '%s\n%s\n' "$event" "$event" | docker compose exec -T broker rpk topic produce orders --compression gzip -X brokers=localhost:29092
docker compose exec -T broker rpk topic consume accepted -n 1 -o start -X brokers=localhost:29092
docker compose exec -T db psql -U orders -c 'TABLE orders'
```

The producer uses gzip because KafkaJS needs an extra codec for Snappy.
Expect one order row and an OrderAccepted event with the original identifiers.
Use Ctrl-C to drain the service, then `docker compose down`. Named volumes
retain data. Use fresh identifiers on subsequent runs.

## Failure and recovery

- A failed insert rolls back the inbox claim. Replaying that event can succeed.
  Keep event IDs immutable, unique per logical event and stable across attempts.
  The first accepted payload wins for an ID. Keep inbox rows through the replay horizon.
- Invalid input or an exhausted handler stops both workers. Inspect the
  partition and offset, correct the producer or database failure and restart.
  Quarantine poison records through your incident procedure before advancing
  offsets. The service never skips malformed records automatically.
- Publication is at least once. A crash after publication but before queue
  acknowledgement can repeat the output. Downstream consumers should
  deduplicate by eventId. Concurrent relay slots can reorder publications.
- Each relay claim lasts 90 seconds. A crashed relay leaves the job available
  after expiry. Monitor dead rows in pgq_accepted_orders after 12 claims.
  After repairing the fault use the queue's requeueDead operation.
- SIGTERM and SIGINT stop admission. Allow at least 40 seconds plus connection
  cleanup before force termination. Run under a supervisor with restart backoff.

## Deploy and observe

Provision topics separately with appropriate retention, replication and ACLs.
Use a dedicated migration role for `migrate`. The runtime role needs access to
the three tables and the outbox sequence. TLS is enabled for Kafka by default.
Configure broker authentication through the KafkaJS client in main.ts.
Provide DATABASE_URL through your secret manager and configure the database
driver to verify the server certificate. Size the 12-connection pool per replica.
The input group is orders-v1. A fresh group reads from the earliest available offset.

Lifecycle logs contain worker names, states and elapsed times. Register an
OpenTelemetry provider before startup to export worker metrics and transition
spans. Without a provider the API instruments are inert. Alert on sustained lag,
failed acknowledgements, rising outbox age, repeated restarts and dead jobs.

From the repository root run the live rollback and replay test with
`PERFECT_INTEGRATION=1 bun test packages/integration/test/orders.test.ts`.
It deliberately rejects an outbox insert, checks rollback, processes two copies
of the event, verifies the output high watermark and waits for the input commit.
