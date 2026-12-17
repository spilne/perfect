# Reliability and API review

This review follows a job from acquisition through processing, acknowledgement,
cancellation and restart. The main risk is a mismatch between the point where
an application considers work finished and the point where its connector
records progress. Library tests can reproduce those failure modes. Identifying
the cause of a particular production incident also requires that deployment's
logs, group changes and committed offsets.

## Operating a worker

Build the effect once, return the full write effect in the handler, and run it
at the application boundary. The [worker guide](../documentation/16-messaging.md#choose-a-worker)
compares all four connectors. The [PGMQ example](../packages/postgres/examples/01-pgmq-worker.ts)
also closes the SQL client on exit.

- Use `app.run({ signal })` after resolving errors and dependencies. Use
  `app.runExit({ signal })` to distinguish interruption from a failed commit.
  The fluent runner delegates to the same implementation as the standalone helper.
- Use an idempotency key from the source record. A completed write can replay if
  the process stops before acknowledgement. The general worker API makes no
  atomicity guarantee across a database, a broker and an external service.
- For a Kafka incident, line up handler duration, heartbeat gaps, assignments,
  revocations, commit failures and process restarts by group and instance.
  A shutdown during connection setup could cause a late join. Repeated
  restarts could amplify that into membership churn. Steady assignments with
  a growing gap between delivered and committed records point toward slow
  processing or a commit failure. Confirm with handler and broker logs.
- For PostgreSQL and Redis queues, size visibility or minimum idle time above
  the observed tail latency of work plus acknowledgement. A long handler can
  overlap a redelivery. PGMQ permits manual extensions. Redis recovery must
  be configured for abandoned entries.

## Results by module

| Module | Behavior checked or changed | Remaining boundary |
| --- | --- | --- |
| Core effects and scheduling | Reentrant shutdown shares one promise. Barrier tests prove overlapping work without a wall-clock speed requirement. Worker tests coordinate using shared memory. | Graceful shutdown waits for all closers and intentionally absorbs failures. Await the resource's own close when the caller needs its failure. |
| Core streams and connect | Queue workers reuse stream finalization and bounded parallel traversal. Each handler finishes before its acknowledgement. The next batch waits for the current one. | One slow job can delay the next batch. This favors bounded lease exposure over speculative reads. |
| Kafka | Guarded connect, subscribe and seek against closing during startup. Checked per-partition order, failure watermarks, replay and shutdown sampling. | A subscription handle owns a single consumer. Use a fresh handle for another run. |
| KafkaJS | Redpanda and Apache Kafka conformance covered callback consumption, seek, batch emission and commits. A broker restart drill checked resumed progress. | Rebalance timeout controls group rejoin. Set processing deadlines separately. |
| Platformatic | A Node subprocess exercised Apache Kafka with both classic and consumer protocols while another member joined a backlog. Both runs reached 5,040 distinct records. | Native streaming has no callback fetch batches. The batch emission test is intentionally skipped. Classic timing overrides do not apply to the consumer protocol. |
| Topology | Managed shutdown propagates subscription close failures after draining. A regression test checks the commit, acknowledgement and release sequence. | Exactly-once delivery requires a shared transaction domain. Inspect branch exits as well as shutdown. |
| PostgreSQL | Real queue tests cover failed work becoming visible again. Change stream matching pairs one notification with one equal poll row, preserving repeated inserts. | Payload matching cannot prove event identity. Commits behind the polling cursor can escape replay. Prefer an outbox or queue for durable work. |
| PGMQ | Tested actual visibility expiry, ordered group reads, parallel handlers, failed acknowledgements, typed decode errors, and missed visibility extensions. Unsafe numeric delivery IDs fail before acknowledgement. | The public ID type is still numeric. A full bigint API needs a migration. An acknowledgement by ID cannot fence an expired lease. |
| Redis | Recovery follows empty claim pages, advances the legacy pending cursor precisely, and allocates reader state per subscription. The worker acknowledges successful handlers individually. | Plain subscription acknowledges a batch before downstream handling. Use the worker or manual acknowledgement for durable effects. |
| Networking | Concurrent reconnects share a single attempt. Reusing the effect creates independent lifetimes. Closing an inbox wakes every reader. WebSocket overflow closes with code 4009 after the configured unread limit. | Reconnection cannot restore missed application messages. Resend requires idempotency. |
| HTTP | SSE parsing ignores control-only blocks, preserves blank data lines and validates retry and ID fields. | A final pending event is still flushed at EOF. Applications own reconnect and replay policy. |
| HTTP OpenTelemetry | Failed requests no longer copy the full error message into span status or exceptions. Default URL fields omit credentials, fragments and query strings. | Paths, route labels and caller-supplied span names still require care. |
| OpenTelemetry | Registry resets invalidate the exported counter baseline even when a recreated counter has the same value. | Close the exporter to unregister histogram forwarding. |
| TypeScript transform | Regression coverage for regex character classes, braces, statement separators and ordinary division. | Slash recognition is heuristic. Generator syntax remains the portable choice for complex control flow. |
| Integration and tooling | Kafka chaos tests have explicit time budgets. Node fixtures cover ESM main-module detection and execute a Node-targeted bundle under Node. Checked package exports, examples, playground scenarios and documentation embeds. | The VS Code and Zed extensions received static review only. SWC implementation work remains deferred. |

## API proposals

These are design recommendations. Only the APIs documented in the package
guides are available today.

1. **Make replay a deliberate action.** A separate `orders.replayFrom(offset)`
   would keep a normal worker restart distinct from an offset reset.
   Require a group for destructive resets and retain the existing low-level
   subscription methods for migrations.
2. **Infer message types from validated input.** Support a schema-first Kafka
   factory with required client, topic and group supplied together. Derive the
   handler value from the schema, preserve codec errors and reject incomplete
   configurations at compile time. Keep builder steps for optional tuning.
3. **Remove the Redis driver cast.** A small typed ioredis adapter should map
   overloaded commands to the connector's narrow signatures and test duplicate
   connection ownership. This would remove the double assertion in the guide.
4. **Unify scoped ownership.** Offer a scoped topology entry point with
   `.use(handle => ...)` like network connections. Specify how simultaneous
   processing and close failures compose before adding a convenience runner.
5. **Make queue health comparable.** Expose pending count, oldest delivery age,
   handler duration and failed acknowledgements through an opt-in sample hook.
   Keep Kafka partition lag and heartbeat data specific to Kafka. Measure
   sampling overhead separately from handler throughput.

## Reproducing checks

```sh
bun run typecheck
bun run lint
bun run fmt:check
bun run documentation:check
bun run documentation:build:html
bun run build:packages
bun run smoke:packages
bun test --coverage --recursive packages/
bun run test:node
PERFECT_INTEGRATION=1 KAFKA_FULL=1 KAFKA_CHAOS=1 bun test packages/integration
```

Use a local Docker daemon for the database and broker tests and the repository's
Node version for the compatibility suite. The failure drills use test containers.
No production group or production database is needed.
