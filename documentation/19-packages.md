# Package Map

Perfect is split into small packages so applications can install the runtime,
connectors, and compiler integrations independently. This page maps every
workspace package to its detailed guide and package reference.

For a first project, install `@spilne/perfect-core`. It includes streams,
retry policies, test clocks and cancellation. Add `@spilne/perfect-http`
for HTTP clients and mocks. Both work with ordinary TypeScript.

## Public packages

<!-- package-coverage:start -->

| Package | Purpose | Detailed guide |
| --- | --- | --- |
| `@spilne/perfect-core` | `Eff`, typed errors and dependencies, `Transactor.memory()`, `Tx`, `Commits`, fibers, scopes, streams, concurrency, observability services, and connector contracts | [Core guide](./02-effects.md), [Transactions](./02-effects.md#transactions), [Streams](./09-streams.md), [package reference](../packages/core/README.md) |
| `@spilne/perfect-http` | Typed HTTP client, middleware, retries, streaming decoders, and mocks | [HTTP](./13-http.md), [package reference](../packages/http/README.md) |
| `@spilne/perfect-http-otel` | HTTP client spans, W3C trace propagation, and attribute redaction | [HTTP OpenTelemetry](./14-http-otel.md), [package reference](../packages/http-otel/README.md) |
| `@spilne/perfect-otel` | General OpenTelemetry bridge for the core `Tracer` and `Metrics` services | [Observability](./15-observability.md), [package reference](../packages/otel/README.md) |
| `@spilne/perfect-kafka` | Driver-neutral Kafka topic, replay, acknowledgement, batched commits, brands, and topology shuffle transport | [Messaging and Kafka](./16-messaging.md), [package reference](../packages/kafka/README.md) |
| `@spilne/perfect-kafka-kafkajs` | KafkaJS driver adapter for Bun and Node.js | [Kafka drivers](./16-messaging.md#drivers), [package reference](../packages/kafka-kafkajs/README.md) |
| `@spilne/perfect-kafka-platformatic` | Platformatic Kafka driver adapter and bounded native-stream bridge for Node.js | [Kafka drivers](./16-messaging.md#drivers), [package reference](../packages/kafka-platformatic/README.md) |
| `@spilne/perfect-redis` | Distributed coordination primitives, cache/state backends, Redis Streams, and Pub/Sub | [Redis backend](./17-distributed-backends.md#redis), [package reference](../packages/redis/README.md) |
| `@spilne/perfect-postgres` | `PgTransactor`, PostgreSQL coordination, queues, change streams, state, and the `@spilne/perfect-postgres/pgmq` subpath | [PostgreSQL backend](./17-distributed-backends.md#postgresql), [Write and publish](./17-distributed-backends.md#postgresql-transactions), [package reference](../packages/postgres/README.md) |
| `@spilne/perfect-net` | TCP, Unix-socket, TLS and WebSocket connections as effects, typed message codecs (JSON, MessagePack, Protobuf), channels over one connection, reconnecting connections, cluster membership by gossip, consistent hashing, and a network simulator for tests | [Networking](./20-networking.md), [package reference](../packages/net/README.md) |
| `@spilne/perfect-ledger` | Building blocks for tamper-evident ledgers: canonical encoding, an RFC 9162 Merkle log with inclusion and consistency proofs, and signed checkpoints | [package reference](../packages/ledger/README.md) |
| `@spilne/perfect-topology` | Stateful event-processing DAGs, windows, joins, shuffle stages, partition state, and delivery guarantees | [Stateful topologies](./18-topologies.md), [package reference](../packages/topology/README.md) |
| `@spilne/perfect-swc-plugin` | Canonical SWC WASM compiler for `eff(($) => ...)` | [Syntax](./03-syntax.md#eff-rewriter), [package reference](../packages/swc-plugin/README.md) |
| `@spilne/perfect-transform` | Bun preload/plugin and source-text compiler for `eff($)` and `for { ... } yield` | [Syntax](./03-syntax.md#eff-rewriter), [package reference](../packages/transform/README.md) |

## Internal validation workspace

| Package | Purpose | Reference |
| --- | --- | --- |
| `@spilne/perfect-integration` | Private Testcontainers harness for KafkaJS/Redpanda, Platformatic/Apache Kafka, Redis, and PostgreSQL | [Integration test reference](../packages/integration/README.md) |

<!-- package-coverage:end -->

`@spilne/perfect-integration` is private and is never published. Its real-service
tests are opt-in because they require Docker; normal unit and package tests
remain broker/database-free.

Directories without a `package.json` are not workspace packages and are not
part of this map.

## Subpath exports

| Export | Contents |
| --- | --- |
| `@spilne/perfect-core/connect` | Backend-neutral messaging, codecs, checkpoints, transactional sinks, and partitioned-state contracts |
| `@spilne/perfect-core/retry` | `Retry`, `Schedule`, `retryWith`, and scheduled repetition |
| `@spilne/perfect-core/stream` | `Stream`, `Chunk`, `Sink`, and `Pipes` |
| `@spilne/perfect-core/syntax` | Comprehension syntax and fluent syntax installation |
| `@spilne/perfect-core/syntax/*` | Single syntax modules, e.g. `@spilne/perfect-core/syntax/generator` |
| `@spilne/perfect-core/thenable` | Import it once to make `await eff` run the effect (off by default; skips `run`'s check that every error is handled) |
| `@spilne/perfect-core/worker` | Worker executors and `WorkerPool` |
| `@spilne/perfect-postgres/pgmq` | `pgmqConfig`, `PgmqQueue.worker().handle()`, `publishIn` for transactional sends, plus low-level PGMQ queue, read, send, acknowledgement, metrics, notify, and FIFO helpers |
| `@spilne/perfect-transform` | `rewriteEffBlocks` / `RewriteError`, the rewriter on its own |
| `@spilne/perfect-transform/preload` | Bun preload: both source syntaxes plus automatic imports |
| `@spilne/perfect-transform/plugin` | The same Bun plugin, registered when imported |
| `@spilne/perfect-transform/bun-plugin` | Alias of `/plugin` |
| `@spilne/perfect-net/msgpack` | `msgpackCodec`, a MessagePack codec (needs `msgpackr`) |
| `@spilne/perfect-net/protobuf` | `protobufCodec`, a Protocol Buffers codec (needs `@bufbuild/protobuf`) |
| `@spilne/perfect-net/mdns` | `Mdns.announce` and `Mdns.discover`, finding members on the local network (needs `multicast-dns`) |

The documentation build checks this package map against every
`packages/*/package.json` and requires each workspace package to have a
README. Adding or removing a package without updating this page fails
`bun run documentation:check`.

## Next

- [Getting started](./01-getting-started.md)
- [Comparison](./comparison.md)
