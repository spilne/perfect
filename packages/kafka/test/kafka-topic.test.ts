// Unit tests for KafkaTopic — uses a fake KafkaClient that invokes our
// consumer callback with canned batches, so we can assert ordering and
// dispatch without booting a real broker.
//
// Ported from promin's kafka-topic.test.ts.

import { describe, it, expect } from "bun:test";
import { Chunk, fail, fromPromise, run, succeed } from "@spilne/perfect-core";
import { ChannelName, JsonCodec } from "@spilne/perfect-core/connect";
import { KafkaShuffleTransport } from "../src/kafka-shuffle-transport";
import { KafkaTopic } from "../src/kafka-topic";
import type {
  KafkaAdmin,
  KafkaBatchPayload,
  KafkaClient,
  KafkaConsumer,
  KafkaMessage,
  KafkaOffsetCommit,
  KafkaPartitionAssignment,
  KafkaProducer,
} from "../src/kafka-types";
import { TopicName, GroupId, PartitionId, KafkaOffset } from "../src/brands";
// These tests await effects directly (await queue.publish(x)).
import "@spilne/perfect-core/thenable";

/**
 * Fake client that simulates a kafkajs-style consumer. The consumer's
 * `run()` receives the user's callbacks; the fake picks whichever is set
 * and invokes it with canned data, mirroring how kafkajs dispatches based
 * on whether `eachMessage` or `eachBatch` was provided.
 *
 * `batches` is the data to replay (outer index = partition). `dispatchedVia`
 * records which callback the code under test asked for; `committed` captures
 * every commitOffsets call.
 */
function makeFakeKafka(opts: {
  topic: TopicName;
  batches: ReadonlyArray<ReadonlyArray<{ value: unknown; offset: string; key?: string }>>;
}): {
  client: KafkaClient;
  consumer: KafkaConsumer;
  revoke(partition: PartitionId): Promise<void>;
  dispatchedVia: { current: "eachMessage" | "eachBatch" | null };
  committed: KafkaOffsetCommit[][];
  subscriptions: Array<{ topic: TopicName; fromBeginning?: boolean }>;
  sought: Array<{ topic: TopicName; partition: PartitionId; offset: KafkaOffset }>;
} {
  const dispatchedVia: { current: "eachMessage" | "eachBatch" | null } = { current: null };
  const committed: KafkaOffsetCommit[][] = [];
  const subscriptions: Array<{ topic: TopicName; fromBeginning?: boolean }> = [];
  const sought: Array<{ topic: TopicName; partition: PartitionId; offset: KafkaOffset }> = [];
  let assigned: ((assignment: KafkaPartitionAssignment) => void | Promise<void>) | undefined;
  let revoked: ((assignment: KafkaPartitionAssignment) => void | Promise<void>) | undefined;

  const consumer: KafkaConsumer = {
    async connect() {},
    async disconnect() {
      await revoked?.({
        topic: opts.topic,
        partitions: opts.batches.map((_, partition) => PartitionId(partition)),
      });
    },
    async subscribe(params) {
      subscriptions.push(params);
    },
    seek(params) {
      sought.push(params);
    },
    async commitOffsets(offsets) {
      committed.push(offsets);
    },
    onPartitionsAssigned(listener) {
      assigned = listener;
      return () => {
        assigned = undefined;
      };
    },
    onPartitionsRevoked(listener) {
      revoked = listener;
      return () => {
        revoked = undefined;
      };
    },
    async run(params) {
      // kafkajs-style dispatch: use whichever callback is set. If both,
      // kafkajs would throw — we assert the code under test passes ONE,
      // not both.
      const hasMessage = typeof params.eachMessage === "function";
      const hasBatch = typeof params.eachBatch === "function";
      if (hasMessage && hasBatch) {
        throw new Error(
          "KafkaTopic passed both eachMessage and eachBatch — kafkajs would reject this as a ConfigurationError",
        );
      }
      await assigned?.({
        topic: opts.topic,
        partitions: opts.batches.map((_, partition) => PartitionId(partition)),
      });
      if (hasBatch) {
        dispatchedVia.current = "eachBatch";
        for (let partition = 0; partition < opts.batches.length; partition++) {
          const batch = opts.batches[partition]!;
          const payload: KafkaBatchPayload = {
            batch: {
              topic: opts.topic,
              partition: PartitionId(partition),
              messages: batch.map((message) => ({
                key: message.key ?? null,
                value: JSON.stringify(message.value),
                offset: KafkaOffset(message.offset),
                timestamp: "0",
              })),
            },
          };
          await params.eachBatch!(payload);
        }
      } else if (hasMessage) {
        dispatchedVia.current = "eachMessage";
        for (let partition = 0; partition < opts.batches.length; partition++) {
          const batch = opts.batches[partition]!;
          for (const m of batch) {
            const msg: KafkaMessage = {
              topic: opts.topic,
              partition: PartitionId(partition),
              message: {
                key: m.key ?? null,
                value: JSON.stringify(m.value),
                offset: KafkaOffset(m.offset),
                timestamp: "0",
              },
            };
            await params.eachMessage!(msg);
          }
        }
      }
      // Block forever so the Stream keeps running until take() resolves.
      await new Promise(() => {});
    },
  };

  const producer: KafkaProducer = {
    async connect() {},
    async disconnect() {},
    async send() {},
  };
  const admin: KafkaAdmin = {
    async connect() {},
    async disconnect() {},
    async fetchOffsets() {
      return [];
    },
    async fetchTopicOffsetsByTimestamp() {
      return [];
    },
    async fetchTopicPartitionCount() {
      return opts.batches.length;
    },
  };

  const client: KafkaClient = {
    producer: () => producer,
    consumer: () => consumer,
    admin: () => admin,
  };

  return {
    client,
    consumer,
    dispatchedVia,
    committed,
    subscriptions,
    sought,
    async revoke(partition) {
      await revoked?.({ topic: opts.topic, partitions: [partition] });
    },
  };
}

describe("KafkaTopic — subscribe", () => {
  it("delivers messages in order via eachMessage", async () => {
    const { client, dispatchedVia } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 1 }, offset: "0" },
          { value: { n: 2 }, offset: "1" },
        ],
      ],
    });

    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
    });

    const values = await run(topic.subscribe().take(2).toArray().orDie());
    expect(values.map((v) => v.n)).toEqual([1, 2]);
    expect(dispatchedVia.current).toBe("eachMessage");
  });

  it("preserves eachBatch boundaries when batchEmit is enabled", async () => {
    const { client, dispatchedVia } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 1 }, offset: "0" },
          { value: { n: 2 }, offset: "1" },
        ],
        [
          { value: { n: 3 }, offset: "0" },
          { value: { n: 4 }, offset: "1" },
          { value: { n: 5 }, offset: "2" },
        ],
      ],
    });
    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
      batchEmit: true,
    });

    const chunkSizes = await run(
      topic
        .subscribe()
        .take(5)
        .mapChunks((chunk) => Chunk.single(chunk.length))
        .toArray()
        .orDie(),
    );

    expect(chunkSizes).toEqual([2, 3]);
    expect(dispatchedVia.current).toBe("eachBatch");
  });

  it("delivers messages from multiple partitions", async () => {
    const { client } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 10 }, offset: "0" },
          { value: { n: 20 }, offset: "1" },
        ],
        [
          { value: { n: 30 }, offset: "0" },
          { value: { n: 40 }, offset: "1" },
        ],
      ],
    });

    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
    });

    const values = await run(topic.subscribe().take(4).toArray().orDie());
    expect(values.map((v) => v.n)).toEqual([10, 20, 30, 40]);
  });

  it("never passes BOTH eachBatch and eachMessage to the driver", async () => {
    // Regression guard: kafkajs throws a ConfigurationError when both are
    // set, so our code must commit to exactly one per run() call. The fake
    // client's run() throws if both are passed — so this test fails loudly
    // if we ever regress.
    const { client, dispatchedVia } = makeFakeKafka({
      topic: TopicName("t"),
      batches: [[{ value: { n: 1 }, offset: "0" }]],
    });
    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("t"),
      groupId: GroupId("g"),
    });
    const values = await run(topic.subscribe().take(1).toArray().orDie());
    expect(values).toEqual([{ n: 1 }]);
    expect(dispatchedVia.current).toBe("eachMessage");
  });
});

describe("KafkaTopic — subscribeAck", () => {
  it("restores assignments before delivery and checkpoints before disconnect", async () => {
    const { client, consumer } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [[{ value: { n: 1 }, offset: "0" }]],
    });
    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("managed"),
    });
    const subscription = topic.subscribeAckManaged();
    const events: string[] = [];
    const commitOffsets = consumer.commitOffsets.bind(consumer);
    consumer.commitOffsets = async (offsets) => {
      events.push("commit");
      await commitOffsets(offsets);
    };
    subscription.setPartitionLifecycle({
      assigned: async () => {
        events.push("restore-start");
        await Bun.sleep(10);
        events.push("restore-end");
      },
      revoking: async () => {
        events.push("checkpoint-start");
        await Bun.sleep(10);
        events.push("checkpoint-end");
      },
    });

    const envelopes = await run(
      subscription.stream
        .map((envelope) => {
          events.push(`deliver:${envelope.value.n}`);
          return envelope;
        })
        .take(1)
        .toArray()
        .orDie(),
    );
    await run(envelopes[0]!.ack().orDie());
    await subscription.close();

    expect(events).toEqual([
      "restore-start",
      "restore-end",
      "deliver:1",
      "checkpoint-start",
      "checkpoint-end",
      "commit",
    ]);
  });

  it("preserves acknowledgement envelope batches", async () => {
    const { client, dispatchedVia } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 1 }, offset: "0" },
          { value: { n: 2 }, offset: "1" },
          { value: { n: 3 }, offset: "2" },
        ],
      ],
    });
    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
      batchEmit: true,
    });
    const chunkSizes: number[] = [];

    const envelopes = await run(
      topic
        .subscribeAck()
        .take(3)
        .mapChunks((chunk) => {
          chunkSizes.push(chunk.length);
          return chunk;
        })
        .toArray()
        .orDie(),
    );

    expect(envelopes.map((envelope) => envelope.value.n)).toEqual([1, 2, 3]);
    expect(chunkSizes).toEqual([3]);
    expect(dispatchedVia.current).toBe("eachBatch");
  });

  it("exposes the subscription consumer as a commit handle", async () => {
    const { client, consumer, subscriptions } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 1 }, offset: "0" },
          { value: { n: 2 }, offset: "1" },
        ],
      ],
    });
    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
    });

    const subscription = topic.subscribeAckWithHandle({
      autoCommit: false,
      offset: { type: "earliest" },
    });
    expect(subscription.consumer).toBe(consumer);
    expect(await run(subscription.stream.take(1).toArray().orDie())).toHaveLength(1);
    expect(subscriptions[0]?.fromBeginning).toBe(true);
    await subscription.close();
  });

  it("applies specific replay offsets to every partition", async () => {
    const { client, sought, dispatchedVia } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [[{ value: { n: 1 }, offset: "7" }], [{ value: { n: 2 }, offset: "7" }]],
    });
    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
      batchEmit: true,
    });

    await run(
      topic
        .subscribeAck({ offset: { type: "specific", value: "7" } })
        .take(1)
        .toArray()
        .orDie(),
    );

    expect(sought).toEqual([
      { topic: TopicName("orders"), partition: PartitionId(0), offset: KafkaOffset("7") },
      { topic: TopicName("orders"), partition: PartitionId(1), offset: KafkaOffset("7") },
    ]);
    expect(dispatchedVia.current).toBe("eachBatch");
  });

  it("delivers envelopes in order with offset metadata", async () => {
    const { client, dispatchedVia } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 1 }, offset: "0" },
          { value: { n: 2 }, offset: "1" },
        ],
      ],
    });

    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
    });

    const envelopes = await run(topic.subscribeAck().take(2).toArray().orDie());
    expect(envelopes.map((e) => e.value.n)).toEqual([1, 2]);
    expect(envelopes[0]!.metadata.offset).toBe(KafkaOffset("0"));
    expect(envelopes[1]!.metadata.offset).toBe(KafkaOffset("1"));
    expect(envelopes[0]!.metadata.topic).toBe(TopicName("orders"));
    expect(envelopes[0]!.metadata.partition).toBe(PartitionId(0));
    expect(dispatchedVia.current).toBe("eachMessage");
  });

  it("commits acked offsets on shutdown flush", async () => {
    const { client, committed } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [
        [
          { value: { n: 1 }, offset: "0" },
          { value: { n: 2 }, offset: "1" },
        ],
      ],
    });

    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
    });

    // Ack while streaming (like a real handler would) — the shutdown flush
    // then commits the completed offsets.
    const values = await run(
      topic
        .subscribeAck()
        .evalMap((env) =>
          fromPromise(
            async () => {
              await env.ack();
              return env.value;
            },
            (e) => e,
          ),
        )
        .take(2)
        .toArray()
        .orDie(),
    );
    expect(values.map((v) => v.n)).toEqual([1, 2]);

    // The stream's cleanup flush is fire-and-forget — give it a tick.
    await new Promise((r) => setTimeout(r, 20));

    expect(committed).toEqual([
      [{ topic: TopicName("orders"), partition: PartitionId(0), offset: KafkaOffset("2") }],
    ]);
  });

  it("does not commit unacked offsets", async () => {
    const { client, committed } = makeFakeKafka({
      topic: TopicName("orders"),
      batches: [[{ value: { n: 1 }, offset: "0" }]],
    });

    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("orders"),
      groupId: GroupId("g"),
    });

    await run(topic.subscribeAck().take(1).toArray().orDie());
    await new Promise((r) => setTimeout(r, 20));

    expect(committed).toEqual([]);
  });
});

describe("KafkaTopic — stream-mode driver", () => {
  it("consumes via consumer.stream() when the driver exposes it", async () => {
    const messages: KafkaMessage[] = [1, 2, 3].map((n, i) => ({
      topic: TopicName("t"),
      partition: PartitionId(0),
      message: {
        key: null,
        value: JSON.stringify({ n }),
        offset: KafkaOffset(String(i)),
        timestamp: "0",
      },
    }));

    const consumer: KafkaConsumer = {
      async connect() {},
      async disconnect() {},
      async subscribe() {},
      async commitOffsets() {},
      stream() {
        return (async function* () {
          yield* messages;
          // Stay open like a live consumer.
          await new Promise(() => {});
        })();
      },
    };
    const client: KafkaClient = {
      producer: () => ({ async connect() {}, async disconnect() {}, async send() {} }),
      consumer: () => consumer,
      admin: () => ({
        async connect() {},
        async disconnect() {},
        async fetchOffsets() {
          return [];
        },
        async fetchTopicOffsetsByTimestamp() {
          return [];
        },
      }),
    };

    const topic = new KafkaTopic<{ n: number }>({
      kafka: client,
      topic: TopicName("t"),
      groupId: GroupId("g"),
    });
    const values = await run(topic.subscribe().take(3).toArray().orDie());
    expect(values.map((v) => v.n)).toEqual([1, 2, 3]);
  });
});

it("releases the shuffle admin when creating the topic fails", async () => {
  const { client } = makeFakeKafka({ topic: TopicName("orders"), batches: [] });
  let closed = 0;
  const admin = client.admin();
  admin.createTopics = async () => {
    throw new Error("denied");
  };
  admin.disconnect = async () => {
    closed++;
  };
  const shuffle = new KafkaShuffleTransport({ kafka: { ...client, admin: () => admin } });
  await expect(
    shuffle.getOrCreateRepartitionChannel({
      name: ChannelName("shuffle"),
      group: GroupId("projector"),
      codec: JsonCodec,
    }),
  ).rejects.toThrow("denied");
  expect(closed).toBe(1);
});

describe("partition processing", () => {
  const topic = TopicName("events");
  const groupId = GroupId("projector");
  const batches = [
    [
      { value: 1, offset: "0" },
      { value: 2, offset: "4" },
    ],
    [{ value: 3, offset: "8" }],
  ];

  it("allows another partition to progress while the first is blocked", async () => {
    const { client, committed } = makeFakeKafka({ topic, batches });
    const events = new KafkaTopic<number>({ kafka: client, topic, groupId, batchEmit: true });
    const gate = Promise.withResolvers<void>();
    const starts: number[] = [];
    const results = await run(
      events
        .processPartitioned({ concurrency: 2 }, (value, { partition }) =>
          fromPromise(async () => {
            starts.push(value);
            if (value === 1) await gate.promise;
            if (partition === 1) gate.resolve();
            return value * 10;
          }, String),
        )
        .take(3)
        .toArray()
        .orDie(),
    );
    expect(starts).toEqual([1, 3, 2]);
    expect(results.sort()).toEqual([10, 20, 30]);
    expect(committed).toEqual([
      [
        { topic, partition: PartitionId(0), offset: KafkaOffset("5") },
        { topic, partition: PartitionId(1), offset: KafkaOffset("9") },
      ],
    ]);
  });

  it("stops the failed partition before later work and commits only successes", async () => {
    const { client, committed } = makeFakeKafka({
      topic,
      batches: [[...batches[0]!, { value: 3, offset: "5" }]],
    });
    const events = new KafkaTopic<number>({ kafka: client, topic, groupId });
    const starts: number[] = [];
    const effect = events
      .processPartitioned({ concurrency: 2 }, (value) =>
        fromPromise(async () => {
          starts.push(value);
          if (value === 2) throw new Error("handler failed");
        }, String),
      )
      .drain()
      .orDie();
    await expect(run(effect)).rejects.toBe("Error: handler failed");
    expect(starts).toEqual([1, 2]);
    expect(committed).toEqual([[{ topic, partition: PartitionId(0), offset: KafkaOffset("1") }]]);
  });

  for (const batchEmit of [true, false]) {
    it("filters unselected partitions with batchEmit=" + batchEmit, async () => {
      const { client } = makeFakeKafka({ topic, batches });
      const events = new KafkaTopic<number>({ kafka: client, topic, groupId, batchEmit });
      expect(
        await run(
          events
            .subscribe({ partitions: [PartitionId(1)] })
            .take(1)
            .toArray()
            .orDie(),
        ),
      ).toEqual([3]);
    });
  }
});

it("allocates a fresh consumer for each sequential run of subscribeAck", async () => {
  const topic = TopicName("work");
  let opened = 0;
  let closed = 0;
  const { client } = makeFakeKafka({ topic, batches: [] });
  client.consumer = () => {
    const { consumer } = makeFakeKafka({ topic, batches: [[{ value: ++opened, offset: "0" }]] });
    consumer.disconnect = async () => {
      closed++;
    };
    return consumer;
  };
  const stream = new KafkaTopic<number>({
    kafka: client,
    topic,
    groupId: GroupId("g"),
  }).subscribeAck();
  expect(opened).toBe(0);
  for (const expected of [1, 2]) {
    expect(
      await run(
        stream
          .take(1)
          .map((e) => e.value)
          .toArray()
          .orDie(),
      ),
    ).toEqual([expected]);
    expect(closed).toBe(expected);
  }
});

it("closing during connect prevents a late group join", async () => {
  const { client, consumer, subscriptions } = makeFakeKafka({
    topic: TopicName("orders"),
    batches: [],
  });
  const connected = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  consumer.connect = () => {
    started.resolve();
    return connected.promise;
  };
  const topic = new KafkaTopic<number>({
    kafka: client,
    topic: TopicName("orders"),
    groupId: GroupId("g"),
  });
  const handle = topic.subscribeAckWithHandle({ autoCommit: false });
  const stop = new AbortController();
  const read = run(handle.stream.drain().orDie(), { signal: stop.signal }).catch(() => {});
  await started.promise;
  await handle.close();
  connected.resolve();
  await Promise.resolve();
  stop.abort();
  await read;
  expect(subscriptions).toHaveLength(0);
});

it("a terminal driver crash after startup fails message and batch consumers", async () => {
  for (const batchEmit of [false, true]) {
    const topic = TopicName("crashed");
    const { client, consumer } = makeFakeKafka({ topic, batches: [] });
    const cause = new Error("unsupported compression");
    consumer.run = async (params) => {
      setTimeout(() => params.onCrash?.(cause), 1);
    };
    const source = new KafkaTopic<number>({
      kafka: client,
      topic,
      groupId: GroupId("reader"),
      batchEmit,
    });
    for (const stream of [source.subscribe(), source.subscribeAck()]) {
      const exit = await stream.drain().runExit({ signal: AbortSignal.timeout(1000) });
      expect(exit).toMatchObject({
        _tag: "Failure",
        cause: { error: { _tag: "KafkaError", cause } },
      });
    }
  }
});

it("reads early shuffle publications without seeking past a saved group position", async () => {
  const { client, subscriptions, sought } = makeFakeKafka({
    topic: TopicName("shuffle"),
    batches: [[{ value: 42, offset: "9" }]],
  });
  const shuffle = new KafkaShuffleTransport({ kafka: client });
  const { source } = await shuffle.getOrCreateRepartitionChannel({
    name: ChannelName("shuffle"),
    group: GroupId("orders"),
    codec: JsonCodec,
  });
  try {
    expect(
      await source
        .subscribeAck()
        .take(1)
        .map((item) => item.value)
        .toArray()
        .orDie()
        .run(),
    ).toEqual([42]);
    expect(subscriptions[0]?.fromBeginning).toBe(true);
    expect(sought).toEqual([]);
  } finally {
    await shuffle.disconnect();
  }
});

it("exposes real partition streams with bounded queues, ordered writes and one consumer", async () => {
  const topic = TopicName("records");
  const { client, subscriptions, committed } = makeFakeKafka({
    topic,
    batches: [
      [
        { value: 1, offset: "4" },
        { value: 2, offset: "7" },
      ],
      [{ value: 3, offset: "0" }],
    ],
  });
  const source = new KafkaTopic<number>({ kafka: client, topic, groupId: GroupId("orders") });
  const release = Promise.withResolvers<void>();
  const starts: number[] = [];
  const result = await source
    .partitionedRecords({ bufferPerPartition: 1 })
    .map((lane) =>
      lane.evalMap((record) =>
        fromPromise(async () => {
          starts.push(record.value);
          if (record.value === 1) await release.promise;
          if (record.value === 3) release.resolve();
        }, String)
          .flatMap(() => record.ack())
          .map(() => record.value),
      ),
    )
    .parJoinUnbounded()
    .take(3)
    .toArray()
    .orDie()
    .run({ signal: AbortSignal.timeout(2000) });
  expect(result.sort()).toEqual([1, 2, 3]);
  expect(starts.indexOf(3)).toBeLessThan(starts.indexOf(2));
  expect(subscriptions).toHaveLength(1);
  expect(
    committed
      .flat()
      .map((item) => item.offset)
      .sort(),
  ).toEqual([KafkaOffset("1"), KafkaOffset("8")]);
});

it("closes the shared consumer on a failed partition without committing past failure", async () => {
  const topic = TopicName("failed");
  const { client, consumer, committed } = makeFakeKafka({
    topic,
    batches: [Array.from({ length: 12 }, (_, value) => ({ value, offset: String(value) }))],
  });
  const disconnect = consumer.disconnect.bind(consumer);
  let closes = 0;
  consumer.disconnect = async () => {
    closes++;
    await disconnect();
  };
  const source = new KafkaTopic<number>({ kafka: client, topic, groupId: GroupId("orders") });
  const result = await source
    .partitionedRecords({ bufferPerPartition: 1 })
    .map((lane) =>
      lane.evalMap((record) =>
        (record.value === 1 ? fail("write failed") : succeed(undefined)).flatMap(() =>
          record.ack(),
        ),
      ),
    )
    .parJoinUnbounded()
    .drain()
    .runExit({ signal: AbortSignal.timeout(2000) });
  expect(result).toMatchObject({ _tag: "Failure", cause: { error: "write failed" } });
  expect(closes).toBe(1);
  expect(committed.flat().map((item) => item.offset)).toEqual([KafkaOffset("1")]);
});

it("drops buffered records from a revoked partition and isolates its late acknowledgements", async () => {
  const topic = TopicName("handoff");
  const records = [
    { value: 1, offset: "10" },
    { value: 2, offset: "11" },
  ];
  const { client, consumer, revoke, committed } = makeFakeKafka({ topic, batches: [records] });
  const dispatch = consumer.run!;
  let reassign!: () => void;
  consumer.run = (options) => {
    reassign = () => {
      void dispatch(options);
    };
    return dispatch(options);
  };
  const source = new KafkaTopic<number>({
    kafka: client,
    topic,
    groupId: GroupId("orders"),
    batchEmit: true,
  });
  let opened = 0;
  const values = await source
    .partitionedRecords()
    .map((partition) => {
      opened++;
      return partition.evalMap((record) =>
        fromPromise(async () => {
          if (record.value === 1) {
            await revoke(PartitionId(0));
            expect(record.isCurrent()).toBe(false);
            records.splice(0, 2, { value: 3, offset: "4" });
            reassign();
          }
        }, String)
          .flatMap(() => record.ack())
          .map(() => record.value),
      );
    })
    .parJoinUnbounded()
    .take(2)
    .toArray()
    .orDie()
    .run({ signal: AbortSignal.timeout(2000) });
  expect(values.sort()).toEqual([1, 3]);
  expect(opened).toBe(2);
  expect(committed.flat().map((item) => item.offset)).toEqual([KafkaOffset("5")]);
});
