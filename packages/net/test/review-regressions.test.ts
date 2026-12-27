import { describe, expect, test } from "bun:test";
import { all, async, eff, provide, scoped, succeed, timeoutOption } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import {
  BinaryCodec,
  Gossip,
  Multiplexer,
  SimulatedNetwork,
  Transport,
  type Connection,
} from "../src";
import { FrameReader, encodeFrame } from "../src/frames";

const never = async<never, never>(() => {});

test("a steady stream of small frames doesn't grow the reader's buffer", () => {
  const reader = new FrameReader();
  // Every chunk ends in the middle of a frame, so the buffer is never empty.
  const frame = encodeFrame(new Uint8Array(96));
  let count = reader.push(frame.subarray(0, 50)).length;
  const chunk = new Uint8Array([...frame.subarray(50), ...frame.subarray(0, 50)]);
  for (let i = 0; i < 20_000; i++) count += reader.push(chunk).length;
  expect(count).toBe(20_000);
  const { buffer } = reader as unknown as { buffer: Uint8Array };
  expect(buffer.length).toBeLessThan(1024);
});

describe("a multiplexer whose connection has no room to send", () => {
  const openFrame = (id: number) => new Uint8Array([1, 0, 0, 0, id, 0, 0, 0, 8]);
  const stuck = (frames: Uint8Array[]): Connection<Uint8Array> => ({
    remote: "stuck",
    send: () => never,
    messages: Stream.fromArray(frames).concat(Stream.fromEffect(never)),
    close: succeed(undefined),
  });
  const codec = BinaryCodec.utf8;

  test("keeps reading while its answers wait", async () => {
    const accepted = await scoped(
      Multiplexer.make(stuck([openFrame(1), openFrame(3)]), { side: "server", codec }).flatMap(
        (mux) => timeoutOption(mux.incoming.take(2).toArray(), 500),
      ),
    )
      .orDie()
      .run();
    expect(accepted?.length).toBe(2);
  });

  test("forgets a channel whose opening was given up", async () => {
    const open = await scoped(
      Multiplexer.make(stuck([]), { side: "client", codec }).flatMap((mux) =>
        timeoutOption(mux.open, 10).flatMap(() => mux.stats.map((stats) => stats.openChannels)),
      ),
    )
      .orDie()
      .run();
    expect(open).toBe(0);
  });
});

test("a burst of channels over one connection is queued, not refused", async () => {
  const codec = BinaryCodec.utf8;
  const answers = await scoped(
    eff(function* () {
      const network = yield* SimulatedNetwork.make();
      const listener = yield* network.node("server").listen(
        { host: "server", port: 0 },
        {
          codec: BinaryCodec.bytes,
          handle: (connection) =>
            scoped(
              Multiplexer.make(connection, { side: "server", codec }).flatMap((mux) =>
                mux.incoming
                  .parEvalMapUnordered(4, (channel) =>
                    channel.messages
                      .take(1)
                      .forEach((message) => channel.send(message))
                      .ensuring(channel.close),
                  )
                  .drain(),
              ),
            ),
        },
      );
      const connection = yield* network
        .node("client")
        .connect(listener.address, { codec: BinaryCodec.bytes });
      const mux = yield* Multiplexer.make(connection, { side: "client", codec });
      const ask = (text: string) =>
        mux.open.flatMap((channel) =>
          channel
            .send(text)
            .flatMap(() => channel.messages.take(1).toArray())
            .ensuring(channel.close),
        );
      return yield* all(Array.from({ length: 400 }, (_, i) => ask(String(i))));
    }),
  )
    .orDie()
    .run();
  expect(answers.flat()).toEqual(Array.from({ length: 400 }, (_, i) => String(i)));
});

describe("Gossip", () => {
  const codec = BinaryCodec.json<Record<string, unknown>>();
  const address = { host: "a", port: 1 };
  const member = (id: string, extra: Record<string, unknown> = {}) => ({
    id,
    address: { host: id, port: 1 },
    state: "alive",
    incarnation: 0,
    metadata: "",
    ...extra,
  });

  /** Pings member "a" with each list in turn; returns the members of each answer. */
  const answersOf = (lists: unknown[][], options: { maxMessageBytes?: number } = {}) =>
    scoped(
      SimulatedNetwork.make().flatMap((network) =>
        provide(
          Gossip.join<string>({ id: "a", address, metadata: "", intervalMs: 60_000, ...options }),
          Transport,
          network.node("a"),
        ).flatMap(() =>
          network
            .node("b")
            .connect(address, { codec })
            .flatMap((connection) =>
              Stream.fromArray(lists)
                .forEach((members) => connection.send({ type: "ping", members }))
                .flatMap(() => connection.messages.take(lists.length).toArray()),
            ),
        ),
      ),
    )
      .orDie()
      .run()
      .then((replies) => replies.map((reply) => reply.members as ReturnType<typeof member>[]));

  test("news at the last incarnation can't push a member past what others accept", async () => {
    const last = 2 ** 40;
    const [first, second] = await answersOf([
      [member("a", { state: "suspect", incarnation: last })],
      [member("a", { state: "suspect", incarnation: last - 1 })],
    ]);
    expect(first![0]!.incarnation).toBe(0);
    expect(second![0]!.incarnation).toBe(last);
  });

  test("answers stay within the message limit and get round to every member", async () => {
    const maxMessageBytes = 4_096;
    const ids = Array.from({ length: 20 }, (_, i) => `m${i}`);
    const teach = ids.map((id) => [member(id, { metadata: "x".repeat(500) })]);
    const asks = Array.from({ length: 20 }, () => []);
    const answers = await answersOf([...teach, ...asks], { maxMessageBytes });
    const seen = new Set<string>();
    for (const members of answers.slice(ids.length)) {
      const bytes = JSON.stringify({ type: "ack", members }).length;
      expect(bytes).toBeLessThanOrEqual(maxMessageBytes);
      for (const { id } of members) seen.add(id);
    }
    expect([...seen].sort()).toEqual(["a", ...ids].sort());
  });

  test("metadata that can never fit in a message is refused at once", async () => {
    const joining = answersOf([], { maxMessageBytes: 80 });
    await expect(joining).rejects.toThrow("doesn't fit");
  });
});
