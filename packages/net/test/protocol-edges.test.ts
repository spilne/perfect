import { describe, expect, test } from "bun:test";
import * as net from "node:net";
import {
  Retry,
  async,
  eff,
  fail,
  fork,
  join,
  provide,
  scoped,
  sleep,
  succeed,
  suspend,
  sync,
  timeoutOption,
  type Eff,
} from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import { WebSocketServer } from "ws";
import {
  BinaryCodec,
  ConnectError,
  Gossip,
  Multiplexer,
  Recorder,
  Resilient,
  SimulatedNetwork,
  Tcp,
  Transport,
  WebSocketClient,
  type Connection,
} from "../src";

describe("framing", () => {
  test("a connection closed in the middle of a message fails the stream", async () => {
    const server = net.createServer((socket) => socket.end(Buffer.from([0, 0, 0, 10, 1, 2])));
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as net.AddressInfo;
    const result = await Tcp.connect({ host: "127.0.0.1", port }, { codec: BinaryCodec.bytes })
      .use((connection) => connection.messages.toArray().either())
      .orDie()
      .run();
    server.close();
    expect(result._tag).toBe("Left");
  });
});

/** A client multiplexer against a server that only does what `serve` says. */
const withRawServer = <A>(
  serve: (connection: Connection<Uint8Array>) => Eff<unknown, never>,
  body: (mux: Multiplexer<string>) => Eff<A, never>,
): Promise<A> =>
  scoped(
    SimulatedNetwork.make().flatMap((network) =>
      network
        .node("server")
        .listen({ host: "server", port: 1 }, { codec: BinaryCodec.bytes, handle: serve })
        .flatMap(() =>
          network.node("client").connect({ host: "server", port: 1 }, { codec: BinaryCodec.bytes }),
        )
        .flatMap((connection) =>
          Multiplexer.make(connection, { side: "client", codec: strict, window: 1 }),
        )
        .flatMap(body),
    ),
  )
    .orDie()
    .run();

const strict: BinaryCodec<string> = {
  encode: (message) => {
    if (message === "bad") throw new Error("not encodable");
    return BinaryCodec.utf8.encode(message);
  },
  decode: BinaryCodec.utf8.decode,
};

const OPEN = 1;

/** Lets each channel send one message, then never reads or answers. */
const grantsOne = (connection: Connection<Uint8Array>) =>
  connection.messages
    .forEach((frame) =>
      frame[0] === OPEN
        ? connection.send(new Uint8Array([3, ...frame.subarray(1, 5), 0, 0, 0, 1]))
        : succeed(undefined),
    )
    .orDie();

describe("Multiplexer flow control", () => {
  test("a message that can't be encoded doesn't use up credit", async () => {
    const result = await withRawServer(grantsOne, (mux) =>
      eff(function* () {
        const channel = yield* mux.open;
        yield* channel.send("bad").either();
        return yield* timeoutOption(
          channel.send("good").map(() => "sent"),
          200,
        );
      }).orDie(),
    );
    expect(result).toBe("sent");
  });

  test("closing a channel releases a sender waiting for credit", async () => {
    const result = await withRawServer(grantsOne, (mux) =>
      eff(function* () {
        const channel = yield* mux.open;
        yield* channel.send("one");
        const blocked = yield* fork(channel.send("two").either());
        yield* sleep(10);
        yield* channel.close;
        return yield* timeoutOption(
          join(blocked).map((sent) => sent._tag),
          200,
        );
      }).orDie(),
    );
    expect(result).toBe("Left");
  });

  test("closing a channel ends its messages for someone still reading", async () => {
    const result = await withRawServer(grantsOne, (mux) =>
      eff(function* () {
        const channel = yield* mux.open;
        const reading = yield* fork(channel.messages.toArray().orDie());
        yield* sleep(10);
        yield* channel.close;
        return yield* timeoutOption(join(reading), 200);
      }).orDie(),
    );
    expect(result).toEqual([]);
  });

  test("a truncated credit frame ends the connection", async () => {
    const result = await withRawServer(
      (connection) =>
        connection.messages
          .take(1)
          .forEach(() =>
            connection
              .send(new Uint8Array([3, 0, 0, 0, 1]))
              .flatMap(() => connection.send(new Uint8Array([2, 0, 0, 0, 1, 104, 105]))),
          )
          .flatMap(() => sleep(1_000))
          .orDie(),
      (mux) =>
        eff(function* () {
          const channel = yield* mux.open;
          return yield* channel.messages.take(1).toArray();
        }).orDie(),
    );
    expect(result).toEqual([]);
  });
});

describe("WebSocketClient", () => {
  test("closes the socket after a message it can't decode", async () => {
    const server = new WebSocketServer({ port: 0 });
    let serverSawClose!: (code: number) => void;
    const closed = new Promise<number>((resolve) => (serverSawClose = resolve));
    server.on("connection", (socket) => {
      socket.on("close", serverSawClose);
      socket.send("not json");
    });
    await new Promise<void>((resolve) => server.once("listening", resolve));
    const { port } = server.address() as net.AddressInfo;
    const code = await WebSocketClient.connect(`ws://127.0.0.1:${port}`, {
      codec: BinaryCodec.json<number>(),
    })
      .use((connection) =>
        connection.messages
          .toArray()
          .either()
          .flatMap(() =>
            timeoutOption(
              async<number, never>((resume) => void closed.then((c) => resume(succeed(c)))),
              500,
            ),
          ),
      )
      .orDie()
      .run();
    server.close();
    expect(code).toBe(4007);
  });
});

describe("Resilient", () => {
  test("stops reconnecting once closed", async () => {
    let attempts = 0;
    let breakConnection!: () => void;
    const first: Connection<number> = {
      remote: "first",
      send: () => succeed(undefined),
      messages: Stream.fromEffect(
        async<number, never>((resume) => {
          breakConnection = () => resume(succeed(0));
        }),
      ),
      close: succeed(undefined),
    };
    const open = suspend(() =>
      ++attempts === 1 ? succeed(first) : fail(new ConnectError({ address: "x", message: "down" })),
    );
    const counts = await scoped(
      eff(function* () {
        const connection = yield* Resilient.connect(open, {
          retry: Retry.exponential({ initial: 5 }).withMaxDelay(5),
        });
        const reading = yield* fork(connection.messages.drain().either());
        yield* sleep(10);
        yield* sync(() => breakConnection());
        yield* sleep(20);
        yield* connection.close;
        const atClose = attempts;
        yield* sleep(40);
        const ended = yield* timeoutOption(join(reading), 200);
        return { later: attempts - atClose, ended: ended !== undefined };
      }),
    )
      .orDie()
      .run();
    expect(counts).toEqual({ later: 0, ended: true });
  });
});

describe("Gossip", () => {
  test("a restarted member overrules the higher incarnation others remember", async () => {
    type Meta = string;
    type Wire = { type: "ping" | "ack"; members: unknown[] };
    const codec = BinaryCodec.json<Wire>();
    const address = { host: "a", port: 1 };
    const incarnation = await scoped(
      SimulatedNetwork.make().flatMap((network) =>
        provide(
          Gossip.join<Meta>({ id: "a", address, metadata: "new", intervalMs: 60_000 }),
          Transport,
          network.node("a"),
        ).flatMap((gossip) =>
          network
            .node("b")
            .connect(address, { codec })
            .flatMap((connection) =>
              connection
                .send({
                  type: "ping",
                  members: [{ id: "a", address, state: "alive", incarnation: 5, metadata: "old" }],
                })
                .flatMap(() => connection.messages.take(1).toArray()),
            )
            .flatMap(() => gossip.self.map((self) => self.incarnation)),
        ),
      ),
    )
      .orDie()
      .run();
    expect(incarnation).toBe(6);
  });
});

describe("Recorder", () => {
  test("a reply that arrives before send completes is recorded after it", async () => {
    let answer!: (message: string) => void;
    let finishSend!: () => void;
    const slow: Connection<string> = {
      remote: "slow",
      send: () =>
        async<void, never>((resume) => {
          finishSend = () => resume(succeed(undefined));
          answer("reply");
        }),
      messages: Stream.fromEffect(
        async<string, never>((resume) => {
          answer = (message) => resume(succeed(message));
        }),
      ),
      close: succeed(undefined),
    };
    const transcript = await eff(function* () {
      const recorder = yield* Recorder.wrap(slow);
      const reading = yield* fork(recorder.connection.messages.toArray());
      yield* sleep(5);
      const sending = yield* fork(recorder.connection.send("request"));
      yield* join(reading);
      yield* sync(() => finishSend());
      yield* join(sending);
      return yield* recorder.transcript;
    })
      .orDie()
      .run();
    expect(transcript.map((entry) => entry.direction)).toEqual(["sent", "received"]);
  });
});
