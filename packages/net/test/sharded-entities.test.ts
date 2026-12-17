import { expect, test } from "bun:test";
import { all, eff, fail, scoped, succeed, sync } from "@spilne/perfect-core";
import { Stream } from "@spilne/perfect-core/stream";
import {
  BinaryCodec,
  HashRing,
  Multiplexer,
  ShardedEntities,
  ShardError,
  SimulatedNetwork,
  type Member,
  type ShardFrame,
  type ShardMessage,
} from "../src";

test("shard channels correlate concurrent replies and retire former owners", async () => {
  const member = (id: string): Member<null> => ({
    id,
    address: { host: id, port: 8000 },
    state: "alive",
    incarnation: 0,
    metadata: null,
  });
  const a = member("a"),
    b = member("b");
  let members = [a, b];
  let serverView: Member<null>[] | undefined;
  const ring = HashRing.of(["a", "b"]);
  const key = Array.from({ length: 100 }, (_, i) => "key-" + i).find((k) => ring.owner(k) === "b")!;
  const codec = BinaryCodec.json<ShardFrame<number, number>>();
  const options = (self: Member<null>) => ({
    gossip: {
      self: succeed(self),
      members: sync(() => (self === b ? (serverView ?? members) : members)),
      changes: Stream.empty<never>(),
    },
    timeoutMs: 1000,
    behavior: () => ({
      initial: 0,
      receive: (n: number, { command, reply }: ShardMessage<number, number>) =>
        command < 0 ? fail("negative") : reply(n + command).map(() => n + command),
    }),
  });
  await scoped(
    eff(function* () {
      const network = yield* SimulatedNetwork.make();
      const server = yield* ShardedEntities.make({
        ...options(b),
        peer: () => fail(new ShardError({ reason: "unavailable", message: "offline" })),
      });
      const listener = yield* network.node("b").listen(b.address, {
        codec: BinaryCodec.bytes,
        handle: (connection) =>
          scoped(
            Multiplexer.make(connection, { side: "server", codec }).flatMap((mux) =>
              server.serve(mux),
            ),
          ),
      });
      const conn = yield* network.node("a").connect(listener.address, { codec: BinaryCodec.bytes });
      const mux = yield* Multiplexer.make(conn, { side: "client", codec });
      const client = yield* ShardedEntities.make({ ...options(a), peer: () => succeed(mux) });
      const counts = yield* all(Array.from({ length: 6 }, () => client.ask(key, 1)));
      expect([...counts].sort()).toEqual([1, 2, 3, 4, 5, 6]);
      expect(yield* client.localCount).toBe(0);
      expect(yield* server.localCount).toBe(1);
      yield* client.tell(key, 2);
      expect(yield* client.ask(key, 0)).toBe(8);
      expect((yield* client.ask(key, -1).exit())._tag).toBe("Failure");
      serverView = [a];
      expect(yield* client.ask(key, 1).exit()).toMatchObject({
        _tag: "Failure",
        cause: { error: { reason: "moved" } },
      });
      expect(yield* client.localCount).toBe(0);
      members = [a];
      expect(yield* server.owner(key)).toBe("a");
      expect(yield* server.localCount).toBe(0);
      expect(yield* client.ask(key, 1)).toBe(1);
      members = [];
      expect((yield* client.ask(key, 1).exit())._tag).toBe("Failure");
    }),
  )
    .orDie()
    .run();
});
