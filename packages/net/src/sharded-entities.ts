import {
  Entities,
  fromPromise,
  TaggedError,
  acquireRelease,
  awaitFiber,
  fail,
  forkDaemon,
  succeed,
  sync,
  timeoutFail,
  type Eff,
  type EntitiesOptions,
  type Reply,
  type Throws,
} from "@spilne/perfect-core";
import {
  Partition,
  StageId,
  TopologyId,
  TopologyInstanceId,
  workerInteger,
  type PartitionedStateBackend,
} from "@spilne/perfect-core/connect";
import type { Gossip, Member } from "./gossip.js";
import { HashRing } from "./hash-ring.js";
import type { Multiplexer } from "./multiplexer.js";
import type { NetError } from "./errors.js";
import type { Connection } from "./connection.js";

export type ShardFrame<C, R> =
  | { type: "ask" | "tell"; key: string; command: C }
  | { type: "reply"; value: R }
  | { type: "accepted" }
  | { type: "error"; reason: "moved" | "rejected" | "unavailable" };

export class ShardError extends TaggedError("ShardError")<{
  reason: "unavailable" | "timeout" | "moved" | "rejected" | "protocol";
  message: string;
}>() {}

export interface ShardMessage<C, R> {
  command: C;
  reply: Reply<R>;
}

export interface ShardOptions<Meta, State, C, R, E> extends EntitiesOptions<
  string,
  State,
  ShardMessage<C, R>,
  E
> {
  gossip: Pick<Gossip<Meta>, "members" | "self" | "changes">;
  /** A shared, scoped multiplexer for this protocol on the remote member. */
  peer(member: Member<Meta>): Eff<Multiplexer<ShardFrame<C, R>>, Throws<NetError | ShardError>>;
  timeoutMs: number;
  concurrency?: number;
}

type Result<A> = Eff<A, Throws<ShardError | NetError>>;
export interface ShardedEntities<C, R> {
  ask(key: string, command: C): Result<R>;
  tell(key: string, command: C): Result<void>;
  owner(key: string): Eff<string | undefined, never>;
  serve(mux: Multiplexer<ShardFrame<C, R>>): Eff<void, Throws<NetError>>;
  readonly localCount: Eff<number, never>;
}

const error = (reason: ShardError["reason"]) =>
  new ShardError({ reason, message: "Shard request " + reason });

function make<Meta, State, C, R, E = never>(
  options: ShardOptions<Meta, State, C, R, E>,
): Eff<ShardedEntities<C, R>, never> {
  const { gossip, timeoutMs, concurrency = 32 } = options;
  if (
    !Number.isSafeInteger(concurrency) ||
    concurrency < 1 ||
    !Number.isFinite(timeoutMs) ||
    timeoutMs <= 0
  )
    throw new RangeError("Shards need positive concurrency and timeoutMs");
  type Frame = ShardFrame<C, R>;
  type Request = Extract<Frame, { key: string }>;
  return gossip.self.flatMap((self) =>
    Entities.make(options).flatMap((local) => {
      let ring = HashRing.of([]);
      const refresh = gossip.members.flatMap((members) => {
        const live = new Map(members.filter((m) => m.state === "alive").map((m) => [m.id, m]));
        if (ring.nodes.length === live.size && ring.nodes.every((id) => live.has(id)))
          return succeed(live);
        ring = HashRing.of(live.keys());
        return local.retireWhere((key) => ring.owner(key) !== self.id).map(() => live);
      });
      const owner = (key: string) => refresh.map(() => ring.owner(key));
      const dispatch = ({ type, key, command }: Request): Eff<Frame, never> => {
        const work =
          type === "ask"
            ? local
                .ask<R>(key, (reply) => ({ command, reply }))
                .map((value): Frame => ({ type: "reply", value }))
            : local
                .tell(key, { command, reply: () => succeed(undefined) })
                .map((): Frame => ({ type: "accepted" }));
        return work.catch((cause) =>
          succeed<Frame>({
            type: "error",
            reason:
              cause instanceof ShardError &&
              (cause.reason === "moved" || cause.reason === "unavailable")
                ? cause.reason
                : "rejected",
          }),
        );
      };
      const first = (channel: Connection<Frame>): Result<Frame> =>
        channel.messages
          .take(1)
          .toArray()
          .flatMap(([value]) => (value ? succeed(value) : fail(error("protocol"))));
      const request = (message: Request): Result<Frame> =>
        timeoutFail(
          refresh
            .flatMap((members): Result<Frame> => {
              const id = ring.owner(message.key);
              if (id === self.id) return dispatch(message);
              const member = id === undefined ? undefined : members.get(id);
              if (!member) return fail(error("unavailable"));
              return options
                .peer(member)
                .flatMap((mux) => mux.open)
                .flatMap((channel) =>
                  channel
                    .send(message)
                    .flatMap(() => first(channel))
                    .ensuring(channel.close),
                );
            })
            .flatMap((frame) =>
              frame.type === "error" ? fail(error(frame.reason)) : succeed(frame),
            ),
          timeoutMs,
          () => error("timeout"),
        );
      const serveOne = (channel: Connection<Frame>) =>
        timeoutFail(
          first(channel).flatMap((frame): Result<void> => {
            if ((frame.type !== "ask" && frame.type !== "tell") || typeof frame.key !== "string")
              return fail(error("protocol"));
            return owner(frame.key)
              .flatMap((id) =>
                id === self.id
                  ? dispatch(frame)
                  : succeed<Frame>({ type: "error", reason: "moved" }),
              )
              .flatMap((response) => channel.send(response));
          }),
          timeoutMs,
          () => error("timeout"),
        )
          .catch(() => succeed(undefined))
          .ensuring(channel.close);
      const api: ShardedEntities<C, R> = {
        owner,
        localCount: local.count,
        ask: (key, command) =>
          request({ type: "ask", key, command }).flatMap((frame) =>
            frame.type === "reply" ? succeed(frame.value) : fail(error("protocol")),
          ),
        tell: (key, command) =>
          request({ type: "tell", key, command }).flatMap((frame) =>
            frame.type === "accepted" ? succeed(undefined) : fail(error("protocol")),
          ),
        serve: (mux) => mux.incoming.parEvalMapUnordered(concurrency, serveOne).drain(),
      };
      return acquireRelease(
        forkDaemon(gossip.changes.forEach(() => refresh.map(() => undefined))),
        (fiber) => sync(() => fiber.interrupt()).flatMap(() => awaitFiber(fiber)),
      ).map(() => api);
    }),
  );
}

export interface DurableShardOptions<Meta, State, C, R> extends Omit<
  ShardOptions<Meta, undefined, C, R, never>,
  "behavior"
> {
  namespace: string;
  backend: PartitionedStateBackend<State>;
  leaseMs: number;
  initial(key: string): State;
  transition(state: State, command: C, key: string): { state: State; reply: R };
}

/** Acquire a fresh fenced lease for each command. A moved actor can therefore recover
 * from the shared store without depending on the previous process for a handoff.
 */
function durable<Meta, State, C, R>(
  options: DurableShardOptions<Meta, State, C, R>,
): Eff<ShardedEntities<C, R>, never> {
  const { backend, namespace, leaseMs } = options;
  workerInteger("leaseMs", leaseMs);
  if (!namespace.trim()) throw new TypeError("Expected a shard namespace");
  const topologyId = TopologyId("shard/" + encodeURIComponent(namespace));
  return make<Meta, undefined, C, R, ShardError>({
    ...options,
    behavior: (key) => ({
      initial: undefined,
      receive: (_, { command, reply }) =>
        fromPromise(
          async () => {
            const scope = {
              topologyId,
              stageId: StageId("key/" + encodeURIComponent(key)),
              partition: Partition(0),
            };
            const lease = await backend.acquire({
              scope,
              leaseMs,
              ownerId: TopologyInstanceId(crypto.randomUUID()),
            });
            if (!lease) throw error("unavailable");
            try {
              const snapshot = await backend.load(lease);
              if (!snapshot) throw error("moved");
              const state = snapshot.values.has("state")
                ? snapshot.values.get("state")!
                : options.initial(key);
              const next = options.transition(state, command, key);
              const result = await backend.commit({
                lease,
                mutations: [{ type: "put", key: "state", value: next.state }],
              });
              if (result !== "committed") throw error("moved");
              return next.reply;
            } finally {
              await backend.release(lease);
            }
          },
          (cause) => (cause instanceof ShardError ? cause : error("rejected")),
        )
          .flatMap(reply)
          .map(() => undefined),
    }),
  });
}

export const ShardedEntities = { make, durable };
