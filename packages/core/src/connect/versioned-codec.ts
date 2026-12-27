import type { Codec } from "./codec.js";

export class MessageVersionError extends Error {
  readonly _tag = "MessageVersionError";
  constructor(
    readonly reason: "malformed" | "unsupported",
    readonly version?: number,
  ) {
    super(
      reason === "malformed"
        ? "Expected a message with a positive integer version and payload"
        : "Unsupported message version " + version,
    );
  }
}

export interface VersionedCodec<T, V extends number> extends Codec<T> {
  readonly version: V;
  encode(value: T): { version: V; payload: unknown };
  upgrade<U, const W extends number>(options: {
    version: W;
    codec: Codec<U>;
    migrate: (previous: T) => NoInfer<U>;
  }): VersionedCodec<U, W>;
}

function valid(version: unknown): version is number {
  return typeof version === "number" && Number.isSafeInteger(version) && version > 0;
}

export function versionedCodec<T, const V extends number>(options: {
  version: V;
  codec: Codec<T>;
  acceptUnversioned?: boolean;
}): VersionedCodec<T, V> {
  const { version, codec, acceptUnversioned } = options;
  if (!valid(version)) throw new RangeError("Expected a positive integer message version");
  return build(version, codec, acceptUnversioned ? version : undefined, (incoming, payload) => {
    if (incoming !== version) throw new MessageVersionError("unsupported", incoming);
    return codec.decode(payload);
  });
}

function build<T, V extends number>(
  version: V,
  codec: Codec<T>,
  legacy: number | undefined,
  read: (version: number, payload: unknown) => T,
): VersionedCodec<T, V> {
  return {
    version,
    encode: (value) => ({ version, payload: codec.encode(value) }),
    decode(raw) {
      if (typeof raw !== "object" || raw === null || !Object.hasOwn(raw, "version")) {
        if (legacy !== undefined) return read(legacy, raw);
        throw new MessageVersionError("malformed");
      }
      const envelope = raw as Record<string, unknown>;
      if (!valid(envelope.version) || !Object.hasOwn(raw, "payload"))
        throw new MessageVersionError("malformed");
      return read(envelope.version, envelope.payload);
    },
    upgrade({ version: next, codec: target, migrate }) {
      if (!valid(next) || next <= version) throw new RangeError("Message versions must increase");
      return build(next, target, legacy, (incoming, payload) =>
        incoming === next ? target.decode(payload) : migrate(read(incoming, payload)),
      );
    },
  };
}
