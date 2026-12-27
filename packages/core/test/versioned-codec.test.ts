import { test, expect } from "bun:test";
import { versionedCodec, MessageVersionError, codecFromSchema } from "../src/connect";

const text = codecFromSchema({
  parse(raw: unknown) {
    if (typeof raw !== "string") throw new TypeError("expected text");
    return raw;
  },
});
const v1 = versionedCodec({ version: 1, codec: text, acceptUnversioned: true });
const v2 = v1.upgrade({
  version: 2,
  codec: {
    encode: (n: number) => String(n),
    decode: (raw: unknown) => Number(text.decode(raw)),
  },
  migrate: (s) => s.length,
});
const current = v2.upgrade({ version: 4, codec: text, migrate: (n) => n.toFixed(1) });

test("decodes historical wire formats and migrates forward once per step", () => {
  expect(current.decode("hello")).toBe("5.0");
  expect(current.decode(v1.encode("abc"))).toBe("3.0");
  expect(current.decode(v2.encode(42))).toBe("42.0");
  expect(current.decode(current.encode("same"))).toBe("same");
  expect(v2.encode(2)).toEqual({ version: 2, payload: "2" });
  expect(v1.decode(v1.encode("abc"))).toBe("abc");
});

test("invalid and future envelopes never fall back to the legacy parser", () => {
  for (const raw of [
    { version: 4 },
    { version: 1, payload: undefined },
    { version: 0, payload: "x" },
    { version: 5, payload: "x" },
    { version: "2", payload: "x" },
  ]) {
    expect(() => current.decode(raw)).toThrow(raw.version === 1 ? TypeError : MessageVersionError);
  }
  expect(() => versionedCodec({ version: 1, codec: text }).decode("raw")).toThrow(
    MessageVersionError,
  );
  expect(() => v2.upgrade({ version: 2, codec: text, migrate: String })).toThrow(RangeError);
});
