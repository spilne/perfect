import { describe, expect, test } from "bun:test";
import {
  decodeCanonical,
  ed25519Signer,
  encodeCanonical,
  formatSignedCheckpoint,
  leafHash,
  nodeHash,
  parseSignedCheckpoint,
  signCheckpoint,
  verifyCheckpoint,
  verifyConsistency,
} from "../src";

const signer = ed25519Signer(new Uint8Array(32).fill(7));
const key = { name: "operator", publicKey: signer.publicKey };
const signedAs = (origin: string) =>
  signCheckpoint({
    checkpoint: { origin, size: 1, rootHash: leafHash(Uint8Array.of(1)) },
    name: key.name,
    signer,
  });

describe("canonical encoding", () => {
  test("refuses strings that would share bytes with another string", () => {
    expect(() => encodeCanonical("\ud800")).toThrow(TypeError);
    expect(() => encodeCanonical({ "\udc00": 1 })).toThrow(TypeError);
  });

  test("keeps a leading byte order mark", () => {
    expect(decodeCanonical(encodeCanonical("\ufeffabc"))).toBe("\ufeffabc");
  });

  test("every integer that can be written can be read back", () => {
    const largest = 2n ** 706n - 1n;
    expect(decodeCanonical(encodeCanonical(largest))).toBe(largest);
    expect(() => encodeCanonical(2n ** 706n)).toThrow(RangeError);
  });

  test("a very long array can be encoded", () => {
    const items = new Array<number>(300_000).fill(1);
    expect(decodeCanonical(encodeCanonical(items))).toEqual(items);
  });
});

describe("checkpoints", () => {
  test("a trusted key listed twice counts once towards the threshold", () => {
    const signed = signedAs("example.com/log");
    expect(verifyCheckpoint({ signed, trusted: [key, key], threshold: 1 })).toBe(true);
    expect(verifyCheckpoint({ signed, trusted: [key, key], threshold: 2 })).toBe(false);
  });

  test("a signature of an unknown kind doesn't hide the ones we know", () => {
    const other = Buffer.alloc(4 + 72, 1).toString("base64");
    const text = `${formatSignedCheckpoint(signedAs("example.com/log"))}— witness ${other}\n`;
    const signed = parseSignedCheckpoint(text);
    expect(signed.signatures.length).toBe(2);
    expect(verifyCheckpoint({ signed, trusted: [key], threshold: 1 })).toBe(true);
    expect(formatSignedCheckpoint(signed)).toBe(text);
  });

  test("extension lines are kept and covered by the signature", () => {
    const { checkpoint } = signedAs("example.com/log");
    const extended = { ...checkpoint, extensions: ["policy v2"] };
    const text = formatSignedCheckpoint(
      signCheckpoint({ checkpoint: extended, name: key.name, signer }),
    );
    const signed = parseSignedCheckpoint(text);
    expect(signed.checkpoint).toEqual(extended);
    expect(verifyCheckpoint({ signed, trusted: [key], threshold: 1 })).toBe(true);
    const altered = parseSignedCheckpoint(text.replace("policy v2", "policy v3"));
    expect(verifyCheckpoint({ signed: altered, trusted: [key], threshold: 1 })).toBe(false);
  });

  test("an origin that starts with a byte order mark still verifies", () => {
    const signed = parseSignedCheckpoint(formatSignedCheckpoint(signedAs("\ufefflog")));
    expect(verifyCheckpoint({ signed, trusted: [key], threshold: 1 })).toBe(true);
  });
});

test("consistency proofs work from sizes past 32 bits", () => {
  const fromRoot = leafHash(Uint8Array.of(1));
  const added = leafHash(Uint8Array.of(2));
  for (const exponent of [4, 30, 31, 32, 40]) {
    const fromSize = 2 ** exponent;
    const toRoot = nodeHash({ left: fromRoot, right: added });
    const params = { fromSize, fromRoot, toSize: fromSize + 1, toRoot, proof: [added] };
    expect(verifyConsistency(params)).toBe(true);
  }
});
