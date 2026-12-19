import { describe, expect, test } from "bun:test";
import { evaluateSource } from "../src/runtime";
import { scenarios } from "../src/scenarios";

describe("StackBlitz playground scenarios", () => {
  for (const scenario of scenarios) {
    test(scenario.title, async () => {
      const result = await evaluateSource(scenario.source);
      expect(result).toBeDefined();
      expect(JSON.stringify(result)).not.toContain("[object Object]");
    });
  }

  test("reports invalid edits", async () => {
    expect(evaluateSource("return Stream.missing();")).rejects.toBeInstanceOf(Error);
  });
});

test("record recovery keeps processing after a rejected order", async () => {
  const scenario = scenarios.find(({ id }) => id === "recover-record")!;
  expect(await evaluateSource(scenario.source)).toEqual([
    { status: "accepted", quantity: 4 },
    { status: "rejected", quantity: 0 },
    { status: "accepted", quantity: 2 },
  ]);
});

test("the opening stream counts paid orders after filtering", async () => {
  const first = scenarios[0]!;
  expect(first.id).toBe("paid-orders");
  expect(await evaluateSource(first.source)).toEqual([101, 103]);
  expect(await evaluateSource(first.source.replace(".take(2)", ".take(3)"))).toEqual([
    101, 103, 104,
  ]);
});
