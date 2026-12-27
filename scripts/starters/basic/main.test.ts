import { expect, test } from "bun:test";
import { quote } from "./main";

test("quotes supported routes and recovers from a missing rate", async () => {
  expect(await quote("CA").run()).toBe("Shipping costs 800 cents");
  expect(await quote("NZ").run()).toBe("No rate for NZ");
});
