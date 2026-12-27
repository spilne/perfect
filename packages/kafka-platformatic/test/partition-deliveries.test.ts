import { expect, test } from "bun:test";
import { PartitionDeliveries } from "../src/partition-deliveries";

test("a retained classic partition drains buffered records before the broker refetch overlaps", () => {
  const deliveries = new PartitionDeliveries();
  deliveries.assign([0, 1], 3);
  expect(deliveries.accept(0, 2073n, 3)).toBe(true);
  deliveries.assign([0], 4);
  expect(deliveries.accept(0, 2538n, 3)).toBe(true);
  expect(deliveries.accept(0, 85n, 4)).toBe(false);
  expect(deliveries.accept(0, 2538n, 4)).toBe(false);
  expect(deliveries.accept(0, 2542n, 4)).toBe(true);
  expect(deliveries.accept(1, 20n, 3)).toBe(false);
});

test("a new owner can replay uncommitted work, but stale buffered records cannot jump the cursor", () => {
  const deliveries = new PartitionDeliveries();
  deliveries.assign([0], 3);
  expect(deliveries.accept(0, 500n, 3)).toBe(true);
  deliveries.assign([], 4);
  deliveries.assign([0], 5);
  expect(deliveries.accept(0, 501n, 3)).toBe(false);
  expect(deliveries.accept(0, 100n, 5)).toBe(true);
  expect(deliveries.accept(0, 500n, 5)).toBe(true);
});
