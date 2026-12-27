// #region full
import { Stream } from "@spilne/perfect-core/stream";

export const orders = [
  { id: 101, paid: true },
  { id: 102, paid: false },
  { id: 103, paid: true },
  { id: 104, paid: true },
  { id: 105, paid: false },
  { id: 106, paid: true },
];

// #region pipeline
export const paidOrders = (limit = 2) =>
  Stream.fromArray(orders)
    .filter((order) => order.paid)
    .map((order) => order.id)
    .take(limit)
    .toArray()
    .run();
// #endregion pipeline

if (import.meta.main) paidOrders(2).then(console.log); // [101, 103]
// #endregion full
