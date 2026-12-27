import { eff, fail, forAll, Gen, provide, Random, succeed, TestRandom, Transactor } from "../src";
import { assertEq } from "./_assert";

// >>> example: shipping
const shipping = (country: string) =>
  country === "CA" ? succeed(800) : fail({ _tag: "NoRate" as const, country });

const quote = (country: string) =>
  shipping(country)
    .map((cents) => `Shipping: $${(cents / 100).toFixed(2)}`)
    .catchTag("NoRate", ({ country }) => succeed(`Contact us for shipping to ${country}`));

assertEq(await quote("CA").run(), "Shipping: $8.00");
assertEq(await quote("NZ").run(), "Contact us for shipping to NZ");
// <<< example

// >>> example: reserve-stock
const { transactor, table } = Transactor.memory();
const stock = table<number>("stock");
await transactor.transact(stock.set("mug", 5)).run();

const reserve = (sku: string) =>
  eff(function* () {
    const available = (yield* stock.get(sku)) ?? 0;
    if (available === 0) return yield* fail({ _tag: "SoldOut" as const, sku });
    yield* stock.set(sku, available - 1);
  });

const checkout = transactor.transact(function* () {
  yield* reserve("mug");
  yield* reserve("tea");
  return "confirmed";
});

const message = await checkout.catchTag("SoldOut", ({ sku }) => succeed(`Sold out: ${sku}`)).run();
assertEq(message, "Sold out: tea");
assertEq(stock.snapshot().get("mug"), 5);
// <<< example

// >>> example: discount
const cart = Gen.object({
  subtotal: Gen.int(0, 100_001),
  coupon: Gen.int(0, 5_001),
});
const total = (subtotal: number, coupon: number) => Math.max(0, subtotal - coupon);

const check = forAll(cart, 500, ({ subtotal, coupon }) => {
  const due = total(subtotal, coupon);
  return due >= 0 && due <= subtotal;
});

await provide(check, Random, new TestRandom(42)).orDie().run();
// <<< example
