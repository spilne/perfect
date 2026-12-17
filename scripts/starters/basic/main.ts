import { fail, succeed } from "@spilne/perfect-core";

export function quote(country: string) {
  const price = country === "CA" ? succeed(800) : fail({ _tag: "NoRate" as const, country });
  return price
    .map((cents) => `Shipping costs ${cents} cents`)
    .catchTag("NoRate", (error) => succeed(`No rate for ${error.country}`))
    .app();
}

if (import.meta.main) console.log(await quote(Bun.argv[2] ?? "CA").run());
