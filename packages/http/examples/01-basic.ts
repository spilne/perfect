import { z } from "zod";
import { succeed } from "@spilne/perfect-core";
import { httpFetch, httpFetchOk, httpRequest } from "../src";
import { assertEq } from "./_assert";

// >>> example: tier-1-raw
const response = await httpFetch({
  url: "https://example.com/users/42",
  transport: { execute: () => succeed(new Response(null, { status: 404 })) },
})
  .orDie()
  .run();
assertEq(response.status, 404);
// <<< example

// >>> example: tier-2-status-check
const message = await httpFetchOk({
  url: "https://example.com/users/42",
  transport: { execute: () => succeed(new Response(null, { status: 404 })) },
})
  .map(() => "Profile found")
  .catchTag("HttpStatusError", (error) => succeed(`Profile unavailable (${error.status})`))
  .orDie()
  .run();
assertEq(message, "Profile unavailable (404)");
// <<< example

// >>> example: tier-3-validated
const user = await httpRequest({
  url: "https://example.com/users/42",
  schema: z.object({ id: z.number(), name: z.string() }),
  transport: { execute: () => succeed(Response.json({ id: 42, name: "Ada" })) },
})
  .orDie()
  .run();
assertEq(user, { id: 42, name: "Ada" });
// <<< example

// >>> example: status-error
const profile = await httpRequest({
  url: "https://example.com/users/42",
  schema: z.object({ name: z.string() }),
  transport: { execute: () => succeed(Response.json({ name: null })) },
})
  .map((user) => user.name)
  .catchTag("HttpParseError", () => succeed("Invalid profile"))
  .orDie()
  .run();
assertEq(profile, "Invalid profile");
// <<< example
