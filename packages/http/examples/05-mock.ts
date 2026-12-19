// MockHttpClient — record calls, return canned responses, assert behavior.
//
// Run: bun packages/http/examples/05-mock.ts

import { z } from "zod";
import { succeed } from "@spilne/perfect-core";
import { MockHttpClient, retryHttp } from "../src";
import { assertEq } from "./_assert";

// >>> example: http-quickstart
const UserSchema = z.object({ id: z.number(), name: z.string() });

const mock = new MockHttpClient();
mock.onSequence("GET", "/users/1", [MockHttpClient.fail(503), { id: 1, name: "alice" }]);

const lookup = mock.get("/users/1", UserSchema);
const user = await retryHttp(lookup, { baseDelayMs: 1 }).orDie().run();
assertEq(user, { id: 1, name: "alice" });
assertEq(mock.calledTimes("GET", "/users/1"), 2);
// <<< example

// >>> example: mock-basic
assertEq(mock.calledTimes("GET", "/users/1"), 2);
// <<< example

// >>> example: mock-failure
// MockHttpClient.fail builds an HttpStatusError for use as a route response.
mock.reset();
mock.on("GET", "/users/999", MockHttpClient.fail(404, "not found"));

const name = await mock
  .get("/users/999", UserSchema)
  .map((user) => user.name)
  .catchTag("HttpStatusError", (error) => succeed(`Request failed (${error.status})`))
  .orDie()
  .run();
assertEq(name, "Request failed (404)");
// <<< example

// >>> example: mock-sequence
// onSequence consumes responses in order; the last item is reused after the
// queue exhausts. Useful for simulating retry-then-succeed scenarios.
mock.reset();
mock.onSequence("GET", "/u", [MockHttpClient.fail(503, "down"), { id: 7, name: "after-retry" }]);

const first = await mock
  .get("/u", UserSchema)
  .catchTag("HttpStatusError", (error) => succeed(error.status))
  .orDie()
  .run();
assertEq(first, 503);

const second = await mock.get("/u", UserSchema).orDie().run();
assertEq(second, { id: 7, name: "after-retry" });
// <<< example
