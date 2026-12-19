// Typed error response bodies via errorSchema.
//
// Run: bun packages/http/examples/04-error-schema.ts

import { z } from "zod";
import { type Eff, type Throws, succeed } from "@spilne/perfect-core";
import {
  type HttpClientError,
  type HttpRequestOptions,
  type HttpTransport,
  DefaultHttpClient,
} from "../src";
import { assertEq } from "./_assert";

class StubTransport implements HttpTransport {
  constructor(private readonly reply: () => Response) {}
  execute(_o: HttpRequestOptions): Eff<Response, Throws<HttpClientError>> {
    return succeed(this.reply());
  }
}

const UserSchema = z.object({ id: z.number(), name: z.string() });

const client = new DefaultHttpClient({
  transport: new StubTransport(() =>
    Response.json({ code: "RATE_LIMITED", detail: "slow down" }, { status: 429 }),
  ),
});

// >>> example: error-schema-typed
const ApiErrorSchema = z.object({
  code: z.enum(["NOT_FOUND", "FORBIDDEN", "RATE_LIMITED"]),
  detail: z.string(),
});

const lookup = client.get("/users/1", UserSchema, { errorSchema: ApiErrorSchema });
// <<< example

const result = await lookup
  .catchTag("HttpStatusError", (error) => {
    assertEq(error.status, 429);
    return succeed(error.body);
  })
  .orDie()
  .run();
assertEq<unknown>(result, { code: "RATE_LIMITED", detail: "slow down" });

const broken = new DefaultHttpClient({
  transport: new StubTransport(() => new Response("<html>500</html>", { status: 500 })),
  errorSchema: ApiErrorSchema,
});

const unavailable = broken.get("/users/1", UserSchema).tapError((error) => {
  if (error._tag !== "HttpUnknownError") throw new Error("Expected HttpUnknownError");
  assertEq(error.body, "<html>500</html>");
  assertEq(error.isRetryable, true);
  return succeed(undefined);
});

// >>> example: error-schema-mismatch
const message = await unavailable
  .map((user) => user.name)
  .catchTag("HttpUnknownError", (error) => succeed(`Service unavailable (${error.status})`))
  .orDie()
  .run();
assertEq(message, "Service unavailable (500)");
// <<< example
