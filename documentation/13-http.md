# HTTP

A profile request returns 503, then succeeds. A plain `fetch` resolves
on both responses. Here the HTTP client turns 503 into a typed error,
`retryHttp` tries again and Zod checks the successful response.
This example runs locally, even without an API server. It uses Zod for
validation. If you already use another library, see [Schema libraries](#schema-libraries).

```bash
bun add @spilne/perfect-core @spilne/perfect-http zod
```

<!-- @embed packages/http/examples/05-mock.ts#http-quickstart -->

```ts
import { z } from "zod";
import { MockHttpClient, retryHttp } from "@spilne/perfect-http";

const UserSchema = z.object({ id: z.number(), name: z.string() });

const mock = new MockHttpClient();
mock.onSequence("GET", "/users/1", [MockHttpClient.fail(503), { id: 1, name: "alice" }]);

const lookup = mock.get("/users/1", UserSchema);
const user = await retryHttp(lookup, { baseDelayMs: 1 }).orDie().run();
console.log(user); // → { id: 1, name: "alice" }
console.log(mock.calledTimes("GET", "/users/1")); // → 2
```

<!-- @end -->

The call count shows the recovery. Change 503 to 404 to try a permanent
failure. Replace `.orDie().run()` with `.runExit()` to inspect it.
The 1 ms delay keeps this demo quick. Use a longer backoff in production.

To call your API, replace the mock and its routes with a real client.
Use `client.get("/users/1", UserSchema)` in place of `mock.get(...)`.

```ts
import { DefaultHttpClient } from "@spilne/perfect-http";

const client = new DefaultHttpClient({ baseUrl: "https://api.example.com" });
```

| Task | Start with |
| --- | --- |
| Inspect headers or handle a custom status yourself | `httpFetch` for a raw `Response` |
| Turn a non-success status into a typed failure | `httpFetchOk` |
| Decode an API response and validate its shape | `httpRequest` with a schema |
| Share authentication or retry behavior across routes | `HttpClient` with middleware |
| Test a 503 followed by a successful response | `mock.onSequence(...)` on a `MockHttpClient` |

## Three tiers of fetch

The first two requests get the same 404. Compare what reaches the
caller. The third gets a 200 and validates the JSON. Each `transport`
returns a local response. Remove it to contact the URL you supply.

`.orDie().run()` rejects the Promise if a request fails; use `.catchTag(...)`
to recover or `.runExit()` to inspect an outcome without rejecting.

Every request flows through an `HttpTransport`. The default transport is
`globalThis.fetch`; pass your own to mock, proxy, or instrument. The three
tiers compose: pick the level of automation you need.

::: details Request cancellation and proxy settings

Until the response headers arrive, the transport handles cancellation.
After that, read the body to the end or cancel it. The request timeout
and an abort signal you pass in still apply while reading the body.
For streaming helpers, `timeoutMs` covers only the headers.

On Bun you can set `proxy: { url: "http://proxy.corp:8080" }` and supply a
PEM certificate as `proxy.ca` if needed. Node’s fetch ignores this option.

:::

### Tier 1 — `httpFetch` (raw Response)

A 404 is a normal response here. Inspect its status directly.

<!-- @embed packages/http/examples/01-basic.ts#tier-1-raw -->

```ts
import { succeed } from "@spilne/perfect-core";
import { httpFetch } from "@spilne/perfect-http";

const response = await httpFetch({
  url: "https://example.com/users/42",
  transport: { execute: () => succeed(new Response(null, { status: 404 })) },
})
  .orDie()
  .run();
console.log(response.status); // → 404
```

<!-- @end -->

### Tier 2 — `httpFetchOk` (status check)

The same 404 skips the success handler. Only the status handler runs.

<!-- @embed packages/http/examples/01-basic.ts#tier-2-status-check -->

```ts
import { succeed } from "@spilne/perfect-core";
import { httpFetchOk } from "@spilne/perfect-http";

const message = await httpFetchOk({
  url: "https://example.com/users/42",
  transport: { execute: () => succeed(new Response(null, { status: 404 })) },
})
  .map(() => "Profile found")
  .catchTag("HttpStatusError", (error) => succeed(`Profile unavailable (${error.status})`))
  .orDie()
  .run();
console.log(message); // → "Profile unavailable (404)"
```

<!-- @end -->

### Tier 3 — `httpRequest` (full pipeline)

<!-- @embed packages/http/examples/01-basic.ts#tier-3-validated -->

```ts
import { z } from "zod";
import { succeed } from "@spilne/perfect-core";
import { httpRequest } from "@spilne/perfect-http";

const user = await httpRequest({
  url: "https://example.com/users/42",
  schema: z.object({ id: z.number(), name: z.string() }),
  transport: { execute: () => succeed(Response.json({ id: 42, name: "Ada" })) },
})
  .orDie()
  .run();
console.log(user); // → { id: 42, name: "Ada" }
```

<!-- @end -->

A 200 with an invalid name still fails validation. Try the next example
to see how to recover.

## Typed errors

| Tag | When |
|---|---|
| `HttpNetworkError` | DNS fail, socket hang up, fetch aborted |
| `HttpTimeoutError` | request exceeded `timeoutMs` |
| `HttpStatusError<B>` | server returned a non-OK status |
| `HttpUnknownError` | server failed AND `errorSchema` didn't match the body |
| `HttpParseError` | success-path body parse failure (bad JSON / schema mismatch) |

This endpoint returned `null` for a required string. The handler gives
the page a fallback. Change `null` to `"Ada"` to take the success path.

<!-- @embed packages/http/examples/01-basic.ts#status-error -->

```ts
import { z } from "zod";
import { succeed } from "@spilne/perfect-core";
import { httpRequest } from "@spilne/perfect-http";

const profile = await httpRequest({
  url: "https://example.com/users/42",
  schema: z.object({ name: z.string() }),
  transport: { execute: () => succeed(Response.json({ name: null })) },
})
  .map((user) => user.name)
  .catchTag("HttpParseError", () => succeed("Invalid profile"))
  .orDie()
  .run();
console.log(profile); // → "Invalid profile"
```

<!-- @end -->

## HttpClient

The following excerpts use a shared test transport, JSON helpers and
user schema. Open the full example below each block for the setup.

A reusable client carries `baseUrl`, default headers, transport, middleware,
and an optional `errorSchema`.

| Method | Returns |
| --- | --- |
| `get` / `post` / `put` / `patch` / `delete(path, schema, options?)` | the body, checked by `schema` |
| `postMultipart(path, schema, { file, fileField?, fields? })` | upload a file as `multipart/form-data` (`fileField` defaults to `"file"`) |
| `getJson(path)` / `postJson(path, options?)` | parsed JSON as `unknown`, not checked |
| `getText(path)` | the body as a string |
| `getResponse(path, { decoder? })` | `{ status, headers, contentType, contentLength, body }`; the body is a byte stream unless you pass a decoder |
| `request({ path, method, schema, ... })` | the general form the others use |

With no decoder, `getResponse` always supplies a byte stream, including an
empty stream for a 204 response. To get a string, pass
`{ decoder: textDecoder }`. A custom response body type requires a decoder.

Pass `identityParser` as the schema to skip checking the body (you get
`unknown`). The decoders for `getResponse` are `textDecoder`, `jsonDecoder`,
`arrayBufferDecoder`, `blobDecoder` and `binaryDecoder` (the stream, not
read into memory); a decoder is just `(response) => Promise<T>`, so you can
write your own (for protobuf, say).

Use `timeoutMs: "2s"` on a client or a single request. Request options take
precedence. For a cancellable request, call `client.get("/users/1", UserSchema).app().start()`
and keep the returned handle. Await `handle.stop()` when the caller disconnects.

Every method takes `headers`, `timeoutMs`, `tag` (a short name for logs and
metrics instead of the full URL), `acceptStatus` (which statuses count as
success; default 200–299) and `errorSchema`. The body methods also take
`json` or `body`.

<!-- @embed packages/http/examples/02-client.ts#client-basic -->

```ts
import { DefaultHttpClient } from "@spilne/perfect-http";

const transport = new StubTransport(() => json({ id: 1, name: "alice" }));
const client = new DefaultHttpClient({
  baseUrl: "https://api.example.com",
  headers: { authorization: "Bearer xyz" },
  transport,
});

const user = await client.get("/users/1", UserSchema).orDie().run();
console.log(user); // → { id: 1, name: "alice" }
console.log(transport.last!.url); // → "https://api.example.com/users/1"
console.log(transport.last!.headers!.authorization); // → "Bearer xyz"
```

<!-- @end -->

### Derive a client with `withOverrides`

<!-- @embed packages/http/examples/02-client.ts#client-overrides -->

```ts
// withOverrides returns a derived client. Headers spread-merge; everything
// else falls back to the base when the override is undefined.
const traced = client.withOverrides({ headers: { "x-trace": "t-123" } });
await traced.get("/users/1", UserSchema).orDie().run();
console.log(JSON.stringify(transport.last!.headers)); // contains "x-trace"
// base header preserved
console.log(JSON.stringify(transport.last!.headers)); // contains "Bearer xyz"
```

<!-- @end -->

### Middleware

Sync hooks fired around every request. The same `HttpRequestContext` object
is passed through `onRequest` / `onResponse` / `onError` / `onInterrupt` —
middleware can key per-request state by reference (e.g.
`WeakMap<Context, Span>` for tracing). Exactly one closing hook fires for
every request whose `onRequest` fired: `onResponse` on success, `onError` on
a typed failure, and `onInterrupt` when the request is cancelled by a
`timeout`, a `race` or an interrupted fiber. They run as finalizers, so a
hook that opens state in `onRequest` should close it in all three.

<!-- @embed packages/http/examples/02-client.ts#client-middleware -->

```ts
import { type HttpMiddleware, DefaultHttpClient } from "@spilne/perfect-http";

// Sync middleware hooks fire on every request — perfect for metrics or
// request-id propagation. The same context object is passed to onRequest /
// onResponse / onError, so middleware can key per-request state by reference.
const calls: string[] = [];
const logging: HttpMiddleware = {
  onRequest: (ctx) => calls.push(`→ ${ctx.method} ${ctx.url}`),
  onResponse: (ctx) => calls.push(`← ${ctx.method} ${ctx.url} (${ctx.durationMs!.toFixed(0)}ms)`),
  onError: (ctx, err) => calls.push(`✗ ${ctx.method} ${ctx.url} ${err._tag}`),
};
const observed = new DefaultHttpClient({
  baseUrl: "https://api.example.com",
  transport: new StubTransport(() => json({ id: 2, name: "bob" })),
  middleware: [logging],
});
await observed.get("/users/2", UserSchema).orDie().run();
console.log(calls.join("|")); // contains "→ GET https://api.example.com/users/2"
console.log(calls.join("|")); // contains "← GET"
```

<!-- @end -->

## Retry

Use `retryHttp` for transient failures such as timeouts, network errors,
429 and 5xx responses. Use `withRetryAll` when even a successful response
can mean “try again”.

### `withRetryAll` — outcome-aware retry

The job endpoint returns `pending` twice, then `done`. Poll only while
the job is pending. A failed request stops the poll.

<!-- @embed packages/http/examples/03-retry.ts#with-retry-all -->

```ts
import { z } from "zod";
import { RetryAttempt, withRetryAll } from "@spilne/perfect-http";

const JobSchema = z.object({
  state: z.enum(["pending", "done"]),
  result: z.number().optional(),
});

const job = await withRetryAll(client.get("/job/123", JobSchema), {
  maxRetries: 5,
  baseDelayMs: 1,
  shouldRetry: (r) => RetryAttempt.isSuccess(r) && r.value.state === "pending",
})
  .orDie()
  .run();
console.log(job); // → { state: "done", result: 42 }
```

<!-- @end -->

### `retryHttp` — transient HTTP retry

Here the server responds with 503 twice before returning the user.

<!-- @embed packages/http/examples/03-retry.ts#retryHttp -->

```ts
import { retryHttp } from "@spilne/perfect-http";

const user = await retryHttp(userClient.get("/users/1", UserSchema), { baseDelayMs: 1 })
  .orDie()
  .run();
console.log(user); // → { id: 1, name: "alice" }
```

<!-- @end -->

`retryHttp` options:

| option | default | what |
| --- | --- | --- |
| `maxRetries` | 3 | retries after the first attempt |
| `baseDelayMs` | 250 | first wait; it doubles for each retry |
| `maxDelayMs` | 30 000 | no single wait is longer than this |
| `policy` | — | a full `Retry`; replaces the three timing options |
| `when` | `HTTP_RETRYABLE` | which errors to retry: by default 5xx, 429, timeouts and network errors |

For polling cadence with a max-attempts/max-duration cap, prefer core's
`.repeatUntil` / `.repeatUntilWithBackoff` — they subsume the polling pattern.

## Typed error response bodies

A request can return a user on success and a different JSON shape on
failure. Pass both schemas to `.get()` so the client checks either response.

<!-- @embed packages/http/examples/04-error-schema.ts#error-schema-typed -->

```ts
import { z } from "zod";

const ApiErrorSchema = z.object({
  code: z.enum(["NOT_FOUND", "FORBIDDEN", "RATE_LIMITED"]),
  detail: z.string(),
});

const lookup = client.get("/users/1", UserSchema, { errorSchema: ApiErrorSchema });
```

<!-- @end -->

For a 429 response with `{"code":"RATE_LIMITED","detail":"slow down"}`,
the client puts the validated object in `HttpStatusError.body`. The
`HttpClientError` union does not preserve the schema’s specific body type.
Use `ApiErrorSchema.safeParse(error.body)` to narrow it before reading fields.

If the server sends HTML or unexpected JSON, the client raises
`HttpUnknownError` with the status, raw body and parse error. Here
`unavailable` is a request that received an HTML error page with status 500.

<!-- @embed packages/http/examples/04-error-schema.ts#error-schema-mismatch -->

```ts
import { succeed } from "@spilne/perfect-core";

const message = await unavailable
  .map((user) => user.name)
  .catchTag("HttpUnknownError", (error) => succeed(`Service unavailable (${error.status})`))
  .orDie()
  .run();
console.log(message); // → "Service unavailable (500)"
```

<!-- @end -->

## Streaming

`httpStream(opts)` returns `Stream<Uint8Array, Throws<HttpClientError>>`.
Every other helper is a composition of this base + composable `Pipe`s
(`utf8Decode`, `lines`, `parseSSE`, `parseNDJSON`).

| Wrapper | Pipeline |
|---|---|
| `httpStreamText(opts)` | bytes → `utf8Decode` |
| `httpStreamLines(opts)` | bytes → `utf8Decode` → `lines` |
| `httpStreamNDJSON({ ...opts, schema })` | lines → `parseNDJSON(schema)` |
| `httpStreamSSE(opts)` | lines → `parseSSE` |

For a WebSocket (both directions, as messages), see
[Networking](./20-networking.md#websockets): `WebSocketClient` in
`@spilne/perfect-net`.

A stream can stay open as long as you listen, so its timeouts differ from a
normal request: `timeoutMs` (default 30 s) only covers waiting for the
response headers, and `idleTimeoutMs` (default: none) fails the stream with
`HttpTimeoutError` when no data arrives for that long.

<!-- @embed packages/http/examples/06-streaming.ts#stream-lines -->

```ts
import { httpStreamLines } from "@spilne/perfect-http";

// httpStreamLines = bytes → utf8Decode → lines. Every emitted item is one
// complete line (without the terminator).
const linesT = new StubTransport(() => streamOf(["alpha\nbe", "ta\ngamma\n"]));
const lines = await httpStreamLines({ url: "/log", transport: linesT }).toArray().orDie().run();
console.log(lines); // → ["alpha", "beta", "gamma"]
```

<!-- @end -->

<!-- @embed packages/http/examples/06-streaming.ts#stream-sse -->

```ts
import { httpStreamSSE } from "@spilne/perfect-http";

// httpStreamSSE = lines → parseSSE. Server-Sent Events are emitted as
// SSEvent objects with { event, data, id?, retry? }.
const sseT = new StubTransport(() =>
  streamOf(["event: tick\ndata: 1\n\n", "event: tick\ndata: 2\nid: m-2\n\n"]),
);
const events = await httpStreamSSE({ url: "/events", transport: sseT }).toArray().orDie().run();
console.log(events.length); // → 2
console.log(events[0]!.event); // → "tick"
console.log(events[0]!.data); // → "1"
console.log(events[1]!.id); // → "m-2"
```

<!-- @end -->

For ad-hoc compositions, drop down to the base:

```ts
import { Pipes } from "@spilne/perfect-core/stream";
import { httpStream, parseSSE } from "@spilne/perfect-http";

httpStream(opts)
  .through(Pipes.utf8Decode)
  .through(Pipes.lines)
  .through(parseSSE)
  // …any further pipes
```

## Testing — `MockHttpClient`

Continue with `mock` and `UserSchema` from the opening example.
`mock.onSequence()` returned two different responses. Each call was
recorded, including the failure.

<!-- @embed packages/http/examples/05-mock.ts#mock-basic -->

```ts
console.log(mock.calledTimes("GET", "/users/1")); // → 2
```

<!-- @end -->

<!-- @embed packages/http/examples/05-mock.ts#mock-failure -->

```ts
import { succeed } from "@spilne/perfect-core";
import { MockHttpClient } from "@spilne/perfect-http";

// MockHttpClient.fail builds an HttpStatusError for use as a route response.
mock.reset();
mock.on("GET", "/users/999", MockHttpClient.fail(404, "not found"));

const name = await mock
  .get("/users/999", UserSchema)
  .map((user) => user.name)
  .catchTag("HttpStatusError", (error) => succeed(`Request failed (${error.status})`))
  .orDie()
  .run();
console.log(name); // → "Request failed (404)"
```

<!-- @end -->

<!-- @embed packages/http/examples/05-mock.ts#mock-sequence -->

```ts
import { succeed } from "@spilne/perfect-core";
import { MockHttpClient } from "@spilne/perfect-http";

// onSequence consumes responses in order; the last item is reused after the
// queue exhausts. Useful for simulating retry-then-succeed scenarios.
mock.reset();
mock.onSequence("GET", "/u", [MockHttpClient.fail(503, "down"), { id: 7, name: "after-retry" }]);

const first = await mock
  .get("/u", UserSchema)
  .catchTag("HttpStatusError", (error) => succeed(error.status))
  .orDie()
  .run();
console.log(first); // → 503

const second = await mock.get("/u", UserSchema).orDie().run();
console.log(second); // → { id: 7, name: "after-retry" }
```

<!-- @end -->

Assertions: `.calledWith` / `.calledTimes` / `.calledWithJson` /
`.callsFor` / `.lastCall`. Cleanup: `.resetCalls()` / `.reset()`.

## Schema libraries

### Zod (zero-adapter)

Pass a Zod schema directly to `.get()`. TypeScript infers the result
from the schema. You can also [validate error responses](#typed-error-response-bodies).

<!-- @embed packages/http/examples/07-schema-libs.ts#zod-direct -->

```ts
import { z } from "zod";
import { DefaultHttpClient } from "@spilne/perfect-http";

const ZodUser = z.object({ id: z.number(), name: z.string() });
type ZodUser = z.infer<typeof ZodUser>;

const zodClient = new DefaultHttpClient({
  transport: new StubTransport(() => json({ id: 1, name: "alice" })),
});

const zodUser: ZodUser = await zodClient.get("/u/1", ZodUser).orDie().run();
console.log(zodUser); // → { id: 1, name: "alice" }
```

<!-- @end -->

### Valibot

Valibot uses a standalone `safeParse` function. Wrap it once and reuse
the adapter across requests.

::: details Show the Valibot adapter and example

<!-- @embed packages/http/examples/07-schema-libs.ts#valibot-adapter -->

```ts
import * as v from "valibot";
import { type ResponseParser, DefaultHttpClient } from "@spilne/perfect-http";

function valibotParser<S extends v.GenericSchema>(schema: S): ResponseParser<v.InferOutput<S>> {
  return {
    safeParse: (data: unknown) => {
      const r = v.safeParse(schema, data);
      return r.success ? { success: true, data: r.output } : { success: false, error: r.issues };
    },
  };
}

const ValibotUser = v.object({ id: v.number(), name: v.string() });
type ValibotUser = v.InferOutput<typeof ValibotUser>;

const valibotClient = new DefaultHttpClient({
  transport: new StubTransport(() => json({ id: 2, name: "bob" })),
});

const valibotUser: ValibotUser = await valibotClient
  .get("/u/2", valibotParser(ValibotUser))
  .orDie()
  .run();
console.log(valibotUser); // → { id: 2, name: "bob" }
```

<!-- @end -->

:::

### Other validators

For other libraries, implement `ResponseParser<T>` once. Its `safeParse(data)`
method accepts an unknown value and returns `{ success: true, data }` or
`{ success: false, error }`.

## Layer-based DI

The package exports `HttpClientService` — a service tag that lets you wire
an `HttpClient` through a `Layer` instead of passing it explicitly. Any
effect that uses `HttpClientService.get` will need an `HttpClient` provided
at run time. See [Services and Layers](./04-services-and-layers.md).

## Next

- [http-otel](./14-http-otel.md) — OpenTelemetry tracing middleware + W3C `traceparent` injection.
