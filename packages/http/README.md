# @spilne/perfect-http

Make an HTTP request, validate the response and handle failures by name.
The client also supports retries, middleware, streaming and mock responses.

## Quickstart

This example uses Zod and runs without a server. Zod is optional.

```bash
bun add @spilne/perfect-http zod
```

```ts
import { MockHttpClient } from "@spilne/perfect-http";
import { z } from "zod";

const UserSchema = z.object({ id: z.number(), name: z.string() });
const client = new MockHttpClient();
client.on("GET", "/users/1", { id: 1, name: "alice" });

const user = await client.get("/users/1", UserSchema).orDie().run();
console.log(user.name); // alice
```

To use a real API, replace the mock and its route with a client for your server.

```ts
import { DefaultHttpClient } from "@spilne/perfect-http";

const client = new DefaultHttpClient({ baseUrl: "https://api.example.com" });
```

Use `.catchTag()` to recover from a specific failure before running the
request. See the [HTTP guide](https://spilne.github.io/perfect/13-http)
for examples of error handling, retries and other schema libraries.

## Three tiers of fetch

Below the client sit three free functions, composing upward:

| Tier | Function                                              | Adds                                           |
| ---- | ----------------------------------------------------- | ---------------------------------------------- |
| 1    | `httpFetch`                                           | raw `Response` through a transport — no checks |
| 2    | `httpFetchOk`                                         | status check → `HttpStatusError` on non-2xx    |
| 3    | `httpRequest` / `httpRequestJson` / `httpRequestText` | body decode + schema parse                     |

Every request flows through an `HttpTransport` (default: `globalThis.fetch`) —
pass your own to mock, proxy, or instrument.

## Features

- **Typed errors** — `HttpNetworkError`, `HttpTimeoutError`, `HttpStatusError`,
  `HttpParseError`, `HttpUnknownError`; `HTTP_RETRYABLE` lists the transient tags
- **Client** — `DefaultHttpClient` with baseUrl, default headers,
  `.get/.post/.put/.patch/.delete`, `withOverrides`, `HttpMiddleware` hooks
  (`onRequest` / `onResponse` / `onError`)
- **DI** — `HttpClientService` tag for Layer-based injection
- **Retry** — `withRetryAll`, `withRetryAllBy`, and `retryHttp` for HTTP-ready
  transient defaults. For polling use core's `.repeatUntil` /
  `.repeatUntilWithBackoff`.
- **Streaming** — `httpStream` base plus `httpStreamText` / `httpStreamLines` /
  `httpStreamNDJSON` / `httpStreamSSE`, and composable `parseSSE` / `parseNDJSON`
  pipes
- **Testing** — `MockHttpClient` / `mockHttpClient`: route-matched test double
  with call recording

## Links

- Repo: https://github.com/spilne/perfect
- Full guide: [`documentation/13-http.md`](../../documentation/13-http.md)
- Runnable examples: [`examples/`](./examples/)
- OpenTelemetry tracing for this client: `@spilne/perfect-http-otel`
