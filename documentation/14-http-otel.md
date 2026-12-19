# HTTP — OpenTelemetry

When checkout slows down, a client span tells you how long the payment
request took. Trace propagation lets you follow that request into the
payment service. Install the middleware for timing, the transport for
propagation, or both for an end-to-end trace. Review redaction before
exporting URLs that can contain customer identifiers.

| Piece | What it does |
|---|---|
| `tracingMiddleware(opts?)` | `HttpMiddleware` — starts/ends a CLIENT span per request with semantic HTTP attributes |
| `TracingFetchTransport` | `HttpTransport` wrapper — injects W3C `traceparent` / `tracestate` headers so downstream services join the trace |
| `tracingTransport` | the default — `TracingFetchTransport` wrapping `FetchTransport` |

Either can be used on its own. Used together, the transport sends the
middleware's CLIENT span as the parent, so downstream services show up as
children of the HTTP call. With the transport alone, it sends whatever
context is active.

An interrupted request (a `timeout`, a lost `race`) still ends its span, with
an `ERROR` status and `error.type` set to `Interrupted`.

Configure an OpenTelemetry provider and propagator in your application for
exported spans and outgoing trace headers. The excerpts below use shared
in-memory fixtures from the [full tracing example](../packages/http-otel/examples/01-tracing.ts).

```bash
bun add @spilne/perfect-http @spilne/perfect-http-otel @opentelemetry/api
```

For a quick check without a collector, run
`bun packages/http-otel/examples/01-tracing.ts` from an installed checkout.
It simulates a successful request and a 503. Both spans should end, and
the second should record the error.

## Redaction

The default span name and URL attributes omit URL credentials and fragments.
Only `includeQuery: true` adds queries to URL attributes. Errors use their tag
in span status and exception messages so a failed request cannot copy its raw
URL back into those fields. Paths, route tags and custom span names are still
visible. Use `disable` for sensitive requests.

The middleware currently does not record headers. `redactHeaders` is an
explicit helper for custom instrumentation; passing the `redaction` option
does not sanitize arbitrary attributes or error messages.

<!-- @embed packages/http-otel/examples/01-tracing.ts#tracing-redaction -->

```ts
import { makeRedaction, redactHeaders } from "@spilne/perfect-http-otel";

// Query stripping does not sanitize paths or error messages. For custom
// header attributes, apply redactHeaders explicitly; the middleware itself
// does not record headers.
const r = makeRedaction({ extra: ["x-secret"] });
const out = redactHeaders(
  { Authorization: "Bearer xyz", "X-Secret": "shh", "Content-Type": "application/json" },
  r,
);
console.log(out.Authorization); // → "<redacted>"
console.log(out["X-Secret"]); // → "<redacted>"
console.log(out["Content-Type"]); // → "application/json"
```

<!-- @end -->

## Spans on every request

<!-- @embed packages/http-otel/examples/01-tracing.ts#tracing-success -->

```ts
import { SpanKind, SpanStatusCode } from "@opentelemetry/api";
import { DefaultHttpClient } from "@spilne/perfect-http";
import { tracingMiddleware } from "@spilne/perfect-http-otel";

// tracingMiddleware starts a CLIENT span on every request, fills semantic
// HTTP attributes (http.request.method, url.full, http.response.status_code,
// http.response.duration_ms), and ends the span on result.
const { tracer, spans } = inMemTracer();
const client = new DefaultHttpClient({
  baseUrl: "https://api.example.com",
  transport: new StubTransport(() => json({ id: 1, name: "alice" })),
  middleware: [tracingMiddleware({ tracer })],
});

await client.getJson("/users/1", { tag: "user.lookup" }).orDie().run();

console.log(spans.length); // → 1
console.log(spans[0]!.name); // → "GET https://api.example.com/users/1"
console.log(spans[0]!.kind); // → SpanKind.CLIENT
console.log(spans[0]!.attributes["http.request.method"]); // → "GET"
console.log(spans[0]!.attributes["http.route"]); // → "user.lookup"
console.log(spans[0]!.status.code); // → SpanStatusCode.OK
console.log(spans[0]!.ended); // → true
```

<!-- @end -->

The request `tag` (when provided to `client.get`/`post`/etc.) becomes
`http.route` — a low-cardinality label suitable for grouping in dashboards.

### Errors

<!-- @embed packages/http-otel/examples/01-tracing.ts#tracing-error -->

```ts
import { SpanStatusCode } from "@opentelemetry/api";
import { DefaultHttpClient } from "@spilne/perfect-http";
import { tracingMiddleware } from "@spilne/perfect-http-otel";

// On error, the span status flips to ERROR, http.response.status_code is
// recorded, and error.type carries the typed error tag for filtering.
const { tracer: t2, spans: errSpans } = inMemTracer();
const failing = new DefaultHttpClient({
  transport: new StubTransport(() => new Response("down", { status: 503 })),
  middleware: [tracingMiddleware({ tracer: t2 })],
});

await failing.getJson("/u").runExit();
console.log(errSpans[0]!.status.code); // → SpanStatusCode.ERROR
console.log(errSpans[0]!.attributes["http.response.status_code"]); // → 503
console.log(errSpans[0]!.attributes["error.type"]); // → "HttpStatusError"
```

<!-- @end -->

## W3C trace propagation

`TracingFetchTransport` wraps another transport and adds `traceparent` /
`tracestate` headers to outgoing requests. The parent is the request's own
span from `tracingMiddleware` when it is installed, otherwise the active span. Use it
when you want downstream services to join the same trace, not just
client-side observability.

```ts
import { tracingMiddleware, tracingTransport, TracingFetchTransport } from "@spilne/perfect-http-otel";
import { DefaultHttpClient, FetchTransport } from "@spilne/perfect-http";

// Default: wraps FetchTransport.
const transport = tracingTransport;

// Or wrap a custom inner transport:
const custom = new TracingFetchTransport({ inner: new FetchTransport() });

const client = new DefaultHttpClient({
  transport,
  middleware: [tracingMiddleware()],
});
```

The injection uses `@opentelemetry/api`'s `propagation.inject` against the
active context, so it respects whatever propagator your runtime registers
(`W3CTraceContextPropagator` is conventional).

## Options

| Option | Default | Purpose |
|---|---|---|
| `tracer` | `trace.getTracer("@spilne/perfect-http")` | custom Tracer instance |
| `redaction` | `defaultRedaction` | reserved header policy; current middleware does not record headers |
| `includeQuery` | `false` | keep query string in `url.full` |
| `spanName` | `"{method} {url-no-query}"` | override per-request |
| `disable` | `() => false` | predicate to skip tracing for matched requests |

## Combine middleware + transport

```ts
import { DefaultHttpClient } from "@spilne/perfect-http";
import { tracingMiddleware, tracingTransport } from "@spilne/perfect-http-otel";

const client = new DefaultHttpClient({
  transport: tracingTransport,            // injects traceparent
  middleware: [tracingMiddleware()],      // emits spans locally
});
```

This records a span per request and makes that span the parent of the
downstream trace. Setting up the OpenTelemetry provider and exporter is still
up to the application.
