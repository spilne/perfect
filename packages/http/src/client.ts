// HttpClient — interface + AbstractHttpClient base + DefaultHttpClient.
//
// Three complementary entry points:
//   1. Direct:   new DefaultHttpClient({ baseUrl, headers, ... })
//   2. Derive:   client.withOverrides({ headers: extra })
//   3. Subclass: class MyApi extends DefaultHttpClient { fetchUser(id) {...} }
//
// The interface is `Eff`-typed so distributed / proxy / test implementations
// drop in wherever an HttpClient is needed (typically via Layer).

import {
  resolveMs,
  type DurationInput,
  type Eff,
  type Throws,
  Cause,
  onExit,
  succeed,
  suspend,
  sync,
} from "@spilne/perfect-core";
import type { HttpClientError } from "./errors.js";
import type { HttpProxyConfig, HttpTransport } from "./transport.js";
import type { HttpMiddleware, HttpRequestContext } from "./middleware.js";
import {
  type HttpResponse,
  type ResponseDecoder,
  type ResponseParser,
  binaryDecoder,
} from "./response.js";
import { bodyTimeout, httpFetchOk, httpRequest, httpRequestText, isTimeout } from "./fetch.js";
import { DEFAULT_TIMEOUT_MS } from "./transport.js";

/** Options common to every request (no body). */
export interface RequestOptions<E = string> {
  readonly headers?: Record<string, string>;
  readonly timeoutMs?: DurationInput;
  /** Label for metrics/logs — avoids high-cardinality raw URLs. */
  readonly tag?: string;
  readonly acceptStatus?: (status: number) => boolean;
  /**
   * Parse the body of non-OK responses into a typed `HttpStatusError<E>`.
   * Parse failures fall back gracefully: `body` keeps the raw text and
   * `parseError` is set. Use `HttpStatusError.isParsed(e)` to narrow.
   */
  readonly errorSchema?: ResponseParser<E>;
}

/** Adds body options for POST/PUT/PATCH/DELETE. */
export interface RequestBodyOptions<E = string> extends RequestOptions<E> {
  readonly json?: unknown;
  readonly body?: string | ArrayBuffer | ReadableStream | Blob | FormData;
}

/** Options for `postMultipart` — a file plus optional extra form fields. */
export interface MultipartOptions<E = string> extends RequestOptions<E> {
  /** The file to upload. */
  readonly file: Blob | File;
  /** Name of the form field for the file. Defaults to `"file"`. */
  readonly fileField?: string;
  /** Additional string fields to include in the multipart form. */
  readonly fields?: Record<string, string>;
}

/** Core request parameters consumed by `request(params)`. */
export interface HttpRequestParams<T, E = string> {
  readonly path: string | URL;
  readonly method: string;
  readonly schema: ResponseParser<T>;
  readonly json?: unknown;
  readonly body?: string | ArrayBuffer | ReadableStream | Blob | FormData;
  readonly headers?: Record<string, string>;
  readonly timeoutMs?: DurationInput;
  readonly acceptStatus?: (status: number) => boolean;
  readonly tag?: string;
  /** Parse non-OK response body into typed `HttpStatusError<E>`. */
  readonly errorSchema?: ResponseParser<E>;
}

/** Identity parser — passes data through unchanged. Used by getJson/postJson. */
export const identityParser: ResponseParser<unknown> = {
  safeParse: (data) => ({ success: true as const, data }),
};

// ── HttpClient interface ───────────────────────────────────────────

export interface HttpClient {
  // Convenience methods (validated)
  get<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestOptions<E>,
  ): Eff<T, Throws<HttpClientError>>;
  post<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>>;
  postMultipart<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options: MultipartOptions<E>,
  ): Eff<T, Throws<HttpClientError>>;
  put<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>>;
  patch<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>>;
  delete<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>>;

  // Unvalidated convenience
  getJson<E = string>(
    path: string | URL,
    options?: RequestOptions<E>,
  ): Eff<unknown, Throws<HttpClientError>>;
  postJson<E = string>(
    path: string | URL,
    options?: RequestBodyOptions<E>,
  ): Eff<unknown, Throws<HttpClientError>>;
  getText<E = string>(
    path: string | URL,
    options?: RequestOptions<E>,
  ): Eff<string, Throws<HttpClientError>>;

  /** Get response + metadata. Decoder defaults to `binaryDecoder`. */
  getResponse(
    path: string | URL,
    options?: RequestOptions<unknown> & { decoder?: undefined },
  ): Eff<HttpResponse<ReadableStream<Uint8Array>>, Throws<HttpClientError>>;
  getResponse<T, E = string>(
    path: string | URL,
    options: RequestOptions<E> & { decoder: ResponseDecoder<T> },
  ): Eff<HttpResponse<T>, Throws<HttpClientError>>;

  /** Low-level: pass the full params — everything else delegates here. */
  request<T, E = string>(params: HttpRequestParams<T, E>): Eff<T, Throws<HttpClientError>>;

  /** Return a new client with merged config. Headers spread-merge; others fall back. */
  withOverrides(overrides: Partial<HttpClientConfig>): HttpClient;
}

// ── Config ─────────────────────────────────────────────────────────

export interface HttpClientConfig {
  /** Base URL prepended to relative paths. */
  readonly baseUrl?: string;
  /** Default headers sent with every request. */
  readonly headers?: Record<string, string>;
  /** Default per-request timeout in ms. Defaults to 30 000. */
  readonly timeoutMs?: DurationInput;
  /** Sync observability hooks applied to every request. */
  readonly middleware?: readonly HttpMiddleware[];
  /** Override the transport layer (default: global fetch). */
  readonly transport?: HttpTransport;
  /** Default proxy for every request. */
  readonly proxy?: HttpProxyConfig;
  /**
   * Default error-body schema applied to every request. Per-request
   * `errorSchema` (on `get`/`post`/`request`/etc.) overrides this.
   * Typed as `ResponseParser<unknown>` so a single client can serve
   * multiple APIs — narrow via your schema if you want `HttpStatusError<E>`.
   */
  readonly errorSchema?: ResponseParser<unknown>;
}

// ── AbstractHttpClient — shared convenience methods ────────────────

/**
 * Shared convenience methods. Subclasses only implement `request`,
 * `getText`, `getResponse`, and `withOverrides`.
 */
export abstract class AbstractHttpClient implements HttpClient {
  get<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestOptions<E>,
  ): Eff<T, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "GET",
      schema,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  post<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "POST",
      schema,
      json: options?.json,
      body: options?.body,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  /**
   * POST a file (plus optional string fields) as `multipart/form-data`.
   * The Content-Type header — including the boundary — is set by the
   * runtime from the FormData body; don't set it manually.
   */
  postMultipart<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options: MultipartOptions<E>,
  ): Eff<T, Throws<HttpClientError>> {
    const formData = new FormData();
    formData.append(options.fileField ?? "file", options.file);
    if (options.fields) {
      for (const [key, value] of Object.entries(options.fields)) {
        formData.append(key, value);
      }
    }
    return this.request({
      path,
      method: "POST",
      schema,
      body: formData,
      headers: options.headers,
      timeoutMs: options.timeoutMs,
      acceptStatus: options.acceptStatus,
      tag: options.tag,
      errorSchema: options.errorSchema,
    });
  }

  put<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "PUT",
      schema,
      json: options?.json,
      body: options?.body,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  patch<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "PATCH",
      schema,
      json: options?.json,
      body: options?.body,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  delete<T, E = string>(
    path: string | URL,
    schema: ResponseParser<T>,
    options?: RequestBodyOptions<E>,
  ): Eff<T, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "DELETE",
      schema,
      json: options?.json,
      body: options?.body,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  getJson<E = string>(
    path: string | URL,
    options?: RequestOptions<E>,
  ): Eff<unknown, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "GET",
      schema: identityParser,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  postJson<E = string>(
    path: string | URL,
    options?: RequestBodyOptions<E>,
  ): Eff<unknown, Throws<HttpClientError>> {
    return this.request({
      path,
      method: "POST",
      schema: identityParser,
      json: options?.json,
      body: options?.body,
      headers: options?.headers,
      timeoutMs: options?.timeoutMs,
      acceptStatus: options?.acceptStatus,
      tag: options?.tag,
      errorSchema: options?.errorSchema,
    });
  }

  abstract getText<E = string>(
    path: string | URL,
    options?: RequestOptions<E>,
  ): Eff<string, Throws<HttpClientError>>;

  abstract getResponse(
    path: string | URL,
    options?: RequestOptions<unknown> & { decoder?: undefined },
  ): Eff<HttpResponse<ReadableStream<Uint8Array>>, Throws<HttpClientError>>;
  abstract getResponse<T, E = string>(
    path: string | URL,
    options: RequestOptions<E> & { decoder: ResponseDecoder<T> },
  ): Eff<HttpResponse<T>, Throws<HttpClientError>>;

  abstract request<T, E = string>(params: HttpRequestParams<T, E>): Eff<T, Throws<HttpClientError>>;
  abstract withOverrides(overrides: Partial<HttpClientConfig>): HttpClient;
}

// ── DefaultHttpClient — real HTTP via fetch ───────────────────────

function timeoutMillis(input: DurationInput | undefined) {
  return input === undefined ? undefined : resolveMs(input);
}

/** Header names ignore case, so an override replaces a default however either is spelled. */
function overrideHeaders(
  defaults: Record<string, string> = {},
  overrides: Record<string, string> = {},
): Record<string, string> {
  const overridden = new Set(Object.keys(overrides).map((name) => name.toLowerCase()));
  const kept = Object.entries(defaults).filter(([name]) => !overridden.has(name.toLowerCase()));
  return { ...Object.fromEntries(kept), ...overrides };
}

export class DefaultHttpClient extends AbstractHttpClient {
  constructor(protected readonly config: HttpClientConfig = {}) {
    super();
  }

  withOverrides(overrides: Partial<HttpClientConfig>): DefaultHttpClient {
    return new DefaultHttpClient({
      baseUrl: overrides.baseUrl ?? this.config.baseUrl,
      headers: overrideHeaders(this.config.headers, overrides.headers),
      timeoutMs: overrides.timeoutMs ?? this.config.timeoutMs,
      middleware: overrides.middleware
        ? [...(this.config.middleware ?? []), ...overrides.middleware]
        : this.config.middleware,
      transport: overrides.transport ?? this.config.transport,
      proxy: overrides.proxy ?? this.config.proxy,
      errorSchema: overrides.errorSchema ?? this.config.errorSchema,
    });
  }

  // ── Core ────────────────────────────────────────────────────────

  request<T, E = string>(params: HttpRequestParams<T, E>): Eff<T, Throws<HttpClientError>> {
    const url = this.resolveUrl(params.path);
    const context: HttpRequestContext = {
      method: params.method,
      url,
      tag: params.tag,
    };
    return this.instrument(context, (runContext) =>
      httpRequest<T, E>({
        context: runContext,
        url,
        method: params.method,
        headers: this.mergeHeaders(params.headers),
        json: params.json,
        body: params.body,
        timeoutMs: timeoutMillis(params.timeoutMs ?? this.config.timeoutMs),
        schema: params.schema,
        acceptStatus: params.acceptStatus,
        errorSchema: (params.errorSchema ?? this.config.errorSchema) as
          | ResponseParser<E>
          | undefined,
        transport: this.config.transport,
        proxy: this.config.proxy,
      }),
    );
  }

  getText<E = string>(
    path: string | URL,
    options?: RequestOptions<E>,
  ): Eff<string, Throws<HttpClientError>> {
    const url = this.resolveUrl(path);
    const context: HttpRequestContext = { method: "GET", url, tag: options?.tag };
    return this.instrument(context, (runContext) =>
      httpRequestText<E>({
        context: runContext,
        url,
        method: "GET",
        headers: this.mergeHeaders(options?.headers),
        timeoutMs: timeoutMillis(options?.timeoutMs ?? this.config.timeoutMs),
        acceptStatus: options?.acceptStatus,
        errorSchema: (options?.errorSchema ?? this.config.errorSchema) as
          | ResponseParser<E>
          | undefined,
        transport: this.config.transport,
        proxy: this.config.proxy,
      }),
    );
  }

  getResponse(
    path: string | URL,
    options?: RequestOptions<unknown> & { decoder?: undefined },
  ): Eff<HttpResponse<ReadableStream<Uint8Array>>, Throws<HttpClientError>>;
  getResponse<T, E = string>(
    path: string | URL,
    options: RequestOptions<E> & { decoder: ResponseDecoder<T> },
  ): Eff<HttpResponse<T>, Throws<HttpClientError>>;
  getResponse<E>(
    path: string | URL,
    options?: RequestOptions<E> & { decoder?: ResponseDecoder<unknown> },
  ): Eff<HttpResponse<unknown>, Throws<HttpClientError>> {
    const decoder = options?.decoder ?? binaryDecoder;
    const url = this.resolveUrl(path);
    const context: HttpRequestContext = { method: "GET", url, tag: options?.tag };
    const timeoutMs = timeoutMillis(options?.timeoutMs ?? this.config.timeoutMs);
    const inner = (runContext: HttpRequestContext) =>
      httpFetchOk<E>({
        context: runContext,
        url,
        method: "GET",
        headers: this.mergeHeaders(options?.headers),
        timeoutMs,
        acceptStatus: options?.acceptStatus,
        errorSchema: (options?.errorSchema ?? this.config.errorSchema) as
          | ResponseParser<E>
          | undefined,
        transport: this.config.transport,
        proxy: this.config.proxy,
      }).flatMap((response) =>
        sync(() => ({
          status: response.status,
          headers: response.headers,
          contentType: response.headers.get("content-type"),
          contentLength: (() => {
            const l = response.headers.get("content-length");
            return l === null ? null : Number(l);
          })(),
          response,
        })).flatMap(({ response, ...meta }) =>
          decodeResponse(response, decoder, timeoutMs).map((body) => ({ ...meta, body })),
        ),
      );
    return this.instrument(context, inner);
  }

  // ── Internals ───────────────────────────────────────────────────

  private resolveUrl(path: string | URL): string {
    const p = typeof path === "string" ? path : path.toString();
    const base = this.config.baseUrl;
    if (!base) return p;
    if (p.startsWith("http://") || p.startsWith("https://")) return p;
    const b = base.endsWith("/") ? base.slice(0, -1) : base;
    const rel = p.startsWith("/") ? p : `/${p}`;
    return `${b}${rel}`;
  }

  private mergeHeaders(extra?: Record<string, string>): Record<string, string> | undefined {
    const defaults = this.config.headers;
    if (!defaults && !extra) return undefined;
    return overrideHeaders(defaults, extra);
  }

  /** Wrap an effect with middleware hooks + duration tracking.
   *
   *  The SAME context object is passed to onRequest / onResponse / onError /
   *  onInterrupt — not a spread copy — so middleware can key per-request state
   *  off the context reference (e.g. a WeakMap<HttpRequestContext, Span>). The
   *  `durationMs` field is mutated on the existing context before the closing
   *  hook fires. The closing hooks run from a finalizer, so exactly one of
   *  them fires for every request whose onRequest fired, interrupted or not.
   */
  private instrument<A, E extends HttpClientError>(
    request: HttpRequestContext,
    build: (context: HttpRequestContext) => Eff<A, Throws<E>>,
  ): Eff<A, Throws<E>> {
    const middleware = this.config.middleware;
    if (!middleware || middleware.length === 0) return build(request);
    return suspend(() => {
      // A new context for every run: the same request effect may be retried
      // or run twice at once, and middleware keys per-request state (like a
      // span) off this object. It is also handed to the transport.
      const context: HttpRequestContext & { durationMs: number } = { ...request, durationMs: 0 };
      const eff = build(context);
      let start = -1;
      const started = sync(() => {
        for (const mw of middleware) mw.onRequest?.(context);
        start = performance.now();
      }).flatMap(() => eff);
      return onExit(started, (exit) => {
        if (start < 0) return succeed(undefined);
        return sync(() => {
          context.durationMs = performance.now() - start;
          if (exit._tag === "Success") {
            for (const mw of middleware) mw.onResponse?.(context);
            return;
          }
          const failure = Cause.firstFail(exit.cause);
          if (failure !== null) {
            for (const mw of middleware) mw.onError?.(context, failure.value as E);
          } else {
            for (const mw of middleware) mw.onInterrupt?.(context);
          }
        });
      });
    }) as Eff<A, Throws<E>>;
  }
}

// ── Helper: decode response body via a ResponseDecoder ────────────

import { tryPromise } from "@spilne/perfect-core";
import { HttpParseError } from "./errors.js";

/** Run a decoder on a response; a decoder failure becomes an HttpParseError. */
export function decodeResponse<T>(
  response: Response,
  decoder: ResponseDecoder<T>,
  timeoutMs = DEFAULT_TIMEOUT_MS,
): Eff<T, Throws<HttpClientError>> {
  const url = response.url || "<unknown>";
  return tryPromise(
    () => decoder(response),
    (cause): HttpClientError =>
      isTimeout(cause)
        ? bodyTimeout(url, timeoutMs)
        : new HttpParseError({
            url,
            cause,
            message: `Decoder failed: ${cause instanceof Error ? cause.message : String(cause)}`,
          }),
  ) as Eff<T, Throws<HttpClientError>>;
}
