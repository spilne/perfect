// HTTP streaming — ONE base + composable `Pipe`s.
//
// `httpStream(opts)` returns `Stream<Uint8Array, Throws<HttpClientError>>` —
// raw bytes from `response.body`. Every other helper is a thin composition
// of this base + pipes (utf8Decode, lines, parseSSE, parseNDJSON, ...).
//
// Pipes live in core (`utf8Decode`, `lines`) or this module (`parseSSE`,
// `parseNDJSON`). Users can compose ad-hoc:
//
//   httpStream(opts).through(Pipes.utf8Decode).through(Pipes.lines).through(parseSSE)
//
// The 4 named wrappers (httpStreamText / Lines / NDJSON / SSE) are kept for
// ergonomics — they just inline the pipe chain above.

import {
  type Eff,
  type Throws,
  type Pipe,
  Stream,
  fail,
  succeed,
  sync,
  Pipes,
} from "@spilne/perfect-core";
import {
  type HttpClientError,
  HttpParseError,
  HttpNetworkError,
  HttpTimeoutError,
} from "./errors.js";
import { type ResponseParser } from "./response.js";
import { type HttpRequestOptions } from "./transport.js";
import { type WithTransport } from "./fetch.js";
import { httpFetchOk } from "./fetch.js";

// ── SSE event shape ──────────────────────────────────────────────

export interface SSEvent {
  readonly event: string;
  readonly data: string;
  readonly id?: string;
  readonly retry?: number;
}

type StreamOptions = HttpRequestOptions &
  WithTransport & {
    readonly acceptStatus?: (status: number) => boolean;
    /**
     * Fail with HttpTimeoutError when no data arrives for this many ms.
     * Default: no limit (a quiet Server-Sent Events stream stays open).
     */
    readonly idleTimeoutMs?: number;
  };

// ── httpStream — the one base ────────────────────────────────────

/**
 * Execute the request and yield the response body as a byte stream.
 * Cancellation (via take / interrupt) cancels the underlying reader so
 * the TCP connection closes immediately.
 *
 * Timeouts work differently from a normal request, because a stream (like
 * Server-Sent Events) can stay open for as long as you listen:
 * - `timeoutMs` (default 30 s) only covers waiting for the response headers.
 * - `idleTimeoutMs` (default: none) fails the stream when no data arrives for
 *   that long.
 */
export function httpStream(opts: StreamOptions): Stream<Uint8Array, Throws<HttpClientError>> {
  const { idleTimeoutMs, ...request } = opts;
  return Stream.fromEffect(httpFetchOk({ ...request, timeoutUntilHeaders: true })).flatMap(
    (response) =>
      Stream.async<Uint8Array, Throws<HttpClientError>>((emit, close, failStream) =>
        sync(() => {
          if (!response.body) {
            close();
            return undefined;
          }
          const reader = response.body.getReader();
          // reader.read(), but failing if nothing arrives within idleTimeoutMs.
          let idleTimedOut = false;
          const readNext = (): ReturnType<typeof reader.read> => {
            if (idleTimeoutMs === undefined) return reader.read();
            return new Promise((resolve, reject) => {
              const timer = setTimeout(() => {
                idleTimedOut = true;
                reject(new DOMException("no data", "TimeoutError"));
              }, idleTimeoutMs);
              reader.read().then(
                (result) => {
                  clearTimeout(timer);
                  resolve(result);
                },
                (error) => {
                  clearTimeout(timer);
                  reject(error);
                },
              );
            });
          };
          (async () => {
            try {
              while (true) {
                const { done, value } = await readNext();
                if (done) {
                  close();
                  return;
                }
                // If the stream's buffer is full, wait before reading more,
                // so a slow consumer slows down the download.
                const wait = emit(value);
                if (wait) await wait;
              }
            } catch (cause) {
              const url = String(opts.url);
              if (idleTimedOut) reader.cancel().catch(() => {});
              failStream(
                cause instanceof DOMException && cause.name === "TimeoutError"
                  ? new HttpTimeoutError({
                      url,
                      timeoutMs: idleTimedOut ? idleTimeoutMs! : (opts.timeoutMs ?? 30_000),
                      message: idleTimedOut
                        ? `No data from ${url} for ${idleTimeoutMs}ms`
                        : `Response body from ${url} timed out`,
                    })
                  : new HttpNetworkError({
                      url,
                      cause,
                      message: `Failed to read response body from ${url}`,
                    }),
              );
            }
          })();
          return () => {
            reader.cancel().catch(() => {});
          };
        }),
      ),
  );
}

// ── HTTP-specific pipes ──────────────────────────────────────────

/**
 * Parse a line-stream as NDJSON, validating each line through the schema.
 * Empty lines skipped. Parse or validation failures surface as typed
 * `HttpParseError` (the stream fails — `.catchTag` to recover).
 */
export function parseNDJSON<T>(
  schema: ResponseParser<T>,
  urlHint = "<ndjson>",
): Pipe<string, T, Throws<HttpClientError>> {
  // One step per line, without building a stream for each line.
  const parseLine = (line: string): Eff<T, Throws<HttpClientError>> => {
    const trimmed = line.trim();
    let data: unknown;
    try {
      data = JSON.parse(trimmed);
    } catch (cause) {
      return fail(
        new HttpParseError({
          url: urlHint,
          cause,
          message: `NDJSON parse failed at line: ${trimmed.slice(0, 80)}`,
        }),
      );
    }
    const result = schema.safeParse(data);
    if (result.success) return succeed(result.data);
    return fail(
      new HttpParseError({
        url: urlHint,
        cause: result.error,
        message: `NDJSON line doesn't match schema`,
      }),
    );
  };
  return (input) => input.filter((line) => line.trim().length > 0).evalMap(parseLine);
}

/**
 * Parse a line-stream as Server-Sent Events. Emits one SSEvent per event
 * (terminated by a blank line); multi-line `data:` joined by `\n`. Comment
 * lines (starting with `:`) are ignored. An in-progress event at stream
 * close is flushed.
 */
export const parseSSE: Pipe<string, SSEvent> = (input) =>
  // The parser state is created per run, so running the same stream again
  // doesn't start in the middle of the previous run's event.
  Stream.suspend(() => {
    let event = "message";
    const data: string[] = [];
    let id: string | undefined;
    let retry: number | undefined;

    const consume = (line: string): SSEvent | null => {
      if (line === "") {
        if (data.length === 0) {
          event = "message";
          return null;
        }
        const ev: SSEvent = {
          event: event || "message",
          data: data.join("\n"),
          ...(id !== undefined ? { id } : {}),
          ...(retry !== undefined ? { retry } : {}),
        };
        event = "message";
        data.length = 0;
        retry = undefined;

        return ev;
      }
      if (line.startsWith(":")) return null; // comment
      const colon = line.indexOf(":");
      const field = colon === -1 ? line : line.slice(0, colon);
      let val = colon === -1 ? "" : line.slice(colon + 1);
      if (val.startsWith(" ")) val = val.slice(1);

      switch (field) {
        case "event":
          event = val;
          break;
        case "data":
          data.push(val);
          break;
        case "id":
          if (!val.includes("\0")) id = val;
          break;
        case "retry": {
          if (/^\d+$/.test(val) && Number.isSafeInteger(Number(val))) retry = Number(val);
          break;
        }
        default:
          break;
      }
      return null;
    };

    return input
      .filterMap((line) => consume(line) ?? undefined)
      .concat(
        Stream.suspend(() => {
          // Flush any in-progress event on close (no trailing blank line)
          const ev = consume("");
          return ev ? Stream.of(ev) : Stream.empty();
        }),
      );
  });

// ── Thin convenience wrappers ────────────────────────────────────

/** Decoded text chunks (UTF-8, boundary-aware). */
export function httpStreamText(opts: StreamOptions): Stream<string, Throws<HttpClientError>> {
  return httpStream(opts).through(Pipes.utf8Decode);
}

/** Line-buffered text (splits on `\n`, strips trailing `\r`). */
export function httpStreamLines(opts: StreamOptions): Stream<string, Throws<HttpClientError>> {
  return httpStream(opts).through(Pipes.utf8Decode).through(Pipes.lines);
}

/** NDJSON with per-line schema validation (typed `HttpParseError` on fail). */
export function httpStreamNDJSON<T>(
  opts: StreamOptions & { readonly schema: ResponseParser<T> },
): Stream<T, Throws<HttpClientError>> {
  const { schema, ...rest } = opts;
  const url = typeof opts.url === "string" ? opts.url : opts.url.toString();
  return httpStreamLines(rest).through(parseNDJSON(schema, url));
}

/** Server-Sent Events. */
export function httpStreamSSE(opts: StreamOptions): Stream<SSEvent, Throws<HttpClientError>> {
  return httpStreamLines(opts).through(parseSSE);
}
