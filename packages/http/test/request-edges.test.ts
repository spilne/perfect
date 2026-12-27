import { describe, expect, test } from "bun:test";
import { succeed, sync, type Eff, type Throws } from "@spilne/perfect-core";
import {
  DefaultHttpClient,
  MockHttpClient,
  textDecoder,
  type HttpClientError,
  type HttpMiddleware,
  type HttpRequestOptions,
  type HttpTransport,
  type ResponseParser,
} from "../src";
import { runUnchecked } from "./run-unchecked";

const anything: ResponseParser<unknown> = { safeParse: (data) => ({ success: true, data }) };

function recording(): { transport: HttpTransport; sent: () => Headers } {
  let last: HttpRequestOptions | undefined;
  return {
    transport: {
      execute: (options): Eff<Response, Throws<HttpClientError>> =>
        sync(() => {
          last = options;
          return new Response("{}");
        }),
    },
    sent: () => new Headers(last?.headers),
  };
}

/** A server that sends headers and the start of a body, then `finish` decides. */
async function withBody<A>(
  finish: (controller: ReadableStreamDefaultController<Uint8Array>) => void,
  use: (url: string) => Promise<A>,
): Promise<A> {
  const server = Bun.serve({
    port: 0,
    fetch: () =>
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('{"a":'));
            finish(controller);
          },
        }),
      ),
  });
  try {
    return await use(`http://localhost:${server.port}/`);
  } finally {
    await server.stop(true);
  }
}

describe("header overrides", () => {
  test("a request header replaces a default that differs only in case", async () => {
    const { transport, sent } = recording();
    const client = new DefaultHttpClient({
      transport,
      headers: { Authorization: "Bearer old" },
    });
    await runUnchecked(client.getJson("/x", { headers: { authorization: "Bearer new" } }));
    expect(sent().get("authorization")).toBe("Bearer new");
  });

  test("withOverrides replaces a default that differs only in case", async () => {
    const { transport, sent } = recording();
    const client = new DefaultHttpClient({
      transport,
      headers: { "X-Tenant": "a" },
    }).withOverrides({ headers: { "x-tenant": "b" } });
    await runUnchecked(client.getJson("/x"));
    expect(sent().get("x-tenant")).toBe("b");
  });

  test("a json request keeps the caller's lower-case content type", async () => {
    let contentType: string | null = null;
    const server = Bun.serve({
      port: 0,
      fetch: (request) => {
        contentType = request.headers.get("content-type");
        return new Response("{}");
      },
    });
    await runUnchecked(
      new DefaultHttpClient().postJson(`http://localhost:${server.port}/`, {
        json: {},
        headers: { "content-type": "application/merge-patch+json" },
      }),
    );
    await server.stop(true);
    expect<string | null>(contentType).toBe("application/merge-patch+json");
  });
});

describe("failures while reading the body", () => {
  test.each([
    ["getJson", (client: DefaultHttpClient, url: string) => client.getJson(url)],
    ["getText", (client: DefaultHttpClient, url: string) => client.getText(url)],
    [
      "getResponse",
      (client: DefaultHttpClient, url: string) => client.getResponse(url, { decoder: textDecoder }),
    ],
  ])("%s: the request timeout is an HttpTimeoutError", async (_name, request) => {
    const client = new DefaultHttpClient({ timeoutMs: 50 });
    const failure = withBody(
      () => {},
      (url) => runUnchecked<unknown>(request(client, url)),
    );
    await expect(failure).rejects.toMatchObject({ _tag: "HttpTimeoutError" });
  });

  test("a dropped connection is an HttpNetworkError", async () => {
    const failure = withBody(
      (controller) => setTimeout(() => controller.error(new Error("boom")), 10),
      (url) => runUnchecked(new DefaultHttpClient().getJson(url)),
    );
    await expect(failure).rejects.toMatchObject({ _tag: "HttpNetworkError" });
  });
});

describe("middleware", () => {
  test("a request that dies with a defect still gets a closing hook", async () => {
    const hooks: string[] = [];
    const middleware: HttpMiddleware = {
      onRequest: () => hooks.push("request"),
      onResponse: () => hooks.push("response"),
      onError: () => hooks.push("error"),
      onInterrupt: () => hooks.push("interrupt"),
    };
    const client = new DefaultHttpClient({
      transport: { execute: () => succeed(new Response("{}")) },
      middleware: [middleware],
    });
    const exploding: ResponseParser<unknown> = {
      safeParse: () => {
        throw new Error("broken schema");
      },
    };
    await expect(runUnchecked(client.get("/x", exploding))).rejects.toThrow("broken schema");
    expect(hooks).toEqual(["request", "interrupt"]);
  });
});

describe("MockHttpClient", () => {
  test("a global RegExp route matches every time", async () => {
    const mock = new MockHttpClient().on("GET", /users/g, "found");
    await runUnchecked(mock.get("/users", anything));
    expect(await runUnchecked(mock.get("/users", anything))).toBe("found");
  });
});
