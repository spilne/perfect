import { test } from "bun:test";
import { createServer } from "node:http";
import { once } from "node:events";
import { strictEqual } from "node:assert";
import { DefaultHttpClient } from "../src";
import { profilePage } from "../examples/_profile-page";

test("a private profile cancels the pending posts request before it receives headers", async () => {
  // Hold the private profile response until the sibling request is in flight.
  const started = Promise.withResolvers<void>();
  const cancelled = Promise.withResolvers<void>();
  const server = createServer(async (request, response) => {
    response.setHeader("content-type", "application/json");
    switch (request.url) {
      case "/users/8":
        await started.promise;
        response.writeHead(403).end();
        break;
      case "/users/8/posts":
        response.once("close", () => cancelled.resolve());
        started.resolve();
        break;
      default:
        response.writeHead(503).end();
    }
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected a TCP address");
    const api = new DefaultHttpClient({
      baseUrl: `http://127.0.0.1:${address.port}`,
      timeoutMs: 30_000,
    });

    strictEqual(await profilePage(api, 8).orDie().run(), "Private profile");
    await cancelled.promise;
  } finally {
    server.closeAllConnections();
    server.close();
  }
});
