import { z } from "zod";
import { all, allSettled, fail, succeed } from "@spilne/perfect-core";
import { type HttpClient, MockHttpClient } from "../src";

// >>> example: profile-page
const User = z.object({ name: z.string() });
const Posts = z.array(z.object({ title: z.string() }));

export function profilePage(api: HttpClient, id: number) {
  return all({
    user: api.get(`/users/${id}`, User),
    posts: api.get(`/users/${id}/posts`, Posts),
  })
    .map(({ user, posts }) => `${user.name} · ${posts.length} posts`)
    .catchTag("HttpStatusError", (error) =>
      error.status === 403 ? succeed("Private profile") : fail(error),
    );
}
// <<< example

// >>> example: optional-posts
export function optionalPosts(api: HttpClient, id: number) {
  return allSettled({
    user: api.get(`/users/${id}`, User),
    posts: api.get(`/users/${id}/posts`, Posts),
  }).map(({ user, posts }) => {
    if (user._tag === "Failure") return "Profile unavailable";
    const count = posts._tag === "Success" ? `${posts.value.length} posts` : "Posts unavailable";
    return `${user.value.name} · ${count}`;
  });
}
// <<< example

// >>> example: mock-profile
export const api = new MockHttpClient()
  .on("GET", "/users/7", { name: "Ada" })
  .on("GET", "/users/7/posts", [{ title: "Streams" }, { title: "Fibers" }])
  .on("GET", "/users/8", MockHttpClient.fail(403))
  .on("GET", "/users/8/posts", MockHttpClient.fail(403))
  .on("GET", "/users/9", { name: "Ada" })
  .on("GET", "/users/9/posts", MockHttpClient.fail(503));
// <<< example
