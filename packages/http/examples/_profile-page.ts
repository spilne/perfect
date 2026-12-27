import { z } from "zod";
import { all, allSettled, succeed } from "@spilne/perfect-core";
import { type HttpClient, MockHttpClient } from "../src";

const User = z.object({ name: z.string() });
const Posts = z.array(z.object({ title: z.string() }));

function requests(api: HttpClient, id: number) {
  return {
    user: api.get(`/users/${id}`, User),
    posts: api.get(`/users/${id}/posts`, Posts),
  };
}

// #region required
export function profilePage(api: HttpClient, id: number) {
  return all(requests(api, id))
    .map(({ user, posts }) => `${user.name} · ${posts.length} posts`)
    .catch(() => succeed("Profile unavailable"));
}
// #endregion required

// #region optional
export function optionalPosts(api: HttpClient, id: number) {
  return allSettled(requests(api, id)).map(({ user, posts }) => {
    if (user._tag === "Failure") return "Profile unavailable";
    const name = user.value.name;
    if (posts._tag === "Failure") return `${name} · Posts unavailable`;
    return `${name} · ${posts.value.length} posts`;
  });
}
// #endregion optional

export const api = new MockHttpClient()
  .on("GET", "/users/7", { name: "Ada" })
  .on("GET", "/users/7/posts", [{ title: "Streams" }, { title: "Fibers" }])
  .on("GET", "/users/8", MockHttpClient.fail(403))
  .on("GET", "/users/8/posts", MockHttpClient.fail(403))
  .on("GET", "/users/9", { name: "Ada" })
  .on("GET", "/users/9/posts", MockHttpClient.fail(503));
