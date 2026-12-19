import { all, tryPromise } from "../src";

type Load = (path: string, signal?: AbortSignal) => Promise<string>;

// #region plain
async function plain(load: Load) {
  return Promise.all([load("/profile"), load("/posts")]);
}
// #endregion plain

// #region manual
async function manual(load: Load) {
  const controller = new AbortController();
  const requests = [load("/profile", controller.signal), load("/posts", controller.signal)];
  try {
    return await Promise.all(requests);
  } catch (error) {
    controller.abort();
    await Promise.allSettled(requests);
    throw error;
  }
}
// #endregion manual

// #region perfect
function perfect(load: Load) {
  function get(path: string) {
    return tryPromise((signal) => load(path, signal), String);
  }
  return all([get("/profile"), get("/posts")])
    .orDie()
    .run();
}
// #endregion perfect

// Hold the posts response until the group settles so timer speeds cannot affect the result.
export async function compareRequests(denied: boolean) {
  async function run(group: (load: Load) => Promise<unknown>) {
    let posts = "Waiting";
    let finishPosts = () => {};
    const load: Load = (path, signal) => {
      if (path === "/profile") {
        return denied ? Promise.reject(new Error("403")) : Promise.resolve("Ada");
      }
      return new Promise((resolve, reject) => {
        posts = "Running";
        finishPosts = () => {
          if (posts !== "Running") return;
          posts = "Completed";
          resolve("Two posts");
        };
        signal?.addEventListener(
          "abort",
          () => {
            posts = "Cancelled";
            reject(signal.reason);
          },
          { once: true },
        );
        if (!denied) finishPosts();
      });
    };
    const page = await group(load).then(
      () => "Loaded",
      () => "Failed",
    );
    const atReturn = posts;
    finishPosts();
    return { page, atReturn, final: posts };
  }
  const [promises, controlled, effects] = await Promise.all([
    run(plain),
    run(manual),
    run(perfect),
  ]);
  return { promises, controlled, effects };
}
