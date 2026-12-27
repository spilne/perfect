import { api, optionalPosts, profilePage } from "./_profile-page";
import { assertEq } from "./_assert";

assertEq(await profilePage(api, 7).run(), "Ada · 2 posts");
assertEq(await profilePage(api, 8).run(), "Profile unavailable");
assertEq(await profilePage(api, 9).run(), "Profile unavailable");
assertEq(await optionalPosts(api, 7).run(), "Ada · 2 posts");
assertEq(await optionalPosts(api, 8).run(), "Profile unavailable");
assertEq(await optionalPosts(api, 9).run(), "Ada · Posts unavailable");
