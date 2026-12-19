import { api, optionalPosts, profilePage } from "./_profile-page";
import { assertEq } from "./_assert";

// >>> example: profile-results
assertEq(await profilePage(api, 7).orDie().run(), "Ada · 2 posts");
assertEq(await profilePage(api, 8).orDie().run(), "Private profile");
assertEq((await profilePage(api, 9).runExit())._tag, "Failure");
assertEq(await optionalPosts(api, 9).run(), "Ada · Posts unavailable");
// <<< example
assertEq(await optionalPosts(api, 7).run(), "Ada · 2 posts");
assertEq(await optionalPosts(api, 8).run(), "Profile unavailable");
