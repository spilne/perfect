import { compareRequests } from "./_cancel-requests";
import { assertEq } from "./_assert";

const failure = await compareRequests(true);
assertEq(failure.promises, { page: "Failed", atReturn: "Running", final: "Completed" });
assertEq(failure.controlled, { page: "Failed", atReturn: "Cancelled", final: "Cancelled" });
assertEq(failure.effects, failure.controlled);

const success = await compareRequests(false);
for (const result of Object.values(success)) {
  assertEq(result, { page: "Loaded", atReturn: "Completed", final: "Completed" });
}
