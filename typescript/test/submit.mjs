// Run by tests/typescript_acceptance.py in a clean application with the release tarball.
import assert from "node:assert/strict";
import { SpooltailClient } from "@relayna/spooltail";

const client = new SpooltailClient(process.argv[2]);
await client.submit("monthly", "jul", "v1", { month: "July" });
await client.callback("monthly", "jul", "upload-1", "file", "report");

let result;
for await (const event of client.watch("monthly.status", "jul", {
  signal: AbortSignal.timeout(15_000),
})) {
  if (event.status === "waiting_for_approval") {
    await client.decide("monthly", "jul", "vote-1", event.question_id, true);
  }
  if (event.status === "completed") result = event.result;
}
assert.equal(result, "July report");
