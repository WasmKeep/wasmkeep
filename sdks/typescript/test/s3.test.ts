import { test } from "node:test";
import assert from "node:assert/strict";
import * as s3 from "../src/s3";

test("an unanswered read can be repeated, a write may have happened", () => {
  assert.throws(() => s3.put("a", "b", new Uint8Array()), (e: unknown) =>
    e instanceof s3.S3Error && e.unknownOutcome && !e.safeToRetry);
  assert.throws(() => s3.get("a", "b"), (e: unknown) =>
    e instanceof s3.S3Error && !e.unknownOutcome && e.safeToRetry);
  assert.throws(() => s3.head("a", "b"), (e: unknown) =>
    e instanceof s3.S3Error && e.status === 403 && e.code === "AccessDenied");
});
