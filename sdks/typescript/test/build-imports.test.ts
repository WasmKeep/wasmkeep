// What `wasmkeep-ts build` imports (ADR 0030, decision 9; ADR 0032): a component
// that uses no files imports no `wasmkeep:actor/blobs`, so it links on a
// node of any release; one that imports `@wasmkeep/sdk/blobs` does, and the
// same for a connector (`@wasmkeep/sdk/pg` and `@wasmkeep/sdk/redis`,
// `wasmkeep:connect`). Builds real components with both engines (a few
// seconds each).

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// The bundle runs from a temporary directory: find the SDK from the cwd
// `npm test` runs in.
const sdk = process.cwd();
const fixtures = join(sdk, "test", "fixtures", "build");
const jco = join(sdk, "node_modules", "@bytecodealliance", "jco", "dist", "jco.js");

function imports(fixture: string, world: string, engine: string): string[] {
  const dir = mkdtempSync(join(tmpdir(), "wasmkeep-build-"));
  try {
    const out = join(dir, "out.wasm");
    execFileSync(
      process.execPath,
      [join(sdk, "bin", "wasmkeep-ts.mjs"), "build", join(fixtures, fixture), "-o", out, "--world", world, "--engine", engine],
      { stdio: ["ignore", "ignore", "inherit"] },
    );
    const wit = execFileSync(process.execPath, [jco, "wit", out], { encoding: "utf8" });
    return wit
      .split("\n")
      .map((l: string) => l.trim())
      .filter((l: string) => l.startsWith("import "))
      .map((l: string) => l.slice("import ".length).replace(/;$/, ""));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const WEBHOOK = "wasmkeep:actor/webhook@0.2.0";
const BLOBS = "wasmkeep:actor/blobs@0.2.0";
const POSTGRES = "wasmkeep:connect/postgres@0.1.0";
const REDIS = "wasmkeep:connect/redis@0.1.0";
const MYSQL = "wasmkeep:connect/mysql@0.1.0";
const S3 = "wasmkeep:connect/s3@0.1.0";
const NATS = "wasmkeep:connect/nats@0.1.0";
const TRANSACTIONS = "wasmkeep:connect/postgres-transactions@0.1.0";
const CONNECT = "wasmkeep:connect/";
const connects = (got: string[]) => got.some((i) => i.startsWith(CONNECT));

// Neither files nor a connector: the narrowest world, on both engines. These
// bundles use the main entries (`@wasmkeep/sdk`, `@wasmkeep/sdk/front`), so
// they also show that neither re-exports the connector (`@wasmkeep/sdk/pg`).
for (const engine of ["quickjs", "starlingmonkey"]) {
  test(`an S3 front on ${engine} imports the bucket connector alone`, () => {
    const got = imports("s3-front.js", "front", engine);
    assert(got.includes(S3), got.join(", "));
    for (const other of [POSTGRES, REDIS, MYSQL, NATS]) assert(!got.includes(other));
  });
  test(`a webhook front on ${engine} imports the verifier`, () => {
    const got = imports("webhook-front.js", "front", engine);
    assert(got.includes(WEBHOOK), got.join(", "));
  });
  for (const [fixture, world] of [
    ["plain-actor.js", "actor"],
    ["plain-front.js", "front"],
    ["main-entry-actor.js", "actor"],
    ["main-entry-front.js", "front"],
  ]) {
    test(`${fixture} on ${engine} imports no blobs and no connector`, () => {
      const got = imports(fixture, world, engine);
      assert(got.some((i) => i.startsWith("wasi:http/")), got.join(", "));
      assert(!got.includes(WEBHOOK), got.join(", "));
      assert(!got.includes(BLOBS), got.join(", "));
      assert(!connects(got), got.join(", "));
    });
  }
}

// One of the two, or both (ADR 0032: a connector is imported only by a
// component that calls one, so the rest still link on a node of any
// release). The connector fixtures run on both engines: `wasmkeep-ts`
// picks the world by reading the bundle, and these builds check its pick.
// Each connector on its own: one that calls PostgreSQL alone imports no
// `redis`, `mysql` or `nats`, so it is not held back until every node
// carries those connectors.
for (const [fixture, world, files, postgres, redis, mysql, nats, engines] of [
  ["files-actor.js", "actor", true, false, false, false, false, ["quickjs"]],
  ["files-front.js", "front", true, false, false, false, false, ["quickjs"]],
  ["connect-actor.js", "actor", false, true, false, false, false, ["quickjs", "starlingmonkey"]],
  ["connect-front.js", "front", false, true, false, false, false, ["quickjs", "starlingmonkey"]],
  ["connect-files-actor.js", "actor", true, true, false, false, false, ["quickjs"]],
  ["connect-files-front.js", "front", true, true, false, false, false, ["quickjs"]],
  ["redis-actor.js", "actor", false, false, true, false, false, ["quickjs", "starlingmonkey"]],
  ["redis-files-front.js", "front", true, false, true, false, false, ["quickjs"]],
  ["redis-postgres-actor.js", "actor", false, true, true, false, false, ["quickjs"]],
  ["redis-postgres-files-actor.js", "actor", true, true, true, false, false, ["quickjs"]],
  ["mysql-actor.js", "actor", false, false, false, true, false, ["quickjs", "starlingmonkey"]],
  ["mysql-postgres-files-front.js", "front", true, true, false, true, false, ["quickjs"]],
  ["nats-actor.js", "actor", false, false, false, false, true, ["quickjs", "starlingmonkey"]],
  ["nats-redis-front.js", "front", false, false, true, false, true, ["quickjs"]],
] as const) {
  for (const engine of engines) {
    const what = [files && "blobs", postgres && "postgres", redis && "redis", mysql && "mysql", nats && "nats"]
      .filter(Boolean)
      .join(" and ");
    test(`${fixture} on ${engine} imports ${what}`, () => {
      const got = imports(fixture, world, engine);
      assert.equal(got.includes(BLOBS), files, got.join(", "));
      assert.equal(got.includes(POSTGRES), postgres, got.join(", "));
      assert.equal(got.includes(REDIS), redis, got.join(", "));
      assert.equal(got.includes(MYSQL), mysql, got.join(", "));
      assert(!got.includes(S3));
      assert.equal(got.includes(NATS), nats, got.join(", "));
      assert.equal(connects(got), postgres || redis || mysql || nats, got.join(", "));
      assert(!got.includes(TRANSACTIONS), got.join(", "));
    });
  }
}

// Transactions across calls (`@wasmkeep/sdk/pg-transactions`): the one
// interface that needs `connect-postgres-transactions`, imported only by a
// component that uses it (none of the fixtures above does), and no other
// connector.
for (const engine of ["quickjs", "starlingmonkey"]) {
  test(`pg-transactions-actor.js on ${engine} imports postgres-transactions`, () => {
    const got = imports("pg-transactions-actor.js", "actor", engine);
    assert(got.includes(TRANSACTIONS), got.join(", "));
    for (const other of [BLOBS, REDIS, MYSQL, NATS]) assert(!got.includes(other), got.join(", "));
  });
}

/** What a build that fails says, of this source or fixture. */
function refused(source: { code: string } | string, ...more: string[]): string {
  const dir = mkdtempSync(join(tmpdir(), "wasmkeep-build-"));
  try {
    const from = typeof source === "string" ? join(fixtures, source) : join(dir, "actor.js");
    if (typeof source !== "string") writeFileSync(from, source.code);
    const args = [join(sdk, "bin", "wasmkeep-ts.mjs"), "build", from, "-o", join(dir, "out.wasm"), ...more];
    try {
      execFileSync(process.execPath, args, { stdio: ["ignore", "ignore", "pipe"], encoding: "utf8" });
    } catch (e) {
      return (e as { stderr: string }).stderr;
    }
    return "";
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("a front that uses storage is not built, and the build says why", () => {
  const said = refused("storage-front.js", "--world", "front");
  assert(said.includes("a front has no storage, alarms or WebSockets of its own"), said);
});

// A build without a type check would say "not a function" and a line of the bundle.
for (const [code, name, component, engine] of [
  ["kv.defineMapped()", "kv.defineMapped", "sharded-kv.wasm", "quickjs"],
  ["kv.defineMapped()", "kv.defineMapped", "sharded-kv.wasm", "starlingmonkey"],
  ["class extends kv.KvStore {}, new kv.KvStore()", "`kv.KvStore`", "sharded-kv.wasm", "quickjs"],
  ["aggregate.define()", "`aggregate.define`", "tree.wasm", "quickjs"],
  ["db.define({ migrations: [] })", "`db.define`", "db.wasm", "quickjs"],
  ["directory.define()", "`directory.define`", "directory.wasm", "quickjs"],
  ["broadcast.definePusher({ edges: [] })", "`broadcast.define`, `definePusher`", "big-room.wasm", "quickjs"],
  ["broadcast.defineEdge()", "`defineEdge`", "big-room.wasm", "quickjs"],
  ["{ alarm: shard.onAlarm() }", "`shard.onAlarm`", "sharded-kv.wasm", "quickjs"],
] as const) {
  test(`${code} on ${engine}: the build says what to deploy instead`, () => {
    const said = refused({ code: `import { aggregate, broadcast, db, directory, kv, shard } from ${JSON.stringify(join(sdk, "src", "index.ts"))};\nexport default (${code});\n` }, "--engine", engine);
    for (const word of [name, " went in 0.22: ", component]) assert(said.includes(word), said);
  });
}
