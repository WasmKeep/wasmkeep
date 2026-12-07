// Where `wasmkeep-ts build` keeps the bundle it hands to the engine: in a
// temporary directory of its own, removed however the build ends, so
// builds into one output directory never share or leave a file there.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// The bundle runs from a temporary directory: find the SDK from the cwd
// `npm test` runs in.
const sdk = process.cwd();
const fixtures = join(sdk, "test", "fixtures", "build");

function build(fixture: string): { status: number | null; outDir: string[]; temp: string[]; sentinel: string } {
  const root = mkdtempSync(join(tmpdir(), "wasmkeep-build-temp-"));
  try {
    const outDir = join(root, "out");
    const temp = join(root, "tmp");
    mkdirSync(outDir);
    mkdirSync(temp);
    // Another build's bundle, in the same output directory.
    writeFileSync(join(outDir, ".wasmkeep-actor.js"), "another build");
    const r = spawnSync(
      process.execPath,
      [join(sdk, "bin", "wasmkeep-ts.mjs"), "build", join(fixtures, fixture), "-o", join(outDir, "out.wasm")],
      { stdio: ["ignore", "ignore", "pipe"], env: { ...process.env, TMPDIR: temp } },
    );
    return {
      status: r.status,
      outDir: readdirSync(outDir).sort(),
      temp: readdirSync(temp),
      sentinel: readFileSync(join(outDir, ".wasmkeep-actor.js"), "utf8"),
    };
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

test("a build leaves the output directory's other files alone and removes its bundle", () => {
  const r = build("plain-actor.js");
  assert.equal(r.status, 0);
  assert.equal(r.sentinel, "another build");
  assert.deepEqual(r.outDir, [".wasmkeep-actor.js", "out.wasm"]);
  assert.deepEqual(r.temp, []);
});

test("a failed build removes its bundle too", () => {
  const r = build("throws-actor.js");
  assert.equal(r.status, 1);
  assert.equal(r.sentinel, "another build");
  assert.deepEqual(r.outDir, [".wasmkeep-actor.js"]);
  assert.deepEqual(r.temp, []);
});
