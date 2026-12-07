// Where `wasmkeep-ts build` keeps the bundle it hands to the engine: in a
// temporary directory of its own, removed however the build ends, so
// builds into one output directory never share or leave a file there.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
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

/**
 * The process ids of `pid`'s children, where /proc lists them (Linux, where
 * CI runs these tests); elsewhere the interruption tests check the exit and
 * the files only.
 */
function children(pid: number): number[] | undefined {
  try {
    return readFileSync(`/proc/${pid}/task/${pid}/children`, "utf8").split(" ").filter(Boolean).map(Number);
  } catch {
    return undefined;
  }
}

/** `pid`'s descendants, but esbuild's service process (which ends with the build). */
function descendants(pid: number): number[] {
  return (children(pid) ?? []).flatMap((c) => {
    let cmdline = "";
    try {
      cmdline = readFileSync(`/proc/${c}/cmdline`, "utf8");
    } catch {
      return [];
    }
    return cmdline.includes("esbuild") ? [] : [c, ...descendants(c)];
  });
}

/** Whether `pid` runs (a zombie, already ended, does not). */
function running(pid: number): boolean {
  try {
    return !/^State:\s+Z/m.test(readFileSync(`/proc/${pid}/status`, "utf8"));
  } catch {
    return false;
  }
}

async function until(what: string, ms: number, check: () => boolean): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

// jco runs the actor's module code to pre-initialize the engine: in
// process with QuickJS, in a Wizer process it starts with StarlingMonkey.
// Signalled again while it stops, the build still waits for them.
for (const [engine, signals] of [
  ["quickjs", 1],
  ["starlingmonkey", 1],
  ["quickjs", 3],
  ["starlingmonkey", 3],
] as const) {
  test(`a build signalled ${signals === 1 ? "once" : `${signals} times`} while componentizing (${engine}) stops jco and what it started, then removes its bundle`, async () => {
    const root = mkdtempSync(join(tmpdir(), "wasmkeep-build-temp-"));
    let tree: number[] = [];
    try {
      const outDir = join(root, "out");
      const temp = join(root, "tmp");
      mkdirSync(outDir);
      mkdirSync(temp);
      const parent = spawn(
        process.execPath,
        [
          join(sdk, "bin", "wasmkeep-ts.mjs"),
          "build",
          join(fixtures, "stalls-actor.js"),
          "--engine",
          engine,
          "-o",
          join(outDir, "out.wasm"),
        ],
        { stdio: ["ignore", "ignore", "ignore"], env: { ...process.env, TMPDIR: temp } },
      );
      const exited = new Promise<{ code: number | null; signal: string | null }>((done) =>
        parent.on("exit", (code, signal) => done({ code, signal })),
      );
      try {
        const pid = parent.pid!;
        // The bundle is written, and (where /proc says) jco is running, with
        // Wizer under it for StarlingMonkey; then give the engine time to
        // reach the actor's never-ending module code.
        await until("the bundle", 60_000, () =>
          readdirSync(temp).some((d) => existsSync(join(temp, d, "src", ".wasmkeep-actor.js"))),
        );
        if (children(pid) !== undefined) {
          await until("jco", 60_000, () => descendants(pid).length >= (engine === "quickjs" ? 1 : 2));
        }
        await new Promise((r) => setTimeout(r, 2000));
        tree = descendants(pid);
        parent.kill("SIGTERM");
        for (let i = 1; i < signals; i++) {
          await new Promise((r) => setTimeout(r, 10 * i));
          parent.kill("SIGTERM");
        }
        const result = await Promise.race([
          exited,
          new Promise<"timeout">((r) => setTimeout(() => r("timeout"), 15_000)),
        ]);
        assert(result !== "timeout", "the build did not exit after SIGTERM");
        assert.deepEqual(result, { code: 143, signal: null });
        assert.deepEqual(readdirSync(temp), []);
        assert.deepEqual(readdirSync(outDir), []);
        assert.deepEqual(tree.filter(running), [], "jco, or what it started, still runs");
      } finally {
        parent.kill("SIGKILL");
      }
    } finally {
      for (const p of tree.filter(running)) process.kill(p, "SIGKILL");
      rmSync(root, { recursive: true, force: true });
    }
  });
}
