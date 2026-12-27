#!/usr/bin/env node
// wasmkeep-ts build <entry.ts> [-o out.wasm] [--engine quickjs|starlingmonkey] [--world actor|front]
// wasmkeep-ts --help | --version
//
// Bundles a TypeScript (or JavaScript) actor whose default export is
// `defineActor({...})`, and turns it into a WebAssembly component
// implementing the `wasmkeep:actor/actor` world; with `--world front`, a
// front whose default export is `defineFront({...})` (from
// `@wasmkeep/sdk/front`), implementing `wasmkeep:actor/front`: or rather
// the narrowest world that has what the code uses, written for the build
// (`actor-base` or `front-base`, plus files and each connector only when
// the code imports them, plus `guest-wasi`). By default with
// componentize-qjs (the QuickJS engine: small, and light per actor), or
// with ComponentizeJS (StarlingMonkey, with Web APIs such as fetch, URL
// and crypto) under `--engine starlingmonkey`. Either way the engine is
// pre-initialized with your code.

import { build } from "esbuild";
import { spawn } from "node:child_process";
import { createRequire } from "node:module";
import { rmSync } from "node:fs";
import { cp, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { constants, tmpdir } from "node:os";
import { dirname, resolve, join, basename } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const sdkRoot = resolve(here, "..");
const require = createRequire(import.meta.url);

const usageLine =
  "usage: wasmkeep-ts build <entry.ts> [-o out.wasm] [--engine quickjs|starlingmonkey] [--world actor|front]";

function usage(msg) {
  if (msg) console.error(`error: ${msg}`);
  console.error(usageLine);
  process.exit(2);
}

const args = process.argv.slice(2);
if (args[0] === "--help" || args[0] === "-h") {
  console.log(usageLine);
  console.log("       wasmkeep-ts --help | --version");
  console.log("\nBuilds a TypeScript or JavaScript actor into a WebAssembly component,");
  console.log("with the QuickJS engine unless --engine says otherwise. With --world front,");
  console.log("builds a front (defineFront, from @wasmkeep/sdk/front) instead.");
  process.exit(0);
}
if (args[0] === "--version" || args[0] === "-V") {
  console.log(require("../package.json").version);
  process.exit(0);
}
if (args[0] !== "build") usage(args[0] ? `unknown command ${args[0]}` : undefined);
const entry = args[1] ? resolve(args[1]) : usage("no entry file");
const oi = args.indexOf("-o");
const out = resolve(oi > 0 ? args[oi + 1] : `${basename(entry).replace(/\.[cm]?[jt]s$/, "")}.wasm`);
const ei = args.indexOf("--engine");
const engine = ei > 0 ? args[ei + 1] : "quickjs";
if (engine !== "starlingmonkey" && engine !== "quickjs") usage(`unknown engine ${engine}`);
const wi = args.indexOf("--world");
const world = wi > 0 ? args[wi + 1] : "actor";
if (world !== "actor" && world !== "front") usage(`unknown world ${world}`);

// The generated entry module: the component's exports, from the actor's
// default export. The SDK comes first, so what it installs on engines that
// lack it (TextEncoder, TextDecoder and console on QuickJS) is there before any of the
// actor's modules run.
const wrapper = world === "front" ? `
import { frontExportsFor } from "@wasmkeep/sdk/front";
import definition from ${JSON.stringify(entry)};
export const incomingHandler = frontExportsFor(definition).incomingHandler;
` : `
import { exportsFor } from "@wasmkeep/sdk";
import definition from ${JSON.stringify(entry)};
const e = exportsFor(definition);
export const onInit = e.onInit;
export const onAlarm = e.onAlarm;
export const onWebsocketOpen = e.onWebsocketOpen;
export const onWebsocketMessage = e.onWebsocketMessage;
export const onWebsocketClose = e.onWebsocketClose;
export const incomingHandler = e.incomingHandler;
`;

const started = Date.now();
/** Why a front has no storage, alarms or sockets. */
const NO_STATE = "a front has no storage, alarms or WebSockets of its own, since each request gets a new one: keep state in an actor, and call it";
const bundle = await build({
  stdin: { contents: wrapper, resolveDir: dirname(entry), loader: "js", sourcefile: "wasmkeep-entry.js" },
  bundle: true,
  write: false,
  format: "esm",
  platform: "neutral",
  target: "es2022",
  external: ["wasi:*", "wasmkeep:*"],
  alias: {
    "@wasmkeep/sdk/front": join(sdkRoot, "src", "front.ts"),
    // The package's other entries (package.json "exports"), which esbuild
    // would otherwise look for under src/index.ts.
    "@wasmkeep/sdk/contracts": join(sdkRoot, "src", "pure.ts"),
    "@wasmkeep/sdk/room-client": join(sdkRoot, "src", "room-client.ts"),
    "@wasmkeep/sdk/webhook": join(sdkRoot, "src", "webhook.ts"),
    "@wasmkeep/sdk/http-stream": join(sdkRoot, "src", "http-stream.ts"),
    "@wasmkeep/sdk/blobs": join(sdkRoot, "src", "blobs.ts"),
    "@wasmkeep/sdk/pg": join(sdkRoot, "src", "pg.ts"),
    "@wasmkeep/sdk/pg-transactions": join(sdkRoot, "src", "pg-transactions.ts"),
    "@wasmkeep/sdk/redis": join(sdkRoot, "src", "redis.ts"),
    "@wasmkeep/sdk/mysql": join(sdkRoot, "src", "mysql.ts"),
    "@wasmkeep/sdk/nats": join(sdkRoot, "src", "nats.ts"),
    "@wasmkeep/sdk/s3": join(sdkRoot, "src", "s3.ts"),
    "@wasmkeep/sdk":join(sdkRoot, "src", "index.ts"),
  },
  logLevel: "warning",
}).catch((error) => {
  // esbuild has said it: no such export of src/front.ts. Here is why.
  if (world === "front" && /src\/front\.ts" for import "(storage|alarms|sockets|SqlError|defineActor)"/.test(String(error))) {
    console.error(`\nerror: ${NO_STATE}`);
  }
  process.exit(1);
});
const source = bundle.outputFiles[0].text;
// The engines import every interface of the world they build for, called
// or not: a component that does not use files (`@wasmkeep/sdk/blobs`) is
// built for a world without them, so it imports no `wasmkeep:actor/blobs`
// and links on a node of any release (ADR 0030, decision 9). Connectors
// (`wasmkeep:connect`, ADR 0032) the same way, each on its own: a component
// that calls none imports nothing from the package, and its deploy is not
// held back until every node carries connectors; one that calls PostgreSQL
// alone imports no `redis`, and is not held back until every node carries
// that connector.
//
// One world per combination does not scale with the connectors, so the
// build writes the world it needs beside a copy of the WIT: the base, then
// `blobs` and each connector the bundle imports, then `guest-wasi`. Its
// imports are exactly those of the matching narrow world of the package,
// where one exists (`actor-without-files`, `actor-without-redis`, ...).
const usesFiles = /["']wasmkeep:actor\/blobs@/.test(source);
const connectors = ["postgres", "redis", "mysql", "nats", "s3", "postgres-transactions"].filter((kind) =>
  new RegExp(`["']wasmkeep:connect/${kind}@`).test(source),
);
const witWorld = "wasmkeep-build";
const worldWit = [
  "package wasmkeep:actor@0.2.0;",
  "",
  `/// What this build imports: \`${world}\` less what the code does not use.`,
  `world ${witWorld} {`,
  `    include ${world}-base;`,
  ...(/["']wasmkeep:actor\/webhook@/.test(source) ? ["    import webhook;"] : []),
  ...(/["']wasmkeep:actor\/http-stream@/.test(source) ? ["    import http-stream;"] : []),
  ...(usesFiles ? ["    import blobs;"] : []),
  ...connectors.map((kind) => `    import wasmkeep:connect/${kind}@0.1.0;`),
  "    include guest-wasi;",
  "}",
  "",
].join("\n");

// Componentize with jco. QuickJS is built without component-model async
// (`--backend-qjs-disable-async`): the host runs synchronous exports.
// The bundle goes in a directory of its own, so builds running at the same
// time (into one output directory or not) never share it; it is removed on
// every way out, `process.exit` included (which skips `finally`).
const work = await mkdtemp(join(tmpdir(), "wasmkeep-ts-"));
process.on("exit", () => rmSync(work, { recursive: true, force: true }));
// An interrupted build exits as the signal would, through the cleanup. While
// jco runs, the signal goes to it first, and to the processes it starts
// (StarlingMonkey's Wizer): jco runs in a process group of its own, and the
// signal goes to the group. The build exits once jco has, and what is left
// of the group is killed and gone, so nothing reads the bundle after it is
// removed or writes the output after the build is gone. A second signal, or
// jco still running after a grace period, kills the group outright; either
// way the build still waits for it.
const ownGroup = process.platform !== "win32";
let jcoChild;
let jcoResult;
let shutdown;
const killGraceMs = 5000;
function signalJco(sig) {
  try {
    if (ownGroup) process.kill(-jcoChild.pid, sig);
    else jcoChild.kill(sig);
  } catch {
    // Already gone.
  }
}
/** Whether a process of jco's group still runs (on Windows, jco is waited for alone). */
function jcoGroupAlive() {
  if (!ownGroup) return false;
  try {
    process.kill(-jcoChild.pid, 0);
    return true;
  } catch {
    return false;
  }
}
async function stop(sig, code) {
  signalJco(sig);
  setTimeout(() => signalJco("SIGKILL"), killGraceMs).unref();
  await jcoResult;
  signalJco("SIGKILL");
  const deadline = Date.now() + killGraceMs;
  while (jcoGroupAlive() && Date.now() < deadline) await new Promise((r) => setTimeout(r, 20));
  process.exit(code);
}
for (const sig of ["SIGINT", "SIGTERM", "SIGHUP"]) {
  process.on(sig, () => {
    if (jcoChild?.pid === undefined) process.exit(128 + constants.signals[sig]);
    if (shutdown !== undefined) signalJco("SIGKILL");
    else shutdown = stop(sig, 128 + constants.signals[sig]);
  });
}
// The bundle, and jco's own temporary files (ComponentizeJS keeps some), in
// sibling directories: ComponentizeJS fails to load a bundle from a parent of
// its own directory.
const jcoTemp = join(work, "tmp");
await mkdir(jcoTemp);
// The package's WIT and the build's world, in a directory of the build's.
const witDir = join(work, "wit");
await cp(join(sdkRoot, "wit"), witDir, { recursive: true });
await writeFile(join(witDir, "wasmkeep-build.wit"), worldWit);
await mkdir(join(work, "src"));
const sourcePath = join(work, "src", ".wasmkeep-actor.js");
await writeFile(sourcePath, source);
// The CLI script next to the package's main module (dist/api.js).
const jco = join(dirname(require.resolve("@bytecodealliance/jco")), "jco.js");
const jcoArgs = [
  jco,
  "componentize",
  sourcePath,
  "--wit",
  witDir,
  "--world-name",
  witWorld,
  ...(engine === "quickjs" ? ["--backend", "quickjs", "--backend-qjs-disable-async"] : []),
  "-o",
  out,
];
jcoResult = new Promise((done) => {
  // Asynchronous, so the signal handlers above run while jco does. Its
  // temporary files go in the build's directory, so they are removed with
  // it, even if jco is killed.
  jcoChild = spawn(process.execPath, jcoArgs, {
    stdio: ["ignore", "ignore", "pipe"],
    detached: ownGroup,
    env: { ...process.env, TMPDIR: jcoTemp, TEMP: jcoTemp, TMP: jcoTemp },
  });
  const stderr = [];
  jcoChild.stderr.on("data", (chunk) => stderr.push(chunk));
  jcoChild.on("error", (error) => done({ ok: false, stderr: `${error.message}\n` }));
  jcoChild.on("close", (code) => done({ ok: code === 0, stderr: Buffer.concat(stderr).toString() }));
});
const result = await jcoResult;
/** Exits with `code`, unless interrupted: then the shutdown exits, once jco and what it started are gone. */
async function exitBuild(code) {
  if (shutdown !== undefined) await shutdown;
  process.exit(code);
}
if (shutdown !== undefined) await shutdown;
if (!result.ok) {
  // jco's own error (pre-initialization ran the actor's module code), then
  // which engine has the global it names, if that is why.
  const output = result.stderr;
  process.stderr.write(output);
  // A front that imports the actor world (`@wasmkeep/sdk` rather than
  // `@wasmkeep/sdk/front`, or storage, alarms or WebSockets directly).
  if (world === "front" && /wasmkeep:actor\/(storage|alarms|websockets|types)/.test(output + source)) {
    console.error(
      `\nerror: ${NO_STATE}, and import from @wasmkeep/sdk/front, not @wasmkeep/sdk`,
    );
    await exitBuild(1);
  }
  const engines = await enginesModule();
  const name = engines.missingOnQuickjs(output);
  if (engine === "quickjs" && name !== undefined) console.error(`\nerror: ${engines.engineHint(name)}`);
  await exitBuild(1);
}
const component = await readFile(out);

/** The SDK's src/engines.ts, compiled on the fly. */
async function enginesModule() {
  const { transform } = await import("esbuild");
  const ts = await readFile(join(sdkRoot, "src", "engines.ts"), "utf8");
  const { code } = await transform(ts, { loader: "ts", format: "esm" });
  const mod = await import(`data:text/javascript,${encodeURIComponent(code)}`);
  return mod;
}
console.log(`wrote ${out} (${(component.length / 1e6).toFixed(1)} MB) in ${((Date.now() - started) / 1000).toFixed(1)} s`);
