// The D and MoonBit test actors each read twice after a slow operation.
// Only the first read may call the shard. The second must hit the cache. Then the
// queue's lines of conformance/patterns/helpers-0.27.0.txt: the actor asks
// `vectors/next` for a case, makes its call, and tells `vectors/said` what it read
// or which error it got, as the file writes them. The workflow lines of
// client-error-vectors.txt with a plain answer follow, in the same way.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const module = new WebAssembly.Module(readFileSync(process.argv[2]));
let memory, realloc, clock = 0, calls = 0;
const view = () => new DataView(memory.buffer);
const u32 = (at, n) => view().setUint32(at, n, true);
const version = Buffer.alloc(8);
version.writeBigUInt64BE(1n);
const entry = (value) => Buffer.concat([version, Buffer.alloc(11), Buffer.from([1, value])]);
const large = Buffer.alloc((16 << 20) - 16, 122);
const length = Buffer.alloc(8);
length.writeBigUInt64BE(BigInt(large.length));
const descriptor = Buffer.concat([version, Buffer.alloc(11), Buffer.from([8]), length]);
const replies = [entry(65), Buffer.alloc(0), version, version];
const vectors = readFileSync(new URL("../../conformance/patterns/helpers-0.27.0.txt", import.meta.url), "utf8")
  .split("\n").filter((l) => l.includes("|queue.")).map((l) => l.split("|"));
const sent = Object.fromEntries(vectors.filter((v) => v[0] === "request").map((v) => [v[1], `${v[2]}|${v[4]}`]));
const errors = readFileSync(new URL("../../crates/wasmkeep-sdk/src/client-error-vectors.txt", import.meta.url), "utf8")
  .split("\n").map((l) => /^(workflow[a-z-]*)\|(\d+) ([^|]*)\|(.*)$/.exec(l)).filter(Boolean)
  .map(([, name, status, body, said]) => ["error", name, status, Buffer.from(body).toString("hex"), said]);
const asked = {
  workflow: "GET /wasmkeep-workflow/v1/status",
  "workflow-start": "POST /wasmkeep-workflow/v1/start",
  "workflow-cancel": "POST /wasmkeep-workflow/v1/cancel",
};
const cases = [...vectors.filter((v) => v[0] !== "request"), ...errors];
let turn = 0;
/** One of the three calls of a case. */
function vector(address, line, body) {
  const v = cases[turn];
  if (address === "vectors/next") return Buffer.from(v ? v[1] : "");
  if (address === "queue/jobs") {
    assert.equal(`${line}|${body.toString("hex")}`, sent[v[1]] ?? "GET /wasmkeep-queue/v1/dead?limit=100|");
    return { status: Number(v[2]), body: Buffer.from(v[3], "hex") };
  }
  if (address === "orders/o1") {
    assert.equal(line, asked[v[1]]);
    return { status: Number(v[2]), body: Buffer.from(v[3], "hex") };
  }
  assert.equal(address, "vectors/said");
  const said = body.toString();
  if (v[0] === "other") assert(said.startsWith("refused|") && !said.includes("0.27"), `${v}: ${said}`);
  else assert.equal(said, v.slice(4).join("|"), v.join("|"));
  turn++;
  return Buffer.alloc(0);
}
const fake = {
  "wasi:clocks/wall-clock": {
    now(at) {
      view().setBigUint64(at, BigInt(Math.floor(clock / 1000)), true);
      u32(at + 8, (clock % 1000) * 1000000);
    },
  },
  "wasmkeep:actor/actors": {
    call(...args) {
      const at = args.at(-1);
      let late;
      if (calls >= 10) {
        const said = (i, of = 1) => Buffer.from(memory.buffer, args[i], args[i + 1] * of);
        // MoonBit gives its text in UTF-16, and D in UTF-8.
        const wide = said(2)[1] === 0;
        const text = (i) => said(i, wide ? 2 : 1).toString(wide ? "utf16le" : "utf8");
        const got = vector(text(0), `${text(2)} ${text(4)}`, said(8));
        late = got instanceof Buffer ? { status: 200, body: got } : got;
      }
      const slow = calls % 2 === 0;
      const body = late ? late.body : calls === 8 ? descriptor : calls === 9 ? large : slow ? replies[calls / 2] : entry(66);
      if (slow) clock += 200;
      calls++;
      // result<response, call-error>: tag, status, headers, body.
      const ptr = realloc(0, 0, 1, body.length || 1);
      new Uint8Array(memory.buffer, ptr, body.length).set(body);
      u32(at, 0);
      u32(at + 4, late ? late.status : calls > 8 ? 206 : body.length ? 200 : 404);
      u32(at + 8, realloc(0, 0, 4, 8));
      u32(at + 12, 0);
      u32(at + 16, ptr);
      u32(at + 20, body.length);
    },
  },
};
const imports = {};
for (const { module: mod, name } of WebAssembly.Module.imports(module)) {
  (imports[mod] ??= {})[name] = fake[mod.split("@")[0]]?.[name] ??
    (() => { throw new Error(`unexpected import ${mod} ${name}`); });
}
const { exports } = new WebAssembly.Instance(module, imports);
({ memory, cabi_realloc: realloc } = exports);
exports._initialize?.();
const ret = exports["on-init"]();
assert.equal(view().getUint8(ret), 0, `KV failed after ${calls} calls`);
assert.equal(turn, cases.length);
assert.equal(turn - errors.length, 33);
assert.equal(errors.length, 9);
