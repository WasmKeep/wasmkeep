// The D and MoonBit test actors each read twice after a slow operation.
// Only the first read may call the shard. The second must hit the cache.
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
      const slow = calls % 2 === 0;
      const body = calls === 8 ? descriptor : calls === 9 ? large : slow ? replies[calls / 2] : entry(66);
      if (slow) clock += 200;
      calls++;
      // result<response, call-error>: tag, status, headers, body.
      const ptr = realloc(0, 0, 1, body.length || 1);
      new Uint8Array(memory.buffer, ptr, body.length).set(body);
      u32(at, 0);
      u32(at + 4, calls > 8 ? 206 : body.length ? 200 : 404);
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
assert.equal(calls, 10);
