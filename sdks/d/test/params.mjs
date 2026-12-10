// Runs the init of params_test.d (built by run.sh as a wasm32 core module)
// with `wasmkeep:actor/storage` faked: only statements whose parameters fit
// may reach the host, and they carry the values the actor passed.
//
//   node params.mjs CORE.wasm
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const module = new WebAssembly.Module(readFileSync(process.argv[2]));
let memory;
const view = () => new DataView(memory.buffer);
const text = (ptr, len) => new TextDecoder().decode(new Uint8Array(memory.buffer, ptr, len));
const calls = [];

// A list<value> in the canonical ABI's wasm32 layout: 16 bytes each, the
// tag first, the payload at offset 8.
function values(ptr, len) {
  const out = [];
  for (let i = 0; i < len; i++) {
    const at = ptr + 16 * i;
    const tag = view().getUint8(at);
    out.push(tag === 1 ? view().getBigInt64(at + 8, true) : { tag });
  }
  return out;
}

const exec = (name) => (sqlPtr, sqlLen, ptr, len, ret) => {
  calls.push({ name, sql: text(sqlPtr, sqlLen), params: values(ptr, len) });
  view().setUint8(ret, 0); // ok
  view().setBigUint64(ret + 8, 1n, true); // one row changed
};
const fake = {
  'wasmkeep:actor/storage': {
    exec: exec('exec'),
    'exec-durable': exec('exec-durable'),
    query: (sqlPtr, sqlLen, ptr, len) => {
      calls.push({ name: 'query', sql: text(sqlPtr, sqlLen), params: values(ptr, len) });
      throw new Error('query reached the host');
    },
  },
  wasi_snapshot_preview1: {
    fd_write: () => 0,
    clock_time_get: (_id, _precision, out) => { view().setBigUint64(out, 0n, true); return 0; },
    fd_close: () => 0,
    fd_seek: () => 0,
  },
};
const imports = {};
for (const { module: mod, name } of WebAssembly.Module.imports(module)) {
  const fn = fake[mod.replace(/@[^@]*$/, '')]?.[name] ?? (() => { throw new Error(`unexpected import ${mod} ${name}`); });
  (imports[mod] ??= {})[name] = fn;
}
const instance = new WebAssembly.Instance(module, imports);
memory = instance.exports.memory;
instance.exports._initialize?.();
const ret = instance.exports['on-init']();
// result<_, string>: the tag, then the error's pointer and length.
const failed = view().getUint8(ret) !== 0;
assert.equal(failed, false, failed ? text(view().getUint32(ret + 4, true), view().getUint32(ret + 8, true)) : '');
assert.deepEqual(calls, [
  { name: 'exec', sql: 'INSERT INTO t (n, m) VALUES (?, ?)', params: [9223372036854775807n, 4294967295n] },
]);
console.log('parameter cases passed');
