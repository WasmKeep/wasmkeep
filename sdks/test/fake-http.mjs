// A fake WASI HTTP host for the request-body readers of the SDKs built as
// wasm32 core modules (sdks/d/test/run.sh, sdks/moonbit/test/run.sh).
//
//   node sdks/test/fake-http.mjs CORE.wasm
//
// The core module is a test actor whose fetch reads the request body and
// answers 200 when the read succeeded, 400 when it failed. Each case below
// runs its request handler with the imports faked in the canonical ABI's
// wasm32 layout: a body that arrives whole and then ends (Closed) is
// complete only when its future-trailers resolve without an error. Imports
// a case does not expect throw, so a module that calls one fails loudly.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const module = new WebAssembly.Module(readFileSync(process.argv[2]));

// What a case's body does: its chunks, then Closed (or LastOperationFailed
// with `streamFails`), then what `future-trailers.get` gives.
//   trailers: 'none' (ok, no trailers), 'fields' (ok, with trailers),
//   'failed' (an error-code), 'taken' (already taken, err(()))
//   late: get gives none until the pollable was blocked on
const cases = [
  { name: 'a complete body', trailers: 'none', status: 200 },
  { name: 'a complete body, its trailers ready after a wait', trailers: 'none', late: true, status: 200 },
  { name: 'a complete body with trailers', trailers: 'fields', status: 200 },
  { name: 'an empty complete body', chunks: [], trailers: 'none', status: 200 },
  { name: 'a body whose trailers report an error', trailers: 'failed', status: 400 },
  { name: 'a body whose trailers report an error after a wait', trailers: 'failed', late: true, status: 400 },
  { name: 'an empty body whose trailers report an error', chunks: [], trailers: 'failed', status: 400 },
  { name: 'a body whose trailers were already taken', trailers: 'taken', status: 400 },
  { name: 'a broken stream', streamFails: true, trailers: 'none', status: 400 },
];

// error-code's connection-terminated: a case without a payload.
const CONNECTION_TERMINATED = 7;

function run(c) {
  const chunks = (c.chunks ?? ['one', 'two']).map((s) => new TextEncoder().encode(s));
  let memory, realloc;
  let next = 100;
  const handle = () => next++;
  const ids = { request: 1, outparam: 2, body: handle(), stream: handle(), future: handle(), trailers: handle() };
  const log = [];
  let reads = 0, blocked = false, gets = 0, status = null, responseSet = null, written = '';
  const view = () => new DataView(memory.buffer);
  const u8 = (p, v) => view().setUint8(p, v);
  const u32 = (p, v) => view().setUint32(p, v, true);
  // An empty list the guest owns: some guests free what a list points to.
  const emptyList = (ret) => { u32(ret, realloc(0, 0, 4, 8)); u32(ret + 4, 0); };
  const fake = {
    'wasi:http/types': {
      '[method]incoming-request.method': (_, ret) => u8(ret, 2), // POST
      '[method]incoming-request.path-with-query': (_, ret) => u8(ret, 0), // none
      '[method]incoming-request.headers': () => handle(),
      '[method]fields.entries': (_, ret) => emptyList(ret),
      '[resource-drop]fields': (h) => log.push(h === ids.trailers ? 'drop trailers' : 'drop fields'),
      '[method]incoming-request.consume': (self, ret) => {
        assert.equal(self, ids.request);
        u8(ret, 0); u32(ret + 4, ids.body);
      },
      '[method]incoming-body.stream': (self, ret) => {
        assert.equal(self, ids.body);
        u8(ret, 0); u32(ret + 4, ids.stream);
      },
      '[static]incoming-body.finish': (body) => {
        assert.equal(body, ids.body);
        log.push('finish body');
        return ids.future;
      },
      '[resource-drop]incoming-body': () => log.push('drop body'),
      '[method]future-trailers.subscribe': (self) => {
        assert.equal(self, ids.future);
        return handle();
      },
      '[method]future-trailers.get': (self, ret) => {
        assert.equal(self, ids.future);
        gets++;
        if (c.late && !blocked) { u8(ret, 0); return; } // not ready
        u8(ret, 1); // some
        if (c.trailers === 'taken') { u8(ret + 8, 1); return; } // err(())
        u8(ret + 8, 0); // ok
        if (c.trailers === 'failed') {
          u8(ret + 16, 1); // err(error-code)
          u8(ret + 24, CONNECTION_TERMINATED);
          return;
        }
        u8(ret + 16, 0); // ok(option<trailers>)
        if (c.trailers === 'fields') { u8(ret + 24, 1); u32(ret + 28, ids.trailers); }
        else u8(ret + 24, 0);
      },
      '[resource-drop]future-trailers': (h) => {
        assert.equal(h, ids.future);
        log.push('drop future');
      },
      '[resource-drop]incoming-request': () => {},
      '[constructor]fields': () => handle(),
      '[method]fields.append': (...args) => u8(args[5], 0),
      '[constructor]outgoing-response': () => handle(),
      '[method]outgoing-response.set-status-code': (_, code) => { status = code; return 0; },
      '[method]outgoing-response.body': (_, ret) => { u8(ret, 0); u32(ret + 4, handle()); },
      '[method]outgoing-body.write': (_, ret) => { u8(ret, 0); u32(ret + 4, handle()); },
      '[static]outgoing-body.finish': (...args) => u8(args[3], 0),
      '[static]response-outparam.set': (param, tag, response) => {
        assert.equal(param, ids.outparam);
        responseSet = tag === 0 ? response : 'error';
      },
    },
    'wasi:io/streams': {
      '[method]input-stream.blocking-read': (self, _len, ret) => {
        assert.equal(self, ids.stream);
        const chunk = chunks[reads++];
        if (chunk) {
          const ptr = realloc(0, 0, 1, chunk.length);
          new Uint8Array(memory.buffer, ptr, chunk.length).set(chunk);
          u8(ret, 0); u32(ret + 4, ptr); u32(ret + 8, chunk.length);
        } else if (c.streamFails) {
          u8(ret, 1); u8(ret + 4, 0); u32(ret + 8, handle()); // last-operation-failed
        } else {
          u8(ret, 1); u8(ret + 4, 1); // closed
        }
      },
      '[resource-drop]input-stream': () => log.push('drop stream'),
      '[method]output-stream.blocking-write-and-flush': (_, ptr, len, ret) => {
        written += new TextDecoder().decode(new Uint8Array(memory.buffer, ptr, len));
        u8(ret, 0);
      },
      '[resource-drop]output-stream': () => {},
    },
    'wasi:io/poll': {
      '[method]pollable.block': () => { blocked = true; },
      '[resource-drop]pollable': () => {},
    },
    'wasi:io/error': {
      '[resource-drop]error': () => {},
      '[method]error.to-debug-string': (_, ret) => emptyList(ret),
    },
    'wasi:cli/stderr': { 'get-stderr': () => handle() },
    // What wasi-libc may call: success, nothing written anywhere.
    wasi_snapshot_preview1: {
      fd_write: (_fd, iovs, n, written) => {
        let total = 0;
        for (let i = 0; i < n; i++) total += view().getUint32(iovs + 8 * i + 4, true);
        u32(written, total);
        return 0;
      },
      clock_time_get: (_id, _precision, out) => { view().setBigUint64(out, 0n, true); return 0; },
      fd_close: () => 0,
      fd_seek: () => 0,
    },
  };
  // The imports by name, versions dropped (`wasi:http/types@0.2.12`).
  const imports = {};
  for (const { module: mod, name } of WebAssembly.Module.imports(module)) {
    const fn = fake[mod.replace(/@[^@]*$/, '')]?.[name] ?? (() => { throw new Error(`unexpected import ${mod} ${name}`); });
    (imports[mod] ??= {})[name] = fn;
  }
  const instance = new WebAssembly.Instance(module, imports);
  memory = instance.exports.memory;
  realloc = instance.exports.cabi_realloc;
  instance.exports._initialize?.();
  const handler = Object.keys(instance.exports).find((k) => /^wasi:http\/incoming-handler@[^#]*#handle$/.test(k));
  instance.exports[handler](ids.request, ids.outparam);

  assert.notEqual(responseSet, null, 'no response was set');
  assert.notEqual(responseSet, 'error', 'the response was an error');
  assert.equal(status, c.status);
  // The test actor answers a read body with its length.
  const length = chunks.reduce((n, chunk) => n + chunk.length, 0);
  assert.equal(written, c.status === 200 ? `${length}\n` : 'failed\n');
  if (c.streamFails) return; // the stream's failure decides; no completion is asked
  assert.equal(reads, chunks.length + 1, 'read to the end');
  assert.ok(gets >= 1, 'the completion was asked');
  if (c.late) assert.ok(blocked, 'waited on the completion');
  // The stream goes before the body is finished; the trailers received
  // (the future's child) before the future.
  const order = log.filter((e) => e !== 'drop fields');
  const want = ['drop stream', 'finish body'];
  if (c.trailers === 'fields') want.push('drop trailers');
  want.push('drop future');
  assert.deepEqual(order, want);
}

let failed = 0;
for (const c of cases) {
  try {
    run(c);
    console.log(`ok: ${c.name}`);
  } catch (e) {
    failed++;
    console.log(`FAILED: ${c.name}: ${e.message}`);
  }
}
if (failed) {
  console.log(`${failed} of ${cases.length} failed`);
  process.exit(1);
}
console.log(`${cases.length} body cases passed`);
