import { test } from 'node:test';
import assert from 'node:assert/strict';
import { build } from '../../../sdks/typescript/node_modules/esbuild/lib/main.js';
const bundle = await build({ entryPoints: ['src/who.ts'], bundle: true, write: false, format: 'esm', platform: 'node' });
const { named, line } = await import('data:text/javascript;base64,' + Buffer.from(bundle.outputFiles[0].text).toString('base64'));
test('the name comes from the cookie, or from the address', () => {
  assert.equal(named('/rooms/lobby/join', 'a=1; name=alice'), 'alice');
  assert.equal(named('/rooms/lobby/join?e=1&name=bob&n=2', 'name=alice'), 'bob');
  for (const [path, cookies] of [['/x', ''], ['/x?name=', 'name=alice'], ['/x', 'name=a b'], ['/x', 'surname=alice'], ['/x?name=<b>', ''], ['/x', `name=${'a'.repeat(25)}`]]) assert.equal(named(path, cookies), undefined, path + cookies);
});
test('a line has its author, and a bound', () => {
  assert.equal(line('hello', 'alice'), 'alice: hello');
  for (const text of [' ', 'x'.repeat(2001)]) assert.equal(line(text, 'alice'), undefined);
});
