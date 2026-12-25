import { execFileSync } from 'node:child_process';
// Five components, as examples/ts-big-room builds them, without its page. The sixth,
// `directory`, is a release's (README.md).
const args = process.argv.slice(2);
for (const name of ['front', 'room', 'pusher', 'edge', 'relay'])
  execFileSync('node', ['../../sdks/typescript/bin/wasmkeep-ts.mjs', 'build', `src/${name}.ts`, '-o', `${name}.wasm`, ...(name === 'front' ? ['--world', 'front'] : []), ...args], { stdio: 'inherit' });
