import { execFileSync } from 'node:child_process';
// Six components, as examples/ts-big-room builds them, without its page.
const args = process.argv.slice(2);
for (const name of ['front', 'room', 'pusher', 'edge', 'relay', 'directory'])
  execFileSync('node', ['../../sdks/typescript/bin/wasmkeep-ts.mjs', 'build', `src/${name}.ts`, '-o', `${name}.wasm`, ...(name === 'front' ? ['--world', 'front'] : []), ...args], { stdio: 'inherit' });
