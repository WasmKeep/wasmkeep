import { execFileSync } from 'node:child_process';
// The front. The classes are a release's, and the edge is in Rust (README.md).
const args = process.argv.slice(2);
execFileSync('node', ['../../sdks/typescript/bin/wasmkeep-ts.mjs', 'build', 'src/front.ts', '-o', 'front.wasm', '--world', 'front', ...args], { stdio: 'inherit' });
