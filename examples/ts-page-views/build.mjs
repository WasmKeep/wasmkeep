// Embeds the page in the front, then builds it (`-starlingmonkey` suffix with
// --engine starlingmonkey). The tree's classes come with a release (README.md).
import { readFile, writeFile } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
await writeFile('src/assets.ts', `export const page = ${JSON.stringify(await readFile('src/index.html', 'utf8'))};\n`);
const args = process.argv.slice(2), suffix = args.includes('starlingmonkey') ? '-starlingmonkey' : '';
execFileSync('node', ['../../sdks/typescript/bin/wasmkeep-ts.mjs', 'build', 'src/front.ts', '-o', `front${suffix}.wasm`, '--world', 'front', ...args], { stdio: 'inherit' });
