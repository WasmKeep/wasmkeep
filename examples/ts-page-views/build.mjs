// Embeds the page in the front, then builds the four components:
// front, leaf, sum and directory (`-starlingmonkey` suffix with --engine starlingmonkey).
import { readFile, writeFile } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
await writeFile('src/assets.ts', `export const page = ${JSON.stringify(await readFile('src/index.html', 'utf8'))};\n`);
const args = process.argv.slice(2), suffix = args.includes('starlingmonkey') ? '-starlingmonkey' : '';
for (const name of ['front', 'leaf', 'sum', 'directory'])
  execFileSync('node', ['../../sdks/typescript/bin/wasmkeep-ts.mjs', 'build', `src/${name}.ts`, '-o', `${name}${suffix}.wasm`, ...(name === 'front' ? ['--world', 'front'] : []), ...args], { stdio: 'inherit' });
