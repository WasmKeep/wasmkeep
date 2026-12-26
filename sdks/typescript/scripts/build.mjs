#!/usr/bin/env node
// Compile every public entry without loading host interfaces under Node.
// The package ships TypeScript sources; build output is a disposable check.
import { build } from 'esbuild';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const check = spawnSync(process.execPath, [join(root, 'node_modules/typescript/bin/tsc'), '--noEmit', '-p', root], { stdio: 'inherit' });
if (check.status !== 0) process.exit(check.status ?? 1);
// Every entry of package.json's `exports`, so that a new one is checked too.
const entries = Object.values(JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')).exports);
// One that names its types is for Node, in tests; the others run in a component, and may not import `node:`.
const node = entries.filter(entry => entry.default).map(entry => entry.default);
const component = entries.filter(entry => !entry.default);
const checked = (paths, more) => build({ entryPoints: paths.map(path => join(root, path)), outdir: join(root, 'dist'), bundle: true, write: false, format: 'esm', target: 'es2022', ...more });
await checked(component, { platform: 'neutral', external: ['wasmkeep:*', 'wasi:*', 'react'] });
await checked(node, { platform: 'node' });
console.log(`Built ${entries.length} public SDK entries (validation only; package ships sources).`);
