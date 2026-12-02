#!/usr/bin/env node
// Compile every public entry without loading host interfaces under Node.
// The package ships TypeScript sources; build output is a disposable check.
import { build } from 'esbuild';
import { spawnSync } from 'node:child_process';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const check = spawnSync(process.execPath, [join(root, 'node_modules/typescript/bin/tsc'), '--noEmit', '-p', root], { stdio: 'inherit' });
if (check.status !== 0) process.exit(check.status ?? 1);
await build({ entryPoints: ['index', 'front', 'blobs', 'pure', 'room-client'].map(n => join(root, 'src', n + '.ts')), outdir: join(root, 'dist'), bundle: true, write: false, format: 'esm', platform: 'neutral', target: 'es2022', external: ['wasmkeep:*', 'wasi:*'] });
console.log('Built 5 public SDK entries (validation only; package ships sources).');
