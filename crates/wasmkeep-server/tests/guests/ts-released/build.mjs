// Classes as an app on a released TypeScript SDK deploys them: each source with the
// `wasmkeep-ts` of that release, which resolves `@wasmkeep/sdk` to its own package.
import { execFileSync } from "node:child_process";

const maps = ["mapped", "directory", "database"];
for (const [version, names] of [
  ["0.18.7", maps],
  ["0.19.0", maps],
  ["0.20.2", maps],
  // The last that has them.
  ["0.21.0", ["tree", "notes", "big-room"]],
])
  for (const name of names)
    execFileSync(
      process.execPath,
      [`node_modules/sdk-${version}/bin/wasmkeep-ts.mjs`, "build", `src/${name}.ts`, "-o", `${name}-${version}.wasm`],
      { stdio: "inherit" },
    );
