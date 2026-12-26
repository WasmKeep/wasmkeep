// Each class of src/ with each released SDK: its own `wasmkeep-ts`, which
// resolves `@wasmkeep/sdk` to its own package.
import { execFileSync } from "node:child_process";

for (const version of ["0.18.7", "0.19.0", "0.20.2"])
  for (const name of ["mapped", "directory", "database"])
    execFileSync(
      process.execPath,
      [`node_modules/sdk-${version}/bin/wasmkeep-ts.mjs`, "build", `src/${name}.ts`, "-o", `${name}-${version}.wasm`],
      { stdio: "inherit" },
    );
