// Copies the WIT world from crates/wasmkeep-wit and regenerates the type
// declarations for its imports. CI runs this and fails on any diff, so the
// SDK always matches the host it targets.
import { rm } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
// Repository maintenance only: this script is excluded from the npm package.
// Installed SDK builds use its packaged WIT and do not need Python.
execFileSync("python3", ["-I", resolve(root, "../../scripts/sync-wit.py"), "--sdk", "typescript"], {
  stdio: "inherit",
  cwd: root,
});
await rm(join(root, "types"), { recursive: true, force: true });
execFileSync("npx", ["jco", "guest-types", join(root, "wit"), "--world-name", "actor", "-o", join(root, "types")], {
  stdio: "inherit",
  cwd: root,
});
