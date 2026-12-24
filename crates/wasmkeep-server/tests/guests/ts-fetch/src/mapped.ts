// The mapped key-value store as an app deploys it: its shards and its keeper run
// the TypeScript SDK beside a directory and callers in Rust.
import { kv } from "@wasmkeep/sdk";
export default kv.defineMapped();
