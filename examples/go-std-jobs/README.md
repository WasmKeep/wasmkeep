# Jobs, in standard Go

The [Go jobs app](../go-jobs), built with standard Go (not TinyGo)
through [componentize-go](https://github.com/bytecodealliance/componentize-go):
the same source, unchanged, on the same [Go SDK](../../sdks/go) and its
`kv`, `queue` and `workflow` clients. Its routes, and how to serve it
beside the Rust shard, queue and workflow classes, are in
[that README](../go-jobs/README.md): replace `examples/go-jobs/jobs.wasm`
with `examples/go-std-jobs/jobs.wasm`.

```bash
examples/go-std-jobs/build.sh   # writes examples/go-std-jobs/jobs.wasm (see build.sh for the tools)
```

`crates/wasmkeep-server/tests/jobs_langs.rs` and
`crates/wasmkeep-server/tests/workflows_langs.rs` (`go_standard`) run it
as they run the TinyGo build.
