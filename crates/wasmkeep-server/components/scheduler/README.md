# Embedded scheduler artifact

`wasmkeep_scheduler.wasm` is the platform scheduler built from this crate. Its
portable bytes are included by the server; production installation and the
`jobs` capability remain disabled until the separate startup/deployment gates
are complete. An optimized binary may omit the unused bytes until that startup
path consumes them. Ordinary native builds do not build this guest, invoke
Cargo recursively, or download a component.

Refresh after changing an input listed in `artifact.json`:

```sh
python3 -I scripts/build-scheduler.py refresh
python3 -I scripts/build-scheduler.py check
```

Run from the repository root. The script uses the repository-pinned Rust
compiler and this crate's lockfile, and requires `wasm-tools 1.264.0` (the CI
pin). `--wasm-tools PATH` or `WASM_TOOLS` selects an isolated installation.
Every build uses an independent scratch target; `TMPDIR` can place it on the
build disk. An existing `RUSTC_WRAPPER` compiler cache is reused.

The profile, logical path mappings, source hashes and output digest are recorded
in `artifact.json`. Checkout, Cargo-home and target paths are remapped; then
`wasm-tools strip --all` removes custom sections, including Cargo's path-specific
symbol disambiguators. Validation and the actor-world check run on the final
bytes. No executable sections are changed by that stripping step. Review the
source diff together with the generated artifact/provenance. `check` rebuilds
without rewriting either tracked output; `inputs` is the fast source/digest
check used by `scripts/check.sh`.

For a second checkout, copy the same committed source and generated outputs,
then run `check --source-root /path/to/checkout`. That build must produce the
same bytes and provenance despite different source and scratch-target paths.
CI's examples job performs the rebuild check. The native release gate already
requires that CI job. The native notices and SBOM scripts include this guest's
separate dependency graph; the platform guest is not an extra downloadable
example component. Release preparation refreshes this artifact after version
and lockfile updates; that generated change requires the release commit's own
full CI rather than the version-only shortcut.

`actor::scheduler::artifact::tests` links these exact bytes through the real
host and verifies that pause and alarm behavior survive a service restart.
This contract does not install a production scheduler or test distributed
recovery; those remain separate checks.
