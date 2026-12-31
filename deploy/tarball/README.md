# WasmKeep @VERSION@

The `wasmkeep` binary for Linux (glibc 2.28 or newer), from
<https://github.com/WasmKeep/wasmkeep>. WasmKeep is a self-hosted platform
for actors: WebAssembly components, each with its own SQLite database.
Alpha: a good fit for side projects, internal tools and staging.

In this directory:

- `wasmkeep`: the server and its command line, one binary.
- `LICENSE`, `NOTICE`: Apache License 2.0.
- `THIRD_PARTY_NOTICES.txt`: the licenses of the libraries compiled into
  the binary.
- `wasmkeep.cdx.json`: the list of what is in the binary (a CycloneDX SBOM).

## Install

```bash
sudo install -m 755 wasmkeep /usr/local/bin/wasmkeep
wasmkeep --version
```

A release's checksums are signed.
[Check the tarball](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/deploy/single-node.md#1-install-the-binary)
you took this from before you trust it.

## First minute

A node serves components. The release this tarball came from
(<https://github.com/WasmKeep/wasmkeep/releases>) also carries
`wasmkeep-components-@VERSION@.tar.gz`, with components that are built already:
the counter example (`counter.wasm`, and the same in TypeScript, Python, Go, C
and Zig) and classes for your own app. Unpack it, then in its directory:

```bash
wasmkeep serve --actor counter=counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
curl -X POST localhost:8080/actor/counter/alice   # 2
curl localhost:8080/actor/counter/bob             # 0, a separate actor
```

Each name is its own actor, with its own database under `.wasmkeep/data/`.

## Next

- [The README](https://github.com/WasmKeep/wasmkeep/blob/@REF@/README.md):
  what WasmKeep is, and what works today.
- [Your first hour, from a new project to a restored backup](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/start/first-actor.md)
- [Languages](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/build/languages.md)
- [One server](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/deploy/single-node.md),
  [a cluster](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/operate/cluster.md)
- [Report a security issue](https://github.com/WasmKeep/wasmkeep/blob/@REF@/SECURITY.md)

These links go to the files of `@REF@`, the commit this binary was built
from: they describe this version.
