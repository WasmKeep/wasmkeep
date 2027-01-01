# Licences and compliance

What the licence of WasmKeep asks of you, what it depends on, and what you
inherit when you give an actor to somebody else.

| Question | Answer |
| --- | --- |
| Which licence? | Apache-2.0 ([LICENSE](../../LICENSE), [NOTICE](../../NOTICE)) |
| Is anything copyleft? | No Rust dependency is. One optional TypeScript engine is MPL-2.0: [see the table](#when-you-give-an-actor-to-others) |
| I only run actors on my own servers | That is not distribution, so the table below does not apply |
| Does it collect data? | [Not by default](#privacy) |

## WasmKeep itself

- **Licence:** Apache-2.0 for all code written for this repository, with an
  explicit patent grant from every contributor.
- **Name:** the WasmKeep name and logo are reserved
  ([TRADEMARK.md](../../TRADEMARK.md)).
- **Fonts:** the docs site uses IBM Plex, under the SIL Open Font License
  ([text](../fonts/OFL.txt)).
- **Contributions:** under the Contributor License Agreement
  ([CLA.md](../../CLA.md)). It also lets the maintainer offer commercial licences
  ([ADR 0004](../adr/0004-cla-for-dual-licensing.md)). Contributions stay
  available under Apache-2.0.
- **Authorship:** written by Julien Turbide with AI models, under his direction
  and review. See [Authors](../../README.md#authors) and
  [How WasmKeep is made](how-it-is-made.md).

The implementation is original. What comes from other projects is used as
published, under its own licence:

- **WASI interfaces**, published by the WebAssembly Community Group under the
  [W3C Community Contributor License Agreement](https://www.w3.org/community/about/agreements/cla/).
  They are in `crates/wasmkeep-wit/wit/deps/`, and copied to
  `sdks/typescript/wit/deps/`, `crates/wasmkeep-sdk/wit/deps/`,
  `sdks/go/wit/deps/` and `sdks/python/wasmkeep/wit/deps/`.
- **Bindings** generated from WIT files.
- **The dependencies** below.

Where WasmKeep works with another project's format, it is an independent
implementation of the published format:

- **LTX**, the replication file format, matches `github.com/superfly/ltx`
  (Apache-2.0). The reference library is used only by the conformance tool in
  `conformance/ltx`, a development tool that is never shipped. Its output files
  are the test fixtures in `crates/wasmkeep-storage/tests/ltx`.
- **WIT, WASI and the component model** are open standards of the W3C WebAssembly
  Community Group and the Bytecode Alliance.

## Dependencies

All Rust dependencies (`Cargo.lock`, about 470 crates) are under permissive
licences: MIT, MIT-0, Apache-2.0 (some WITH LLVM-exception), BSD-2/3-Clause,
0BSD, ISC, Zlib, Unicode-3.0, Unlicense, BSL-1.0, CC0-1.0 and
CDLA-Permissive-2.0 (the Mozilla CA list in `webpki-roots`). None is copyleft.
SQLite, bundled by `rusqlite`, is in the public domain. It is built from
[a copy with a few changes](../../vendor/libsqlite3-sys/README.md).

Two commands check this. Run both before a release:

| Command | Does |
| --- | --- |
| `scripts/licenses.sh` | Lists every crate with its licence. Fails on a licence outside the list above |
| `cargo deny check` ([deny.toml](../../deny.toml)) | Checks the same list. Refuses crates from other registries or from git. Fails on known vulnerabilities (RustSec) |

`deny.toml` accepts three advisories, each with its reason: `bincode`, `chrono` and
`humantime` are unmaintained. Only the simulation tool uses the first; the others
come with the bucket client.

Development tools are never part of WasmKeep: workerd (Apache-2.0, in
`bench/workerd`), the Go LTX conformance tool, wasm-tools and wit-bindgen
(Apache-2.0 WITH LLVM-exception), Zig (MIT), TinyGo (BSD-3-Clause),
componentize-py (Apache-2.0) and mdBook (MPL-2.0, builds the docs site only).

## When you distribute the WasmKeep binary

A binary must carry each dependency's copyright lines, NOTICE contents and
licence texts. Apache-2.0 and MIT require the notices to travel with the binary,
and CDLA-Permissive-2.0 requires its text. The list that `licenses.sh` prints is
not enough.

**The release archives already contain them.** If you build your own:

| Script | Writes |
| --- | --- |
| `scripts/notices.sh` | The notices of every crate in the binary, with the full licence texts and the NOTICE files ([about.toml](../../about.toml)) |
| `scripts/notices.sh --components OUT DIR...` | The same for the Rust components in the folders `DIR`. A release writes `THIRD_PARTY_NOTICES-components.txt` |
| `scripts/runtime-notices.sh OUT` | Adds to that file the notices of the language runtimes inside the TypeScript, Python, Go, C and Zig counters: the runtime, its C libraries and its Rust crates |
| `scripts/sbom.sh` | A CycloneDX SBOM of the binary for one target. The changes to SQLite are named in it as a patch |

The runtimes' texts come from the installed tools, or from
[`deploy/notices/`](../../deploy/notices/README.md). A release fails if a tool has
another version than its text, or if a crate in the TypeScript runtime is not
listed. Two licences there are outside the list above, and both are permissive:
CPython's PSF-2.0 and SQLite's public domain dedication.

## When you give an actor to others

A component contains its language's runtime. If you distribute the component, you
must follow that runtime's licence. Running components on your own servers, the
normal use of WasmKeep, is not distribution.

| Language | Runtime inside the component | Licence |
| --- | --- | --- |
| Rust | the Rust standard library | MIT OR Apache-2.0 |
| TypeScript (default) | QuickJS-ng and componentize-qjs's runtime crates, via componentize-qjs | MIT (QuickJS-ng); Apache-2.0 (componentize-qjs); MIT, Apache-2.0, BSD-3-Clause, ISC, Unicode-3.0, Zlib (the crates) |
| TypeScript (`--engine starlingmonkey`) | SpiderMonkey, via StarlingMonkey and ComponentizeJS | **MPL-2.0** (SpiderMonkey): distributing the component requires making SpiderMonkey's source available; Apache-2.0 (StarlingMonkey, ComponentizeJS) |
| Python | CPython (with expat, libmpdec, HACL*, zlib and SQLite) and componentize-py's runtime crates, via componentize-py | PSF License (keep its notice); MIT, BSD-2-Clause, Zlib, public domain (SQLite); Apache-2.0 and MIT (the crates) |
| C, Zig, D | wasi-libc | MIT / Apache-2.0 / CC0 |
| Go (TinyGo) | the TinyGo runtime | BSD-3-Clause |
| Go (standard) | the Go runtime and standard library | BSD-3-Clause |
| TypeScript, Python, Go (standard), Zig, D | the WASI 0.1 adapter (Wasmtime) | Apache-2.0 WITH LLVM-exception |

## Patents

Apache-2.0 gives users a patent licence from every contributor for their
contributions. It says nothing about third parties' patents. WasmKeep's design
draws on long-published, widely implemented ideas (the actor model, 1973; virtual
actors as in Microsoft Orleans, 2014; single-writer leases on conditional writes;
WAL shipping as in Litestream and LiteFS).

## Trademarks of others

WasmKeep's docs compare it with, or name, other products (Cloudflare Workers and
Durable Objects, workerd, celld (Deno), wasmCloud, Spin, Rivet, Microsoft Orleans,
Litestream, LiteFS, Fly.io, AWS S3, Cloudflare R2, OVHcloud Object Storage, MinIO,
Ceph, Hetzner, DigitalOcean, Scaleway, Kubernetes, Firecracker). The names are used
only to identify those products. They belong to their owners, and WasmKeep is not
affiliated with or endorsed by any of them.

## Privacy

WasmKeep collects nothing by default. The [usage ping](telemetry.md) is opt-in
(`--usage-ping`), sends the seven fields documented there, and has no built-in
destination. Actor data stays on the operator's machines and bucket.

## Cryptography

| For | Uses |
| --- | --- |
| Mutual TLS 1.3 between nodes | rustls with ring; certificates made in memory with rcgen |
| Actors' outbound HTTPS, the HTTPS port, connections to databases and brokers, and orders to a certificate authority | rustls with ring |
| Signatures on calls between nodes | HMAC-SHA256 |
| Secrets sealed in the bucket | ChaCha20-Poly1305 with HKDF-SHA256 (ring) |
| Actor state, files and data keys [encrypted in the bucket](../deploy/encrypting-an-app.md) | AES-256-GCM with HKDF-SHA256 (ring) |
| Passwords for PostgreSQL and MySQL | The method that the server asks for: SCRAM-SHA-256, or one based on SHA-256, SHA-1 or MD5 |
| HTTPS of the bucket client (`object_store`), of trace export and of the usage ping | rustls with AWS-LC (`aws-lc-rs`) |
| Signatures of S3 requests | AWS-LC, through `object_store` |

All are standard algorithms from published open-source libraries. **Check the
export rules of your jurisdiction before you distribute binaries.**
