# Install

WasmKeep is one program for Linux (x86_64 or aarch64, glibc 2.28 or newer). It
runs your apps on your machine and on your servers.

```bash
curl -fsSL https://wasmkeep.dev/install.sh | sh
```

[The script](../../scripts/install.sh) puts the latest version in
`~/.local/bin`. It checks the checksum, and the signature if you have cosign 3.
For one fixed version:

```bash
v=0.32.1
curl -fsSL "https://raw.githubusercontent.com/WasmKeep/wasmkeep/v$v/scripts/install.sh" | sh -s -- --version "$v"
```

**For a server,** follow [One server](../deploy/single-node.md): it also sets up
a user and a service.

## By hand

<!-- test: download -->
```bash
v=0.32.1
f=wasmkeep-$v-$(uname -m)-unknown-linux-gnu.tar.gz
for file in "$f" SHA256SUMS; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$file"
done
```

<!-- test: install -->
```bash
grep "  $f\$" SHA256SUMS | sha256sum -c - && tar xzf "$f"
mkdir -p ~/.local/bin && install -m 755 "${f%.tar.gz}/wasmkeep" ~/.local/bin/
export PATH="$HOME/.local/bin:$PATH"
wasmkeep --version
```

You should see `OK`, then the version. This finds a damaged download. To check
who built the file, [verify its
signature](../deploy/single-node.md#1-install-the-binary).

## In a container

- The [server image](../../deploy/compose/README.md#the-image-on-its-own)
  `ghcr.io/wasmkeep/wasmkeep:0.32.1` (linux/amd64 and linux/arm64) serves apps.
- The [toolchain image](../deploy/toolchain.md) builds them.

## macOS and Windows

**On macOS** there is no binary yet. Use [the toolchain
image](../deploy/toolchain.md#on-macos), or [build from
source](#from-source). **On Windows,** use Linux in WSL 2. We have not tested
it.

## Without a compiler

Each release has the counter already built:

```bash
v=0.32.1
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/counter.wasm"
wasmkeep serve --actor counter=counter.wasm
```

It answers at `localhost:8080/actor/counter/<name>`. Its data is in
`.wasmkeep/data/`. The archive also has `counter-typescript.wasm`,
`counter-python.wasm`, `counter-go.wasm` (TinyGo), `counter-c.wasm` and
`counter-zig.wasm`. Its README lists the rest, and
`THIRD_PARTY_NOTICES-components.txt` has the licences.

## From source

You need `git` and rustup:

```bash
git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep
cargo build --release -p wasmkeep-cli
mkdir -p ~/.local/bin && install -m 755 target/release/wasmkeep ~/.local/bin/
```

If the clone's version is not released yet, build your project with the clone's
SDK. `<clone>` is its absolute path.

- **Rust:** add this to `.cargo/config.toml`, in the project or a directory
  above it:

  ```toml
  [patch.crates-io]
  wasmkeep-sdk = { path = "<clone>/crates/wasmkeep-sdk" }
  ```

- **TypeScript:** run `npm ci` in the clone's `sdks/typescript`, then
  `npm install <clone>/sdks/typescript` in place of `npm install`.
- **Python:** `.venv/bin/pip install <clone>/sdks/python` in place of
  `-r requirements.txt`.
- **Go:** `go work init . <clone>/sdks/go` in place of `go mod tidy`.
