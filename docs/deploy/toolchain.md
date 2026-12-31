# The toolchain image

Build your app with nothing installed but Podman or Docker. The image has
`wasmkeep` and the tools for Rust, TypeScript, Python, Go, C and Zig. It is only
for building: nodes run
[another image](../../deploy/compose/README.md#the-image-on-its-own).

Set the version once. Use the one that your nodes run:

```bash
v=0.31.0   # the version your nodes run
```

## Build and deploy

In your project's directory, with Podman:

```bash
podman run --rm -v "$PWD:/src" -w /src \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION -e AWS_ENDPOINT \
  ghcr.io/wasmkeep/toolchain:$v wasmkeep deploy --bucket s3://my-bucket/prod
```

`-e NAME` passes your own value on. Leave out the ones that you do not use. For
TypeScript, run `npm install` the same way first.

To develop, `wasmkeep dev` must listen on every address of the container:

```bash
podman run --rm -it -v "$PWD:/src" -w /src -p 127.0.0.1:8080:8080 \
  ghcr.io/wasmkeep/toolchain:$v wasmkeep dev --listen 0.0.0.0:8080
```

**With Docker**, run it as yourself. Otherwise the files that it writes belong
to root:

```bash
docker run --rm -it -v "$PWD:/src" -w /src -p 127.0.0.1:8080:8080 --user "$(id -u):$(id -g)" \
  -e HOME=/tmp -e CARGO_HOME=/tmp/cargo \
  ghcr.io/wasmkeep/toolchain:$v wasmkeep dev --listen 0.0.0.0:8080
```

To keep downloads between runs, add these volumes:

| | Podman | Docker, as above |
| --- | --- | --- |
| Rust | `-v wasmkeep-cargo:/usr/local/cargo/registry` | `-v wasmkeep-cargo:/tmp/cargo` |
| npm | `-v wasmkeep-npm:/root/.npm` | `-v wasmkeep-npm:/tmp/.npm` |

## On macOS

There is no macOS binary yet. With Docker Desktop or Podman, this function gives
you the same commands. Set `v` as above first.

```bash
wasmkeep() {
  docker run --rm -it -v "$PWD:/src" -w /src -p 127.0.0.1:8080:8080 \
    -v wasmkeep-cargo:/usr/local/cargo/registry \
    ghcr.io/wasmkeep/toolchain:$v wasmkeep "$@"
}
wasmkeep new hits --lang rust && cd hits
wasmkeep dev --listen 0.0.0.0:8080
```

Then go on with [your first actor](../start/first-actor.md). Only one of these
can use port 8080 at a time. You deploy to a Linux server, as from Linux. We
have not run this on a Mac.

On Windows, use WSL 2 with the Linux binary. We have not tested that either.

## Build in the image, run on your machine

To keep `wasmkeep` on your machine and only build in the image, change each
`build` in `wasmkeep.toml`. Write the version in place of `VERSION`:

```toml
[classes.counter]
component = "counter/target/wasm32-wasip2/release/counter.wasm"
build = 'podman run --rm -v "$PWD:/src" -w /src/counter ghcr.io/wasmkeep/toolchain:VERSION cargo build --release --target wasm32-wasip2'
watch = ["counter/src", "counter/Cargo.toml"]
```

## What is in it

| Language | Tools |
| --- | --- |
| Rust | Rust 1.99.1 with the `wasm32-wasip2` target, rustfmt, clippy |
| TypeScript | Node.js 26 and npm. `npm install` brings the rest |
| Python | Python 3.13, componentize-py 0.25.1 |
| Go | Go 1.27.4, TinyGo 0.45.0 for `wasip2` only |
| C, Zig | wasi-sdk 29 (`$WASI_SDK`), Zig 0.17.1 (the `ziglang` package) |
| All | `wasmkeep`, wasm-tools 1.264.0, wit-bindgen 0.64.0, git, curl |

Not in it: standard Go, which `scripts/install-standard-go.sh` installs, and the
experimental languages D, MoonBit and C#. See
[Languages](../build/languages.md).

It runs on linux/amd64 and linux/arm64. The download is about 880 MB, and 2.8 GB
on disk.

## Check the signature

With cosign 3:

```bash
cosign verify ghcr.io/wasmkeep/toolchain:$v \
  --certificate-identity https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v$v \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

It prints the digest. For a build that you repeat, use it:
`ghcr.io/wasmkeep/toolchain@sha256:...`. Do not use the `dev` tag: it changes
without notice.

## Build the image yourself

From a clone, at the release's tag:

```bash
docker build -f deploy/toolchain/Dockerfile -t wasmkeep-toolchain .
docker run --rm -v "$PWD:/src:ro" wasmkeep-toolchain deploy/toolchain/test.sh
```

The second command tests it: it builds an example app and a counter in each
language.
