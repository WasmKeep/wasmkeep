# syntax=docker/dockerfile:1.29.0@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
#
# The toolchain image: `wasmkeep` and the build tools of every Recommended
# and Supported SDK, at the versions CI builds the examples with, so a
# project builds with nothing installed but Docker or Podman
# (docs/deploy/toolchain.md):
#
#   docker build -f deploy/toolchain/Dockerfile -t wasmkeep-toolchain .   (from the repo root)
#   podman run --rm -v "$PWD:/src" wasmkeep-toolchain wasmkeep deploy --bucket ...
#
# | Language   | Tools                                                         |
# | Rust       | Rust (rust-toolchain.toml) with wasm32-wasip2, rustfmt, clippy |
# | TypeScript | Node.js 26 and npm (jco, componentize-qjs and esbuild come with @wasmkeep/sdk) |
# | Python     | Python 3.13, componentize-py                                  |
# | Go         | Go 1.27 and TinyGo, wit-bindgen-go                            |
# | C, Zig     | wasi-sdk (clang, wasi-libc and wasm-component-ld for wasm32-wasip2; $WASI_SDK), Zig (the ziglang package) |
# | all        | wasm-tools, wit-bindgen                                       |
#
# Not included: the Experimental languages (standard Go, D, MoonBit, C#),
# whose tools are large or amd64-only. Every version below is the one
# .github/workflows/ci.yml installs, checked by scripts/check-toolchain.py;
# downloads are checked by SHA-256 for both architectures. Exceptions:
# Node.js (CI takes the newest 22.x; this pins one), and clang 19 from
# Debian 13 where CI's Ubuntu 24.04 has clang 18.
#
# Like deploy/Dockerfile: the base image is pinned by digest (the same
# one), the `wasmkeep` binary is built here with the pinned toolchain, and
# LICENSE, NOTICE and the third-party notices (the `notices` context, as
# the release workflow gives it) are in /usr/share/doc/wasmkeep/. The tools'
# own licences are where each installs them (/usr/share/doc for Debian's
# packages, /opt/<tool>/ for the others).

ARG RUST_IMAGE=docker.io/library/rust:1.99.1-slim-trixie@sha256:7eab7ce19273ce785e0ca7578bdf7bc1fcbae621775a8197379a04c9f6e03cd5

FROM scratch AS notices
COPY NOTICE /

FROM ${RUST_IMAGE} AS wasmkeep
WORKDIR /src
COPY . .
RUN pinned=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml) \
 && rustc --version | grep -q "^rustc ${pinned} " \
 || { echo "rust-toolchain.toml wants ${pinned}; image has $(rustc --version)" >&2; exit 1; }
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p wasmkeep-cli \
 && install -D -m 0755 target/release/wasmkeep /out/usr/local/bin/wasmkeep \
 && install -D -m 0644 -t /out/usr/share/doc/wasmkeep LICENSE NOTICE

FROM ${RUST_IMAGE} AS toolchain
ARG TARGETARCH

# Versions: as in .github/workflows/ci.yml (scripts/check-toolchain.py).
ARG NODE_VERSION=26.14.0
ARG NODE_SHA256_AMD64=9d71dc178e15eb59247e7acfc863b1ad501d0c8feffbec81ff775d43cfb0e8f1
ARG NODE_SHA256_ARM64=99064162db575e6a4cf77a6c34ea278b41d535808078766ec6ebd833915e872b
ARG GO_VERSION=1.27.4
ARG GO_SHA256_AMD64=7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840
ARG GO_SHA256_ARM64=3392582988a273a87ab5043ee1b2c9c17a2c3c00580bf9326c47a2e0aaaeac92
ARG TINYGO_VERSION=0.45.0
ARG TINYGO_SHA256_AMD64=a8557e525b8b125b02ca52b6ece5ec3bd9bda8e6d9a04321a3b3a9c5c82bc8a8
ARG TINYGO_SHA256_ARM64=20884c786bd891a6dc7f195d9fd71ddf2a9554039a039d9d5b986667cfb81576
ARG WASI_SDK_VERSION=29
ARG WASI_SDK_SHA256_AMD64=87d1d1a2879d139cdc624b968efad3d4a97b8078cdff95e63ac88ecafd1a0171
ARG WASI_SDK_SHA256_ARM64=052ad773397dc9e5aa99fb4cfef694175e6b1e81bb2ad1d3c8e7b3fc81441b7c
ARG WASM_TOOLS_VERSION=1.264.0
ARG WASM_TOOLS_SHA256_AMD64=cd8f0476b2cf39b5ea938b1617cfd26b288323049ba623db111b49da718fd4a1
ARG WASM_TOOLS_SHA256_ARM64=1646cc35fb7c740c466595608588ee82e98b09f46b3976c6c79340c942df5bda
ARG WIT_BINDGEN_VERSION=0.64.0
ARG WIT_BINDGEN_SHA256_AMD64=ae58fb92f6ceecff1d602105f18ef6e7c4f2f9f4e27125467057e8b9fe6c22d4
ARG WIT_BINDGEN_SHA256_ARM64=c32aa86a34146e68ab3585eb95ed6eee3c7ceb94b60849ee08ffb1c80ec88adf
ARG WIT_BINDGEN_GO_VERSION=0.7.0
ARG COMPONENTIZE_PY_VERSION=0.25.1
ARG ZIGLANG_VERSION=0.17.1

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl git xz-utils \
      clang lld wasi-libc libclang-rt-19-dev-wasm32 \
      python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*

# What rust-toolchain.toml names, on the base image's toolchain (the
# `wasmkeep` stage checked it is the pinned one).
RUN rustup component add rustfmt clippy && rustup target add wasm32-wasip2

# TinyGo's microcontroller and Windows/macOS files (about 800 MB of its
# 1.1 GB) are left out: the image builds for wasip2 only. `device/arm`
# stays, by which TinyGo recognizes its root.
# fetch URL SHA256 DIR: downloads, checks and unpacks a tarball into DIR.
SHELL ["/bin/bash", "-eo", "pipefail", "-c"]
RUN cat > /usr/local/bin/fetch-checked <<'SH' && chmod 0755 /usr/local/bin/fetch-checked
#!/bin/bash
set -euo pipefail
url=$1 sum=$2 dir=$3 file=$(mktemp)
curl -fsSL -o "$file" "$url"
echo "$sum  $file" | sha256sum -c --quiet
mkdir -p "$dir"
tar xf "$file" -C "$dir" --strip-components=1 --no-same-owner
rm -f "$file"
SH
RUN case "$TARGETARCH" in \
      amd64) node=x64;   rust=x86_64;  a=AMD64; sdk=x86_64 ;; \
      arm64) node=arm64; rust=aarch64; a=ARM64; sdk=arm64 ;; \
      *) echo "unsupported architecture $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && sum() { local v="${1}_SHA256_$a"; echo "${!v}"; } \
 && fetch-checked "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${node}.tar.xz" "$(sum NODE)" /opt/node \
 && fetch-checked "https://go.dev/dl/go${GO_VERSION}.linux-${TARGETARCH}.tar.gz" "$(sum GO)" /opt/go \
 && fetch-checked "https://github.com/tinygo-org/tinygo/releases/download/v${TINYGO_VERSION}/tinygo${TINYGO_VERSION}.linux-${TARGETARCH}.tar.gz" "$(sum TINYGO)" /opt/tinygo \
 && fetch-checked "https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-${WASI_SDK_VERSION}/wasi-sdk-${WASI_SDK_VERSION}.0-${sdk}-linux.tar.gz" "$(sum WASI_SDK)" /opt/wasi-sdk \
 && fetch-checked "https://github.com/bytecodealliance/wasm-tools/releases/download/v${WASM_TOOLS_VERSION}/wasm-tools-${WASM_TOOLS_VERSION}-${rust}-linux.tar.gz" "$(sum WASM_TOOLS)" /opt/wasm-tools \
 && fetch-checked "https://github.com/bytecodealliance/wit-bindgen/releases/download/v${WIT_BINDGEN_VERSION}/wit-bindgen-${WIT_BINDGEN_VERSION}-${rust}-linux.tar.gz" "$(sum WIT_BINDGEN)" /opt/wit-bindgen \
 && ln -s /opt/wasm-tools/wasm-tools /opt/wit-bindgen/wit-bindgen /usr/local/bin/ \
 && find /opt/tinygo/src/device -mindepth 1 -maxdepth 1 ! -name arm -exec rm -rf {} + \
 && rm -rf /opt/tinygo/lib/nrfx /opt/tinygo/lib/mingw-w64 /opt/tinygo/lib/macos-minimal-sdk

ENV WASI_SDK=/opt/wasi-sdk
ENV PATH=/opt/node/bin:/opt/go/bin:/opt/tinygo/bin:/opt/python/bin:$PATH
# Module downloads verified against the Go checksum database (go.sum).
RUN GOBIN=/usr/local/bin GOPATH=/tmp/go GOCACHE=/tmp/go-cache \
      go install "go.bytecodealliance.org/cmd/wit-bindgen-go@v${WIT_BINDGEN_GO_VERSION}" \
 && rm -rf /tmp/go /tmp/go-cache

# componentize-py and Zig (the ziglang package, as in CI), in a venv of
# Debian's Python 3.13; `zig` runs it.
# Installed from the hashed lockfile CI uses (scripts/requirements/languages.txt),
# so every wheel is checked; the ARGs below must still name the same pins.
COPY scripts/requirements/languages.txt /tmp/languages.txt
RUN python3 -m venv /opt/python \
 && /opt/python/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: \
      -r /tmp/languages.txt \
 && rm /tmp/languages.txt \
 && /opt/python/bin/pip show componentize-py ziglang | grep -E '^(Name|Version):' \
 && test "$(/opt/python/bin/pip show componentize-py | sed -n 's/^Version: //p')" = "${COMPONENTIZE_PY_VERSION}" \
 && test "$(/opt/python/bin/pip show ziglang | sed -n 's/^Version: //p')" = "${ZIGLANG_VERSION}" \
 && printf '#!/bin/sh\nexec /opt/python/bin/python3 -m ziglang "$@"\n' > /usr/local/bin/zig \
 && chmod 0755 /usr/local/bin/zig

COPY --from=wasmkeep /out/ /
COPY --from=notices / /usr/share/doc/wasmkeep/

# Each tool says its version: a broken download fails the build here.
RUN wasmkeep --version && rustc --version && cargo clippy --version \
 && node --version && npm --version && go version && tinygo version \
 && componentize-py --version && zig version \
 && wasm-tools --version && wit-bindgen --version && wit-bindgen-go --version \
 && clang --version | head -1 && "$WASI_SDK/bin/clang" --version | head -1

WORKDIR /src
LABEL org.opencontainers.image.title="wasmkeep-toolchain" \
      org.opencontainers.image.description="wasmkeep and the build tools of its SDKs (Rust, TypeScript, Python, Go, C, Zig)" \
      org.opencontainers.image.source="https://github.com/wasmkeep/wasmkeep" \
      org.opencontainers.image.licenses="Apache-2.0"
CMD ["bash"]
