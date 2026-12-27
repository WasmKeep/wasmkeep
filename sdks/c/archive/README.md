# WasmKeep C SDK @VERSION@

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep) actors as a few
plain C functions; it works from C++ too. This archive is the SDK of
WasmKeep @VERSION@, for servers of the same version, and targets the
`wasmkeep:actor@@WIT_VERSION@` WIT world. It carries the bindings
`wit-bindgen c` generates for that world, so building an actor needs no
wit-bindgen.

In this directory:

- `wasmkeep.h` (includes `wasmkeep_kv.h`, `wasmkeep_workflow.h`, `wasmkeep_steps.h`,
  `wasmkeep_patterns.h` and `wasmkeep_front.h`) and `wasmkeep.c`, `wasmkeep_kv.c`,
  `wasmkeep_wire.c`, `wasmkeep_workflow.c`, `wasmkeep_steps.c`, `wasmkeep_patterns.c`, `wasmkeep_connect.c`, `wasmkeep_db.c`, `wasmkeep_front.c`: the SDK. `WASMKEEP_SDK_VERSION` in `wasmkeep.h` is `"@SDK_VERSION@"`.
- `wasmkeep_test_kit.h`, `wasmkeep_test_kit.c`: for your tests on this machine, not for a component.
- `gen/`: the generated bindings (`actor.h`, `actor.c`,
  `actor_component_type.o`); `gen-front/`: those of a front.
- `wit/`: the WIT they were generated from.
- `LICENSE`, `NOTICE`: Apache License 2.0, and what else is in here.

## Build

You need wasi-sdk 25 or later, which carries clang, wasi-libc for the
`wasm32-wasip2` target and `wasm-component-ld`: clang links the component
itself, with no adapter. Tried on Linux x86_64 with wasi-sdk 29:

```text
wasi-sdk:  a release of WebAssembly/wasi-sdk on GitHub, extracted; set WASI_SDK to its directory
Arch:      pacman -S clang lld wasi-libc wasi-compiler-rt wasm-component-ld (then SYSROOT=/usr/share/wasi-sysroot)
```

Debian's and Ubuntu's `wasi-libc` package has no `wasm32-wasip2`: use wasi-sdk there.

Put your actor in `app.c` (the
[counter](https://github.com/WasmKeep/wasmkeep/blob/@REF@/examples/c-counter/counter.c)
is a start) next to this extracted directory, and run from there:

```bash
SDK=wasmkeep-c-sdk-@VERSION@   # this directory
CC=${CC:-$WASI_SDK/bin/clang}
SYSROOT=${SYSROOT:-$WASI_SDK/share/wasi-sysroot}
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug \
  -Wl,--stack-first -Wl,-z,stack-size=1048576 -I"$SDK" -I"$SDK/gen" \
  app.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_steps.c" "$SDK/wasmkeep_patterns.c" \
  "$SDK/wasmkeep_connect.c" "$SDK/wasmkeep_db.c" \
  "$SDK/gen/actor.c" "$SDK/gen/actor_component_type.o" -o actor.wasm
```

Keep `--stack-first` and the stack's size: a call stack that overflows then
ends the event, instead of running over the actor's static data without an
error. The commands of the archives up to 0.18.3 did not have them: build
your actors again with this one.

Then serve it with a `wasmkeep` binary of the same version:
`wasmkeep serve --actor hits=actor.wasm`.

## A front

An app's [front](https://github.com/WasmKeep/wasmkeep/blob/@REF@/sdks/c/README.md#writing-a-front),
in `front.c`, is built with its own bindings, `-DWK_FRONT` and `wasmkeep_front.c`:

```bash
SDK=wasmkeep-c-sdk-@VERSION@
CC=${CC:-$WASI_SDK/bin/clang}
SYSROOT=${SYSROOT:-$WASI_SDK/share/wasi-sysroot}
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug \
  -Wl,--stack-first -Wl,-z,stack-size=1048576 -DWK_FRONT -I"$SDK" -I"$SDK/gen-front" \
  front.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_front.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" \
  "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_patterns.c" "$SDK/wasmkeep_connect.c" \
  "$SDK/gen-front/actor.c" "$SDK/gen-front/actor_component_type.o" -o front.wasm
```

## Next

- [The C SDK's guide](https://github.com/WasmKeep/wasmkeep/blob/@REF@/sdks/c/README.md):
  the API, the key-value, queue and workflow clients, and the scaling
  patterns' callers.
- Examples: [counter](https://github.com/WasmKeep/wasmkeep/tree/@REF@/examples/c-counter),
  [chat room](https://github.com/WasmKeep/wasmkeep/tree/@REF@/examples/c-chat-room),
  [jobs](https://github.com/WasmKeep/wasmkeep/tree/@REF@/examples/c-jobs),
  [sharded key-value](https://github.com/WasmKeep/wasmkeep/tree/@REF@/examples/c-sharded-kv).
- [Languages](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/languages.md)

These links go to the files of `@REF@`, the commit this archive was built
from: they describe this version.
