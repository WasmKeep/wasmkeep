# internal/wit: the bindings' runtime support, patched for TinyGo

Upstream: go.bytecodealliance.org/pkg v0.4.1 (`wit/runtime` and `wit/types`),
Apache-2.0 WITH LLVM-exception ([LICENSE](LICENSE)).

The TinyGo bindings in `internal/gen` are the ones `wit-bindgen go`
generates (`scripts/generate.sh` runs it through componentize-go, the same
generator as the standard-Go bindings in `internal/stdgen`). Their runtime
support, `go.bytecodealliance.org/pkg/wit/runtime`, is written for the
standard Go runtime and does not build with TinyGo, so `generate.sh` points
`internal/gen` at this copy instead. Standard Go keeps the upstream package.

## What differs from upstream

`types/` is upstream's `option.go`, `result.go`, `tuple.go` and `unit.go`,
unchanged. `future.go` and `stream.go` are left out: they import upstream's
`wit/runtime` and `wit/async`, which do not build with TinyGo, and the actor
world has no futures or streams.

`runtime/runtime.go` keeps upstream's `Handle`, `MakeHandle`, `Allocate`
and `allocateRaw`, with these differences:

1. **No `cabi_realloc` export.** TinyGo's runtime exports its own
   `cabi_realloc` (backed by its `malloc`), so a second one fails the link
   with a duplicate export. The host's allocations for results and export
   parameters go through TinyGo's.
2. **No `procPin`/`procUnpin`.** Upstream links them from the standard Go
   runtime to keep a garbage collection from starting inside its
   `cabi_realloc` (a collection there could call an import, which the
   component model forbids). TinyGo has neither function, and its
   `cabi_realloc` is not this package's. TinyGo's collector runs no import:
   it reads no clock and does not poll. The bindings register a
   `runtime.AddCleanup` that drops a resource the program never dropped;
   in TinyGo 0.45 `AddCleanup` does nothing, so no drop ever runs from the
   collector (and a resource the program forgets stays open until the
   instance ends, as with the bindings used before). The SDK drops every
   resource it opens explicitly. On a TinyGo upgrade, check whether
   `AddCleanup` now runs cleanups, and when: a cleanup that calls a drop
   import from inside an allocation would break the rule above.
3. **No `adapter_monotonic_clock_set_paused` import.** It belongs to the
   wasip1 adapter componentize-go builds with. TinyGo's wasip2 target needs
   no adapter.
4. **`Unpin` does nothing.** Upstream it releases what its own
   `cabi_realloc` pinned for an export's parameters. There is no such pin
   here.
5. **No `fmt`.** `allocateRaw`'s two panics have fixed messages: `fmt` adds
   about 190 KB to a TinyGo component.

Parameters passed to the host stay pinned by the generated code's own
`runtime.Pinner` until the import returns. TinyGo's collector does not
move objects. A collection inside a host call, in TinyGo's `cabi_realloc`,
leaves them in place.

## Freeing what the host writes

TinyGo's `cabi_realloc` allocations are freed only by `free`. The lifting
code `wit-bindgen go` generates (like wit-bindgen-go's before it) aliases
them with `unsafe.String` and `unsafe.Slice` and never frees them, so each
string, list and row the host wrote into the guest stayed allocated for
the life of the instance, until it ran out of memory and was restarted.
`generate.sh` runs `scripts/liftfree.go` over `internal/gen` to rewrite the
lifting: `runtime/lift.go`'s `LiftString` and `LiftSlice` copy a string or
a list of numbers into Go memory and free the host's allocation, and
`FreeList` frees a list of records (or of strings, lists, variants) after
the loop that lifts its elements. Every allocation is freed once, after
its last read; no lifted value points into it. A lift that panics (an
invalid discriminant) stops the program after freeing what it lifted so
far; the rest goes with the instance. Empty strings and lists have no
allocation and free nothing. `free` is TinyGo's, declared with
`//export free` (`runtime/free_tinygo.go`); with the default collector
(and `-gc=precise`) it releases the memory at once and stops the program
on a pointer it did not allocate. With `-gc=leaking` it releases nothing;
`-gc=boehm` replaces TinyGo's allocator and is not supported.
`generate.sh` fails if an `unsafe.String` or `unsafe.Slice` is left in
`internal/gen`, if a counted loop is not a list lift it knows, or if a
lifting loop has no free.

Standard Go's bindings keep upstream's lifting, but upstream's
`cabi_realloc` pins every allocation until an export that lifts parameters
calls `Unpin`, which an HTTP request, init or an alarm never does: the
same leak. `liftfree.go -std` runs each import and export that lifts
between `internal/stdpin`'s `Enter` and `Leave`, which unpins once nothing
is left to lift. The lifted values then hold their memory as Go pointers.

## Updating, and dropping this copy

When `componentize-go` (its embedded `wit-bindgen`) moves to a new
`go.bytecodealliance.org/pkg`, diff that release's `wit/runtime` and
`wit/types` against this copy and carry the differences above over.
`generate.sh` fails if `internal/gen` imports `go.bytecodealliance.org`
directly.

This copy can be deleted once upstream builds with TinyGo, either because
`wit/runtime` supports it (no `cabi_realloc` export, no `procPin` link and
no adapter import under TinyGo) or because TinyGo provides what it links.
Then remove the two `sed` rewrites in `generate.sh` and regenerate, keeping
the `liftfree.go` rewrites (and `runtime/lift.go` and `free_*.go` with
them) until the generated lifting frees what it lifts.
