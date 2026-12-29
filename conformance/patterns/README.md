# Pattern wire vectors

The aggregation tree ([ADR 0047](../../docs/adr/0047-aggregation-trees-on-the-directory.md))
and the sharded map ([ADR 0049](../../docs/adr/0049-sharding-on-the-directory.md))
speak a wire of their own between actors, under the path prefixes
`wasmkeep-aggregate/v1/` and `wasmkeep-shard/v1/`. From 0.16 both are
frozen: a `v1` caller of any SDK and release reaches a `v1` node of any
other. A change of bytes is a `v2` prefix beside `v1`, never an edit.
That holds for the wire's files (each `wire-vectors.txt` and
`client-vectors.txt`). The files marked "nodes only" below state what a
node decides (what it applies, where a seal cuts, when its next alarm is,
which calls it makes); their lines may change in a release,
with a dated amendment of the ADR saying which and why (0.16.1: ADR 0047's
second amendment of 2026-12-17).

The vector files below are the specification. The Rust SDK reads them with
`include_str!` and the TypeScript SDK from the same paths; an SDK that
implements a client or a node of a pattern reads them in its own tests.
Each file starts with comments that give its line format. A line is
fields separated by `|`; bytes are lowercase hex.

## The rules

1. **Framing.** Integers are 8 bytes big-endian (a signed amount or sum is
   its two's-complement bits). A string or a nested body is a 4-byte
   big-endian length, then the bytes. A list is its count, then its items.
2. **Trailing bytes are ignored.** A `v1` decoder reads the fields it
   knows, in order, and ignores every byte after them: at the end of a
   message and at the end of a nested body. Items past a list's count are
   trailing bytes too. They are never read as items or as other fields.
   A later optional field therefore goes at the end of a message.
3. **Short bodies are invalid.** A body that ends inside a field it needs
   is refused; a field is never read from fewer bytes than its framing
   says.
4. **The bytes are fixed.** The first line of each message in a
   `wire-vectors.txt` is the bytes every `v1` SDK writes for it, the 0.15
   SDKs included.
5. **The hint** (`wasmkeep-shard/v1/` only). A `409 moved` may carry,
   after the version, the address of the shard the range went to. A shard
   writes it only to a request with the header `x-wasmkeep-shard-hint: 1`;
   a caller that reads it sends that header. It is advice: the caller goes
   to the shard it names once per request, only if it is another shard of
   the same map. An empty or cut-off hint is no hint.

The SDKs before 0.16 refuse any byte after the fields they know. A later
field in an answer they read is written only to callers that show they
read it (as the hint is), or once those SDKs are no longer supported.

## The files

| File | What a line is |
|---|---|
| [`directory/note-vectors.txt`](../../crates/wasmkeep-sdk/src/directory/note-vectors.txt) | the note of a map's last change, as its owner reads and writes it (nodes only, from 0.19) |
| [`aggregate/wire-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/wire-vectors.txt) | a message of the tree, its body, what a decoder reads from it |
| [`aggregate/client-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/client-vectors.txt) | a call's outcome, the client's error, whether an add tries the next leaf; a route and a point, the next leaf |
| [`aggregate/batch-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/batch-vectors.txt) | adds, then the sealed batch (nodes only) |
| [`aggregate/apply-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/apply-vectors.txt) | a parent's `apply` decision (nodes only) |
| [`aggregate/flush-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/flush-vectors.txt) | a node's alarm (nodes only) |
| [`aggregate/send-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/send-vectors.txt) | a node's apply calls in one alarm (nodes only, from 0.16.1) |
| [`aggregate/shape-vectors.txt`](../../crates/wasmkeep-sdk/src/aggregate/shape-vectors.txt) | the tree's shape and the leaf `Leaves(n)` picks |
| [`shard/wire-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/wire-vectors.txt) | a refusal, an answer of the mapped store, an admin call or answer, its body, what a decoder reads from it |
| [`shard/client-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/client-vectors.txt) | an admin answer and its error; a key request's answer and what the client does; a hint and whether it is followed |
| [`shard/check-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/check-vectors.txt) | a shard's ranges and a point, then its answer (nodes only) |
| [`shard/page-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/page-vectors.txt) | a target's decision on a page (nodes only) |
| [`shard/step-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/step-vectors.txt) | a source's next step, and the wait after a page of the copy (`gap` lines) (nodes only) |
| [`shard/shape-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/shape-vectors.txt) | the map `setup(n)` builds and the shard `Shape(n)` picks |
| [`shard/report-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/report-vectors.txt) | what `check` read of a map's shards, keeper and directory after a restore, then its report (from 0.16) |
| [`shard/repair-vectors.txt`](../../crates/wasmkeep-sdk/src/shard/repair-vectors.txt) | the same, then `repair`'s plan (nodes only, from 0.16) |
| [`directory/point-vectors.txt`](../../crates/wasmkeep-sdk/src/directory/point-vectors.txt) | a key and its point, which both patterns route by |
| [`client-error-vectors.txt`](../../crates/wasmkeep-sdk/src/client-error-vectors.txt) | a client, an answer to it, the kind and the text of its error (the key-value, queue and workflow clients too, from 0.20) |

A caller (a client of either pattern, in any language) needs the
`wire-vectors.txt` and `client-vectors.txt` of its pattern, the shape
vectors of its routes, the directory's point vectors and the client
errors. The node classes
are Rust or TypeScript only ([languages](../../docs/languages.md)); the
files marked "nodes only" are theirs.

## The key-value store, the queue and workflows

[`helpers-0.25.0.txt`](helpers-0.25.0.txt) has what their clients send and what their classes answer, as 0.25.0 does it and every
SDK since 0.15 did. The same promise holds: `v1` stands for these bytes ([ADR 0066](../../docs/adr/0066-what-two-sdk-releases-share.md)).
One difference to the rules above: some SDK, and mostly each of them, refuses bytes after the fields it knows, so nothing is ever added
to a message. The status of a workflow is the exception: every SDK ignores what follows its positions. It refuses a state that it does not know.
[`helpers-0.27.0.txt`](helpers-0.27.0.txt) has what 0.27 added: two paths of the queue, and what a class answers to a path that it does not know.
