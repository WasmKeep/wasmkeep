# Page views, in TypeScript

A hit counter that does not stop at one actor: an aggregation tree
([ADR 0047](../../docs/adr/0047-aggregation-trees-on-the-directory.md), a
preview). Each view goes to one of a few **leaf** actors, which keep a small
sum and pass it up every couple of seconds to the **sum** actor, the root.
A **directory** actor holds the tree's map. The front serves one static page
and these routes:

| Route | What it does |
|---|---|
| `GET /` | the page: total and per-page counts, refreshed every 2 seconds |
| `POST /hit/<page>` | counts one view of `<page>` (`a-z`, `0-9`, `_`, `-`) in `total` and in `page:<page>` |
| `GET /counts` | the root's totals as JSON (`total`, `paid`, up to 100 pages), with `Cache-Control: max-age=1`; `?after=<page>` gives the next 100 pages |
| `GET /count/<page>` | one page's count at the root, as JSON |
| `GET /stats` | the root's own counters as JSON (`gaps` stays 0 when every batch arrived in order) |
| `POST /paid` | adds one to `paid` with a durable add: answered once the leaf has stored it |
| `POST /setup` | grows the tree to `LEAVES` leaves (once, or to grow it) |

The three classes behind the front are ready components of a release
([an aggregation tree](../../docs/designing-for-hot-actors.md#add-into-an-aggregation-tree)): you
write the front alone. Build it, and fetch them (`$v` is the version of your `wasmkeep`, 0.27.0 or
later):

```bash
cd examples/ts-page-views
(cd ../../sdks/typescript && npm ci) && npm ci && npm run build   # writes front.wasm
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/tree.wasm" "$c/directory.wasm"
wasmkeep serve --project .   # wasmkeep.toml names the classes
```

From a clone, build them instead: `cargo build --release --target wasm32-wasip2` in
[`examples/patterns/tree`](../patterns/tree) and
[`examples/sharded-kv/directory`](../sharded-kv/directory), then copy `patterns_tree.wasm` here as
`tree.wasm` and `sharded_kv_directory.wasm` as `directory.wasm`.

Open <http://localhost:8080>, then create the leaves once:

```bash
curl -X POST http://localhost:8080/setup
```

Views counted before `/setup` still count (any leaf is the right leaf); the
setup only gives the directory its map. The number of leaves is `LEAVES` in the
front's environment (8 by default; a power of two spreads best). It is not
authenticated here: put authorization in the front before exposing it.

`npm run build:starlingmonkey` builds the front as `front-starlingmonkey.wasm`.

What to expect:

- **The counts are late.** A view reaches the root after up to
  `FLUSH_EVERY_MS` (2 s) plus one flush, so a click shows a few seconds later.
- **Plain adds can be lost** when a node dies, as with any batched write:
  the views of roughly the last second of that leaf. What a leaf has sealed
  is never lost or counted twice.
- **A retried request counts twice.** The front does not retry; a client that
  retries a `POST /hit` may add a view again.
- **The key is the client's address** when a proxy sets `X-Forwarded-For`, and
  a random one otherwise. The key decides only which leaf takes the view.

`bench/aggload` drives these routes under load and `bench/aggcheck.py` checks the
root's counts against what was acknowledged.

A tree is for series that are hot. A counter that few callers add to should
stay a plain actor.
