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

From the repository root:

```bash
(cd sdks/typescript && npm ci)
(cd examples/ts-page-views && npm ci && npm run build)
(cd examples/ts-page-views && curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/directory.wasm")
cargo run -p wasmkeep-cli -- serve examples/ts-page-views/front.wasm \
  --actor leaf=examples/ts-page-views/leaf.wasm \
  --actor sum=examples/ts-page-views/sum.wasm \
  --actor directory=examples/ts-page-views/directory.wasm \
  --access leaf=internal --access sum=internal --access directory=internal \
  --writes leaf=batched --writes sum=batched
```

`directory.wasm` is a component of the release, the same for every language: `$v` is
the version of your `wasmkeep`, 0.20.0 or later. From a clone, build it instead with
`cargo build --release --target wasm32-wasip2` in
[`examples/sharded-kv/directory`](../sharded-kv/directory), and copy
`sharded_kv_directory.wasm` here under that name.

Open <http://localhost:8080>, then create the leaves once:

```bash
curl -X POST http://localhost:8080/setup
```

Views counted before `/setup` still count (any leaf is the right leaf); the
setup only gives the directory its map. The number of leaves is `LEAVES` in the
front's environment (8 by default; a power of two spreads best). It is not
authenticated here: put authorization in the front before exposing it.

`npm run build:starlingmonkey` builds the same three components with the
`-starlingmonkey.wasm` suffix.

What to expect:

- **The counts are late.** A view reaches the root after up to
  `flushEveryMs` (2 s) plus one flush, so a click shows a few seconds later.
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
