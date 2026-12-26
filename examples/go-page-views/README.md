# Page views, in Go

The hit counter of [ts-page-views](../ts-page-views) with its app in Go:
an aggregation tree
([ADR 0047](../../docs/adr/0047-aggregation-trees-on-the-directory.md))
reached through the [Go SDK](../../sdks/go)'s `aggregate` client. Each view
goes to one of 8 **leaf** actors, which pass their sums up to the **sum**
actor, the root; a **directory** actor holds the tree's map. Those node
classes are Rust or TypeScript ([languages](../../docs/languages.md)): this
example deploys the TypeScript ones of ts-page-views. The Go app is class
`app`, at `/actor/app/main`:

| Route | What it does |
|---|---|
| `POST /hit/<page>` | counts one view of `<page>` (`a-z`, `0-9`, `_`, `-`) in `total` and in `page:<page>` |
| `GET /counts` | the root's totals as JSON |
| `POST /setup` | grows the tree to 8 leaves (once, or to grow it) |

From the repository root:

```bash
(cd sdks/typescript && npm ci)
(cd examples/ts-page-views && npm ci && npm run build)
(cd examples/ts-page-views && curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/directory.wasm")
examples/go-page-views/build.sh   # TinyGo 0.45 (see build.sh)
cargo run -p wasmkeep-cli -- serve \
  --actor app=examples/go-page-views/page-views.wasm \
  --actor leaf=examples/ts-page-views/leaf.wasm \
  --actor sum=examples/ts-page-views/sum.wasm \
  --actor directory=examples/ts-page-views/directory.wasm \
  --access leaf=internal --access sum=internal --access directory=internal \
  --writes leaf=batched --writes sum=batched
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/app/main/setup
curl -X POST localhost:8080/actor/app/main/hit/home
sleep 5; curl localhost:8080/actor/app/main/counts   # {"total":1,...}
```

The counts are a few seconds late (a flush at each level). An add that a
leaf never ran (its queue was full) goes to the next leaf once; an add that
may have run is never sent again, so a view never counts twice from the
app. A client that retries `POST /hit` may count it again. The routes are
not authenticated: put authorization in the app before exposing it.
