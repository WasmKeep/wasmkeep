# Page views, in Go

The hit counter of [ts-page-views](../ts-page-views) with its app in Go:
an aggregation tree
([ADR 0047](../../docs/adr/0047-aggregation-trees-on-the-directory.md))
reached through the [Go SDK](../../sdks/go)'s `aggregate` client. Each view
goes to one of 8 **leaf** actors, which pass their sums up to the **sum**
actor, the root; a **directory** actor holds the tree's map. Those
classes are [ready components of a
release](../../docs/designing-for-hot-actors.md#add-into-an-aggregation-tree). The Go app is class
`app`, at `/actor/app/main`:

| Route | What it does |
|---|---|
| `POST /hit/<page>` | counts one view of `<page>` (`a-z`, `0-9`, `_`, `-`) in `total` and in `page:<page>` |
| `GET /counts` | the root's totals as JSON |
| `POST /setup` | grows the tree to 8 leaves (once, or to grow it) |

`$v` is the version of your `wasmkeep`, 0.27.0 or later:

```bash
cd examples/go-page-views
./build.sh   # TinyGo 0.45 (see build.sh)
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/tree.wasm" "$c/directory.wasm"
wasmkeep serve \
  --actor app=page-views.wasm \
  --actor leaf=tree.wasm --actor sum=tree.wasm --actor directory=directory.wasm \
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
