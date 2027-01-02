# React todos

A todo app in two parts over one contract: a TypeScript actor class
(`todos`, one shared list per name, in SQLite) and a React page built with
Vite, which calls the actor from the browser with a typed client and shows what others
change while it is open (`useLive`). In
development Vite proxies `/actor/` and `/rooms/` to `wasmkeep dev`; deployed, the built
page is served as [static assets](../../docs/build/static-assets.md)
(`not-found = "spa"`) by the same node that runs the actor.

The tutorial, which copies this app, explains it and deploys it, is
[docs/build/react.md](../../docs/build/react.md); `scripts/tutorials/react.sh`
runs its commands.

| Path | What it is |
| --- | --- |
| `src/contract.ts` | the contract: each operation's path, input, answer and errors, imported by both sides |
| `src/todos.ts` | class `todos`, the actor; it tells the list's room of each change |
| `src/front.ts` | the front: it lets the page into the list's room, to read |
| `web/` | the page: `src/api.ts` (the typed client over `fetch`), `src/App.tsx`, `vite.config.ts` |
| `test/`, `web/test/` | tests of the contract and of the client, against fake servers; and that a change is durable before its answer |
| `wasmkeep.toml` | the project file: the front, the class, the room's classes and the assets |

To start an app of your own from it, copy it as [the
tutorial](../../docs/build/react.md#2-get-the-app) says. To run it here, in a
clone of WasmKeep, after `npm ci` in `sdks/typescript`:

```bash
npm ci
# The room's classes, of the version of your `wasmkeep`:
v=$(wasmkeep --version | cut -d' ' -f2)
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/big-room.wasm" "$c/directory.wasm"
wasmkeep dev          # builds the actor, the front and the page, serves them on :8080
npm run dev           # in another terminal: Vite on :5173, proxying /actor/ to :8080
npm test              # type check, then the tests
```

Open <http://localhost:5173/> (hot reload) or <http://localhost:8080/> (the
built page, as a node serves it). `/l/<name>` is the list `<name>`.
`wasmkeep deploy --bucket s3://my-bucket` deploys the actor and the built
page together. From a clone, build the two components instead of fetching them, as
[ts-big-room](../ts-big-room/README.md) says.

The class is `open`: anyone who knows a list's name can read and change it.
For sign-in, put a front between the page and the actors, as in
[todo-front](../todo-front).
