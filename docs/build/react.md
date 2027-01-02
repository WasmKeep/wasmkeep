# A React app

Run a todo app with a React page and one TypeScript actor for each list. Pages
that are open show each other's changes at once. You copy the finished app, run
it on your machine, see how it works, then deploy it to a local bucket.

The commands assume Linux and one terminal. What you start runs in its
background.

## 1. Before you start

You need [`wasmkeep`](../start/install.md), Node.js 22.12 or later with npm,
`curl`, and [uv](https://docs.astral.sh/uv/) or `pip`.

<!-- test: tools -->
```bash
wasmkeep --version
node --version
```

## 2. Get the app

Copy [`examples/react-todos`](../../examples/react-todos) from the release that
you have:

<!-- test: get -->
```bash
v=$(wasmkeep --version | cut -d' ' -f2)
curl -fsSL "https://github.com/WasmKeep/wasmkeep/archive/refs/tags/v$v.tar.gz" |
  tar xz --strip-components=2 "wasmkeep-$v/examples/react-todos"
cd react-todos
```

Install its dependencies, with the SDK of the same version:

<!-- test: install -->
```bash
npm install --save-exact "@wasmkeep/sdk@$v"
```

The app uses a **room** for live updates. Its classes are ready to use in each
release:

<!-- test: components -->
```bash
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/big-room.wasm" "$c/directory.wasm"
```

| File | What it is |
| --- | --- |
| `src/contract.ts` | What each call takes and answers |
| `src/todos.ts` | The actor: one list, in its own database |
| `src/front.ts` | The front: who may read a list's live updates |
| `web/` | The page: React and Vite |
| `wasmkeep.toml` | The project file: what is deployed, and how it is built |

## 3. Run it

Start `wasmkeep dev` on port 8080 and Vite on port 5173:

<!-- test: dev -->
```bash
wasmkeep dev > dev.log 2>&1 &
echo $! > dev.pid
until curl -sf -o /dev/null localhost:8080/; do sleep 1; done
./node_modules/.bin/vite web --host 127.0.0.1 --strictPort > vite.log 2>&1 &
echo $! > vite.pid
until curl -sf -o /dev/null 127.0.0.1:5173/; do sleep 1; done
```

`dev.log` says:

```text
... running the project file app=acme/react-todos file=wasmkeep.toml
... serving todos at http://127.0.0.1:8080/actor/todos/<name>/ (access open)
```

Open the list `demo`, <http://127.0.0.1:5173/l/demo>, in two windows. Add an
item in one, and it shows in the other. Change `App.tsx`, and the page updates
without a reload. The built page is at <http://localhost:8080/>.

Check both from the terminal, with the list `main`, still empty:

<!-- test: pages -->
```bash
curl -s 127.0.0.1:5173/ | grep -c '<div id="root">'
curl -s localhost:8080/ | grep -c '<div id="root">'
curl -s -H 'Accept: text/html' localhost:8080/l/groceries | grep -c '<div id="root">'
curl -s -w '\n%{http_code}\n' -H 'Content-Type: application/json' -d '{"text":"buy milk"}' 127.0.0.1:5173/actor/todos/main/
curl -s 127.0.0.1:5173/actor/todos/main/
```

```text
1
1
1
{"id":1,"text":"buy milk","done":false}
201
{"todos":[{"id":1,"text":"buy milk","done":false}]}
```

A missing file is a 404:

<!-- test: spa -->
```bash
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/assets/missing.js
```

```text
404
```

The room has a message for the item that you added:

<!-- test: live -->
```bash
curl -s '127.0.0.1:5173/rooms/main/history?after=1.0' | grep -o '"body":"[a-z]*"'
```

```text
"body":"changed"
```

An empty item is refused, and the page shows the actor's message:

<!-- test: error -->
```bash
curl -s -w '\n%{http_code}\n' -H 'Content-Type: application/json' -d '{"text":""}' localhost:8080/actor/todos/main/
```

```text
{"v":1,"code":"todos.invalid_text","message":"Write 1 to 200 characters","details":{"max":200}}
400
```

Stop both:

<!-- test: stop-dev -->
```bash
kill $(cat vite.pid) $(cat dev.pid)
wait
```

## 4. How it works

### The contract

The contract says what each call takes and answers. The actor and the page both
import it, so a wrong call is an error in the compiler or a clear failure at run
time. Adding an item is this call:

**`src/contract.ts`**

```ts
export const add = defineOperation({
  name: "todos.add",
  method: "POST",
  path: "/",
  input: codec.object({ text: codec.string() }),
  output: todo,
  errors: { "todos.invalid_text": codec.object({ max: codec.integer() }) },
});
```

`errors` are the failures that the actor describes. See [Typed
clients](typed-clients.md).

### The actor

Each actor is one list, such as `todos/main` or `todos/groceries`, with its own
SQLite database:

**`src/todos.ts`**

```ts
export default defineActor({
  init() {
    storage.exec(
      "CREATE TABLE IF NOT EXISTS todos (id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0)",
    );
  },

  fetch(req) {
    const path = req.path.split("?")[0];
    const method = req.method;
    if (path === "/" && method === "GET") {
      const rows = storage.query("SELECT id, text, done FROM todos ORDER BY id");
      return json({ todos: rows.map(item) });
    }
```

To add an item, it writes the row, makes it durable with `storage.flush()`, tells
the other pages, and answers:

**`src/todos.ts`**

```ts
      const [row] = storage.query("INSERT INTO todos (text) VALUES (?1) RETURNING id, text, done", trimmed);
      storage.flush();
      changed();
      return json(item(row), 201);
```

So what the page shows as saved is still there after a crash.

### The front, for live updates

After each change, the actor sends a word to the room with the list's name. Every
open page of that list then loads it again:

**`src/todos.ts`**

```ts
function changed() {
  try {
    new room.Client(`room/${actors.selfAddress().name}`).publish([{ body: "changed" }]);
  } catch (e) {
    console.error("the pages were not told:", e);
  }
}
```

A page reaches a room through the app's **front**, which says who may read it:

**`src/front.ts`**

```ts
import { defineFront, room } from "@wasmkeep/sdk/front";

export default defineFront({
  fetch(req) {
    const answer = room.serve(req, {
      path: "/rooms/",
      // The lists are open, so are their rooms. With users, check the session here:
      // 401 for nobody, 403 for a list that is not theirs, and their own name.
      who: (list) => (/^[a-z0-9-]{1,32}$/.test(list) ? { name: "page" } : 403),
    });
    return answer ?? { status: 404, body: "not found\n" };
  },
});
```

Pages of other sites are refused for you. [Write the
front](live-rooms.md#write-the-front) has the rules.

### The page

`/l/groceries` shows the list `groceries`, and `/` shows `main`. `useLive` loads
the list, and again each time that the room says it changed. It also comes back
after a lost connection:

**`web/src/App.tsx`**

```tsx
  // Loaded at the start, and again each time that somebody changes the list, here or elsewhere.
  const live = useLive(`/rooms/${name}`, async () => {
    const r = await api.list();
    if (!r.ok) throw new Error(describe(r.failure));
    return r.value.todos;
  });
  const todos = live.data;
```

When your app has users, give it `{ user }`, so that it starts again when the
user changes.

`api` is the page's typed client, in `web/src/api.ts`. It sends each call with
`fetch` and checks the answer against the contract. It never throws: the result
says what happened.

**`web/src/api.ts`**

```ts
/** The typed methods of one list. */
export function todoList(name: string) {
  const address = `todos/${name}`;
  return {
    list: () => call(address, list),
    add: (text: string) => call(address, add, { text }),
    toggle: (id: number) => call(address, toggle, { id }),
    remove: (id: number) => call(address, remove, { id }),
  };
}
```

While you work, Vite serves the page and sends actor and room requests to
`wasmkeep dev`. That is the `proxy` in `web/vite.config.ts`.

### The project file

**`wasmkeep.toml`**

```toml
[app]
tenant = "acme"
name = "react-todos"

[front]
component = "front.wasm"
build = "npm run build:front"
watch = ["src/front.ts"]

[assets]
dir = "web/dist"
build = "npm run build:web"
watch = ["web/src", "web/index.html", "src/contract.ts"]
not-found = "spa"
immutable = ["assets/"]

[classes.todos]
component = "todos.wasm"
access = "open"
build = "npm run build:actor"
watch = ["src/todos.ts", "src/contract.ts"]
```

- `access = "open"`: a browser can call the actor at `/actor/todos/<name>/`.
- `not-found = "spa"`: `/l/groceries` is not a file, so a browser gets
  `index.html` and React reads the path. A missing script still gets a 404.
- `immutable = ["assets/"]`: Vite puts a content hash in these names, so
  browsers can keep them for a year.
- The five other classes in the file are the room's. They need no code from you.

All keys: [project file](../reference/project-file.md), [static
assets](static-assets.md).

## 5. Make it yours

Put your own names in `wasmkeep.toml` (`tenant` and `name`) and in
`package.json`. Then change the contract, the actor and the page together. The
app has tests that need no server. They check the types first:

<!-- test: npm-test -->
```bash
npm test
```

Commit `package-lock.json` with your project. The `.gitignore` already leaves out
what is built, and your secrets.

**This app has no sign-in.** Anyone who knows a list's name can read and change
it. Do not use it for private data. [Your first app](../start/first-app.md)
shows a front that signs users in, and [ingress
limits](../reference/project-file.md#limitsname) slow down a client that
calls too often.

## 6. Start a bucket

[moto](https://github.com/getmoto/moto) is a test server that keeps its buckets
in memory. With uv:

<!-- test: moto-uvx -->
```bash
uvx --from 'moto[server]==5.2.5' moto_server -p 9000 > moto.log 2>&1 &
echo $! > moto.pid
```

Or with pip, install it once (`pip install 'moto[server]==5.2.5'`), then:

<!-- test: moto-pip -->
```bash
moto_server -p 9000 > moto.log 2>&1 &
echo $! > moto.pid
```

Create a bucket named `demo`, and point WasmKeep at it:

<!-- test: bucket -->
```bash
until curl -sf -o /dev/null localhost:9000/moto-api/; do sleep 1; done
curl -X PUT -H 'Content-Length: 0' localhost:9000/demo
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
```

## 7. Deploy it

`deploy` builds everything, lists what it will deploy, and asks. `--yes` answers
for you:

<!-- test: deploy -->
```bash
wasmkeep deploy --bucket s3://demo --yes
```

```text
acme/react-todos from wasmkeep.toml, before switching:
  front: added
  class directory: added (internal)
  class edge: added (internal)
  class pusher: added (internal)
  class relay: added (internal)
  class room: added (internal)
  class todos: added (open)
  asset assets/index-B9NGg959.js: 233627 bytes, text/javascript;charset=utf-8
  asset assets/index-CRwcsRHU.css: 1413 bytes, text/css;charset=utf-8
  asset index.html: 388 bytes, text/html;charset=utf-8
  assets: added
acme/react-todos: version 2ac339b0a5fdb0d1 is current (deploy 1)
```

Your file names and version differ. The page and the actors are one version:
they deploy and roll back together, and the actors keep their data.

Start a node:

<!-- test: serve -->
```bash
wasmkeep serve --app acme/react-todos --bucket s3://demo --data-dir node > node.log 2>&1 &
echo $! > node.pid
until curl -sf -o /dev/null localhost:8080/_wasmkeep/ready; do sleep 1; done
```

It serves the page and the API. You need no Node.js and no Vite here:

<!-- test: node-page -->
```bash
curl -s -H 'Accept: text/html' localhost:8080/l/groceries | grep -c '<div id="root">'
curl -sI localhost:8080/ | grep -i '^cache-control'
asset=$(curl -s localhost:8080/ | grep -o '/assets/[^"]*\.js')
curl -sI "localhost:8080$asset" | grep -i '^cache-control'
curl -s -w '\n%{http_code}\n' -H 'Content-Type: application/json' -d '{"text":"deployed"}' localhost:8080/actor/todos/main/
```

```text
1
cache-control: public, max-age=0, must-revalidate
cache-control: public, max-age=31536000, immutable
{"id":1,"text":"deployed","done":false}
201
```

Browsers check the page each time, so a deploy shows at the next load. The ID is
`1` again: the node has its own data, not that of `dev`. It is in the directory
`node`, not in the bucket. To keep data in the bucket, [start the node as a
cluster](../deploy/single-node.md#5-start-with-a-bucket). Open
<http://localhost:8080/> to use it.

## 8. Clean up

<!-- test: cleanup -->
```bash
kill $(cat node.pid) $(cat moto.pid)
wait
cd ..
rm -rf react-todos
```

moto kept the bucket in memory, so it is gone too.

## Next

- [Your first app](../start/first-app.md): sign-in, with actors that clients
  cannot reach.
- [Typed clients](typed-clients.md): calls in batches, every kind of failure,
  and how to change a contract.
- [Static assets](static-assets.md): the exact rules for files.
- [Large rooms](live-rooms.md): chat, history and thousands of
  clients.
- [Checklist for production](../deploy/going-to-production.md).
