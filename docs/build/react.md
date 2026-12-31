# A React app

Build a todo app with a React page and one TypeScript actor for each list. Pages
that are open show each other's changes at once. You run it on your machine,
then deploy it to a local bucket.

The commands assume Linux and one terminal. What you start runs in its
background. The finished app is
[`examples/react-todos`](../../examples/react-todos).

## 1. Before you start

You need [`wasmkeep`](../../README.md#install), Node.js 22.12 or later with npm,
`curl`, and [uv](https://docs.astral.sh/uv/) or `pip`.

<!-- test: tools -->
```bash
wasmkeep --version
node --version
```

## 2. Create the project

<!-- test: mkdir -->
```bash
mkdir react-todos && cd react-todos
mkdir -p src web/src
```

<!-- test: package-json -->
```bash
cat > package.json <<'EOF'
{
  "name": "react-todos",
  "private": true,
  "type": "module",
  "scripts": {
    "dev": "vite web",
    "typecheck": "tsc -p tsconfig.json && tsc -p web/tsconfig.json",
    "build:actor": "wasmkeep-ts build src/todos.ts -o todos.wasm",
    "build:front": "wasmkeep-ts build src/front.ts --world front -o front.wasm",
    "build:web": "tsc -p web/tsconfig.json && vite build web",
    "build": "npm run build:actor && npm run build:front && npm run build:web"
  }
}
EOF
```

Install the dependencies. The SDK must have the version that
`wasmkeep --version` prints:

<!-- test: install -->
```bash
npm install --save-exact @wasmkeep/sdk@0.31.0 react@19.3.1 react-dom@19.3.1
npm install --save-dev --save-exact typescript@7.0.2 vite@8.4.1 \
  @vitejs/plugin-react@6.3.1 @types/react@19.3.3 @types/react-dom@19.3.0
```

Commit `package-lock.json` with your project. Keep these files out of git:

<!-- test: gitignore -->
```bash
cat > .gitignore <<'EOF'
node_modules/
*.wasm
web/dist/
.wasmkeep/
.env.local
secrets.key
EOF
```

You need two TypeScript configurations. One is for the actor:

<!-- test: tsconfig -->
```bash
cat > tsconfig.json <<'EOF'
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "ES2022",
    "moduleResolution": "Bundler",
    "lib": ["ES2022", "ESNext.Disposable"],
    "strict": true,
    "noEmit": true,
    "skipLibCheck": true,
    "types": []
  },
  "include": ["src", "test"]
}
EOF
```

The other is for the page, with browser types and JSX:

<!-- test: web-tsconfig -->
```bash
cat > web/tsconfig.json <<'EOF'
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "ES2022",
    "moduleResolution": "Bundler",
    "lib": ["ES2022", "ESNext.Disposable", "DOM", "DOM.Iterable"],
    "jsx": "react-jsx",
    "preserveSymlinks": true,
    "strict": true,
    "noEmit": true,
    "skipLibCheck": true,
    "types": ["vite/client"]
  },
  "include": ["src", "test", "../src/contract.ts", "../test/node.d.ts"]
}
EOF
```

## 3. Write the contract

The contract says what each call takes and answers. The actor and the page both
import it, so a wrong call is an error in the compiler or a clear failure at run
time:

<!-- test: contract -->
```bash
cat > src/contract.ts <<'EOF'
// The contract of the `todos` class: what a call looks like, as values the
// actor and the browser both import. It imports only
// `@wasmkeep/sdk/contracts`, which loads no host module, so it works in the
// actor (src/todos.ts), in the page (web/src/api.ts) and in a test.
import { codec, defineContract, defineOperation, urlPath } from "@wasmkeep/sdk/contracts";

/** The longest item, in characters. */
export const MAX_TEXT = 200;

const todo = codec.object({ id: codec.integer(), text: codec.string(), done: codec.boolean() });
const notFound = { "todos.not_found": codec.none() };

export type Todo = ReturnType<typeof todo.parse>;

export const list = defineOperation({
  name: "todos.list",
  path: "/",
  output: codec.object({ todos: codec.array(todo) }),
});

export const add = defineOperation({
  name: "todos.add",
  method: "POST",
  path: "/",
  input: codec.object({ text: codec.string() }),
  output: todo,
  errors: { "todos.invalid_text": codec.object({ max: codec.integer() }) },
});

export const toggle = defineOperation({
  name: "todos.toggle",
  method: "POST",
  path: (input) => urlPath`/${input.id}/toggle`,
  input: codec.object({ id: codec.integer() }),
  output: todo,
  errors: notFound,
});

export const remove = defineOperation({
  name: "todos.remove",
  method: "DELETE",
  path: (input) => urlPath`/${input.id}`,
  input: codec.object({ id: codec.integer() }),
  errors: notFound,
});

export const todos = defineContract({ list, add, toggle, remove });
EOF
```

`errors` are the failures that the actor describes. See [Typed
clients](typed-clients.md).

## 4. Write the actor

Each actor is one list, such as `todos/main` or `todos/groceries`:

<!-- test: actor -->
```bash
cat > src/todos.ts <<'EOF'
// Class `todos`: each actor (`todos/main`, `todos/groceries`, ...) is one
// shared list, in its own SQLite database. The routes and the answers are
// the contract in ./contract.ts; failures use the error envelope, so the
// page can tell "no such item" from "the server is down". Each change is durable before its
// answer (`storage.flush`): what the page shows as saved is there on the next node too.
import { actors, defineActor, json, room, storage } from "@wasmkeep/sdk";
import { problem } from "@wasmkeep/sdk/contracts";
import { MAX_TEXT } from "./contract";

type Row = ReturnType<typeof storage.query>[number];

const item = (row: Row) => ({ id: Number(row.id), text: String(row.text), done: Number(row.done) !== 0 });
const notFound = () => problem(404, "todos.not_found", "No such item");

/** Tells every open page of this list to load it again. The change is made: a room that cannot
 * be reached does not undo it, and the pages see it with the next one. */
function changed() {
  try {
    new room.Client(`room/${actors.selfAddress().name}`).publish([{ body: "changed" }]);
  } catch (e) {
    console.error("the pages were not told:", e);
  }
}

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
    if (path === "/" && method === "POST") {
      let text: unknown;
      try {
        text = (req.json<{ text?: unknown }>() ?? {}).text;
      } catch {
        return problem(400, "todos.invalid_text", "The body must be JSON", { max: MAX_TEXT });
      }
      const trimmed = typeof text === "string" ? text.trim() : "";
      if (trimmed === "" || [...trimmed].length > MAX_TEXT) {
        return problem(400, "todos.invalid_text", `Write 1 to ${MAX_TEXT} characters`, { max: MAX_TEXT });
      }
      const [row] = storage.query("INSERT INTO todos (text) VALUES (?1) RETURNING id, text, done", trimmed);
      storage.flush();
      changed();
      return json(item(row), 201);
    }
    const toggle = /^\/([0-9]{1,15})\/toggle$/.exec(path);
    if (toggle && method === "POST") {
      const [row] = storage.query("UPDATE todos SET done = 1 - done WHERE id = ?1 RETURNING id, text, done", Number(toggle[1]));
      if (!row) return notFound();
      storage.flush();
      changed();
      return json(item(row));
    }
    const one = /^\/([0-9]{1,15})$/.exec(path);
    if (one && method === "DELETE") {
      const rows = storage.query("DELETE FROM todos WHERE id = ?1 RETURNING id", Number(one[1]));
      if (rows.length === 0) return notFound();
      storage.flush();
      changed();
      return { status: 204 };
    }
    return { status: 404, body: "not found\n" };
  },
});
EOF
```

Build it:

<!-- test: build-actor -->
```bash
npm run build:actor
```

### The front, for live updates

After each change, the actor sends a word to a **room** with the list's name.
Every open page of that list then loads it again. The room's classes are ready
to use in each release:

<!-- test: components -->
```bash
v=$(wasmkeep --version | cut -d' ' -f2)
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/big-room.wasm" "$c/directory.wasm"
```

A page reaches a room through the app's **front**, which says who may read it:

<!-- test: front -->
```bash
cat > src/front.ts <<'EOF'
// The front: it lets the page into the room of its list, to read. Everything else that is no
// file and no actor is not here.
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
EOF
```

Pages of other sites are refused for you. [Write the
front](live-rooms.md#write-the-front) has the rules.

<!-- test: build-front -->
```bash
npm run build:front
```

## 5. Write the page

The page is a Vite project in `web/`:

<!-- test: html -->
```bash
cat > web/index.html <<'EOF'
<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Todos</title>
  </head>
  <body>
    <div id="root"></div>
    <script type="module" src="/src/main.tsx"></script>
  </body>
</html>
EOF
```

Vite serves the page while you work, and sends actor and room requests to
`wasmkeep dev`:

<!-- test: vite-config -->
```bash
cat > web/vite.config.ts <<'EOF'
// `npm run dev` serves the page with hot reload and sends every request to
// an actor (`/actor/...`) or a room (`/rooms/...`) to `wasmkeep dev`, so the page and the
// API share one origin, as they do when the node serves the built files. The host stays
// the browser's: the front lets in no page of another site.
import react from "@vitejs/plugin-react";
import { realpathSync } from "node:fs";
import { defineConfig } from "vite";

// The SDK where npm put it; a link to a clone of WasmKeep resolves outside
// the project, and the dev server serves only the places it is allowed.
const sdk = realpathSync(new URL("../node_modules/@wasmkeep/sdk", import.meta.url));

export default defineConfig({
  plugins: [react()],
  // One React, the project's: also for the hooks of a linked SDK.
  resolve: { dedupe: ["react"] },
  server: {
    // `..` is the project: the contract is in ../src.
    fs: { allow: ["..", sdk] },
    proxy: { "/actor": "http://127.0.0.1:8080", "/rooms": { target: "http://127.0.0.1:8080", ws: true } },
  },
});
EOF
```

`fs.allow`, `dedupe`, and `preserveSymlinks` in `web/tsconfig.json` only matter
when the SDK is a link to a clone of WasmKeep.

This file is the page's typed client. It sends each call with `fetch` and checks
the answer against the contract. It never throws: the result says what happened.

<!-- test: api -->
```bash
cat > web/src/api.ts <<'EOF'
// The typed client for a browser. `Client` in the SDK is synchronous, as an
// actor's calls are; a page has `fetch`, which is not. So the page sends the
// operation's request itself, then hands the answer to a `Client` whose
// transport returns it: the answer is checked and sorted into a value or a
// failure by the same code an actor uses.
import { CallError, Client, type ErrorMap, type InputArgs, type Operation, type Result, type WireRequest } from "@wasmkeep/sdk/contracts";
import { add, list, remove, toggle } from "../../src/contract";

/** The reply of the server, or why there is none. */
type Reply = { status: number; headers: Record<string, string>; body: Uint8Array } | CallError;

async function send(address: string, request: WireRequest): Promise<Reply> {
  try {
    const response = await fetch(`/actor/${address}${request.path}`, {
      method: request.method,
      headers: request.headers,
      body: request.body ? new TextDecoder().decode(request.body) : null,
    });
    const headers: Record<string, string> = {};
    response.headers.forEach((value, name) => (headers[name] = value));
    return { status: response.status, headers, body: new Uint8Array(await response.arrayBuffer()) };
  } catch (e) {
    return new CallError("failed", e instanceof Error ? e.message : "the request failed");
  }
}

/** Calls `operation` on the actor at `address` (`class/name`). Nothing the
 * server or the network does is thrown: the result says what happened. */
export async function call<I, O, E extends ErrorMap>(
  address: string,
  operation: Operation<I, O, E>,
  ...input: InputArgs<I>
): Promise<Result<O, E>> {
  let reply: Reply;
  try {
    reply = await send(address, operation.request(input[0] as I));
  } catch {
    // The input is not valid: the client reports it, and nothing is sent.
    reply = new CallError("failed", "not sent");
  }
  return new Client({
    call() {
      if (reply instanceof CallError) throw reply;
      return reply;
    },
    callMany() {
      throw new Error("batches are not used here");
    },
  }).call(address, operation, ...input);
}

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

/** A failure as one line for the person using the page. */
export function describe(failure: { kind: string; message?: string; status?: number }): string {
  if (failure.kind === "declared" && failure.message) return failure.message;
  if (failure.kind === "transport") return "The server cannot be reached. Try again.";
  if (failure.kind === "invalid-request") return "That cannot be sent.";
  return `The server answered something unexpected${failure.status ? ` (${failure.status})` : ""}.`;
}
EOF
```

The page: `/l/groceries` shows the list `groceries`, and `/` shows `main`.
`useLive` loads the list, and again each time that the room says it changed. It
also comes back after a lost connection. When your app has users, give it
`{ user }`, so that it starts again when the user changes.

<!-- test: app -->
```bash
cat > web/src/App.tsx <<'EOF'
import { useState, type FormEvent } from "react";
import { useLive } from "@wasmkeep/sdk/react";
import { MAX_TEXT } from "../../src/contract";
import { describe, todoList } from "./api";

/** The list is the last part of `/l/<name>`; the page is served at any such
 * path (`not-found = "spa"`), and `/` is the list `main`. */
function listName(path: string): string {
  const match = /^\/l\/([a-z0-9-]{1,32})\/?$/.exec(path);
  return match ? match[1] : "main";
}

export function App() {
  const name = listName(window.location.pathname);
  const [text, setText] = useState("");
  const [error, setError] = useState<string | undefined>();
  const api = todoList(name);

  // Loaded at the start, and again each time that somebody changes the list, here or elsewhere.
  const live = useLive(`/rooms/${name}`, async () => {
    const r = await api.list();
    if (!r.ok) throw new Error(describe(r.failure));
    return r.value.todos;
  });
  const todos = live.data;

  async function run(done: () => Promise<{ ok: boolean; failure?: Parameters<typeof describe>[0] }>) {
    const r = await done();
    if (r.ok) setError(undefined);
    else if (r.failure) setError(describe(r.failure));
    live.refresh();
    return r.ok;
  }

  async function onSubmit(event: FormEvent) {
    event.preventDefault();
    if (await run(() => api.add(text))) setText("");
  }

  const left = todos?.filter((t) => !t.done).length ?? 0;
  return (
    <main>
      <header>
        <h1>
          <svg viewBox="0 0 24 24" width="28" height="28" aria-hidden="true" focusable="false">
            <path d="M4 12.5l5 5L20 6.5" fill="none" stroke="currentColor" strokeWidth="3" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
          Todos
        </h1>
        <p className="list-name">List: {name}</p>
      </header>
      <form onSubmit={onSubmit}>
        <label htmlFor="new-todo">New item</label>
        <input id="new-todo" value={text} maxLength={MAX_TEXT} onChange={(e) => setText(e.target.value)} autoFocus />
        <button type="submit">Add</button>
      </form>
      {(error ?? live.error) !== undefined && <p role="alert" className="error">{error ?? (live.error as Error).message}</p>}
      {todos === undefined ? (
        live.error === undefined && <p>Loading</p>
      ) : todos.length === 0 ? (
        <p>Nothing to do.</p>
      ) : (
        <ul>
          {todos.map((t) => (
            <li key={t.id} className={t.done ? "done" : undefined}>
              <label>
                <input type="checkbox" checked={t.done} onChange={() => void run(() => api.toggle(t.id))} />
                <span>{t.text}</span>
              </label>
              <button type="button" onClick={() => void run(() => api.remove(t.id))} aria-label={`Remove ${t.text}`}>
                Remove
              </button>
            </li>
          ))}
        </ul>
      )}
      {todos && todos.length > 0 && <p className="count">{left} left</p>}
    </main>
  );
}
EOF
```

<!-- test: main -->
```bash
cat > web/src/main.tsx <<'EOF'
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import "./styles.css";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
EOF
```

<!-- test: styles -->
```bash
cat > web/src/styles.css <<'EOF'
:root {
  color-scheme: light dark;
  --bg: #fafaf7;
  --fg: #1d1d1b;
  --muted: #5f5f5a;
  --line: #d9d9d2;
  --accent: #0b6b57;
  --danger: #a3261f;
  font-family: system-ui, sans-serif;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #161614;
    --fg: #ecece6;
    --muted: #a2a29a;
    --line: #3a3a36;
    --accent: #4fc3a8;
    --danger: #ff8a80;
  }
}
body {
  margin: 0;
  background: var(--bg);
  color: var(--fg);
}
main {
  max-width: 34rem;
  margin: 0 auto;
  padding: 2rem 1rem;
}
h1 {
  display: flex;
  align-items: center;
  gap: 0.5rem;
  margin: 0;
  color: var(--accent);
}
.list-name,
.count {
  color: var(--muted);
}
form {
  display: grid;
  grid-template-columns: 1fr auto;
  gap: 0.5rem;
  margin: 1rem 0;
}
form label {
  grid-column: 1 / -1;
  font-size: 0.875rem;
  color: var(--muted);
}
input[type="text"],
input:not([type]) {
  padding: 0.5rem;
  border: 1px solid var(--line);
  border-radius: 0.25rem;
  background: transparent;
  color: inherit;
  font: inherit;
}
button {
  padding: 0.5rem 0.9rem;
  border: 1px solid var(--line);
  border-radius: 0.25rem;
  background: transparent;
  color: inherit;
  font: inherit;
  cursor: pointer;
}
button:focus-visible,
input:focus-visible {
  outline: 2px solid var(--accent);
  outline-offset: 2px;
}
ul {
  margin: 0;
  padding: 0;
  list-style: none;
}
li {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 1rem;
  padding: 0.5rem 0;
  border-bottom: 1px solid var(--line);
}
li label {
  display: flex;
  align-items: center;
  gap: 0.6rem;
}
li.done span {
  color: var(--muted);
  text-decoration: line-through;
}
.error {
  color: var(--danger);
}
EOF
```

The last file is for the type check only:

<!-- test: sdk-types -->
```bash
cat > web/src/sdk-types.d.ts <<'EOF'
// The SDK's contracts entry refers to its host bindings in types only (they
// are not bundled into the page). This brings their declarations into the
// type check.
import type {} from "@wasmkeep/sdk";
EOF
```

<!-- test: typecheck -->
```bash
npm run typecheck
```

## 6. Write the project file

<!-- test: project-file -->
```bash
cat > wasmkeep.toml <<'EOF'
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

[classes.room]
component = "big-room.wasm"

[classes.pusher]
component = "big-room.wasm"
writes = "batched"

[classes.edge]
component = "big-room.wasm"

[classes.relay]
component = "big-room.wasm"

[classes.directory]
component = "directory.wasm"

[dev]
port = 8080
EOF
```

- `access = "open"`: a browser can call the actor at `/actor/todos/<name>/`.
- `not-found = "spa"`: `/l/groceries` is not a file, so a browser gets
  `index.html` and React reads the path. A missing script still gets a 404.
- `immutable = ["assets/"]`: Vite puts a content hash in these names, so
  browsers can keep them for a year.
- The five other classes are the room's. They need no code from you.

**This app has no sign-in.** Anyone who knows a list's name can read and change
it. Do not use it for private data. [Your first app](../start/first-app.md)
shows a front that signs users in, and [ingress
limits](../reference/project-file.md#limitsname) slow down a client that
calls too often.

All keys: [project file](../reference/project-file.md), [static
assets](static-assets.md).

## 7. Run it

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

## 8. Start a bucket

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

## 9. Deploy it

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

## 10. Clean up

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
