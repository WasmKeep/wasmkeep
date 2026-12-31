# Your first app

Run a todo app with sign-in, then deploy it, change it and roll it back. It has
two parts:

- a **front**: a page and an API that sign users in;
- a class **`todos`**: one actor for each user, which clients cannot reach.

Do [Your first actor](first-actor.md) first. To start your own app of this
shape, run `wasmkeep new todo --lang rust --front`.

The commands assume Linux and one terminal. What you start runs in its
background.

## 1. Get the code

You need [`wasmkeep`](first-actor.md#1-install-and-verify),
[rustup](https://rustup.rs) with the `wasm32-wasip2` target, a C linker (`cc`),
`curl`, `openssl`, and [uv](https://docs.astral.sh/uv/) or `pip`.

<!-- test: clone -->
```bash
wasmkeep --version
git clone --depth 1 --branch v0.31.0 https://github.com/wasmkeep/wasmkeep && cd wasmkeep
```

The tag must be the version that `wasmkeep` prints.

## 2. Copy the example

<!-- test: copy -->
```bash
mkdir -p .wasmkeep
cp -r examples/todo-front .wasmkeep/todo
cd .wasmkeep/todo
```

Every command below runs in this copy. Git ignores `.wasmkeep/`, so your tokens
and keys are never committed.

| Path | What it is |
| --- | --- |
| `front/` | The page and the API |
| `todos/` | The class: one actor for each user, with a list in SQLite |
| `wasmkeep.toml` | The project file: the parts, and how to build them |

## 3. Read the project file

`wasmkeep dev` runs what this file says, and `wasmkeep deploy` deploys it:

```toml
[app]
tenant = "acme"
name = "todo"

[front]
component = "front/target/wasm32-wasip2/release/todo_front.wasm"
build = "cd front && cargo build --release --target wasm32-wasip2"
requires = ["TOKENS"]
watch = ["front/src", "front/Cargo.toml"]

[classes.todos]
component = "todos/target/wasm32-wasip2/release/todo_todos.wasm"
build = "cd todos && cargo build --release --target wasm32-wasip2"
watch = ["todos/src", "todos/Cargo.toml"]

[dev]
port = 8080
```

- `requires`: the front does not run until `TOKENS` has a value. Until then
  visitors get a `503`.
- `watch`: `dev` builds again when one of these changes.
- `todos` has no `access` line, so it is `internal`: only the app can reach it.

The file has no secrets and no bucket name. [The project
file](../reference/project-file.md) has every key.

## 4. Run it on your machine

`TOKENS` is a list of `user:token` pairs. A token has at least 32 characters.
Make one for `alice`:

<!-- test: env-local -->
```bash
printf 'TOKENS=alice:%s\n' "$(openssl rand -hex 32)" > .env.local
chmod 600 .env.local
```

`dev` reads `.env.local`, and refuses it if other users can open it. Start it:

<!-- test: dev -->
```bash
wasmkeep dev > dev.log 2>&1 &
echo $! > dev.pid
until curl -sf -o /dev/null localhost:8080/; do sleep 1; done
```

The first build takes a while. Then `dev.log` says:

```text
... running the project file app=acme/todo file=wasmkeep.toml
... serving the front at http://127.0.0.1:8080/
... serving todos at http://127.0.0.1:8080/actor/todos/<name>/ (access internal)
```

Open <http://localhost:8080/> and sign in with the token after `alice:` in
`.env.local`. Or ask for the page:

<!-- test: page -->
```bash
curl -s localhost:8080/ | grep '<h1>'
```

```text
<h1>Todos</h1>
```

If you save a change with an error, the last good version keeps running.

## 5. Use the API

Without a token, it refuses you:

<!-- test: no-token -->
```bash
curl -i localhost:8080/api/todos
```

```text
HTTP/1.1 401 Unauthorized
content-type: text/plain
www-authenticate: Bearer
...

sign in with Authorization: Bearer <token>
```

With alice's token, add an item and read the list:

<!-- test: with-token -->
```bash
token=$(cut -d : -f 2 .env.local)
curl -s -w '%{http_code}\n' -H "Authorization: Bearer $token" -d 'buy milk' localhost:8080/api/todos
curl -s -w '%{http_code}\n' -H "Authorization: Bearer $token" localhost:8080/api/todos
```

```text
{"id":1}
201
[{"id":1,"text":"buy milk"}]
200
```

The front found `alice` from the token and called her actor. In
`front/src/lib.rs`:

```rust
match actors::call(&format!("{CLASS}/{user}"), &call) {
```

`user` comes from `TOKENS`, never from the URL. Each new name creates an actor,
so call only names that you have checked.

## 6. The actor is internal

Try to reach alice's actor directly:

<!-- test: actor-outside -->
```bash
curl -i localhost:8080/actor/todos/alice
```

```text
HTTP/1.1 403 Forbidden
content-type: text/plain; charset=utf-8
...

not reachable from outside
```

The node refused it before the actor ran. The actor checks too, in case someone
opens the class one day. In `todos/src/lib.rs`:

```rust
if caller(&request) != Caller::Front {
    http::respond(out, 403, "text/plain", b"forbidden\n");
    return;
}
```

A client cannot fake `caller()`.

Stop `dev`:

<!-- test: stop-dev -->
```bash
kill $(cat dev.pid)
wait $(cat dev.pid)
```

The list stays in `.wasmkeep/dev`.

## 7. Start a bucket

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

## 8. Deploy it

The front's secret will be in the bucket, sealed with a key that only the nodes
have. **If you lose this key, you lose the secrets.** Make it:

<!-- test: key -->
```bash
wasmkeep secrets new-key --out secrets.key
```

Then deploy:

<!-- test: deploy -->
```bash
wasmkeep deploy --bucket s3://demo
```

`deploy` builds both parts, shows what changes, then switches. Your version ID
differs:

```text
acme/todo from wasmkeep.toml, before switching:
  front: added
  class todos: added (internal)
  requires _front: TOKENS now required
acme/todo: version b12d4cbcc397044d is current (deploy 1)
```

## 9. Start a node

It serves the last deploy of the app, and follows each new one:

<!-- test: serve -->
```bash
wasmkeep serve --app acme/todo --bucket s3://demo --secrets-key secrets.key \
  --data-dir node > node.log 2>&1 &
echo $! > node.pid
until curl -sf -o /dev/null localhost:8080/_wasmkeep/ready; do sleep 1; done
```

Ask for the API:

<!-- test: front-503 -->
```bash
curl -i localhost:8080/api/todos
```

```text
HTTP/1.1 503 Service Unavailable
retry-after: 1
...

this node cannot serve the app now; retry
```

`TOKENS` is not set: only `dev` reads `.env.local`. The node says why in its
log, never to the client:

<!-- test: front-log -->
```bash
grep -c 'required values are not set' node.log
```

```text
1
```

## 10. Give the front its secret

Make a new token for the deployed app:

<!-- test: secret -->
```bash
(umask 077; printf 'alice:%s\n' "$(openssl rand -hex 32)" > tokens.txt)
wasmkeep secrets set --app acme/todo --bucket s3://demo --key secrets.key --front TOKENS < tokens.txt
```

```text
Set 1 secret(s) for acme/todo: seq 1.
```

Nodes look for new secrets every 3 seconds, so there is no restart. For a class,
use `--class NAME` in place of `--front`. Use the API with the new token:

<!-- test: use-node -->
```bash
until [ "$(curl -s -o /dev/null -w '%{http_code}' localhost:8080/)" = 200 ]; do sleep 1; done
token=$(cut -d : -f 2 tokens.txt)
curl -s -w '%{http_code}\n' -H "Authorization: Bearer $token" -d 'ship it' localhost:8080/api/todos
curl -s -w '%{http_code}\n' localhost:8080/actor/todos/alice
```

```text
{"id":1}
201
not reachable from outside
403
```

The ID is `1` again: the node has its own data, not that of `dev`.

## 11. Change the front and deploy again

<!-- test: change -->
```bash
sed -i 's|<h1>Todos</h1>|<h1>Our todos</h1>|' front/src/page.html
wasmkeep deploy --bucket s3://demo
```

```text
acme/todo from wasmkeep.toml, before switching:
  front: changed
acme/todo: version 22efbe932f640932 is current (deploy 2)
```

The node switches in a few seconds:

<!-- test: after-change -->
```bash
until curl -s localhost:8080/ | grep -q 'Our todos'; do sleep 1; done
curl -s localhost:8080/ | grep '<h1>'
curl -s -H "Authorization: Bearer $token" localhost:8080/api/todos
```

```text
<h1>Our todos</h1>
[{"id":1,"text":"ship it"}]
```

A deploy replaces the code. Each actor keeps its data. If the build gives the
same files, the version stays:

<!-- test: no-op -->
```bash
wasmkeep deploy --bucket s3://demo
```

```text
acme/todo: nothing changed: version 22efbe932f640932 is already current (deploy 2)
```

## 12. Roll back

<!-- test: rollback -->
```bash
wasmkeep deploy --bucket s3://demo --rollback
```

```text
rolling back acme/todo to b12d4cbcc397044d:
  front: changed
note: wasmkeep.toml may now describe another version than the one rolled back to; the next deploy from it deploys the file again
rolled back acme/todo: 22efbe932f640932 -> b12d4cbcc397044d (deploy 3), as version 5d0c1f7a92e846b3
```

The old page is back. The front, the classes and their rules go back together.
The actors' data stays.

<!-- test: after-rollback -->
```bash
until curl -s localhost:8080/ | grep -q '<h1>Todos</h1>'; do sleep 1; done
curl -s localhost:8080/ | grep '<h1>'
```

```text
<h1>Todos</h1>
```

Your file still has `Our todos`, so the next deploy brings it back. To keep the
rollback, undo the change in the file too.

## 13. The same front in Python

This part is optional. The front and the actors can be in different languages.
You need Python 3.10 or later and
[componentize-py](https://github.com/bytecodealliance/componentize-py):

```bash
pip install componentize-py==0.25.1
```

Copy a front in Python and name it in `wasmkeep.toml`. It has the same API, and
no page:

<!-- test: python -->
```bash
cp ../../examples/py-todo-front/app.py front.py
sed -i -e '/^\[front\]/,/^watch/ {
  s|^component = .*|component = "front.wasm"|
  s|^build = .*|build = "PYTHONPATH=../../sdks/python python3 -m wasmkeep build front --world front -o front.wasm"|
  s|^watch = .*|watch = ["front.py"]|
}' wasmkeep.toml
sed -n '/^\[front\]/,/^watch/p' wasmkeep.toml | grep -v '^#'
```

```toml
[front]
component = "front.wasm"
build = "PYTHONPATH=../../sdks/python python3 -m wasmkeep build front --world front -o front.wasm"
requires = ["TOKENS"]
watch = ["front.py"]
```

`PYTHONPATH` takes the SDK from the clone. In your own project, use
`pip install wasmkeep`. The front calls the actor in the same way:

```python
r = actors.call(f"{CLASS}/{user}", method=req.method, path=rest or "/", headers=headers, body=body)
```

Deploy it, and ask for the list:

<!-- test: python-deploy -->
```bash
wasmkeep deploy --bucket s3://demo
until curl -s localhost:8080/ | grep -q 'in Python'; do sleep 1; done
curl -s -H "Authorization: Bearer $token" localhost:8080/api/todos
```

```text
acme/todo from wasmkeep.toml, before switching:
  front: changed
acme/todo: version 7d3a90b1c4e2f658 is current (deploy 4)
[{"id":1,"text":"ship it"}]
```

The list and the secret stayed. [Which language for a
front](../build/languages.md#which-language-for-a-front) compares them.

## 14. Clean up

<!-- test: cleanup -->
```bash
kill $(cat node.pid) $(cat moto.pid)
wait
cd ../..
rm -rf .wasmkeep/todo
```

moto kept the bucket in memory, so it is gone too.

## Next

- [The front](../build/concepts.md#the-front): what it can do, and its limits.
- [Deploying a new version](../deploy/deploying.md):
  [secrets](../deploy/deploying.md#secrets-in-the-bucket) and rollbacks in
  depth.
- [What to copy from this example](../../examples/todo-front/README.md), and
  what not to.
- [Try three nodes on your machine](../deploy/one-node-to-three.md).

Write a front of your own:

| Language | Guide | Example |
| --- | --- | --- |
| Rust | [README](../../crates/wasmkeep-sdk/README.md#writing-a-front) | [`todo-front`](../../examples/todo-front) |
| TypeScript | [README](../../sdks/typescript/README.md#writing-a-front) | [`ts-todo-front`](../../examples/ts-todo-front) |
| Python | [README](../../sdks/python/README.md#writing-a-front) | [`py-todo-front`](../../examples/py-todo-front) |
| Go | [README](../../sdks/go/README.md#writing-a-front) | [`go-todo-front`](../../examples/go-todo-front) |
