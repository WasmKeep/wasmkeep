# Your first hour

You will install WasmKeep, write a small app, run it, change it and restart
it. Then you will run it on three nodes, kill the one that holds your data, see
the data come back, and restore a backup somewhere else. One binary and one app
from start to end, and nothing to clone.

You need Linux (x86_64 or aarch64, glibc 2.28 or newer) and `curl`, then:

- for an app in Rust, [rustup](https://rustup.rs) with Rust 1.97 or later, and a C
  linker, `cc`: `sudo apt install build-essential` on Debian and Ubuntu, `sudo dnf
  install gcc` on Fedora;
- for an app in TypeScript, [Node.js](https://nodejs.org/en/download) 22 or later: the
  one that Debian 13 and Ubuntu 24.04 install is older;
- for an app in Python (`--lang python`, not on this page), Python 3.10 or later, and on
  Debian and Ubuntu `sudo apt install python3-venv`;
- from step 6, [uv](https://docs.astral.sh/uv/) or `pip`, for a local bucket.

On macOS there is no binary yet: do steps 2 to 5 with [the toolchain
image](../deploy/toolchain.md#on-macos), or [build from
source](#building-from-source). On Windows, use Linux in WSL 2; we have not
tested it.

## 1. Install and verify

<!-- test: download -->
```bash
v=0.30.0
f=wasmkeep-$v-$(uname -m)-unknown-linux-gnu.tar.gz
for file in "$f" SHA256SUMS; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$file"
done
```

<!-- test: install -->
```bash
grep "  $f\$" SHA256SUMS | sha256sum -c - && tar xzf "$f"
mkdir -p ~/.local/bin && install -m 755 "${f%.tar.gz}/wasmkeep" ~/.local/bin/
export PATH="$HOME/.local/bin:$PATH"
wasmkeep --version
```

You should see `OK` after the file's name, then the version. The checksum finds
a damaged download. To check who built the file, [verify its
signature](../deploy/single-node.md#1-install-the-binary) too.

## 2. Make an app

In Rust:

<!-- test: new-rust -->
```bash
wasmkeep new hits --lang rust && cd hits
rustup target add wasm32-wasip2
```

Or in TypeScript:

<!-- test: new-typescript -->
```bash
wasmkeep new hits --lang typescript && cd hits
npm install
```

The app is `my-team/hits` (`wasmkeep.toml` says so). It has one class,
`counter`. A class is a program; each name you give it is an **actor**, with
its own SQLite database, that handles one request at a time.

## 3. Run it

<!-- test: dev -->
```bash
wasmkeep dev
```

It builds the app and serves it on port 8080. If a tool is missing or too old, it says
which, and what to type. The first build takes a minute or
so. Leave it running, and open a **second terminal** in the same directory (run
the `export PATH` line of step 1 there too, if it does not find `wasmkeep`):

<!-- test: try -->
```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
curl -X POST localhost:8080/actor/counter/alice   # 2
curl localhost:8080/actor/counter/bob             # 0, another actor
```

If port 8080 is taken, run `wasmkeep dev --listen 127.0.0.1:8090` and use that
port.

## 4. Change the handler

This counter counts requests. If an answer gets lost and the client asks again,
the same hit counts twice. Give each hit an id, and it counts once however often
it is sent. Replace the class; `wasmkeep dev` rebuilds it when the file is saved.
In Rust:

<!-- test: change-rust -->
```bash
cat > counter/src/lib.rs <<'END'
use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, SqlError, Value, params, storage};

struct Counter;

impl Actor for Counter {
    /// Runs before an actor's first request, once for each version of the code.
    fn on_init() -> Result<(), String> {
        storage::exec("CREATE TABLE IF NOT EXISTS hits (id TEXT PRIMARY KEY)", &[])
            .map(drop)
            .map_err(|e| e.to_string())
    }
}

/// How many hits, and their ids.
fn hits() -> Result<String, SqlError> {
    let rows = storage::query("SELECT id FROM hits ORDER BY rowid", &[])?;
    let ids: Vec<&str> = rows
        .values
        .iter()
        .filter_map(|row| row.first().and_then(Value::as_str))
        .collect();
    Ok(format!("{}: {}\n", ids.len(), ids.join(", ")))
}

impl http::Guest for Counter {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let answer = match request.method() {
            Method::Get => hits(),
            Method::Post => {
                let id = http::read_body(&request, 100)
                    .and_then(|body| String::from_utf8(body).ok())
                    .unwrap_or_default();
                if id.is_empty() {
                    return http::respond(out, 400, "text/plain", b"send an id\n");
                }
                // Durable: answered only once the write is safe. An id that is
                // already there changes nothing, so a retry is safe too.
                storage::exec_durable("INSERT OR IGNORE INTO hits (id) VALUES (?1)", &params![id])
                    .and_then(|_| hits())
            }
            _ => return http::respond(out, 405, "text/plain", b"use GET or POST\n"),
        };
        match answer {
            Ok(text) => http::respond(out, 200, "text/plain", text.as_bytes()),
            Err(e) => {
                eprintln!("storage: {e}");
                http::respond(out, 500, "text/plain", b"internal error\n");
            }
        }
    }
}

wasmkeep_sdk::export!(Counter);
END
```

In TypeScript:

<!-- test: change-typescript -->
```bash
cat > src/counter.ts <<'END'
import { defineActor, storage } from "@wasmkeep/sdk";

/** How many hits, and their ids. */
function hits(): string {
  const ids = storage.query("SELECT id FROM hits ORDER BY rowid").map((row) => row.id);
  return `${ids.length}: ${ids.join(", ")}\n`;
}

export default defineActor({
  // Runs before an actor's first request, once for each version of the code.
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS hits (id TEXT PRIMARY KEY)");
  },

  fetch(req) {
    if (req.method === "POST") {
      const id = req.text();
      if (!id || id.length > 100) return { status: 400, body: "send an id\n" };
      // Durable: answered only once the write is safe. An id that is already
      // there changes nothing, so a retry is safe too.
      storage.execDurable("INSERT OR IGNORE INTO hits (id) VALUES (?)", id);
    } else if (req.method !== "GET") {
      return { status: 405, body: "use GET or POST\n" };
    }
    return hits();
  },
});
END
```

The first terminal says `reloaded` when the new version runs. Then:

<!-- test: ids -->
```bash
curl -d hit-1 localhost:8080/actor/counter/alice   # 1: hit-1
curl -d hit-2 localhost:8080/actor/counter/alice   # 2: hit-1, hit-2
curl -d hit-2 localhost:8080/actor/counter/alice   # 2: hit-1, hit-2 (counted once)
```

The durable call (`exec_durable`, `execDurable`) is what lets the caller rely on
the answer. A plain `exec` does not wait, and the last ones can be lost when a
machine dies: [what saved means](../what-saved-means.md).

## 5. Restart it

Stop `wasmkeep dev` with Ctrl-C in the first terminal, start it again, and read
the actor from the second:

<!-- test: after-restart -->
```bash
curl localhost:8080/actor/counter/alice   # 2: hit-1, hit-2
```

The hits are in the actor's database, under `.wasmkeep/dev`. Stop `wasmkeep dev`
again: the rest uses the second terminal alone.

This is enough to put the app on [one server](../deploy/single-node.md). The
next steps are for an app that must outlive its server.

## 6. Run it on three nodes

A node is one `wasmkeep serve`. Nodes share a bucket, any store that speaks the
S3 API [well enough](../deploy/buckets.md). Here it is
[moto](https://github.com/getmoto/moto), a test server that keeps its buckets in
memory. With uv:

<!-- test: moto-uvx -->
```bash
mkdir -p .wasmkeep/cluster
uvx --from 'moto[server]==5.2.5' moto_server -p 9000 > .wasmkeep/cluster/moto.log 2>&1 &
echo $! > .wasmkeep/cluster/moto.pid
```

Or with pip, install it once (`pip install 'moto[server]==5.2.5'`), then:

<!-- test: moto-pip -->
```bash
mkdir -p .wasmkeep/cluster
moto_server -p 9000 > .wasmkeep/cluster/moto.log 2>&1 &
echo $! > .wasmkeep/cluster/moto.pid
```

Make three buckets (one for the cluster, two for step 8), say where they are,
and deploy the app to the first:

<!-- test: deploy -->
```bash
curl -fs --retry 60 --retry-delay 1 --retry-connrefused -o /dev/null localhost:9000/moto-api/
for bucket in hits hits-backup hits-restored; do
  curl -X PUT -H 'Content-Length: 0' localhost:9000/$bucket
done
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
wasmkeep deploy --bucket s3://hits
```

Start three nodes. Each has a name, a port for clients and a port for the other
nodes:

<!-- test: nodes -->
```bash
node() {  # node NAME PORT CLUSTER_PORT BUCKET
  wasmkeep serve --app my-team/hits --bucket "s3://$4" --node-id "$1" \
    --data-dir ".wasmkeep/cluster/$1" --listen "127.0.0.1:$2" --advertise "http://127.0.0.1:$2" \
    --cluster-listen "127.0.0.1:$3" --cluster-advertise "https://127.0.0.1:$3" \
    > ".wasmkeep/cluster/$1.log" 2>&1 &
  echo $! > ".wasmkeep/cluster/$1.pid"
}
node a 8081 7481 hits
node b 8082 7482 hits
node c 8083 7483 hits
for port in 8081 8082 8083; do
  curl -fs --retry 60 --retry-delay 1 --retry-connrefused localhost:$port/_wasmkeep/ready
done
```

You should see `ready` three times, after about 15 seconds: a node first checks
that no other one uses its name. If you do not, the reason is at the end of
`.wasmkeep/cluster/a.log`. The cluster starts empty: `wasmkeep dev` keeps its
own data.

Any node answers for any actor. `x-wasmkeep-node` names the one that runs it:

<!-- test: cluster-ids -->
```bash
curl -d hit-1 localhost:8081/actor/counter/alice      # 1: hit-1
curl -i -d hit-2 localhost:8082/actor/counter/alice   # x-wasmkeep-node: a, then 2: hit-1, hit-2
```

## 7. Kill the node that holds it

Kill node `a` with no warning, and send a hit through node `b` at once:

<!-- test: kill -->
```bash
kill -9 $(cat .wasmkeep/cluster/a.pid)
curl -i -d hit-3 localhost:8082/actor/counter/alice
```

```text
HTTP/1.1 503 Service Unavailable
x-wasmkeep-outcome: unknown
...

the actor's node did not answer; the request may have run
```

This is the interruption: no other node may run `alice` until it is certain that
`a` no longer does. Did `hit-3` count? Node `b` cannot know: `a` died with the
request. (If it was not sent yet, the answer ends with `retry` instead.) The id
settles it: send the same hit again until it is taken.

<!-- test: retry -->
```bash
time curl -fs --retry 60 --retry-delay 1 -d hit-3 localhost:8082/actor/counter/alice
```

```text
3: hit-1, hit-2, hit-3
```

It takes 15 to about 16 seconds after the node's last sign of life, then the time
to restore the database from the bucket. Both hits that were answered are there,
and `hit-3` counts once, however often `curl` sent it.

## 8. Back up, and restore somewhere else

The nodes keep running while a backup is made:

<!-- test: backup -->
```bash
wasmkeep backup create --app my-team/hits --bucket s3://hits --to s3://hits-backup
wasmkeep backup verify --from s3://hits-backup
```

Restore it into a bucket that has never seen this app, and start a node there:

<!-- test: restore -->
```bash
wasmkeep backup restore --from s3://hits-backup --app my-team/hits --bucket s3://hits-restored
node restored 8084 7484 hits-restored
curl -fs --retry 60 --retry-delay 1 --retry-connrefused localhost:8084/_wasmkeep/ready
curl localhost:8084/actor/counter/alice   # 3: hit-1, hit-2, hit-3
```

The backup holds the deployed code with the data, so the app runs at once. For
real, put it in another account: [back up and
restore](../deploy/backup-and-restore.md).

## 9. Clean up

<!-- test: cleanup -->
```bash
for name in b c restored moto; do kill $(cat .wasmkeep/cluster/$name.pid); done
wait
rm -rf .wasmkeep/cluster
```

moto kept the buckets in memory, so they are gone too.

## What just happened

- **One request at a time.** Requests to `alice` run one after another, so you
  write no locks. Requests to other actors run in parallel.
- **One owner.** Each actor runs on one node, and the others forward to it. The
  bucket says which, and holds every actor's data.
- **Idle actors leave memory.** After 30 s without a request an actor is put to
  sleep; its next request wakes it.
- **Limits.** The code runs in a sandbox: its own database, no files, no raw
  sockets, 50 ms of CPU per request by default.

## Next

- [Your first app](first-app.md): a page and an API in front of a class that
  clients cannot reach, with sign-in, secrets and a rollback.
- [From one node to three](one-node-to-three.md): the cluster again, slower: its
  status, a restart, a drain.
- [One server](../deploy/single-node.md) and [three
  nodes](../deploy/three-nodes.md): the same on real machines.
- [Going to production](going-to-production.md): the checklist.
- [Concepts](../concepts.md): alarms, WebSockets, calls between actors.
- [Languages](../languages.md): Python, Go, C and Zig have SDKs too.

## Starting a project with `wasmkeep new`

```bash
wasmkeep new DIR --lang rust|typescript|python|go [--front] [--app TENANT/APP]
```

It writes into `DIR` (created, or empty: anything else is refused) a class
`counter`, a `wasmkeep.toml`, a README, a `.gitignore` and an
`.env.local.example`.

- Without `--front`, the class is `open`: any client reaches it at
  `/actor/counter/<name>`. This page does that.
- With `--front`, the project also has a **front**, a page and an API at `/`
  that call the class. The class is then `internal`, and
  `/actor/counter/<name>` answers 403. The front is in the class's language.
- `--app` names the app. The default is the tenant `my-team` and the
  directory's name. Choose both before the first real deploy: nodes find the
  app by them.

The Python project builds in a `.venv` of its own. The Go one builds with TinyGo,
or with standard Go if you change a line or two of its `build.sh`.

The templates are in the binary, so it needs no network. The SDK is pinned to
the version of the `wasmkeep` that wrote the project: upgrade the two together.

### Building from source

You need `git` and rustup:

```bash
git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep
cargo build --release -p wasmkeep-cli
mkdir -p ~/.local/bin && install -m 755 target/release/wasmkeep ~/.local/bin/
```

A `wasmkeep` built from a clone pins the clone's version of the SDK. Until that
version is on crates.io and npm, build your project against the clone's SDK,
without editing the project (`<clone>` is its absolute path):

```toml
# .cargo/config.toml, in the project or any directory above it
[patch.crates-io]
wasmkeep-sdk = { path = "<clone>/crates/wasmkeep-sdk" }
```

For TypeScript, run `npm install <clone>/sdks/typescript` in place of
`npm install` (and first `npm ci` in the clone's `sdks/typescript`). For Python,
`.venv/bin/pip install <clone>/sdks/python` in place of `-r requirements.txt`. For
Go, `go work init . <clone>/sdks/go` in place of `go mod tidy`.

### Other ways to install

On Linux, x86_64 or aarch64 (glibc 2.28 or newer). The latest version, into `~/.local/bin`:

```bash
curl -fsSL https://wasmkeep.dev/install.sh | sh
```

It checks the download's checksum, and its signature if you have cosign
([the script](../../scripts/install.sh)). One fixed version, with the script of that release:

```bash
v=0.30.0
curl -fsSL "https://raw.githubusercontent.com/WasmKeep/wasmkeep/v$v/scripts/install.sh" | sh -s -- --version "$v"
```

The [server image](../../deploy/compose/README.md#the-image-on-its-own)
`ghcr.io/wasmkeep/wasmkeep:0.30.0` for linux/amd64 and linux/arm64 serves
apps. Use the [toolchain image](../deploy/toolchain.md) to build them.

### Try the counter without a compiler

To try an actor with no toolchain at all, a release carries the counter example
already built, in an archive with the ready classes that apps in every language use:

```bash
v=0.30.0
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/counter.wasm"
wasmkeep serve --actor counter=counter.wasm
```

It answers at `localhost:8080/actor/counter/<name>`, and keeps its data under
`.wasmkeep/data/`. The same counter comes in five other languages:
`counter-typescript.wasm`, `counter-python.wasm`, `counter-go.wasm` (TinyGo),
`counter-c.wasm` and `counter-zig.wasm`. The archive's README says what else is
in it, and `THIRD_PARTY_NOTICES-components.txt` there holds the notices of what is
compiled into them.
