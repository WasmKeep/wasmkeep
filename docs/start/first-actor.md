# Your first actor

Install WasmKeep, write a small app and run it. Then run it on three nodes, kill
the one that holds your data, and see the data come back. Steps 1 to 5 are
enough to start. All nine take about an hour.

You need Linux (x86_64 or aarch64, glibc 2.28 or newer), `curl`, and:

| For | Install |
| --- | --- |
| Rust | [rustup](https://rustup.rs) with Rust 1.97 or later, and a C linker: `sudo apt install build-essential` on Debian or Ubuntu, `sudo dnf install gcc` on Fedora |
| TypeScript | [Node.js](https://nodejs.org/en/download) 22 or later. Debian 13 and Ubuntu 24.04 install an older one |
| Python, not on this page | Python 3.10 or later, and `sudo apt install python3-venv` on Debian or Ubuntu |
| Steps 6 to 9 | [uv](https://docs.astral.sh/uv/) or `pip` |

**On macOS** there is no binary yet. Do steps 2 to 5 with [the toolchain
image](../deploy/toolchain.md#on-macos), or [build from
source](#building-from-source). **On Windows,** use Linux in WSL 2. We have not
tested it.

## 1. Install and verify

<!-- test: download -->
```bash
v=0.31.0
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

You should see `OK`, then the version. This finds a damaged download. To check
who built the file, [verify its
signature](../deploy/single-node.md#1-install-the-binary).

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

The app has one class, `counter`. A class is a program. Each name that you give
it is an **actor** with its own SQLite database.

## 3. Run it

<!-- test: dev -->
```bash
wasmkeep dev
```

The first build takes about a minute. If a tool is missing, it says which one.
Leave it running and open a **second terminal** in the same directory. If that
one does not find `wasmkeep`, run the `export PATH` line of step 1 again.

<!-- test: try -->
```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
curl -X POST localhost:8080/actor/counter/alice   # 2
curl localhost:8080/actor/counter/bob             # 0, another actor
```

If port 8080 is taken, run `wasmkeep dev --listen 127.0.0.1:8090` and use that
port.

## 4. Change the code

This counter has a problem. If an answer is lost and the client asks again, the
hit counts twice. Give each hit an ID, so that it counts once. In Rust:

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

Wait until the first terminal says `reloaded`. Then:

<!-- test: ids -->
```bash
curl -d hit-1 localhost:8080/actor/counter/alice   # 1: hit-1
curl -d hit-2 localhost:8080/actor/counter/alice   # 2: hit-1, hit-2
curl -d hit-2 localhost:8080/actor/counter/alice   # 2: hit-1, hit-2 (counted once)
```

The durable call (`exec_durable`, `execDurable`) answers only when the write is
safe. A plain `exec` is faster, but a crash can lose it. See [What saved
means](../build/what-saved-means.md).

## 5. Restart it

Stop `wasmkeep dev` with Ctrl-C in the first terminal and start it again. In the
second one:

<!-- test: after-restart -->
```bash
curl localhost:8080/actor/counter/alice   # 2: hit-1, hit-2
```

The data is in `.wasmkeep/dev`. Stop `wasmkeep dev` again. The rest uses the
second terminal only.

You can now put the app on [one server](../deploy/single-node.md). The next
steps are for an app that must survive the loss of a server.

## 6. Run it on three nodes

Nodes share a bucket. Here it is [moto](https://github.com/getmoto/moto), a test
server that keeps its buckets in memory. With uv:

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

Make three buckets, one for the cluster and two for step 8. Then deploy the app:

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

Start three nodes. Each has a port for clients and a port for the other nodes:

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

After about 15 seconds you see `ready` three times. If not, look at the end of
`.wasmkeep/cluster/a.log`. The cluster starts empty: `wasmkeep dev` keeps its
own data.

You can ask any node for any actor. `x-wasmkeep-node` names the one that runs
it:

<!-- test: cluster-ids -->
```bash
curl -d hit-1 localhost:8081/actor/counter/alice      # 1: hit-1
curl -i -d hit-2 localhost:8082/actor/counter/alice   # x-wasmkeep-node: a, then 2: hit-1, hit-2
```

## 7. Kill the node that holds it

Kill node `a`, and send a hit through node `b` at once:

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

Did `hit-3` count? Node `b` cannot know, because `a` died with the request. If
the request was not sent yet, the answer ends with `retry` instead. The ID makes
it safe to send again:

<!-- test: retry -->
```bash
time curl -fs --retry 60 --retry-delay 1 -d hit-3 localhost:8082/actor/counter/alice
```

```text
3: hit-1, hit-2, hit-3
```

It takes about 15 seconds, plus the time to restore the database from the
bucket. No other node may run `alice` until it is certain that `a` no longer
does. Both earlier hits are there, and `hit-3` counts once.

## 8. Back up, and restore somewhere else

The nodes keep running:

<!-- test: backup -->
```bash
wasmkeep backup create --app my-team/hits --bucket s3://hits --to s3://hits-backup
wasmkeep backup verify --from s3://hits-backup
```

Restore into an empty bucket, and start a node there:

<!-- test: restore -->
```bash
wasmkeep backup restore --from s3://hits-backup --app my-team/hits --bucket s3://hits-restored
node restored 8084 7484 hits-restored
curl -fs --retry 60 --retry-delay 1 --retry-connrefused localhost:8084/_wasmkeep/ready
curl localhost:8084/actor/counter/alice   # 3: hit-1, hit-2, hit-3
```

The backup has the code too, so the app runs at once. For a real app, keep the
backup in another account. See [Back up and
restore](../operate/backup-and-restore.md).

## 9. Clean up

<!-- test: cleanup -->
```bash
for name in b c restored moto; do kill $(cat .wasmkeep/cluster/$name.pid); done
wait
rm -rf .wasmkeep/cluster
```

moto kept the buckets in memory, so they are gone too.

## Next

- [Your first app](first-app.md): a page, an API and sign-in in front of your
  actors.
- [Concepts](../build/concepts.md): alarms, WebSockets, calls between actors.
- [Languages](../build/languages.md): Python, Go, C and Zig have SDKs too.
- [One server](../deploy/single-node.md) or [three
  nodes](../deploy/three-nodes.md), on real machines.
- [Try three nodes on your machine](../deploy/one-node-to-three.md): status, a
  restart and a drain.
- [Checklist for production](../deploy/going-to-production.md).

## Starting a project with `wasmkeep new`

```bash
wasmkeep new DIR --lang rust|typescript|python|go [--front] [--app TENANT/APP]
```

`DIR` must be new or empty. It gets a class `counter`, a `wasmkeep.toml`, a
README, a `.gitignore` and an `.env.local.example`. No network is needed.

- **Without `--front`,** any client can reach the class at
  `/actor/counter/<name>`.
- **With `--front`,** the project also has a page and an API at `/`, and only
  they can reach the class. Clients get a `403` at `/actor/counter/<name>`.
- **`--app`** names the app. The default is `my-team/` and the directory's name.
  Choose it before the first real deploy: nodes find the app by it.

Python builds in its own `.venv`. Go builds with TinyGo; for standard Go, change
a line or two of `build.sh`. The SDK has the same version as the `wasmkeep` that
wrote the project: upgrade the two together.

## Other ways to install

These need Linux too. The latest version, into `~/.local/bin`:

```bash
curl -fsSL https://wasmkeep.dev/install.sh | sh
```

[The script](../../scripts/install.sh) checks the checksum, and the signature if
you have cosign 3. For one fixed version:

```bash
v=0.31.0
curl -fsSL "https://raw.githubusercontent.com/WasmKeep/wasmkeep/v$v/scripts/install.sh" | sh -s -- --version "$v"
```

The [server image](../../deploy/compose/README.md#the-image-on-its-own)
`ghcr.io/wasmkeep/wasmkeep:0.31.0` (linux/amd64 and linux/arm64) serves apps.
The [toolchain image](../deploy/toolchain.md) builds them.

### Try the counter without a compiler

Each release has the counter already built:

```bash
v=0.31.0
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/counter.wasm"
wasmkeep serve --actor counter=counter.wasm
```

It answers at `localhost:8080/actor/counter/<name>`. Its data is in
`.wasmkeep/data/`. The archive also has `counter-typescript.wasm`,
`counter-python.wasm`, `counter-go.wasm` (TinyGo), `counter-c.wasm` and
`counter-zig.wasm`. Its README lists the rest, and
`THIRD_PARTY_NOTICES-components.txt` has the licences.

### Building from source

You need `git` and rustup:

```bash
git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep
cargo build --release -p wasmkeep-cli
mkdir -p ~/.local/bin && install -m 755 target/release/wasmkeep ~/.local/bin/
```

If the clone's version is not released yet, build your project with the clone's
SDK. `<clone>` is its absolute path.

- **Rust:** add this to `.cargo/config.toml`, in the project or a directory
  above it:

  ```toml
  [patch.crates-io]
  wasmkeep-sdk = { path = "<clone>/crates/wasmkeep-sdk" }
  ```

- **TypeScript:** run `npm ci` in the clone's `sdks/typescript`, then
  `npm install <clone>/sdks/typescript` in place of `npm install`.
- **Python:** `.venv/bin/pip install <clone>/sdks/python` in place of
  `-r requirements.txt`.
- **Go:** `go work init . <clone>/sdks/go` in place of `go mod tidy`.
