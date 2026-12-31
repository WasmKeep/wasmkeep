# Quickstart

Install WasmKeep, make an app and change it while it runs. It takes about five
minutes.

You need Linux, `curl`, and [Node.js](https://nodejs.org/en/download) 22 or
later for TypeScript, or [Rust](https://rustup.rs) for Rust. On macOS or
Windows, see [Install](install.md#macos-and-windows).

## 1. Install

<!-- test: install-script -->
```bash
curl -fsSL https://wasmkeep.dev/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
wasmkeep --version
```

This puts one file, `wasmkeep`, in `~/.local/bin`. It checks the download first.
[Install](install.md) has the other ways: by hand, in a container, from source.

## 2. Make an app

<!-- test: new-typescript -->
```bash
wasmkeep new hits --lang typescript && cd hits
npm install
```

<details>
<summary>In Rust</summary>

You need Rust 1.97 or later and a C linker: `sudo apt install build-essential`
on Debian or Ubuntu, `sudo dnf install gcc` on Fedora.

<!-- test: new-rust -->
```bash
wasmkeep new hits --lang rust && cd hits
rustup target add wasm32-wasip2
```

</details>

`wasmkeep new` also writes Python and Go. C and Zig have an SDK too: see
[Languages](../build/languages.md).

## 3. Run it

<!-- test: dev -->
```bash
wasmkeep dev
```

Leave it running. In a second terminal:

<!-- test: try -->
```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
curl -X POST localhost:8080/actor/counter/alice   # 2
curl localhost:8080/actor/counter/bob             # 0, another actor
```

The address has two parts. `counter` is the **class**: the program in your
project. `alice` and `bob` are **actors**: each name has its own copy and its
own SQLite database. The first request to a name creates it.

If port 8080 is taken, run `wasmkeep dev --listen 127.0.0.1:8090` and use that
port.

## 4. Change it

This counter has a problem. If an answer is lost and the client asks again, the
hit counts twice. Give each hit an ID, so that it counts once. Stay in the
second terminal, in the directory `hits`:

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

<details>
<summary>In Rust</summary>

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

</details>

The first terminal says `reloaded`. Now send the same hit twice:

<!-- test: ids -->
```bash
curl -d hit-1 localhost:8080/actor/counter/alice   # 1: hit-1
curl -d hit-2 localhost:8080/actor/counter/alice   # 2: hit-1, hit-2
curl -d hit-2 localhost:8080/actor/counter/alice   # 2: hit-1, hit-2 (counted once)
```

The durable call (`execDurable`, or `exec_durable` in Rust) answers only when
the write is safe. A plain `exec` is faster, but a crash can lose it. [What saved
means](../build/what-saved-means.md) tells you which one to use.

## 5. Restart it

Stop `wasmkeep dev` with Ctrl-C, and start it again. The data is still there:

<!-- test: after-restart -->
```bash
curl localhost:8080/actor/counter/alice   # 2: hit-1, hit-2
```

On your machine it is in `.wasmkeep/dev`.

## Next

| I want to | Read |
| --- | --- |
| See it survive a dead server | [Kill a node, keep the data](kill-a-node.md) |
| Build a page, an API and sign-in | [Your first app](first-app.md) |
| Put it on a server | [One server](../deploy/single-node.md) |
| Know what an actor can do | [Concepts](../build/concepts.md) |
| Start from something closer to my app | [Examples](../../examples/README.md) |

## What `wasmkeep new` can make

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
