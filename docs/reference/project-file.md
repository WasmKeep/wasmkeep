# The project file

`wasmkeep.toml` describes your app: its code, who may reach it, and its
settings. `wasmkeep dev`, `wasmkeep deploy` and `wasmkeep serve --project` read
it.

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
watch = ["todos/src"]

[dev]
port = 8080
```

```bash
wasmkeep dev                                   # build, run, rebuild on change
wasmkeep deploy --bucket s3://my-bucket/prod   # build, show what changes, deploy
```

More examples: [`todo-front`](../../examples/todo-front) in Rust,
[`ts-todo-front`](../../examples/ts-todo-front),
[`py-todo-front`](../../examples/py-todo-front),
[`go-todo-front`](../../examples/go-todo-front).

**Building runs the commands in the file, as you.** Run `wasmkeep dev` or
`deploy` only on a file that you trust.

## Where the file is

- `dev` and `deploy` read `./wasmkeep.toml`, in the current directory only. Use
  `--project PATH` for another file or directory, and `--no-project` to ignore
  the file. `serve` reads it only with `--project`.
- Paths in the file start from the file's directory. Builds run there.
- An unknown key or a wrong type is an error, with its line and column.
- No key holds a secret, a value or the bucket. So one file serves staging and
  production. [Secrets](../deploy/deploying.md#secrets-in-the-bucket) go in the
  bucket, and local values in `.env.local`.

## Keys

| Table | What it describes |
| --- | --- |
| [`[app]`](#app) | The app's name. Required |
| [`[front]`, `[classes.NAME]`](#front-and-classesname) | The code. At least one of them, or `[assets]` |
| [`[jobs.NAME]`](#jobsname) | Calls on a schedule |
| [`[limits.NAME]`](#limitsname) | Rate limits for requests |
| [`[connections.NAME]`](#connectionsname) | Outside databases and services |
| [`[assets]`](#assets) | Static files |
| [`[dev]`](#dev) | Settings of `wasmkeep dev` |

### `[app]`

| Key | Default | What it does |
| --- | --- | --- |
| `tenant`, `name` | Required | The app is `tenant/name`. Each matches `[a-z][a-z0-9-]{0,63}` |
| `encrypt` | `false` | `true` encrypts the app's data and files in the bucket, from its first deploy. **This is for good**: removing the line changes nothing. The first deploy needs `--secrets-key` and `--key-is-backed-up`. An app that exists already is refused, unless it is encrypted. [Read this first](../deploy/encrypting-an-app.md) |

### `[front]` and `[classes.NAME]`

The [front](../build/concepts.md#the-front) answers what `/actor/`,
`/_wasmkeep/` and the static files do not. There is one at most. Each class is a
kind of actor. Its name matches `[a-z][a-z0-9-]{0,63}`.

Both take these keys:

| Key | Default | What it does |
| --- | --- | --- |
| `component` | Required | The `.wasm` file |
| `build` | None | A shell command that runs before `component` is read |
| `watch` | None | Sources. `wasmkeep dev` runs `build` again when one changes. Do not list what the build writes |
| `config` | None | A file of `NAME=value` lines, 1 MiB at most. No build can create it: it must be there first. **Stored in the clear: never put secrets in it** |
| `requires` | None | Names that must have a value. Without one, the class or front answers `503` |

Only classes take these:

| Key | Default | What it does |
| --- | --- | --- |
| `access` | `internal` | Who may reach the class from outside. `internal`: nobody. `existing`: only actors that exist. `existing:NAME,...`: these names too. `open`: everybody, and a new name creates an actor |
| `expire-after-idle` | Never | **Deletes** an actor that nobody used for this long: `"36h"`, `"7d"`. One unit: `s`, `m`, `h` or `d`. At least `"1h"`. Clusters only. See [idle expiry](../operate/cluster-operations.md#idle-expiry) for what never expires |
| `writes` | `"strict"` | How writes are saved: `"strict"`, `"batched"`, `"peer-held"` or `"gated"` (a preview). [Read what each one can lose](../build/what-saved-means.md) |
| `apart-from` | See right | Another class of the file. An actor and the one with the same name in that class run on different nodes when possible. A class named `pusher` is kept apart from `room` without this key. `false` turns that off |
| `spread` | See right | `true` spreads the class's actors over the nodes by name. A class named `edge`, beside `room` and `pusher`, is spread without this key. `false` turns that off |

- A class can have `apart-from` or `spread = true`, not both. It is in one pair
  at most. See [live rooms](../build/live-rooms.md).
- `peer-held` and `gated` need support on every live node. If it is missing,
  the deploy is refused and says what to do.

### `[jobs.NAME]`

Calls an actor on a schedule. [Scheduled jobs](../build/scheduled-jobs.md) has the
handler and the commands. `wasmkeep dev` does not run jobs.

```toml
[jobs.digest]
cron = "15 8 * * MON-FRI"
timezone = "Europe/Paris"
actor = "worker/digest"
path = "/"
attempts = 12
timeout_seconds = 25
```

| Key | Default | What it does |
| --- | --- | --- |
| `cron` | Required | When to run, in five fields. See below |
| `actor` | Required | `CLASS/NAME`. The class must be `internal`. A front cannot be the target |
| `path` | Required | Where the `POST` goes. It starts with one `/`, can have a query, and has no space or `#`. At most 1,024 bytes |
| `timezone` | `UTC` | An IANA name such as `Asia/Tokyo`. The deploy reads it from `/usr/share/zoneinfo` on your machine |
| `attempts` | `12` | How often to try, the first time included: 1 to 100 |
| `timeout_seconds` | `25` | Time for one try: 1 to 25 |

An app has at most 256 jobs. Every live node must
[support jobs](../operate/upgrading.md). The deploy shows the next three times of
each job before it builds.

| Cron field | Values |
| --- | --- |
| Minute | 0 to 59 |
| Hour | 0 to 23 |
| Day of the month | 1 to 31 |
| Month | 1 to 12, or `JAN` to `DEC` |
| Day of the week | 0 to 7, or `SUN` to `SAT`. Sunday is 0 or 7 |

- `*` is every value, `,` a list, `-` a range, `/` a step.
  `0,30 8-16/2 * * MON-FRI` runs on weekdays at 08:00, 08:30, 10:00, 10:30 and so
  on until 16:30.
- **If you set both days, either one is enough**, as in cron. `0 9 1 * MON` runs on
  every Monday and on the first of each month.
- **When the clocks change**, a time that does not exist is skipped. A time that
  comes twice runs once, at the first one. Only with `*` as the hour does it run
  both times, as in `*/5 * * * *`.

### `[limits.NAME]`

Limits how many requests one client can send. `wasmkeep dev` applies it too.

```toml
[limits.signin]
match = "POST /signin"
key = "ip"
rate = "4/s"
burst = 8

[limits.api]
match = "/api/*"
key = "header"
header = "x-client-id"
rate = "90/m"
burst = 15
```

| Key | What it does |
| --- | --- |
| `match` | A path, with an optional method in front. `/api/*` covers `/api/` and below, not `/api`. At most 1,024 bytes. `GET` covers `HEAD` too |
| `key` | `ip`: one count for each client address. `header`: one for each value of a header |
| `header` | The header's name in lowercase, 128 bytes at most. Only with `key = "header"`. Not `host`, `forwarded`, `x-forwarded-for`, `x-wasmkeep-*` or one of the connection, such as `upgrade` |
| `rate` | Requests per `/s`, `/m` or `/h`: 1 to 1,000,000 |
| `burst` | How many can come at once: 1 to 1,000,000 |

| The client gets | When |
| --- | --- |
| `429` with `Retry-After` in seconds | It is over the limit |
| `400` | The header is missing, sent twice, or not 1 to 256 printable characters |

- **Each node counts for itself**, and starts again after a restart. Three nodes
  can let three times the rate through.
- A request must pass every rule that matches it. An app has at most 32 rules.
- **Behind a proxy, all clients have the proxy's address.** Use a header that the
  proxy sets, let the proxy remove it from incoming requests, and let nobody reach
  the node directly. A header from a client is not proof of who it is.
- `/actor/` requests, WebSocket upgrades and file links count. WebSocket messages
  and calls between actors do not.
- An IPv6 client is its 64-bit network.
- Paths are compared with upper and lower case. Extra slashes, `.` and `..` do not
  get around a rule. `/a%2Fb` and `/a/b` are different.
- A node remembers 4,096 clients for an app, and less when it serves many apps. An
  attacker with more addresses can get around the limit. It is a protection, not a
  quota.

[ADR 0036](../adr/0036-per-node-ingress-rate-limits.md) has the exact rules.

### `[connections.NAME]`

A named outside service. The URL is a secret and is never here:
[how connections work](../connect/connections.md). At most 8, each named
`[a-z][a-z0-9_]{0,31}`.

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]
pool = 5
```

| Key | For | Default | What it does |
| --- | --- | --- | --- |
| `kind` | All | Required | `postgres`, `mysql`, `redis`, `nats` or `s3` |
| `classes` | All | Required | Who may use it. `_front` is the front |
| `pool` | All | `5`, or `pool-total` | Connections per node. A node opens at most 32 |
| `pool-total` | All | None | Connections for [the whole cluster](../connect/connections.md#a-limit-for-the-whole-cluster-pool-total), 1 to 4096 |
| `allow-connection` | All | What the node allows | [The only addresses](../connect/connections.md#limit-one-connection-to-some-addresses) it may reach, 16 at most |
| `max-rows` | All | `10000` | Rows in an answer. You can only lower it. In S3, keys in a page: 1,000 at most |
| `max-bytes` | All | `8388608`, S3 `16777216` | Bytes in an answer. You can only lower it |
| `read-only` | `postgres`, `mysql` | `false` | [Reads only](../connect/postgres.md#a-read-only-connection) |
| `pooler` | `postgres` | None | `"transaction"`: [through PgBouncer](../connect/postgres.md#through-pgbouncer) |
| `transaction-timeout-ms` | `postgres` | `5000` | The longest [transaction](../connect/postgres.md#transactions-with-code-between-statements), 1 to 10,000 |
| `mode` | `redis` | None | `"cluster"` or `"sentinel"`: [several servers](../connect/redis.md#several-servers) |
| `master` | `redis` | None | Required with `"sentinel"`: the primary's name, 1 to 64 letters, digits, `.`, `_` or `-` |
| `conditional-writes` | `s3` | `false` | Allows [conditional writes](../connect/s3.md#conditional-writes). Test your provider first |
| `signed-size` | `s3` | `false` | Allows [upload links](../connect/s3.md#links). Test your provider first |

### `[assets]`

Static files that the nodes serve. An app can have only these.
[Static assets](../build/static-assets.md) has the rules and limits.

```toml
[assets]
dir = "build"
html-extension = true

[[assets.headers]]
path = "/"
set = { "Cache-Control" = "public, max-age=600" }

[[assets.redirects]]
from = "/old"
to = "/about"
```

| Key | Default | What it does |
| --- | --- | --- |
| `dir` | Required | The directory of files |
| `build` | None | A shell command that runs first, before the other builds |
| `watch` | None | Sources. `wasmkeep dev` runs `build` again when one changes |
| `not-found` | `front` | When no file matches: `front`, `spa` (needs `index.html`) or `404` |
| `front-first` | None | A list of prefixes, each ending in `/`. The front answers them even if a file matches |
| `immutable` | None | A list of prefixes, each ending in `/`. Browsers keep these files for a year. Only for names that change with the content |
| `html-extension` | `true` | `/about` finds `about.html` |
| `headers` | None | `path` is a prefix ending in `/`. `set` has the headers. A later rule wins |
| `redirects` | None | `from` and `to` are a path, or a prefix ending in `/*`. `to` can be an HTTPS address. `status` is 301, 302, 307 or 308 (default) |

### `[dev]`

Only `wasmkeep dev` reads it.

| Key | Default | What it does |
| --- | --- | --- |
| `port` | `8080` | The port on `127.0.0.1`. `--listen` wins |
| `data-dir` | `.wasmkeep/dev` | Where the data is. `--data-dir` wins |
| `env` | `.env.local`, if it exists | Local values, `NAME=value`, for the front and every class |
| `connections` | None | URLs of the connections, `NAME=URL`. It must be private: `chmod 600` |

**Keep both files out of version control.** They are never deployed: a deploy is
refused if one is a `config` file or is inside the `[assets]` directory, under any
name. This works only for files that the project file names. With
`deploy --assets DIR` and no project file, nothing protects them.

## What a deploy does with the file

```bash
wasmkeep deploy --bucket s3://my-bucket/prod
```

It runs the builds, shows what changes, then uploads and switches:

```
acme/todo from wasmkeep.toml, before switching:
  front: changed
  class rooms: removed (it was internal)
  access todos: open -> internal
  config todos: MODE removed
  class rooms is not in wasmkeep.toml: it is removed; its actors' state stays in the bucket
acme/todo: version 3c2f0a9e41d5b7a0 is current (deploy 7)
```

- **The file replaces everything.** What is not in it is removed: a class, the
  front, the assets, a limit, a setting. A removed class keeps its data in the
  bucket. If you add the class again, it finds its data.
- **`--no-build`** uses the components that are there. With **`--confined`** too, for
  [files built elsewhere](../deploy/from-github.md), paths must stay inside the
  directory, and links are not followed.
- **Builds do not see** `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
  `AWS_SESSION_TOKEN`. If a build needs a bucket, give it a profile or a file.
- **Flags that change the app are refused** beside a file: `--actor`, `--access`,
  `--config`, `--requires`, `--expire-after-idle`, `--writes`, `--front`, `--no-front`,
  `--front-config`, `--front-requires`, `--assets`, `--no-assets`, `--assets-not-found`,
  `--assets-front-first` and `--assets-immutable`. Use `--no-project` to deploy with
  flags only. A class added this way is `open` unless you say otherwise. `--app` is
  allowed if it names the same app.
- **`--rollback`** goes back to the version before, as the bucket has it. It reads
  only `[app]`, and the file must be valid TOML. Without a valid file, use
  `wasmkeep deploy --no-project --bucket s3://my-bucket/prod --app TENANT/APP --rollback`.
  If it would open a class to more people, it needs `--allow-reopen`.
- **After a restore, a held [sharded map](../operate/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)
  stays held.** A deploy that drops it from `WASMKEEP_SHARD_HOLD` in `config` is refused,
  unless you pass `--lift-hold CLASS/MAP` or `--lift-hold CLASS`.

[Deploying](../deploy/deploying.md) has the rest.

## What `wasmkeep dev` does with the file

It runs the builds, then serves the app on `127.0.0.1:8080` with the same access
rules as a deployed app. An `internal` class answers `403` there too.

- It builds again when a `watch` path changes, and reloads the whole app.
- If a build fails, the version before keeps running.
- **Restart it** after a change to `wasmkeep.toml` or `.env.local`.
- It runs one node, so `apart-from`, `spread` and `peer-held` change nothing.
- To run crates without the file: `wasmkeep dev --no-project CRATE...`

`wasmkeep serve --project .` runs the app on
[one server](../deploy/single-node.md#project-file-settings-without-a-bucket), without a bucket. It
does not build.
