# The project file

`wasmkeep.toml` describes an app: its front, its classes, who may reach
each class, their configuration files and required names, and how each
part is built. `wasmkeep deploy` deploys exactly what it says,
`wasmkeep serve --project` serves it on one node without a bucket,
and `wasmkeep dev` runs it locally the way a node runs the deployed version.
The decision and its reasons are in
[ADR 0026](adr/0026-the-project-file.md).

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
wasmkeep dev                                   # build, serve, rebuild on change
wasmkeep deploy --bucket s3://my-bucket/prod   # build, print the plan, switch
```

[`examples/todo-front`](../examples/todo-front),
[`examples/ts-todo-front`](../examples/ts-todo-front),
[`examples/py-todo-front`](../examples/py-todo-front)
and [`examples/go-todo-front`](../examples/go-todo-front) each have one.

## Where it is read from

`./wasmkeep.toml`, in the current directory only (parent directories are
not searched), or the file `--project PATH` names (a file, or a directory
holding `wasmkeep.toml`). `--no-project` ignores `./wasmkeep.toml`.

Relative paths in the file are relative to the file's directory, and
builds run there, wherever the command is run from. Paths may leave that
directory (`../shared/...`). They are read on the machine that runs the
command; what reaches the bucket is named by class, never by path.

For a [prebuilt project](deploy/from-github.md), use
`wasmkeep deploy --confined --no-build` on Unix. Paths in the file must
be relative and contain no `..`. The command follows no symbolic links
to the project file or any of its files, including assets.

## Keys

Every key below is the whole list: an unknown key or table, or a value
of the wrong type, is an error naming the file, line, column and key.

### `[app]` (required)

| Key | | |
| --- | --- | --- |
| `tenant` | required | `[a-z][a-z0-9-]{0,63}` |
| `name` | required | `[a-z][a-z0-9-]{0,63}` |
| `encrypt` | `false` | `true`: the app is encrypted in the bucket from its first deploy on, state and files, as `deploy --encrypt`. The first deploy then needs `--secrets-key` and `--key-is-backed-up`; the key is never in this file. For good: taking the line out changes nothing. Refused for an app that is there already and is not ([a new app, with its files](deploy/encrypting-an-app.md#a-new-app-with-its-files); [one that is there already](deploy/encrypting-an-app.md#the-files-of-an-app-that-is-there-already)) |

### `[front]` and `[classes.<name>]`

`[front]` is the app's front ([ADR 0023](adr/0023-the-front.md)); there
is at most one, and a file without `[front]` has no front. Each
`[classes.<name>]` is one class, named by its key (`[a-z][a-z0-9-]{0,63}`;
`_front` is the front's scope, not a class). A file needs a front or at
least one class.

| Key | | |
| --- | --- | --- |
| `component` | required | the `.wasm` file |
| `access` | classes only | `internal` (the default: the app's actors, alarms and front only), `existing`, `existing:NAME,...` or `open`, as `deploy --access` |
| `config` | optional | a file of `NAME=value` lines, plain configuration (stored in the bucket in the clear: never secrets) |
| `requires` | optional | names that must be set (by the configuration, the app's secrets or a node's `--env`) before the class or front runs |
| `expire-after-idle` | classes only | how long an actor of the class may stay idle before it is deleted: a whole number and one unit, `s`, `m`, `h` or `d` (`"7d"`, `"36h"`), at least `"1h"`; none by default (actors are kept). In a cluster only ([idle expiry](cluster-operations.md#idle-expiry)). Idle expiry skips the parts of a sharded map or aggregation tree and a large room's directory, pusher and edges. See [what does not expire](cluster-operations.md#idle-expiry) |
| `writes` | classes only | how the class's plain writes reach the bucket: `"strict"` (the default: an event's writes are uploaded before the next event starts) or `"batched"` (uploaded behind the events, several to a segment, [ADR 0034](adr/0034-batched-plain-writes.md)) or `"peer-held"` (a durable write is acknowledged once a second node holds it, the bucket's upload right behind, [what saved means](what-saved-means.md#opt-in-to-writes-held-by-a-peer); what it needs is below) or `"gated"` (a preview, from 0.31: `exec-durable` returns once the write is committed on the node, before the bucket has it, and the node holds back everything that leaves the actor until the bucket has the writes behind it; read [what a user of the mode must know](what-saved-means.md#what-a-user-of-the-mode-must-know) first). The same as `deploy --writes CLASS=MODE`. `"strict"` written or not makes the same version, byte for byte |
| `apart-from` | classes only | another class of the file: an actor of this class and the actor of the same name in that class wake on different nodes when they can (`fan/lobby` and `feed/lobby`), as the classes named `room` and `pusher` do without it ([placement](designing-for-hot-actors.md#place-a-large-rooms-pusher-on-another-node)). One entry is enough for a pair, and a class is in one pair at most. `false`: kept apart from no class, which turns the default off for a class named `room` or `pusher`. Not on a class with `spread = true`, nor naming one |
| `spread` | classes only | `true`: an actor of this class that a call or an alarm wakes goes to the node chosen for its own name among the live nodes, as the class named `edge` does beside `room` and `pusher` without it. `false` turns that default off. Not `true` on a class that is kept apart from another: a class takes one of the two rules |
| `build` | optional | a command for the system shell (`sh -c`, `cmd.exe` on Windows), run in the file's directory before `component` is read |
| `watch` | optional | files or directories of sources; `wasmkeep dev` runs `build` again when one changes (name sources, not what the build writes) |

### `[jobs.<name>]`

A project deploy previews the next run times before building, then publishes
the jobs with their exact timezone rules. Deploy jobs to a versioned
app after [finishing the upgrade](cluster-upgrades.md). Every live node
must support jobs.
`wasmkeep dev` builds and serves the app but does not run its schedules.
A rollback still reads only `[app]`. See [scheduled jobs](scheduled-jobs.md)
for target handlers, delivery rules and operator commands.

For example, to schedule a weekday digest for an existing class named
`worker`, add this table.

```toml
[jobs.digest]
cron = "15 8 * * MON-FRI"
timezone = "Europe/Paris"
actor = "worker/digest"
path = "/"
attempts = 12
timeout_seconds = 25
```

Declare up to 256 jobs. Use the same naming rules as for a class.
Set `actor` to `CLASS/NAME`.
The class must have `internal` access. A front cannot be a target.
The plan takes no user body. The scheduler sends a POST with the
job name, planned time, attempt, run id and manual flag as JSON.
The path can include a query.
Start it with exactly one `/`. Use up to 1,024 bytes of printable
ASCII without spaces or `#`.

Both numbers are optional. Set `attempts` to 1 through 100, including
the first attempt. It defaults to 12. Set `timeout_seconds` to 1
through 25 for each attempt. It defaults to 25.

Give `cron` five fields in local time. The preview trims spaces and
tabs and puts one space between fields. The result must fit in 256
bytes of printable ASCII. The fields are minute (0 to 59), hour
(0 to 23), day of month (1 to 31), month (1 to 12) and weekday (0 to 7).
Sunday is 0 or 7. You can also use `JAN` to `DEC` and `SUN` to `SAT`.
Use `*` for all values, commas for lists, a dash for a range and
`/` for a step. For example, `0,30 8-16/2 * * MON-FRI` selects the hour
and half hour every two hours from 08:00 through 16:30 on weekdays.

A bare `*` in either day field leaves the choice to the other.
When both specify values, either can match. This follows cron so that
`0 9 1 * MON` includes every Monday and the first of every month.

The preview skips missing times and uses the first 02:30 for `30 2 * * *`.
Only a bare `*` in the hour field counts both occurrences of a repeated
time, as in `*/5 * * * *` and `0 * * * *`.

`timezone` is optional. It defaults to built-in `UTC`. For other
zones use an IANA name such as `Asia/Tokyo`. At deploy, the command
reads the named file under `/usr/share/zoneinfo`. It needs TZif version
2, 3 or 4 with a future rule and no leap-second table. The plan shows
the zone name, the SHA-256 digest for each named file and the
installed data version when available. It lists the next
three planned times in that zone and UTC, before any start delay.
It does not check for updates.

[Manifest 11](adr/0062-scheduled-jobs-in-a-version.md) stores the exact
rules once per named zone. UTC needs no file.

<a id="ingress-limits"></a>

### `[limits.<name>]`

Optional host admission rules, applied by both `dev` and deployed nodes.
There may be 32 rules, named like classes. All matching rules must allow a
request; a refusal spends no tokens in any rule.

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

| Key | Meaning |
| --- | --- |
| `match` | Absolute encoded path, optionally preceded by an uppercase standard HTTP method and one space. Only a final `/*` wildcard is allowed; `/api/*` includes `/api/` but not `/api`. Queries do not participate. Maximum 1024 bytes; no whitespace, fragments or regex. |
| `key` | `ip` (TCP peer) or `header`. Each app and named rule has separate client buckets on each node. |
| `header` | Required only for `header` keys. Lowercase HTTP field name, at most 128 bytes. Host-internal, forwarding and hop-by-hop fields are refused. |
| `rate` | Positive decimal integer followed by `/s`, `/m` or `/h`, at most 1,000,000 tokens per period. |
| `burst` | Integer from 1 to 1,000,000: initial and maximum tokens. |

Matching is case-sensitive, excludes the query, decodes unreserved percent
escapes, canonicalizes remaining escape hex to uppercase, and collapses repeated
slashes outside actor routing identity. Both the raw dot-segment form and the
resolved form of requests and rules are matched; a match in either charges once.
Dot segments include percent-encoded `.` and `..`. Under `/actor/`, class and name
are split exactly as the actor router splits them: dots never remove or alter
those segments, and resolution of the remaining path cannot climb above the
actor name. Actor names use the router's full percent and UTF-8 decoding, then
canonical percent encoding to preserve segment boundaries. Exact rules ignore
trailing slashes. A `GET` rule also covers `HEAD`; a `HEAD` rule covers only `HEAD`.
Other reserved escapes stay encoded: the paths in `https://example.test/a%2Fb`
and `https://example.test/a/b` differ. Prefix rules retain their final slash;
a prefix covers that slash and descendants, not the path without the slash. This normalization is only for policy matching; it does not rewrite
the URI delivered to routing or guest code.

A missing method matches any method. A header
key must occur once and contain 1–256 non-whitespace printable ASCII
bytes; missing, duplicate or invalid values return 400. Unknown fields
and duplicate definitions fail with a source position.

Budgets are **per node**, reset on process restart, and use monotonic
elapsed time. A 429 response includes an integer `Retry-After` in seconds;
clients should wait at least that long. Direct `/actor/` requests and
WebSocket handshakes are covered; frames are not charged. File links
(`/_wasmkeep/blobs/`) are covered on the node they reach, before the file
is read or written. Authenticated actor-to-actor calls are exempt. Forwarded public requests
are admitted on the owner unless already charged before an ownership race.

IP keys use the TCP peer only, with IPv6 aggregated to 64-bit subnet prefixes and IPv4-mapped
IPv6 using the IPv4 key. Forwarding headers are never used as IP
identity. There is no trusted-proxy IP configuration in this release: a
proxy shares one peer quota. A header key supplied by an edge must be
removed from incoming requests and overwritten at that edge, with direct
access to the node restricted. Client-supplied identifiers are not auth.

Full project deploys replace the policy set (omission removes it). Legacy
partial flag deploys preserve policies. Plan output lists added, changed
and removed rules. Unchanged rules retain their budgets; edits to a named
rule clamp retained available tokens to the new burst. Renaming or
removing a rule discards its old budget. See [ADR 0036](adr/0036-per-node-ingress-rate-limits.md).

Only app services with policies share the 65,536-bucket process budget, capped
at 4,096 buckets per service. Publishing or removing policies and dropping a
service rebalance shares. Under pressure, fully refilled buckets are evicted
first; only then are depleted buckets evicted in least-recently-used order.
Current request buckets are protected. A separate ordered refill-deadline index
selects eligible full buckets in O(log n) eviction work (with at most 32 protected
keys); depleted fallback uses the LRU index. Unrelated credits and clocks are
unchanged. Registry activation runs only during policy reconciliation, including
initial publication; request admission never locks the process-wide registry. Rejected quota attempts count as
uses. Evicted identities get a fresh burst if they return, so cycling more keys
than the actual policy-service share can still weaken enforcement; these are
bounded admission controls, not durable quotas.
If an admission needs more simultaneous rule buckets than its app share, it
returns 429 with `Retry-After: 1` and the capacity outcome.


Read-only owner hints may precede admission. If routing selects a remote owner,
that owner charges the request using a signed client identity. Otherwise the
receiving node admits before creating or waking an actor, acquiring ownership,
or reserving a mailbox slot, for both HTTP requests and WebSocket handshakes.
A later ownership race may still cause forwarding: a charged request carries
an authenticated charged bit in that identity and is not charged again by the
owner. Admission may spend quota even if acquisition or execution subsequently
fails; races may over-charge, but cannot bypass admission before local actor work.

When its cluster secret is already loaded, a forwarder replaces client-supplied
proofs with a domain-separated signed client identity: the normalized TCP IP key
(IPv6 by its 64-bit prefix, IPv4-mapped addresses equivalent to IPv4), bound to
the destination owner, method, path and query, app, timestamp, end-to-end header
values and charged bit. An uncharged identity makes the owner apply its own
policies using that IP or the policy's header key. Only successful admission
matching at least one local rule sets the charged bit. Replayed uncharged proofs
consume owner quota again. Charged proofs are single-use, with a unique send nonce
and a separate per-node replay store capped at 4,096 signatures, isolated from
actor-call and control replay stores. Entries remain until their signature window
expires; replays and new charged proofs when the store is full return 503, never
an unchecked exemption. Uncharged proofs do not consume replay-store capacity.
The proof grants no actor privileges and does not authenticate the body.
Missing, invalid or expired proofs on forwarded requests return 503 when the
owner has policies. Without policies, unsigned forwards retain their previous
behavior. Signing never fetches a cold secret. Clock skew outside the signature
window still invalidates a proof on a policy-enforcing owner.
Forwarded public traffic is charged on both plaintext and mutual-TLS transports;
authenticated internal actor calls remain exempt. Already-spent internal call
signatures return 403 before body reads in plaintext mode; fresh signatures still
undergo body and atomic replay checks before actor work.

With neither current nor pending policies, ingress admission returns immediately:
it does not change response ordering, capture a front snapshot, or increment rate
counters. Bucket read errors do not invent pending policies; corrupt manifests do.
The metrics endpoint still registers `wasmkeep_rate_limit_requests_total` and
`wasmkeep_rate_limit_active_keys` even when no policy exists, plus the `ingress`
record label in `wasmkeep_signatures_refused_full_total`. These metrics are the
intentional exception to no-policy compatibility.

### `[connections.<name>]` (optional)

At most 8 bindings to outside databases, brokers or buckets, each named
`[a-z][a-z0-9_]{0,31}`. The URL is a secret, never in the file
([connections](connections.md)).

| Key | | |
| --- | --- | --- |
| `kind` | required | `postgres`, `mysql`, `redis`, `nats` or [`s3`](connect-s3.md) |
| `classes` | required | the classes that may call it, `_front` for the front |
| `pool` | optional | connections per node, 5 by default (the total when `pool-total` is set); a node holds at most 32 |
| `pool-total` | optional | the most connections the whole cluster holds, 1 to 4096 ([more](connections.md#a-limit-for-the-whole-cluster-pool-total)) |
| `allow-connection` | optional | the addresses it may reach, at most 16 entries, within what the node allows ([more](connections.md#where-a-bindings-credentials-may-go-allow-connection)) |
| `max-rows`, `max-bytes` | optional | at most 10,000 rows and 8 MiB by default. S3 allows 1,000 keys per page and 16 MiB per body |
| `conditional-writes` | `s3` only | allow conditional puts after [checking both conditions](connect-s3.md#conditional-writes). Off by default |
| `signed-size` | `s3` only | allow [upload links](connect-s3.md#links) after checking signed lengths. Off by default |
| `read-only` | `postgres`, `mysql` only | `true`: [reads only](connect-postgres.md#a-read-only-binding) |
| `pooler` | `postgres` only | `"transaction"`: [through PgBouncer](connect-postgres.md#through-pgbouncer) |
| `transaction-timeout-ms` | `postgres` only | 1 to 10,000, 5,000 by default ([transactions](connect-postgres.md#transactions-across-calls)) |
| `mode`, `master` | `redis` only | `"cluster"`, or `"sentinel"` with the primary's name in `master` ([more](connect-redis.md#a-redis-or-valkey-cluster)) |

### `[assets]` (optional)

`dir` is required, relative to the project file. `build` is an optional
shell command, run before the front and classes; `watch` lists paths
whose changes rerun that build in `dev`. `not-found` is `front` (default),
`spa` (requires root `index.html` at deploy), or `404`. `front-first` and
`immutable` are arrays of whole-segment prefixes ending in `/`.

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

`html-extension` defaults to true. A request for `/about` finds
`about.html` after the exact file and `about/index.html`.
Each `headers` table sets fields for a path prefix ending in `/`.
Later matches replace earlier values. Each `redirects` table takes
one path or a prefix ending in `/*`. End the target path the same way
to carry the suffix. Use a local path or HTTPS URL. HTTP requires
loopback. The optional `status` is 301, 302, 307 or 308 (default).

The directory replaces the version's assets; omitting `[assets]` removes
them. An assets-only project is valid. See [static assets](static-assets.md)
for matching, headers, limits, the type table, repair and collection.

### `[dev]` (optional, `wasmkeep dev` only)

| Key | Default | |
| --- | --- | --- |
| `port` | `8080` | on `127.0.0.1`; `--listen` overrides it |
| `data-dir` | `.wasmkeep/dev` beside the file | actor databases; `--data-dir` overrides it |
| `env` | `.env.local` (read if it exists) | local values, `NAME=value` lines, for the front and every class |
| `connections` | none | the [connections'](adr/0032-external-databases-and-brokers.md) URLs for `wasmkeep dev`, `NAME=URL` lines; `wasmkeep dev` opens the loopback to them |

There is no key for a value, a secret or a bucket. Configuration goes in
the files `config` names; secrets go in the bucket with `wasmkeep secrets
set` ([Secrets in the bucket](cluster-deploying.md#secrets-in-the-bucket)); local
values go in `.env.local`, which belongs in `.gitignore` (a `config` that
names the `[dev] env` file, by any path or link, is refused). The bucket is
`deploy --bucket`, so one file deploys to staging and production alike.

The `[dev] connections` file holds passwords and is never deployed: keep it
out of version control, as `.env.local`, and private (`chmod 600`: `wasmkeep
dev` refuses it otherwise). A deploy is refused
when it is a `config` file (by any path or link), or inside the `[assets]`
directory; the asset scan also refuses any file that is the same file under
another name (a hard link), at any depth, judged on each file it opens. The
file is held open from the start of the scan, and a deploy during which it
is replaced (or appears) is refused: run it again. A path there that cannot
be read, other than a missing file, refuses the deploy.

The `[dev] env` file of local values is kept out of the assets the same
way: the asset scan refuses it under any name, as above.

`wasmkeep dev` leaves both files out of the assets it serves, with a
warning, and checks every read: a file of the assets directory replaced
by a link to one of them between two scans is refused, not served. Each
file it has seen at those paths stays refused until it stops, a replaced
one included.

These protections apply in project mode, to the files the project file
names (`[dev] env` defaults to `.env.local`). `wasmkeep deploy --assets DIR` with flags only (no project file)
knows of no `[dev] connections` file and filters nothing beyond the
rules of [static assets](static-assets.md). Asset scans need Unix (Linux
or macOS), for both commands.

## `wasmkeep deploy`

```bash
wasmkeep deploy --bucket s3://my-bucket/prod
```

1. Runs every `build` (assets first, then the front and the classes in name
   order). A failed build stops the deploy before the bucket is opened.
   `--no-build` skips them. `--bucket`, and that every `config` file is
   there, are checked first. A build's output goes to stderr (stdout is
   the plan), and it runs without `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`: the deploy's bucket
   credentials are not the build's. A build that needs credentials of
   its own (an S3 build cache, say) takes them from a profile or a file.
2. Reads every component and configuration file, and warns about
   configuration names that look like secrets.
3. Prints what changes against the deployed version, before anything is
   uploaded, then switches:

```
acme/todo from wasmkeep.toml, before switching:
  front: changed
  class rooms: removed (it was internal)
  access todos: open -> internal
  config todos: MODE removed
  class rooms is not in wasmkeep.toml: it is removed; its actors' state stays in the bucket
acme/todo: version 3c2f0a9e41d5b7a0 is current (deploy 7)
```

**The file is the whole truth.** A class or front not in the file is
removed. A class without `access` is `internal`. A class or front without
`config`, `requires`, `expire-after-idle`, `apart-from` or `spread` has
none, even if a deploy with flags or an earlier file set some.
Deploying the same file again keeps the version identity. With assets,
it still repairs missing objects; `--assets-verify` also checks digests. A removed class's actors
keep their state in the bucket; a later deploy that brings the class back
finds it.

**Every rule is written** in the version, `open` included, so a class's
rule never depends on how the app was deployed. The
first deploy from the
file of an app deployed with flags may change only that; the plan then
says `access c: open, now written in the version`.

**`apart-from` and `spread`.** `wasmkeep dev` runs one node and ignores
both keys. An app that uses the class names `room`, `pusher` and `edge`
needs neither. No flag sets them: a deploy with flags keeps what the
version has.

**`writes = "peer-held"` needs nodes that can hold each other's writes.**
The deploy is refused, saying what to do, while a live node
of the app does not announce `witness` (one
without a cluster listener or started with `--no-witness`: each is
named), then while the app writes ownership records
of version 1 ([enabling the recorded-head format](what-saved-means.md#enabling-the-recorded-head-format)). A rollback to such a version and a whole-app restore that
carries one are checked the same way. `wasmkeep dev` runs one node, which
has no witness: the class acknowledges at the bucket there. A deploy that
moves a class from `peer-held` to another mode takes effect at each
actor's next tenure.

**With flags.** Beside a file, `--actor`, `--access`, `--config`,
`--requires`, `--expire-after-idle`, `--writes`, `--front`, `--no-front`,
`--front-config`, `--front-requires` and the flags that set assets
(`--assets`, `--no-assets`, `--assets-not-found`, `--assets-front-first`,
`--assets-immutable`) are refused. `--app` may be given if it names the
file's app. To deploy with flags only, pass `--no-project` (or run from
another directory): such a deploy keeps every class's rule, and a class
it adds without `--access` is `open`, the default of flags. The next
deploy from the file makes the version the file's again.

**Rollback.** `wasmkeep deploy --rollback` reads only `[app]` (an
unknown key or wrong value elsewhere in the file does not block it) and
runs no build: it restores the previous version as the bucket holds it.
The file must still be TOML: if it does not parse, fix it, or roll back
without it with `wasmkeep deploy --no-project --app TENANT/APP
--rollback`. The file
may then describe another version; the next deploy from it deploys the
file. A rollback that would make a class more open (from a file's
`internal` back to a flag deploy's `open`, say) is refused without
`--allow-reopen`.

**Lift a sharded map's hold explicitly.** A deploy or rollback must keep every map
held by `WASMKEEP_SHARD_HOLD` in the current class configuration unless you explicitly
lift its hold. Otherwise the command refuses the change and leaves the deployment
untouched. Name the held maps in the file that
`config` gives, or pass `--lift-hold CLASS/MAP` for each that is to be lifted, or
`--lift-hold CLASS` for all that the file does not name
([after a restore](deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).

**Builds run commands from the file**, as yourself, as `make` or `npm
run` would: run `wasmkeep deploy` or `dev` only on a `wasmkeep.toml` you
would run as a script.

## `wasmkeep serve --project`

```bash
wasmkeep serve --project .
```

Serves the app on one node without a bucket, from the components already built,
under the file's tenant and app: [one server](deploy/single-node.md) has the
whole of it, and
[what each key means there](deploy/single-node.md#what-the-file-means-here).

## `wasmkeep dev`

```bash
wasmkeep dev
```

Runs every `build`, then serves the app on `127.0.0.1:8080` as a node
serves a deployed version: the front for every path outside `/actor/`,
each class with its rule from the file (`/actor/todos/alice` answers 403
for an `internal` class), its configuration and required names, under
the file's tenant and app. Values come from the configuration files and
from `.env.local`, whose values reach the front and every class.

While it runs, it polls each item's `watch` paths, components and
configuration files:

- a change under `watch` runs that item's `build`; a change saved while
  it runs runs it again;
- a changed component or configuration file (after a build, or one run
  in another terminal) reloads the whole app, front and classes together;
- a failed build, or a component that does not link, keeps the previous
  version serving; after a failed build, nothing reloads until that item
  builds again, so a mix of new and old parts is never served.

Changes to `wasmkeep.toml` or `.env.local` need a restart. Beside a file,
crate directories, `--access` and `--env` are refused; `wasmkeep dev
--no-project CRATE...` runs crates without it.


With `[assets]`, dev also serves files directly from disk and rebuilds
their table on directory changes. Asset builds run before front/class
builds when their `watch` paths change. See [local asset development](static-assets.md#local-development).
