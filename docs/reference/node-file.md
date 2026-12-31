# The node file

`wasmkeep-node.toml` describes a node process: which apps it serves and
how ([ADR 0038](../adr/0038-several-apps-per-process.md)). It is the
operator's file, separate from an app's [project file](../project-file.md):
the project file says what an app is, the node file says which apps this
process runs and on which ports.

```sh
wasmkeep serve --bucket s3://my-bucket/prod --node-file /etc/wasmkeep/wasmkeep-node.toml
```

`--node-file` replaces the flags it describes (`--app`, `--node-id`,
`--advertise`, `--listen`, the cluster and metrics listeners, the data
directory, the per-app settings below): giving one of them beside it is an
error. Process flags it does not describe (`--bucket`, `--max-instances`,
`--cache-dir`, `--idle-timeout-secs`, `--cluster-plaintext`, ...) stay on
the command line. The file is read once, at start; to add, remove or change
an app, edit it and restart the process.

`serve --app TENANT/APP` and its flags keep working unchanged: they are a
one-entry node file with the same meaning.

## Example

```toml
[process]
id = "edge-1"                       # the process identity, [a-z0-9-]
data-dir = ".wasmkeep/data"

[listen]
public = "0.0.0.0:8080"
public-advertise = "http://10.0.0.11:8080"
cluster = "0.0.0.0:7443"
cluster-advertise = "https://10.0.0.11:7443"
metrics = "127.0.0.1:9100"
metrics-hosts = ["node1.internal"]  # names scrapers use, besides addresses

[limits]
max-sockets-per-node = 50000
sqlite-heap-bytes = 4294967296      # SQLite's heap for the process

[[app]]
name = "acme/shop"
node-id = "shop-1"
hostnames = ["shop.example.com"]
secrets-key = ["keys/shop.key"]
max-sockets = 20000
min-resident = 200
max-resident = 800
max-front-requests = 32
front-cpu-budget-ms = 50
allow-outbound = ["10.0.0.0/8"]
allow-outbound-port = [587]
outbound-ca = ["ca/internal.pem"]
front-env = ["env/shop-front.env"]

[app.env]
cart = ["env/cart.env"]             # CLASS = files, later files win

[app.access]
cart = "existing"

[[app]]
name = "acme/blog"
node-id = "blog-1"
hostnames = ["blog.example.com", "www.blog.example.com"]
data-dir = "data/blog"              # optional: another data directory
no-secrets = true
```

Relative paths are read from the file's directory.

## Fields

`[process]`

| Field | Meaning |
| --- | --- |
| `id` | The process's name: its cluster certificate is named for it, and each of its node ids publishes `process=<id>` in its heartbeat. |
| `data-dir` | Every app's data directory unless its entry names its own (default `.wasmkeep/data`, as `--data-dir`). |
| `placement` | `false` turns placement at wake-up off for every app of the process, as `--no-placement` ([ADR 0041](../adr/0041-placement-at-wake-up.md)): its node ids keep every actor they wake and do not announce `place`. Default `true`. |
| `experimental-wasi-0-3` | `true` runs actor classes built for WASI 0.3, an experimental world, for every app of the process, as `--experimental-wasi-0-3` ([WASI 0.3](../wasi-0-3.md)): for code the operator trusts. The node then announces `wasi3`. Default `false`. |
| `rebalance` | `false` stops spread actors (a big room's edges) being moved to their home node after a node rejoins, for every app of the process, as `--no-rebalance` ([ADR 0040, section 14](../adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)). Default `true`; off anyway with `placement = false`. |
| `rebalance-by-load` | `true` moves running actors from a node that has stayed well above its app's fill for 300 s to lighter nodes, one at a time, for every app of the process, as `--rebalance-by-load` ([ADR 0057](../adr/0057-moving-running-actors-by-load.md)). Its nodes announce `load-moves`, and only nodes announcing it receive such moves. Default `false`; off anyway with `placement = false` or `rebalance = false`. |
| `witness` | `false` withholds the capability word `witness` for every app of the process, as `--no-witness`: its nodes hold no other node's writes, and while one is live no new tenure of its app names a witness (a `peer-held` class's next tenures acknowledge at the bucket) and a deploy of such a class is refused ([ADR 0046](../adr/0046-a-write-acknowledged-once-another-node-holds-it.md), [cluster operations](../cluster-operations.md#an-actor-that-waits-for-its-witness)). Default `true`: announced by a node with a cluster listener. |
| `idle-compaction` | `false` turns idle compaction off for every app of the process, as `--no-idle-compaction` ([ADR 0042](../adr/0042-compacting-an-idle-actors-history.md)): no snapshot at the head when an actor hibernates, and no idle pass a retention window later. Default `true`. App-wide: set this switch on every node serving the app, or on none; peers still defer to a disabled elected sweeper. |
| `idle-sweep` | `false` disables recovery of lost first idle passes from ownership records, as `--no-idle-sweep`. Default `true`; also disabled by `idle-compaction = false`. App-wide: set this switch on every node serving the app, or on none; peers still defer to a disabled elected sweeper. |
| `resealing` | `false`: this process leaves it to other nodes to seal an app's old history again after its state was encrypted, or its data key rotated ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md), section 7); the actors it holds keep theirs as it is meanwhile. Default `true`. It matters only for an app that you [encrypted](../deploy/encrypting-an-app.md). |
| `local-copy-retention-secs` | How long to keep an unused local copy. Default 604800 seconds (7 days). Set at least 3600 or use `"never"`. When low disk space makes the node unready, the time falls to 3600 unless set to `"never"`. If either this key or `--local-copy-retention-secs` says `never`, the node keeps these copies. Otherwise this key takes precedence. See [Unused local copies](../cluster.md#unused-local-copies). |
| `lease-removal` | `false` keeps released node leases for every app of the process, as `--no-lease-removal` ([ADR 0020](../adr/0020-one-lease-per-node.md#amendment-of-2026-11-27-released-leases-removed-by-the-live-nodes)): by default the lowest-id live node of an app removes them a day after their release. Default `true`. |
| `otlp-endpoint` | The OTLP/HTTP collector base URL traces are exported to, as `--otlp-endpoint` ([traces](../monitoring.md#traces), [ADR 0044](../adr/0044-traces.md)). Not set by default: no traces. |
| `trace-sample` | The fraction (0 to 1) of what starts a trace on a node that is traced, as `--trace-sample`. Default `0.01`. |
| `trace-trust-incoming` | `true` honours both values of an incoming `traceparent`'s sampled flag, as `--trace-trust-incoming`. Default `false`. |

With `serve --node-file`, set tracing under `[process]`:
`serve` rejects `--otlp-endpoint`, `--trace-sample` and
`--trace-trust-incoming` alongside `--node-file`, even if the file omits
the corresponding key.

`[listen]`: `public`, `https`, `http`, `acme-webroot`, `https-public-port`, `public-advertise`,
`cluster`, `cluster-advertise`,
`metrics` and `metrics-hosts`, as `--listen`, `--https-listen`, `--http-listen`,
`--acme-webroot`, `--https-public-port`, `--advertise`,
`--cluster-listen`, `--cluster-advertise`, `--metrics-listen` and
`--metrics-host` (a list: the names the metrics page answers to besides
IP addresses and `localhost`, see [monitoring](../monitoring.md#metrics)).
`cluster` and `cluster-advertise` go together.

`[certificates]`, with `https` and `http`: the nodes order a certificate for every hostname
of the file's apps, and renew it ([automatic certificates](../deploy/https.md#automatic-certificates)).
Each app with `hostnames` needs a `secrets-key`.

| Key | Meaning |
| --- | --- |
| `auto` | `true` orders them. Default `false`. |
| `terms-agreed` | `true`: you agree to the terms of service of the authority. The node does not start without it, and says where they are. |
| `authority` | `"letsencrypt"` (the default), `"letsencrypt-staging"` for trials, or the `https://` address of another ACME authority's directory. The same on every node. |
| `contact` | An e-mail address that the authority may write to. None by default. |

`[[certificate]]`, one or more with `https`: `cert` and `key`, two PEM files that you
bring, as `--tls-cert` and `--tls-key` ([HTTPS without a proxy](../deploy/https.md#a-certificate-that-you-bring)).
For its names nothing is ordered.

`[limits]`: `max-connections-per-address`, as `--max-connections-per-address`,
`max-sockets-per-node`, as `--max-sockets-per-node`,
`max-queued-bytes-per-node`, as `--max-queued-bytes-per-node` (bytes all
sockets may hold queued toward their clients, default 1 GiB, see
[socket limits](socket-limits.md#queued-bytes)), `max-queued-bytes-per-client`,
as `--max-queued-bytes-per-client` (bytes one client address may hold
queued, default an eighth of each app's, 0 for none: behind a load
balancer), `max-channels-per-socket`
and `max-channel-bytes-per-socket`, as their flags (channels, see
[socket limits](socket-limits.md#channels)), and
`sqlite-heap-bytes`, as `--sqlite-heap-bytes`: SQLite's heap for the whole
process, temporary data included, in bytes (default 4 GiB, at least
64 MiB; past it a statement that needs more fails with `quota-exceeded`,
see [security](../security.md)). All are the process's, shared by every
app of the file.

`[[app]]`, one per app:

| Field | As the flag |
| --- | --- |
| `name` | `--app TENANT/APP` |
| `node-id` | `--node-id`: the app's logical node id, kept as it is today |
| `hostnames` | (none): the hosts that reach this app on the public port |
| `secrets-key`, `no-secrets` | `--secrets-key` (one or two files), `--no-secrets` |
| `env` (table by class), `front-env` | `--env CLASS=FILE`, `--front-env` |
| `access` (table by class) | `--access CLASS=MODE`, until access rules are deployed |
| `allow-outbound`, `allow-outbound-port`, `outbound-ca` | the egress flags. `allow-outbound` also opens an address of the node's own, public or not, to this app's outbound HTTP ([security](../security.md)) |
| `connection` (table by name) | `--connection NAME=FILE`: the file with the URL of the app's connection NAME on this node ([connections](../connections.md)) |
| `allow-connection` | `--allow-connection`: what this app's connections may reach beyond public addresses ([ADR 0032](../adr/0032-external-databases-and-brokers.md)) |
| `no-alarms` | `--no-alarms` |
| `max-front-requests`, `front-cpu-budget-ms` | the front limits |
| `requests-per-second`, `request-burst` | Tokens earned per second and the most the app can hold on this node. Set both or neither. |
| `actor-cpu-budget-ms` | Guest CPU per actor event in milliseconds. Defaults to `--cpu-budget-ms` (50). |
| `sql-cpu-budget-ms` | CPU time for all guest SQLite statements in one event. Defaults to `--sql-cpu-budget-ms` (2000). |
| `max-sql-in-flight` | Guest SQLite calls at once for this app in this process. No cap by default. |
| `max-sockets` | `--max-sockets-per-app` |
| `min-resident`, `max-resident` | (none): the app's floor and cap in the process's resident pool |
| `data-dir` | `--data-dir`, for this app alone |
| `blob-link-base` | `--blob-link-base`: where the app's node links to [files](../files.md) point, `https://HOST[:PORT]` (default `https://` and the first hostname, else `public-advertise`) |
| `max-app-blob-bytes` | `--max-app-blob-bytes`: the app's stored-bytes limit for files, at least 1, none by default; enforced with an hour's lag ([files](../files.md#limits)) |

`--max-blob-bytes`, `--max-open-downloads`, `--blob-links` and
`--blob-link-endpoint` stay on
the command line: they are the process's, shared by every app.

## Request and actor limits

These settings take positive integers. The actor budget cannot exceed
`--cpu-budget-ms`. It works with any listener. With `node-id`, the rate pair
requires a separate cluster listener with mutual TLS and refuses
`--cluster-plaintext accept`. Without `node-id` there is no cluster.
The public port strips forward headers and charges the request.

Each `tenant/app` starts with `request-burst` tokens. The public node
spends one after routing to a running app, before client rules, owner or
asset lookups and body reads. This covers fronts, assets, direct actors,
node links and WebSocket upgrades. Each channel subscription costs
another token. Other frames, probes, verified forwards, actor calls and
alarms cost none. A move never costs a second token.

An empty bucket gives HTTP 429 and `Retry-After: 1`. A channel gets
`refused` with `s` set to 429 and `a` to 1. A later refusal still costs
the attempt. The [project rules](../project-file.md) spend their own
tokens only when all matching rules pass.

The actor budget applies where the event runs, including calls and
alarms. The front keeps its own budget. A CPU trap still discards the
instance and gives 500 if the actor has yet to answer.

Set either SQLite limit on its own or both together. The SQL budget
cannot exceed `--sql-cpu-budget-ms`. Failed statements count too. A
statement that spends the budget gets `quota-exceeded`.

A busy app waits for its own next free slot in arrival order. Waiting
uses event wall time and no SQL CPU. A deploy or app restart keeps
the queue. Neither limit reserves memory. See [ADR 0065](../adr/0065-sqlite-work-per-app.md).

Omit the rate pair for no app request cap. On a shared node startup
names each app without one. A deploy or an app restart keeps the credit.
A process restart refills it. A node without the keys can send a request
to a capped owner without a rate check. Finish the cluster upgrade before
adding the keys. Remove them before downgrading to a version that rejects them.

See [Several apps on one node](../deploy/several-apps.md) for a complete
example and the numbers for three nodes.

## Several apps in one process

A file with more than one `[[app]]`, or with `hostnames`, is served as
several apps behind the process's three ports:

- **The public port routes by hostname only.** Exactly one `Host` is
  required (400 on HTTP/1.1 otherwise; 421 on HTTP/1.0 without Host;
  400 when an absolute-form target names another authority); an unknown
  host answers **421**, and so does a second host on
  one connection; `Forwarded` and `X-Forwarded-Host` are ignored. Every
  `x-wasmkeep-*` request header is removed: on this port every request is a
  client's. `/_wasmkeep/health` is the process's; an app's readiness is
  asked with one of its hostnames.
- **The cluster port routes by the app a hop names,** which that app's
  runtime checks against the hop's signature, its destination and its
  sender. A hop without a node's proof answers 503.
- **Each app keeps its node id, its lease, its state and its restarts.** A
  verdict on one app's node id (another process writing it, a fence, a
  release) stops that app's runtime alone; its hostnames answer 503 with
  `Retry-After`, and it starts again in place, through the start check, 1 s
  later, doubling to 60 s while it keeps failing. A deleted app's hostnames
  answer 503 without `Retry-After`.
- **Budgets are shared by a floor rule.** Residents (a pool sized from
  `--max-instances`), public connections, front instance reservations,
  batched uploads and restore reads: each app has an equal part, half of
  it a floor never lent; an app may use any capacity outside the other
  apps' unused floors, but takes nothing above its part while an app below
  its own waits. `min-resident` sets an app's resident floor; an app
  without one gets an equal part of half of what the set floors leave.
  When the pool is full and no app above its floor has an idle resident,
  a wake-up evicts its own app's least recently active idle resident.

Health checks on the public port must send one of the app's configured
hostnames, for example `Host: shop.example.com`, with
`GET /_wasmkeep/ready`. This checks that app, so probe each app separately
if the balancer tracks their readiness independently. An unknown host
returns 421; a missing Host returns 421 on HTTP/1.0 or 400 on HTTP/1.1.
The metrics port (`[listen].metrics` / `--metrics-listen`) serves
`/metrics` only: `/_wasmkeep/ready` there returns 404, not readiness.
The public port's `/_wasmkeep/health` works without an app hostname but
checks process liveness only; it is not a readiness substitute.

Start refuses, before binding a listener or writing a heartbeat: an
unknown field; a duplicate app, node id or hostname; an invalid name or
hostname; an app ceiling above the node's; resident floors above the
process's limit; two apps whose local roots overlap; a second app
without a cluster listener; and several apps with `--cluster-plaintext
accept`. Errors name the file, line
and field.

Several apps share one process, one engine and one address space: the
shares protect apps from a noisy neighbour, they do not isolate them from
a hostile one. See the [security model](../security.md#several-apps-in-one-process).
