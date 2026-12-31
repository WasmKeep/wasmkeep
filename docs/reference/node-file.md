# The node file

`wasmkeep-node.toml` says which apps a node runs, on which ports, and with
which limits. You need it to run [several apps on one node](../deploy/several-apps.md).
It belongs to the person who runs the servers. The [project file](project-file.md)
describes the app itself.

```toml
[process]
id = "edge-1"
data-dir = ".wasmkeep/data"

[listen]
public = "0.0.0.0:8080"
public-advertise = "http://10.0.0.11:8080"
cluster = "0.0.0.0:7443"
cluster-advertise = "https://10.0.0.11:7443"
metrics = "127.0.0.1:9100"
metrics-hosts = ["node1.internal"]

[limits]
max-sockets-per-node = 50000
sqlite-heap-bytes = 4294967296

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

[[app]]
name = "acme/blog"
node-id = "blog-1"
hostnames = ["blog.example.com", "www.blog.example.com"]
data-dir = "data/blog"
no-secrets = true
```

```bash
wasmkeep serve --bucket s3://my-bucket/prod --node-file /etc/wasmkeep/wasmkeep-node.toml
```

- Paths start from the file's directory.
- The node reads the file once, at start. **Restart it after a change.**
- A flag that the file can replace is refused beside `--node-file`, even if the
  file does not set it. Other flags stay on the command line, such as `--bucket`,
  `--max-instances`, `--cache-dir`, `--idle-timeout-secs`, `--max-blob-bytes`,
  `--max-open-downloads`, `--blob-links` and `--blob-link-endpoint`.
- Without a node file, `serve --app TENANT/APP` and its flags do the same for one
  app.

## Keys

### `[process]`

For every app of the node. A key that is `true` by default has a `--no-` flag, such
as `--no-placement`. The others have a flag with the name of the key. `id` has none.

| Key | Default | What it does |
| --- | --- | --- |
| `id` | None | The node's name, `[a-z0-9-]`. It is in the cluster certificate and in the heartbeats |
| `data-dir` | `.wasmkeep/data` | Where the data is |
| `placement` | `true` | `false`: the node keeps every actor that it wakes. See [placement](../operate/failover-and-scaling.md#placement-at-wake-up) |
| `rebalance` | `true` | `false`: the edges of big rooms do not go back to their node after it returns. Off without `placement` |
| `rebalance-by-load` | `false` | `true`: a node that stays too full for 300 s [moves running actors](../operate/failover-and-scaling.md) to lighter nodes. Only nodes with this setting receive them. Off without `placement` or `rebalance` |
| `witness` | `true` | `false`: the node holds no writes for other nodes. While it is live, `peer-held` classes save to the bucket, and a deploy of such a class is refused. See [cluster operations](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness) |
| `idle-compaction` | `true` | `false`: no snapshot when an actor goes idle. **Set it the same on every node of the app** |
| `idle-sweep` | `true` | `false`: the node does not look for idle actors whose snapshot was missed. Off without `idle-compaction`. **Set it the same on every node of the app** |
| `resealing` | `true` | `false`: other nodes encrypt the old history of an [encrypted app](../deploy/encrypting-an-app.md) again |
| `lease-removal` | `true` | `false`: keeps the records of nodes that left. By default they are removed after a day |
| `local-copy-retention-secs` | `604800`, 7 days | How long an [unused local copy](../operate/cluster.md#unused-local-copies) stays. At least 3600, or `"never"`. When the disk is nearly full, it becomes 3600, except with `"never"` |
| `experimental-wasi-0-3` | `false` | `true` runs [WASI 0.3](../build/wasi-0-3.md) actors. Experimental, only for code that you trust |
| `otlp-endpoint` | None | Where [traces](../operate/monitoring.md#traces) go: the base URL of an OTLP/HTTP collector |
| `trace-sample` | `0.01` | The part of requests to trace, 0 to 1 |
| `trace-trust-incoming` | `false` | `true` follows the sampled flag of an incoming `traceparent` |

### `[listen]`

| Key | Flag | What it does |
| --- | --- | --- |
| `public` | `--listen` | Address for clients |
| `public-advertise` | `--advertise` | The `http://` address where other nodes find this one |
| `https`, `http` | `--https-listen`, `--http-listen` | Addresses for [HTTPS without a proxy](../deploy/https.md). `http` needs `https` |
| `acme-webroot` | `--acme-webroot` | A directory for certificate challenges. It needs `http` |
| `https-public-port` | `--https-public-port` | The HTTPS port that clients see, if it is another one. It needs `http` |
| `cluster`, `cluster-advertise` | `--cluster-listen`, `--cluster-advertise` | Address for the other nodes, and how they find it. Set both |
| `metrics` | `--metrics-listen` | Address of `/metrics` |
| `metrics-hosts` | `--metrics-host` | More [names that `/metrics` answers to](security.md#what-a-client-can-reach) |

### `[certificates]`

The node orders a certificate for every hostname in the file, and renews it. It
needs `https` and `http`. Each app with `hostnames` needs a `secrets-key`. See
[automatic certificates](../deploy/https.md#automatic-certificates).

| Key | Default | What it does |
| --- | --- | --- |
| `auto` | `false` | `true` orders them |
| `terms-agreed` | None | `true`: you accept the authority's terms. The node does not start without it, and tells you where they are |
| `authority` | `"letsencrypt"` | Or `"letsencrypt-staging"` for tests, or the `https://` directory of another ACME authority. The same on every node |
| `contact` | None | An e-mail address for the authority |

### `[[certificate]]`

A certificate [that you bring](../deploy/https.md#a-certificate-that-you-bring).
Repeat the table for more. It needs `https`. Nothing is ordered for its names.

| Key | What it does |
| --- | --- |
| `cert`, `key` | Two PEM files, as `--tls-cert` and `--tls-key` |

### `[limits]`

For the whole node, shared by its apps. Each has a flag of the same name.

| Key | Default | What it limits |
| --- | --- | --- |
| `max-connections-per-address` | 256 | Connections of one client address, on HTTPS. 0 is no limit |
| `max-sockets-per-node` | 50,000 | WebSockets |
| `max-queued-bytes-per-node` | 1 GiB | [Bytes that wait](socket-limits.md#queued-bytes) for slow clients |
| `max-queued-bytes-per-client` | An eighth of the app's | The same for one client address. **Set 0, no limit, behind a load balancer** |
| `max-channels-per-socket` | 32 | [Channels](socket-limits.md#channels) on one WebSocket, 256 at most |
| `max-channel-bytes-per-socket` | 16 MiB | Bytes that wait on one channel socket |
| `sqlite-heap-bytes` | 4 GiB | SQLite's memory, 64 MiB at least. Over it, a statement gets `quota-exceeded` |

### `[[app]]`

One table for each app:

| Key | Flag | What it does |
| --- | --- | --- |
| `name` | `--app` | `TENANT/APP`. Required |
| `node-id` | `--node-id` | The app's node id in the cluster. It needs `public-advertise` |
| `hostnames` | | The names that reach this app |
| `secrets-key` | `--secrets-key` | One or two key files |
| `no-secrets` | `--no-secrets` | `true`: runs without the app's secrets |
| `env` | `--env` | Table: `CLASS = [files]` |
| `front-env` | `--front-env` | Files for the front |
| `access` | `--access` | Do not set it: the node does not start. Access rules come [with a deploy](project-file.md#front-and-classesname) |
| `connection` | `--connection` | Table: `NAME = "FILE"`, the file with the URL of a [connection](../connect/connections.md) |
| `allow-connection` | `--allow-connection` | [Addresses that connections may reach](../connect/connections.md#which-addresses-a-node-may-reach), besides public ones |
| `allow-outbound` | `--allow-outbound` | Addresses that outbound HTTP may reach, besides public ones. **It also opens the node's own addresses if they are in the range** |
| `allow-outbound-port` | `--allow-outbound-port` | More ports for outbound HTTP |
| `outbound-ca` | `--outbound-ca` | More certificate authorities for outbound HTTP |
| `no-alarms` | `--no-alarms` | `true`: this node runs no alarms for the app |
| `data-dir` | `--data-dir` | Another data directory. Two apps cannot share one place |
| `blob-link-base` | `--blob-link-base` | Where links to [files](../build/files.md) point, `https://HOST[:PORT]`. By default the first hostname, or `public-advertise` |

Limits of the app on this node:

| Key | Default | What it limits |
| --- | --- | --- |
| `max-sockets` | The node's | WebSockets, as `--max-sockets-per-app` |
| `min-resident` | A share | Actors in memory that the app can always have. Only with several apps or `hostnames` |
| `max-resident` | None | Actors in memory. Only with several apps or `hostnames` |
| `max-front-requests` | A share | Front requests at once |
| `front-cpu-budget-ms` | 50 | CPU of a front request |
| `actor-cpu-budget-ms` | 50 | CPU of an actor event. At most `--cpu-budget-ms` |
| `sql-cpu-budget-ms` | 2000 | CPU of all SQL in one event. At most `--sql-cpu-budget-ms`. Over it, a statement gets `quota-exceeded` |
| `max-sql-in-flight` | None | SQL calls at once. The others wait in order, and the wait counts in the event's 30 s |
| `requests-per-second`, `request-burst` | None | [Requests](#request-and-actor-limits). Set both |
| `max-app-blob-bytes` | None | Bytes of files, as `--max-app-blob-bytes`. It can be [an hour late](../build/files.md#limits) |

## Request and actor limits

`requests-per-second` is how fast an app earns requests on this node.
`request-burst` is how many it can save.

| What | Counts |
| --- | --- |
| A request to the front, an asset, an actor or a file link; a WebSocket upgrade; each channel | One |
| WebSocket messages, health checks, calls between actors, alarms, requests from other nodes | Nothing |

- **Over the limit**, the client gets `429` with `Retry-After: 1`. A channel gets
  `refused`, with `s` 429 and `a` 1.
- **Set the limit on every node.** A node without it can send requests to the
  others uncounted.
- A deploy keeps the count. A restart of the node starts it again.
- With `node-id`, the pair needs a cluster listener with TLS, not
  `--cluster-plaintext accept`.
- On a node with several apps, the log names each app without a request limit.
- The [limits of the project file](project-file.md#limitsname) apply too.
- **For an upgrade:** add these keys after every node is upgraded. Remove them
  before you go back to a version without them.

An event over `actor-cpu-budget-ms` is stopped, and its instance is dropped. The
client gets a `500`, if the actor did not answer yet.

[ADR 0065](../adr/0065-sqlite-work-per-app.md) describes the SQL limits.

## Several apps in one process

**This does not isolate apps from a hostile one.** They share one process. The
limits protect only from a noisy neighbour. See the
[security model](security.md#several-apps-in-one-process).

With more than one `[[app]]`, or with `hostnames`, the host name chooses the app:

| Request | Answer |
| --- | --- |
| Unknown host, or a second host on the same connection | `421` |
| No `Host`, or two | `400` on HTTP/1.1, `421` on HTTP/1.0 |
| A full address in the request line, with another host than `Host` | `400` |
| The app's node is starting again | `503` with `Retry-After` |
| The app was deleted | `503` |

`Forwarded` and `X-Forwarded-Host` are ignored, and `x-wasmkeep-*` headers from
clients are removed.

**Health checks:**

| Check | Send | What it says |
| --- | --- | --- |
| Is this app ready? | `GET /_wasmkeep/ready` on the public port, with one of its hostnames as `Host` | For this app only: check each one |
| Is the process alive? | `GET /_wasmkeep/health` on the public port, with any host | Not that an app is ready |

The metrics port has only `/metrics`.

**Each app has its own node id, lease and restarts.** If one stops, the others go
on. It starts again after 1 s, then waits longer each time, up to 60 s.

**Apps share the node fairly.** This covers actors in memory (`--max-instances`),
public connections, front requests, uploads and restores. Each app has an equal
part, and half of it is always free for that app. The rest can be used by others
until the app needs it. `min-resident` changes the part that is always free for
actors.

## What stops the node at start

The node opens no port when the file has one of these. The error names the file,
the line and the key.

- An unknown key, or an invalid name or hostname.
- The same app, node id or hostname twice, or two apps with data in one place.
- An app limit above the node's, or `min-resident` values that are too high
  together.
- Several apps, or one with `hostnames`, without a `node-id` for each and a
  cluster listener, or with `--cluster-plaintext accept`.
