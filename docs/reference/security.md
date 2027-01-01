# Security model

What WasmKeep protects, from whom, and what it does not protect.

> **Run only code that you trust, or code from people you trust.**
> The sandbox protects a node from an actor with bugs. It is no promise against
> somebody who attacks it on purpose: all actors of a node share one process,
> and side channels such as Spectre are not covered. There has been no
> [independent audit](#audits).

## Who can do what

| Who | Can | Cannot |
| --- | --- | --- |
| Anyone who reaches the HTTP port | Send requests and open WebSockets to actors of `open` classes, and create such actors by naming them. Reach existing actors of `existing` classes | Reach `internal` classes. Create actors of `existing` classes. Pass for an actor or a node. Go past the limits below |
| An actor | Use its own database, alarm, sockets and settings. Call other actors of its app. Make HTTP requests to public addresses | Read files or the node's environment. Open sockets. Reach private networks or cloud metadata. Touch another actor's data. Run past its limits |
| A node of the cluster | Sign calls to other nodes, take actors over, write the bucket | Trusted: nothing stops it |
| **Whoever can write the bucket** | **Everything:** data, deploys, the cluster secret | Trusted: nothing stops them |
| Whoever can read the bucket | Read all data that is not encrypted, and the cluster secret | Read [secrets](#secrets) or [encrypted state](../deploy/encrypting-an-app.md) without the key |

One bucket prefix is one circle of trust. Every node on it uses the same cluster
secret, whatever app it serves.

## Your part

- **Set the access of each class.** The default for `--actor` and `deploy` is
  `open`: any request can create an actor. Use `existing` or `internal` where you
  can. A [project file](project-file.md) defaults to `internal`.
- **Open `--listen` only to a proxy that you trust.** It passes `X-Forwarded-*`
  on as they come, and has no limit for each address. A node without a proxy
  uses [`--https-listen`](../deploy/https.md).
- **Keep the metrics page and the cluster port private.** Only Prometheus and
  other nodes need them. The metrics page has no password.
- **Limit who can use the bucket.** Give backups a role that can only read.
- **Give the bucket's keys and the secrets key only to the service's account.**
- **Protect the node's log.** Actors can print secrets.
- **Put apps that do not trust each other in different processes**, with
  different bucket prefixes and credentials.

## Limits at a glance

These limits stop a hostile client or an actor with bugs. They are the defaults,
for one process, and the code enforces them. All the others are in
[Limits](limitations.md) and [WebSocket limits](socket-limits.md).

| A client | Limit |
| --- | --- |
| That stops reading its answer | Closed after 60 to 120 s; a WebSocket ends with 1006 |
| Connections for the node | 10,000 (`--max-connections`). More wait |
| HTTPS port | 256 connections (`--max-connections-per-address`) and 16 handshakes for one address, 10 s for a handshake |
| Certificate checks on `--http-listen` | 20 a second, 5 for one address |
| Metrics page | 16 KiB of headers, 10 s to send them, 60 s for a connection |
| Messages waiting for one address | An eighth of its app's bytes (`--max-queued-bytes-per-client`) |
| Channel control frames | 64 at once, then 16 a second, else closed with 1008 |
| Upload by link | Stopped after 60 s without data, or below 16 KiB/s after 30 s |

An IPv6 network of 64 bits counts as one address. The limit on clients that stop
reading is exact on Linux (x86-64, 64-bit Arm and RISC-V). Elsewhere it can take
about ten minutes. Behind a proxy, it is the proxy that reads.

| An actor | Limit |
| --- | --- |
| One event | 50 ms of CPU (`--cpu-budget-ms`), 2 s of CPU for SQL (`--sql-cpu-budget-ms`), 30 s in all |
| Memory | 128 MiB for each of at most 2 linear memories |
| Host objects held at once | 4,096. In the worst case, they make the node hold about 512 MiB, plus the requests it was sent |
| SQLite memory for the node, sorts included | 4 GiB (`--sqlite-heap-bytes`). Shared: one big statement can make others fail. Fit it to the machine's memory |

## What a client can reach

- **Access rules** are set for each class: `open`, `existing`,
  `existing:NAME,...` (those names may also be created), and `internal`
  ([ADR 0010](../adr/0010-who-may-create-an-actor.md)). They come with the
  deployed version, so new code never runs under old rules. A rollback that opens
  a class again needs `--allow-reopen`.
- **Headers named `x-wasmkeep-*`** from a client are ignored or removed. Only a
  node says who calls.
- **The HTTPS port** also removes `Forwarded`, `X-Forwarded-*` and `X-Real-IP`
  from clients, and writes its own. It answers 421 for a name without a
  certificate.
- **The metrics page** answers only to an IP address, `localhost` or a
  [name that you allow](../operate/monitoring.md#metrics), so that a web page
  cannot read it through a browser. If it does not listen on loopback, it also
  answers to a name without a dot, such as `node1`.
- **A WebSocket** is hidden from the actor until the actor has accepted it. Close
  messages never carry errors of the node.

### Rate limits

A project's [limits](project-file.md#limitsname) refuse a request before its
body is read and before any of your code runs.

- **They count for each node** and start again when it restarts.
- They know a client by its address: IPv4, or an IPv6 network of 64 bits.
  Forwarded addresses are not trusted. **Behind a proxy, all clients look like
  one.** Use a header that your proxy always overwrites, and let nobody reach the
  node without it.
- A header is not a password. A client that chooses its own can have as many
  identities as it likes.
- The node remembers 65,536 clients at most, 4,096 for an app. Somebody with more
  addresses than that can get past the limit.
- Before the limit is checked, a request can cost one bucket read to find an
  actor. **Clients that try many random names can so cause bucket reads.**
- A node that cannot read an app's limits refuses its public requests with 503.

They do not stop a flood of the network or of connections. Use a firewall or a
service in front for that. [Why it works this way](../adr/0036-per-node-ingress-rate-limits.md).

### Channels

A [channel socket](../adr/0050-channels-several-actors-over-one-websocket.md)
carries several actors over one connection.

- **The front decides on each channel.** Accepting the socket allows no actor.
- **A cookie from the handshake can be out of date** when a channel opens. If your
  front keeps it, check the session again for each channel, and check `Origin` at
  the handshake.
- The front sees only the path, `Host`, `Origin`, and the handshake headers that it
  asked to keep. It does not see that your proxy signed the user in.
- **Your proxy does not see the path of a channel.** If the proxy closes a path,
  leave it out of the front's list, or check it in the front.
- **The end of a session does not close its channels.** Your app must do that, for
  example with [`disconnect`](../build/hot-actors.md) in a big room.
- One client connection can hold 33 sessions and run 4 fronts at once. Lower
  `--max-channels-per-socket` if that is too much.

## What an actor can reach

**The host.** An actor has only the functions of the `wasmkeep:actor` interface.
File and socket interfaces that a toolchain adds do nothing.

**The network.** Outbound HTTP goes to public addresses only. The node checks the
address that it connects to, after the name lookup, and verifies TLS. It refuses:

- private networks, loopback and cloud metadata;
- the node's own addresses, public ones included, since a firewall in front of
  the machine does not see that traffic;
- ports that browsers block, such as SMTP, FTP and SSH.

To open something, use `--allow-outbound RANGE`, `--allow-outbound-port PORT` or
`--outbound-ca FILE`. An allowed address is open on every HTTP port. Prefer
`actors.call` for your own actors.

A refusal looks like a DNS error or `destination-ip-prohibited`. The node's log
says which address. To see whether a name leads back to this machine, run this on
the node. A route that starts with `local` does.

```sh
for host in shop.example.com api.example.com; do
  getent ahosts "$host" | awk '{print $1}' | sort -u | xargs -n1 ip route get
done
```

**This does not cover everything.** Close these with a firewall:

- the public address of a container's host, or one behind NAT, unless
  `--advertise`, `--cluster-advertise`, `--blob-link-base` or a listener gives it
  as an IP address. A name there is not looked up;
- the public addresses of the other nodes, if their firewall trusts this machine;
- an IPv6 range routed to the machine through an interface other than loopback,
  once the route's MTU is below 65,536. Another host can cause that. Route the
  range with `dev lo`.

Databases and brokers have their own list,
[`--allow-connection`](../connect/connections.md).

**The log.** What an actor prints is escaped and limited, so it cannot fake
entries, flood the log or send commands to your terminal. It can print secrets.

Error texts of PostgreSQL, MySQL, Redis and Valkey go to the log, and not to
the actor, which gets a code and a neutral text. They can contain row values, user names
and hosts. The connection's password is removed from them if it has 8 bytes or
more.

### SQL

- An actor cannot attach another database, load an extension, create temporary
  tables, or use a PRAGMA outside a fixed list. Virtual tables are limited to
  full-text search and R-Tree.
- WasmKeep's own tables, `_wasmkeep_*`, can be neither read nor changed. Their
  names and structure show in `sqlite_master`.
- A statement is stopped once the event's SQL CPU or time is used up. **One step
  on a very large value ends first**: up to 0.4 s in our measurements, on 8 MB.
- A statement that is stopped between two steps while it writes rolls the open
  transaction back. One stopped inside a function such as `replace` or `LIKE`
  only fails.
- `GLOB`, and `LIKE` on a `COLLATE NOCASE` column, cannot use an index here.
  In place of `path GLOB 'a/*'`, write `path >= 'a/' AND path < 'a0'`.

SQLite is built [with a few changes](../../vendor/libsqlite3-sys/README.md) that
make these stops possible.

## Between nodes

- **Traffic is encrypted.** Nodes talk over a port of their own with mutual TLS
  1.3 ([ADR 0011](../adr/0011-node-to-node-mtls.md)). Each node publishes its
  certificate in its lease, and the others accept no other one. This is the
  default: a cluster node without `--cluster-listen` refuses to start.
- **Calls are signed** with the cluster secret, which is read from the bucket and
  never sent. A signature covers the target, the path, the body and the time. It
  holds for a minute, and works once.
- **On the public port**, a signed call counts as a request from outside.
- A node that starts [checks](../deploy/buckets.md) that the bucket refuses
  conflicting writes. Without that, two nodes could run one actor, so it does not
  start.
- **Data read from the bucket is checked.** A restore refuses files without a
  checksum or with a wrong one, and a history too large for the database limit.

**`--cluster-plaintext accept` turns this protection off.** The node then takes
calls from other nodes on its public port too, and uses plain HTTP with nodes that
have no cluster port. Anyone on the path can read that traffic and change answers,
and anyone who can read the bucket can sign calls. Use it on a private network
only. It is each node's own setting, so check the flags of all of them.

The record of used signatures does not survive a restart. A node therefore refuses
calls signed before it started. That assumes the old process has stopped: if you
start its replacement elsewhere while it still serves, a call could be used on
both.

### Shut a node out

```bash
wasmkeep cluster fence NODE --bucket s3://BUCKET/PREFIX
```

The process stops at its next heartbeat. The other nodes stop trusting it when
they next look, within seconds, and can take its actors 15 s after its last
heartbeat. If the process serves several apps, only the app with this node id
stops, and it starts again by itself. A request it had already sent still runs to
its end, but it gets no answer.

**This stops the process, not the machine.** If a service manager starts it again,
it is trusted again. If the machine is compromised:

1. Stop its service and keep it from starting again.
2. Fence the node, with each node id that it had.
3. Change the bucket's credentials.
4. Replace the cluster secret, `cluster/secret` in the bucket, if somebody may
   have read it.
5. Change the [secrets](#secrets) that it held.

**Do not delete the node's lease object instead.** The node stops, but its actors
stay blocked until a fence. If the object is already gone, fence the node all the
same: its actors are then free after about 55 s.

## Several apps in one process

Apps in one [node file](node-file.md) share the process: a crash, the engine, the
memory and the processors. Limits for each app, and the turns that
[long SQL](limitations.md#long-sql) takes, help against a noisy neighbour, **not
against a hostile one**. Put apps that do not trust each other in different
processes.

Such a process chooses the app by hostname only. It removes all `x-wasmkeep-*`
headers on its public port, asks a proof for each call between nodes, and refuses
`--cluster-plaintext accept`.

Apps that share a bucket prefix have their own folders, but the same cluster
secret and the same nodes list. Anyone who can write the prefix can write all of
them.

## Configuration and secrets

There are three ways to give an app its settings:

| Way | Where it is kept | For secrets? |
| --- | --- | --- |
| `--env CLASS=FILE`, `--front-env`, `--connection` | In a file on the node. Never in the bucket, the data directory or the log | Yes |
| `wasmkeep secrets` | In the bucket, encrypted | Yes |
| `wasmkeep deploy --config CLASS=FILE`, or `config` in the project file | **In the bucket, in plain text** | **No** |

`--env` wins over the others for the same name.

**Files must be private, or the node refuses to start.** A file with secrets is
accepted if it is:

- `0600` and owned by the service's user, or
- `0640` and owned by another user, such as root, with the service's group.
  Every member of that group can then read it.

This holds for the secrets key too, whose other owner can only be root. A secret
from Kubernetes or Docker Swarm needs
[its mode set](../deploy/where-to-run.md#secret-files-in-a-container). The credentials
files of `backup` and `actor restore`, and the files given to `secrets set` and
`secrets reset`, only cause a warning. The node does not check access control
lists: look at them with `getfacl`.

**What the node writes** is private to its user. It creates `--data-dir` with mode
0700, and warns if an existing one is open to others. All that it creates in there
is 0600, or 0700 for a directory, from the start, whatever the umask. What was
there before keeps its rights. Compiled code in `--cache-dir` is used only if
nobody else can write it. The change feed's files follow your umask, unless the
app is encrypted.

### Secrets

`wasmkeep secrets` encrypts each value with a key that you keep outside the bucket
([ADR 0016](../adr/0016-secrets-in-the-bucket.md)).
[How to use it](../deploy/deploying.md#secrets-in-the-bucket).

- **It protects from** anyone who can read the bucket or a copy of it. They see
  neither names nor values, and cannot forge or move them.
- **It does not protect from** anyone who can write the bucket. They can deploy
  code that reads the secrets and sends them out.
- **The key also protects the private keys of
  [your certificates](../deploy/https.md#where-the-key-is).** Whoever has the
  secrets key and can read the bucket can pass for your site until those
  certificates end.
- **A new key does not change the values.** Whoever had the old key and a copy of
  the bucket can still read them. After a leak, change the key, then the values
  too. Then order new certificates with `wasmkeep certificate retry --replace`,
  and revoke the old ones at the authority. Do both steps of
  [the key change](../deploy/deploying.md#change-the-secrets-key) with the same
  version of `wasmkeep`.
- **A node that cannot open the newest secrets** refuses the app with 503 and
  gives its actors to a node that can. If it cannot read them at all, it does so
  after 30 s. While the whole bucket is away, it keeps the secrets that it has.

**The cluster secret is in the bucket in plain text.** Someone who can read the
bucket and reach a node can make [file links](../build/files.md) with it: to
download what the bucket shows anyway, or to upload a new file, never over an
existing one. An app whose files are encrypted does not accept such links.

## Operator history

[The record of changes](../operate/changes.md) shows who says they made a change.
**It proves nothing about the person.** Anyone with full bucket keys can write a
false name or a false result.

- A bucket policy that allows only new objects under `changes/`, and no deletes,
  keeps old records safe from that role. It does not stop invented ones, and old
  records are then no longer cleaned up.
- For stronger proof, keep a copy elsewhere and use the bucket's access logs.
- `--allow-unrecorded` can leave a gap.
- Records and saved usage show the names of apps and operators, traffic and times
  of activity. Records also show machines and actors, and an actor's name can be
  personal data. Limit who can read them. A backup needs neither.

[The rights to grant](../deploy/buckets.md#rights-for-the-record-of-changes).

## Known gaps

- **Actors of a node share one process.** This is not safe for code from people
  who may attack you.
- **An actor or class can use up its app's share of a node:** memory slots,
  connections and sockets, unless a [limit](limitations.md) is for each actor.
- **The host's own work is not all counted.** Of it, only SQL has a CPU budget. The
  rest is bounded by the 30 s of an event. `webhook.verify` is the heavy one: some tenths
  of a second for a body of 16 MiB and 8 secrets. An app that does this in many
  actors at once slows SQLite and name lookups for the other apps.
- **A deleted actor of an `existing` class can be woken again from outside**, as an
  empty one, for a day after its last write (`--ended-record-age-secs`).
- **`--cluster-plaintext accept` allows traffic between nodes without
  encryption**, and nothing in the cluster shows that a node uses it.

## Audits

We have reviewed the HTTP front door, the guest boundary, the signatures between
nodes, uploads and local files ourselves. **There has been no independent audit.**

## Reporting a vulnerability

Report it privately through the repository's
[security advisories](https://github.com/WasmKeep/wasmkeep/security/advisories/new),
not in a public issue.
