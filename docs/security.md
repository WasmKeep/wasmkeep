# Security model

What WasmKeep protects, against whom, and how; what it does not do yet. The
limits below are enforced by the code (each has a test), not aspirations.

> **Alpha.** Run code you trust, or code from people you trust. The
> Wasm sandbox protects the host from buggy actors; it is not yet a promise
> against a determined, hostile tenant (side channels such as Spectre are
> out of scope until a process- or VM-per-tenant tier exists).

## Who can do what

| Party | Can | Cannot |
| --- | --- | --- |
| Anyone who reaches the HTTP port | Send requests and open WebSockets to actors of `open` classes (creating actors by naming them), and to existing actors of `existing` classes | Reach `internal` classes; pass for another actor or node; create actors of `existing` classes; hold connections, bodies or sockets past the limits below |
| An actor (tenant code) | Use its own database, alarm, sockets, configuration; call actors of its tenant; make outbound HTTP to public addresses | Read files, open sockets, see the node's environment, reach private networks or cloud metadata, touch another actor's data, crash the host, run past its CPU, wall-clock, memory and SQL limits (see the SQLite sandbox below) |
| A node of the cluster | Sign calls to other nodes; take leases; write the bucket | (Trusted: nodes and the bucket's owner control the cluster) |
| Whoever can write the bucket | Everything: data, deploys, the cluster secret | (Trusted) |

## Limits at a glance

Each value is the default; where it is set is in the last column (paths are
under `crates/`). Per-node and per-app limits are local to a node's process.

| Scope | Limit | Value | Set in |
| --- | --- | --- | --- |
| Request | Head size, header fields (431 past either) | 64 KiB on the wire, 100 fields; node headers get 24 KiB and 32 fields more | `wasmkeep-server/src/http.rs` (`MAX_REQUEST_HEAD_BYTES`, `MAX_REQUEST_HEADERS`, `HOP_RESERVE_*`) |
| Request | Body | 16 MiB (413) | `http.rs` (`MAX_BODY_BYTES`) |
| Connection | Response write waiting with no byte taken by the client, then closed (a WebSocket ends 1006) | 60 s, up to 120 s after the last byte taken | `http.rs` (`WRITE_IDLE_TIMEOUT`) |
| Connection | Metrics listener: head, header read, write idle, lifetime | 16 KiB, 10 s, 10 s, 60 s | `http.rs` (`METRICS_*`) |
| Node | Connections | 10,000 (`--max-connections`) | `wasmkeep-server/src/fds.rs` |
| Actor | WebSockets | 1,000 | `wasmkeep-server/src/socket_limits.rs` (`per_actor`) |
| App | WebSocket sessions, relays included | 50,000 (`--max-sockets-per-app`) | `socket_limits.rs` (`per_app`) |
| Node | WebSocket sessions | 50,000 requested (`--max-sockets-per-node`), less the descriptor budget | `socket_limits.rs`, `fds.rs` |
| Socket | Bytes queued toward the client | 256 messages or 4 MiB | `wasmkeep-server/src/websocket.rs` (`MAX_QUEUED_BYTES`) |
| Client address | Bytes queued toward its sockets | an eighth of its app's; an empty socket may always queue one message of up to 16 KiB past the shared ceilings | `socket_limits.rs` (`CLIENT_SHARE`, `QUEUE_FLOOR`) |
| App, node | Bytes queued toward clients, all sockets | the app's share of the node's; 1 GiB (`--max-queued-bytes-per-node`) | `socket_limits.rs` (`DEFAULT_QUEUED_BYTES`, `queued_bytes_per_app`) |
| Channel socket | Channels, subscribes in flight, bytes queued | 32 (`--max-channels-per-socket`, at most 256), 4, 16 MiB (`--max-channel-bytes-per-socket`) | `wasmkeep-server/src/channels.rs` (`ChannelLimits`) |
| Channel socket | Control frames from the client | 64 at once, then 16 a second (1008 past it) | `wasmkeep-server/src/channels/socket.rs` (`CONTROL_*`) |
| Guest | Host resources (handles) held at once | 4,096 | `wasmkeep-server/src/guest_tables.rs` (`MAX_GUEST_RESOURCES`) |
| Guest | A `wasi:http` `fields`, and an outbound response's head or trailers | 64 KiB | `guest_tables.rs` (`MAX_GUEST_FIELDS_BYTES`) |
| Guest | `actors.call` headers, path and headers, chain | 96, 62 KiB, 16 callers | `wasmkeep-server/src/actor/routing.rs` (`MAX_CALL_*`) |
| Guest | Event CPU, SQL CPU, wall clock | 50 ms, 2 s, 30 s; the last two stop SQL between two steps, and a step on values of 16 MiB can take some tenths of a second | `wasmkeep-server/src/actor.rs` (`wall_per_event`), `wasmkeep-storage/src/db.rs` (`max_sql_cpu_per_event`); the front's CPU is `front.rs` (`DEFAULT_CPU_BUDGET`) |
| Guest | Log lines: per instance, per app, per process | 50, 1,000, 5,000 a second; 4,096 bytes a line | `wasmkeep-server/src/guest_log.rs` |
| Actor | Outbound HTTP in flight, name lookups | 16 (256 per node), 4 (32 per node); half of each node budget per app with several apps; none past the event | [concepts](concepts.md) |
| Actor | Database size, value, query result | 1 GiB, 16 MiB, 16 MiB | `wasmkeep-storage/src/db.rs` (`max_db_bytes`, `max_value_bytes`, `max_result_bytes`) |
| Actor | Write-ahead log between captures | 256 MiB | `db.rs` (`max_wal_bytes`) |
| Statement | Compiled instructions (`quota-exceeded`) | 2,000,000 | `db.rs` (`GUEST_MAX_VDBE_OPS`) |
| Node | SQLite heap, temporary data included | 4 GiB (`--sqlite-heap-bytes`, at least 64 MiB) | `db.rs` (`DEFAULT_SQLITE_HEAP_BYTES`) |
| Instance | Streamed file writes open at once | 16 | `wasmkeep-server/src/blobs.rs` (`MAX_OPEN_WRITES`) |
| Instance | Streamed file reads open at once, all closed at the event's end | 16 | `blobs.rs` (`MAX_OPEN_READS`) |
| App | Spooled file bytes | 1 GiB (at least one `--max-blob-bytes` file, at most half the node's) | `blobs.rs` (`APP_SPOOL`) |
| Node | Spooled file bytes | 4 GiB (at least two such files) | `blobs.rs` (`NODE_SPOOL`) |
| Upload link | Idle body, then minimum rate after 30 s (408) | 60 s, 16 KiB/s | `wasmkeep-server/src/blobs/serve.rs` (`UPLOAD_*`) |
| Node | Signature records (cluster port, public port, forwarded proofs) | 500,000, 50,000, 4,096 | `wasmkeep-server/src/cluster/signing.rs` (`MAX_SEEN*`) |

## Layers

**Front door** (`crates/wasmkeep-server/src/http.rs`)
- 30 s to send request headers, and idle limit between kept-alive requests.
- Request heads: 64 KiB, counted as on the wire (request line, and each
  header's name, value and 4 bytes of framing), and 100 header fields;
  over either, 431. That is about the guest field cap below, which counts
  a few dozen bytes more per entry. Node headers (`x-wasmkeep-*`) are not
  counted, but both ports read at most 24 KiB and 32 fields of them on top,
  the room a hop to another node needs (a node's hops reach the public
  port too unless `--cluster-plaintext refuse`). So a guest holds at most
  88 KiB and 132 fields of a request's head, node headers it ignores
  included.
- A response write that waits 60 s with no byte taken by the client (one
  that stopped reading) closes the connection. Only a waiting write counts:
  kept-alive connections and idle WebSockets are not cut. What counts is what
  the client's system acknowledged, not what the node's own send buffer had
  room for, and it acknowledges in steps of about its receive buffer: a
  reader that takes less than that in 60 s can be cut, as before, and now at
  the second look at the latest. The node looks when a write begins to wait
  and then every 60 s, so a client that takes nothing more (it stopped, or
  its link is down) is cut 60 to 120 s after its last byte. A client that is
  cut sees the connection close in the middle of the answer, a WebSocket
  ends 1006. The node counts it in `wasmkeep_write_idle_cuts_total`, and
  says so in its log at debug level only (`connection error`).

  The node knows what was acknowledged on Linux, on x86-64, 64-bit Arm and
  RISC-V. Elsewhere, macOS included, it offers the waiting bytes to the send
  buffer instead, which may take them ten times in a row, about ten minutes,
  with no room reported in between. Behind a proxy it is the proxy that takes
  the bytes, so the limit is about the proxy. The cluster port has the same
  limit, and the metrics listener one of 10 s. `--listen` has no per-address
  connection cap: behind a proxy or load balancer every client shares its
  address.
- The metrics listener (`--metrics-listen`) answers `421` unless the
  request's `Host` is an IP address, `localhost` or a name under it, a name
  given with `--metrics-host` (`[listen] metrics-hosts`), or, when the
  listener is not bound to loopback, a single-label name. Its request heads are at
  most 16 KiB, a scraper has 10 s to send them and to take a page, and a
  connection lasts at most 60 s.
- The [HTTPS port](deploy/https.md) (`--https-listen`), for a node without a
  proxy: 10 s for a handshake, and 256 connections for each client address
  (`--max-connections-per-address`; an IPv6 network of 64 bits is one client),
  shared with `--http-listen`, more closed before their handshake. An address has 16
  handshakes under way, and all of them compute on a quarter of the cores. The two
  ports leave a tenth of `--max-connections` (256 at most) to `--listen`. A host that
  no certificate is for gets 421. An open
  WebSocket is counted by the socket limits alone. What a client says of its
  address, host and scheme (`Forwarded`, `X-Forwarded-*`, `X-Real-IP`) and every
  `x-wasmkeep-*` header is dropped, and the node sets `X-Forwarded-For`, `-Host`
  and `-Proto` itself. `--listen` passes the first ones on as they come: open it to
  a proxy only.
- `--http-listen` answers a certificate authority's question for a name whose
  [certificate the nodes order](deploy/https.md#automatic-certificates) from the
  bucket: one read for a token that looks like one, for those names only, and at most
  20 a second, 5 for one client address.
  The node asks the authority over HTTPS alone, follows no redirect, and reads at most
  1 MiB of an answer.
- 10,000 connections per node (`--max-connections`); more wait in the
  kernel backlog. Accept errors back off instead of spinning.
- Request bodies: 16 MB (413 when declared larger; a failed read past it).
  What a handler leaves unread is read and discarded, within the same
  16 MB and for at most 30 s after the handler let go of the body
  (not the body of a request sent with `Expect: 100-continue` whose
  handler read none of it: it is never asked for, see
  [concepts](concepts.md)).
- WebSockets: 1 MiB per client message, 256 messages or 4 MiB queued per
  client, requested defaults of 1,000 sockets per actor and 50,000 sessions
  per node (including relays), configurable with
  [socket admission options](reference/socket-limits.md) and reduced by the
  descriptor budget; zero refuses every WebSocket at that scope. Per-app
  isolation requires `--max-sockets-per-app` (or `SocketLimits::per_app`)
  below the effective node cap; its default alone does not isolate apps.
  Over capacity: HTTP 503 with `Retry-After: 5`. Opening and closing sessions
  retain capacity; idle clients are pinged then closed.
  A socket is invisible to the actor's other events until
  `on-websocket-open` accepts it. Close reasons never carry host errors.
- `x-wasmkeep-*` headers from clients are stripped or ignored: only the host
  sets who is calling. None reaches the front, none the front sets reaches
  the client, and none a guest sets on `actors.call` reaches the callee (but the
  SDKs' five headers for key-value stores, queues and sharded maps, which the
  host gives no meaning).

**Who may create an actor** (ADR 0010): per class, `open` (default),
`existing` (outside requests reach only existing actors; nothing is created
for unknown names), `existing:NAME,...`, or `internal` (actors only).

**The guest sandbox**
- Capabilities: only what the `wasmkeep:actor` world imports. Filesystem and
  sockets interfaces that toolchains import anyway are inert (no
  directories, every socket and lookup refused).
- CPU: 50 ms of guest CPU time per event (the thread's own CPU time, so
  other threads sharing the core are not charged to the guest), and 2 s of SQL CPU per event
  (SQLite runs in the host, so it has its own budget, measured with the
  thread's CPU clock and enforced inside a statement); wall clock 30 s per
  event (also for a front request, response included). The front has
  its own CPU budget, `--front-cpu-budget-ms` (50 ms by default), and its
  own slots in the instance pool (`--max-front-requests`).
- Memory: 128 MiB per linear memory, 2 memories and 32 core instances per
  component; resident actors capped at the instance pool less the front's
  slots (90% by default), the least recently active idle one hibernating
  to make room. Outside its linear memory, a guest holds at most 4,096
  host resources at once (handles: requests, headers, bodies, streams,
  pollables), and a `wasi:http` `fields` it builds, or copies to change,
  at most 64 KiB (counting a few dozen bytes per entry on top of its names
  and values). Past either, the call traps: the event fails, and an
  actor's instance is replaced by a fresh one at its next event. A
  response to an outbound request fails past 64 KiB of head (status line
  and headers), and its body past 64 KiB of trailers. An `actors.call`
  carries at most 96 headers and 62 KiB of path and headers as written on
  the wire (else `too-large`), so that it fits a client's head cap on
  another node with what the host adds, and a chain of at most 16 callers
  (else `failed`). A body a guest writes queues at most 64 KiB in the host
  until it is sent (writes of at most 32 KiB at a time). So a guest that
  fills its table with requests it never sends, each with full headers
  and a full queue, holds about 512 MiB per instance (4,096 × 128 KiB)
  in the worst case. A request it was sent carries the headers its client
  sent, bounded by the front door (see above); one that keeps those
  requests instead of dropping them holds up to that each.
- Outbound HTTP: public addresses only (the host resolves, checks and
  connects to the checked address; TLS verified against the name), and
  not the node's own: what a machine sends to its own public address
  passes no firewall in front of it, so a guest would reach the services
  closed only there, the metrics page included. The node's own addresses
  are those of the machine (of its container, in one) and the ranges routed
  to it, asked of the kernel at each connection, and the IP addresses in
  what the node listens on, `--advertise`, `--cluster-advertise` and
  `--blob-link-base`.
  `--allow-outbound` and `--outbound-ca` open specific internal services;
  an address allowed is open on every port HTTP may use, and a range
  allowed includes the node's own addresses in it.
  Check destinations on each node, from inside the container's network
  if applicable. On Linux, a route starting with `local` reaches this machine.

  ```sh
  for host in shop.example.com api.example.com; do
    getent ahosts "$host" | awk '{print $1}' | sort -u | xargs -n1 ip route get
  done
  ```

  Allow each address you need, including both IPv4 and IPv6 if using both.
  A refusal can look like a DNS error for a name, or `destination-ip-prohibited`
  for an address. Check the node's log. Prefer `actors.call` for your own actors.

  What this does not cover, for a firewall on the machine itself:
  - the public address of the host of a container, or one behind NAT,
    unless one of those settings gives it as an IP address (a name in them
    is not resolved: it may be a proxy's or a CDN's, which guests may
    call);
  - the public addresses of the other nodes. Traffic to them leaves the
    machine, so a firewall in front of them sees it, but one that trusts
    the cluster's machines lets it in;
  - an IPv6 range routed to the machine through another interface than
    loopback (`ip -6 route add local RANGE dev eth0`), once the MTU of the
    route to an address of it is below 65,536: set so, or lowered by an
    ICMPv6 Packet Too Big, which another host can forge. Route the range
    with `dev lo`, which has no such limit on Linux 5.7 or later (nor before
    it, if the node has `CAP_NET_RAW`);
  - connections to databases and brokers, whose addresses the operator
    gives, and which have a list of their own (`--allow-connection`).
  The ports browsers block are refused too (the Fetch standard's list:
  SMTP 25, 465 and 587, FTP, SSH, IRC and other non-HTTP services), since
  a crafted HTTP request can drive some of those servers;
  `--allow-outbound-port` opens one. 16 requests in flight per actor, 256
  per node, and 4 name lookups per actor, 32 per node; with several apps
  in one process each app holds at most half of the node's. A request
  is cut when the event that sent it ends, so a response kept past it
  holds no slot.
- What a guest prints reaches the node's log within a line rate: 50 a
  second per instance by default (`--guest-log-rate`), 1,000 per app and
  5,000 per process on top of it; past a rate, lines are dropped and
  counted. It is logged after a fixed `guest output` message, as the last
  field of its line (`line="..."`, after the app, the actor and the stream),
  cut at 4,096 bytes a line once escaped. Quotes and backslashes are
  escaped, and so are controls, format characters (bidi controls,
  zero-width ones) and line separators, in the text and in actor names, the
  errors of failed events and traps (a name with a space or `=` is quoted):
  a guest cannot flood the log, start a line of its own, add fields to its
  line, reorder what a terminal shows or send terminal escapes. What it
  prints is its choice, secrets included, so the node's log is as
  sensitive as the actors make it.
- A SQL server's error text (PostgreSQL, MySQL) never reaches the guest,
  which gets the codes and a text of the node's own; it goes to the
  node's log, where a guest can choose much of it (`SELECT '...'::int`).
  Those lines have their own rate, 50 a second per app (bursts of 100)
  and 1,000 per process, dropped past it and counted in a warning; the
  text is escaped as guest output is and cut at 4,096 bytes once escaped,
  and the binding's password, quoted verbatim, is replaced if it is 8
  bytes or more (a shorter one is not: the marker would confirm a
  guess), with the pool's own password after a rotation. Each whole
  occurrence is replaced before the text is cut, so one across the cut
  is replaced whole, and a start of the password at the cut is left as
  written: replacing it would confirm a guessed start. It can name
  the database user and client host and quote row values.
- A Redis or Valkey server's error text gets the same treatment: the
  guest keeps only its first word, when it is 1 to 16 letters `A-Z`
  (`WRONGTYPE`, `NOSCRIPT`; else `ERR`), then a text of the node's own,
  in a `server` error, a pipeline's or a block's result, an error inside
  an array and a refused block alike. The text goes to the node's log
  under the same rate, escaping, cut and password replacement.

**SQLite sandbox** (`crates/wasmkeep-storage/src/db.rs`)
- No `ATTACH`, `VACUUM`, extensions, `fts3_tokenizer`, or temporary
  tables, views, triggers or indexes (ordinary ones are allowed, but not on
  host tables); virtual tables limited to fts3/fts4/fts5/rtree;
  pragmas from an allow-list; defensive mode; `trusted_schema=OFF`. Any
  other authorizer action is refused.
- Host tables (`_wasmkeep_*`) invisible to guests: a guest can neither read
  nor write them, nor give a table, view, index or trigger such a name or
  `_wasmkeep` itself (a virtual table so named would have its module's own
  tables under the prefix), rename onto one, or declare a foreign key to a
  host table. Their names and
  schema (not their rows) show in `sqlite_master`, which stays readable:
  guests read their own schema there (a migration checks which tables
  exist). Host statements run with
  triggers and foreign key enforcement off, so they run nothing a guest
  wrote.
- `dbstat` and `sqlite_dbpage`, SQLite's tables that describe the database
  file, are refused to guests: they list every table with its sizes.
- If the database contains objects with reserved names or foreign keys to
  host tables, WasmKeep logs them once per process at open (a
  warning naming a few of them) and left as they are: nothing is dropped
  or renamed, the actor opens, and its backups and exports verify (only an
  object holding a host table's own name fails verification). The guest can neither change them (drop,
  alter, reindex, or a new object naming one) nor read a table or view so
  named, so a renamed table's rows are kept but out of its reach; an index
  or trigger so named on one of its own tables keeps working, and a table
  carrying such a trigger cannot be dropped.
- 1 GB per database; 16 MiB per value and per query result. The result
  budget counts text/blob payloads after UTF-8 replacement, column names
  once, and conservative result/row/cell, allocation and vector-capacity
  overhead, including empty values ([details](concepts.md#storage)). A statement
  is stopped once it has run for as long as an event may take (the wall
  clock's 30 s, counted from the statement's own start) or once the event's
  SQL CPU budget is used, whichever comes first. Both are checked every
  100 steps of SQLite's virtual machine, a step on a large value counting for
  more, and at most once a millisecond; in a sort, a `count(*)` and the calls
  whose time grows faster than their input; and inside
  `instr`, `replace`, `trim`, `unhex` with two arguments, `LIKE` and
  `GLOB`. These are the host's, with SQLite's answers, and match
  without recursion, also on the offline connections that verify, read and
  inspect exports (their `integrity_check` recomputes a guest's indexes,
  under the same 5 s deadline). SQLite's own `LIKE` and `GLOB` can narrow
  an indexed search to a prefix; the host's cannot. That changes two
  cases: `GLOB` on a column with the default (`BINARY`) collation
  (`path GLOB 'a/*'` scans the table; `path >= 'a/' AND path < 'a0'` uses
  the index), and `LIKE` on a column declared `COLLATE NOCASE`
  (`name LIKE 'a%'` scans; `name >= 'a' AND name < 'b'` uses the index).
  `LIKE` on any other column never used an index. A stop inside one
  of these functions fails the statement only; it does not roll back the
  guest's open transaction (a stop between steps of a statement that writes
  does). **One step on a very large value ends
  first:** a comparison, or a row of 8 MB written to a full-text table, took
  up to 0.4 s in our measurements, which its size bounds. SQLite as published
  checks in fewer places, and neither stops in the computation of one row nor
  in a sort: WasmKeep builds it with a few changes
  ([what they are](../vendor/libsqlite3-sys/README.md)).
  When an event is cut (its wall clock ends, the node loses the actor's
  lease, or, for a batched class, a clean stop reaches its deadline or
  replication stops), its running statement is stopped at the next of those
  checks.
  Host statements have the same wall-clock limit.
- At most 2,000,000 instructions per compiled statement (past it,
  `quota-exceeded`). SQLite's own limits on columns, function arguments,
  expression depth and compound `SELECT` terms are kept, set explicitly:
  SQLite also applies them when it loads a stored schema, so lower ones
  would make existing databases unreadable. SQLite's heap is capped at
  4 GiB for the whole process by default (`--sqlite-heap-bytes`, or
  `sqlite-heap-bytes` in a node file's `[limits]`; at least 64 MiB),
  temporary data (sorts, materialised subqueries) included, as it stays in
  memory: a statement that needs more fails with `quota-exceeded`. The cap
  is shared, so while one statement holds most of it, others can fail too.
  Size it to the node's memory: the default leaves room for 1,000 resident
  actors' page caches and for statements on 16 MiB values.
- 256 MB of write-ahead log between two captures: past it, statements that
  write fail until the event ends (reads, commit and rollback still run),
  or, when another connection reading the database keeps the log from
  being emptied, until it stops.
  Checked before a statement that writes and while it runs; one stopped
  while it runs rolls back the event's open transaction, as at a deadline,
  and can have written past the cap by what it wrote since the last check.
  Capture reads the log frame by frame and holds only the newest version of
  each changed page, so rewriting the same rows costs no memory (a
  transaction touching many distinct pages still holds them all).
- [Files](files.md#limits) written by streamed writes and upload links
  are spooled to the node's disk within a budget: 1 GiB per app (at
  least one file of `--max-blob-bytes`, at most half the process's) and
  4 GiB per process (at least two such files). An upload link holds its
  whole size before it reads its body, one body per link and node at a
  time, and a body that sends nothing for 60 s or averages under
  16 KiB/s after its first 30 s is aborted. A streamed write holds each
  byte as it is written, an instance has at most 16 open at once, and
  one left open goes when its event ends. A whole-file `put` (16 MiB at
  most) is outside these budgets. Without a bucket, the node-link key
  file is written whole and linked into place, readable by its owner
  only, and refused unless it is a regular file of 32 bytes that its
  group and others cannot open.

**Between nodes** (`crates/wasmkeep-server/src/cluster.rs`)
- Calls carry an HMAC-SHA256 signature (secret from the bucket, never sent)
  over the target node, method, path, the body's SHA-256, caller, chain,
  time and a nonce unique to each send (seeded by random bytes never
  published, so no call can be signed ahead of the node that sends it);
  valid for a minute, accepted once (the replay record expires in order
  and holds up to 500,000 signatures, several thousand calls a second into
  one node). That record does not survive a restart, so a signature dated
  before the receiving node (or its runtime) started, plus the allowed
  clock skew (`max_skew`, for a sender whose clock is ahead), is refused
  with a 503 and signed again, even within its minute. The start is read
  on the monotonic clock, so this node's clock stepping either way after
  it started moves the floor with it. Calls in the first `max_skew` after
  a start, and those of a peer whose clock is behind by d for d longer,
  are refused that way (`wasmkeep_signatures_before_start_total`). This
  assumes the previous process stopped taking calls before its successor
  started, as a restart does; a replacement started elsewhere while the
  old one still serves is not covered. The receiver checks the body
  against it before the actor runs (only a validly signed call is
  buffered). Heartbeats count only under their own key.
- Without a cluster listener, only with `--cluster-plaintext accept` (by
  default `serve` refuses to start a cluster node without one: nodes talk
  over mutual TLS by default): plain HTTP, not encrypted, and responses
  are not signed: keep node-to-node traffic on a private network. A node
  without one warns when it advertises a public address.
- With one (`--cluster-listen`, `--cluster-advertise`; ADR 0011): mutual
  TLS 1.3 to and from peers that also have one, each side's certificate
  pinned in its live heartbeat; no session resumption; the client's pin is
  checked again on every request. The port serves actor paths and the
  health and readiness checks only, and never forwards a request again.
- Revocation: `wasmkeep cluster fence <node>` (ADR 0020) writes a fence
  over the node's heartbeat (its node lease): the running process stops at
  its next heartbeat write, no peer trusts it from its next listing, and
  the actors it held are free 15 s after its last write. A fence revokes
  that process, not the machine: a service manager that restarts it starts
  a new process, which passes its start check once the fence is 15 s old
  and is trusted again. To revoke a machine, also stop its service and
  disable the restart, and rotate what it holds: the bucket credentials,
  and the cluster secret (`cluster/secret`) if it may have been read.
  Deleting the heartbeat does not revoke cleanly: the node stops too, but
  its actors stay held until a fence or a new process with its id. With no
  heartbeat object, the fence `cluster fence` creates is dated 40 s ahead
  of the operator's clock, so that a create the bucket client retried and
  that lands late cannot free the actors of a process started meanwhile,
  and moved to the bucket's own time for that write if that is later (a
  clock running behind would free the actors too early): the actors are
  free about 55 s after the command. A peer stops being trusted
  once its heartbeat is fenced or released, deleted, names a new key, or
  expires (its ttl, three heartbeat periods, plus the
  allowed clock skew); a node that cannot list the heartbeats trusts each
  pin only until its heartbeat's expiry. From then on its handshakes are
  refused, its kept-alive requests get a 503, nothing is sent to it
  (pooled connections included), relayed WebSockets are cut on either
  side within 500 ms, and answers from it or to it (forwarded responses,
  `actors.call`) are not delivered, even if already streaming. A request
  it sent before that still runs to the end: only its answer is withheld.
- `--cluster-plaintext refuse` (the default; [ADR 0011](adr/0011-node-to-node-mtls.md)) closes the plaintext path: a
  node's call counts only on the cluster port. A signed call on the
  public port is treated as an outside client's (access rules apply, no
  caller, no chain, `internal` classes refused), and a valid signature
  there is spent in a record of its own (up to 50,000), which the
  cluster port's checks read, so a plaintext copy is not replayed onto
  the cluster port. That record never fills the cluster port's own
  records: signed calls on the public port, however many, cannot refuse
  a node's calls, takes or alarm hand-offs. Once it is full, new ones are
  dropped (`wasmkeep_signatures_public_dropped_total`), and the cluster
  port's mutual TLS alone keeps
  such a copy out; peers
  without a cluster listener are not used (their actors get a 503 from
  this node), and TLS peers are never reached in plaintext. The forwarded
  header gives no privilege on any port: it only stops a request being
  forwarded again. On the public port of a node that refuses plaintext, and
  of a node without a cluster, where no node forwards anything, what a
  client sends under the forward's names is removed first: the request is
  routed, counted by the ingress limits and seen by the actor as if it had
  none.
- An app is two prefixes, `apps/<tenant>/<app>/` (deploys and secrets)
  and `state/<tenant>/<app>/` (its actors' state), so several apps of one
  tenant can share a bucket prefix without sharing an actor
  ([ADR 0022](adr/0022-app-owned-state-and-the-one-time-migration.md)).
  A node refuses a hop between nodes that names another app. `nodes/`,
  `cluster/` and `control/drain/` stay shared by the prefix: fencing and
  draining name a node, not an app.
- Saved usage reveals app names, traffic and activity times. Scope access
  to [the usage keys](deploy/three-nodes.md) separately. An app backup
  reader needs no access to them. Deleting an app leaves those records
  with the operator for the rest of the retention period.
- One bucket prefix is one trust domain: every node on it signs calls with
  the same cluster secret, whatever app or tenant it serves.

**The bucket** (`crates/wasmkeep-server/src/replica.rs`)
- Restore streams one object and one page at a time; chains that would
  build a database over twice the node's cap, objects larger than such a
  database, and files without checksums are refused; every file's chain
  checksums are verified before the result is put in place.
- Every read of a restore is given up after 5 s of silence and sent
  again, up to three times; then the restore fails and the next event
  restores from a fresh listing.
- A node proves at start, before it writes a heartbeat or takes a lease,
  that the bucket enforces conditional writes: on a throwaway object under
  `probe/`, a create over it and a replace with a stale version must be
  refused. A bucket that ignores them would let two nodes own one actor,
  so it is refused: the node stays not ready and `serve` exits
  (`wasmkeep_cluster::bucket_check`).

## Operator history

[Change history](deploy/changes.md) records a declared operator. A shared
bucket key proves no human identity. Anyone with unrestricted bucket keys
can write anything here, including a false name or a fabricated outcome.

Keep the backup role read-only on the app bucket. `backup create` and
`backup prune` need no access to operator history. Prune needs credentials
only for the archive. Grant the [history right](deploy/buckets.md#change-history)
to the restore role in the target bucket. It also covers resume and abort.

A policy that enforces create only and denies deletion under `changes/`
preserves existing objects against that writer. It still allows invented
requests and a false answer beside an unanswered intent. It also prevents
the command from removing expired records. Give retention to a separate
role if needed. Keep an independent copy for stronger evidence.

An operator can use [`--allow-unrecorded`](deploy/changes.md#emergency-rollback-or-change)
in an emergency. The CLI still tries to save the intent. A failed create
can leave a gap. Keep the incident log separately. Use bucket access logs
for evidence of writes outside this history.

Restrict reads too. Actor names can be personal data. Anyone with
`s3:GetObject` on a record can read them. App, actor class, machine and
operator names are visible too. Keep credentials out of those fields.
For secret changes the history shows how many entries the command
asked to set, unset or reset. It omits secret names, scopes and values,
including connection names and URLs. It also omits key material,
signed links and raw errors.

## Configuration and secrets

`--env CLASS=FILE` (`NAME=value` files, readable only by the server: on
Unix a file is refused at start if other users can open it, if its group
can write it, or if its group can read it while it is the server's user's
own (a server running as root does read root's file that its group can
read). So `0600` the server's user's, or `0640` another user's (root's)
with the server's group, which the service cannot rewrite. The same holds for `--front-env`
files and for `wasmkeep dev`'s local values, which are read with a
warning on a filesystem that keeps no file modes). A `--connection` or
`[dev] connections` file, whose URLs can hold passwords, is judged by the
same rule. The node refuses to start if the file fails it. A secret mounted by Kubernetes or Docker Swarm fails it
unless [its mode is set](deploy/where-to-run.md#secret-files-in-a-container).
A file of bucket credentials given to `backup --to-env`, `--from-env` or
`actor restore --from-env`, or of secrets given to `secrets set --file` or
`secrets reset --from`, is read with a warning when it fails the rule.
Values never reach the data directory, the bucket or the logs; parse errors
name the file and line, never the value.

`wasmkeep deploy --config CLASS=FILE` stores plain configuration in the
bucket, in the clear, as part of the version
([ADR 0013](adr/0013-access-rules-and-config-in-deploys.md)): only for what
anyone who can read the bucket may see (whoever can read it can already
read every actor's data). Comments are not uploaded; names that look like
secrets are warned about without the value; the manifest holds digests,
not values; `Debug` output of configuration shows names only. Node `--env`
values win by name.

**Files on the node.** What the node writes is private to its user. `serve`
and `dev` create a missing `--data-dir` with mode 0700 and warn at start when
an existing one is open to other accounts (they never change an existing
one's mode); the CLI's scratch directories that hold actor data (backup,
restore, actor read and sql, inspect, the feed) are created 0700, and the
history export creates its database 0600. The feed's output follows the
umask, unless it is given a secrets key, for an app that is
[encrypted in the bucket](deploy/encrypting-an-app.md): then its
files are 0600 and its directories 0700. `backup create` creates a missing
`--cache` directory 0700, and its files 0600. The single-node guide sets
`UMask=0077` for the same reason. The component cache (`--cache-dir`) holds
native code the server runs, so it loads an artefact only if the directory
and the file belong to the server's user, are not group- or world-writable,
and are not reached through a symlink; otherwise it compiles again and logs
the command that fixes the directory. New cache directories are created
0700 and artefacts 0600, and an existing artefact others can read is made
0600 when loaded.

`wasmkeep secrets` stores an app's secrets in the bucket, sealed
([ADR 0016](adr/0016-secrets-in-the-bucket.md)): ChaCha20-Poly1305 under a
key derived per app from a 32-byte secrets key, which the operator gives
to the nodes (`--secrets-key`) and to the machine running `wasmkeep
secrets`. The key file is refused if others can open it, or its group, but
for one case: root's file, which its group can only read
(`0440`, `0640`). So it is `0600` and owned by
the service's user, or root's with the service's group, whose every member
can then read it: keep that group to the service. An access control list on
the key is yours to audit (`getfacl`): the group's bits then show the most
the list gives, not to whom, and the node does not read it. It does not
refuse such a file, since systemd's `LoadCredential=` can give a service
root's file that way. Each object opens only at its own bucket
prefix, tenant, app and sequence number. Values come from stdin or a file,
never from the command line, and are never printed or logged.

- **Protects against** anyone who can read the bucket, or its backups:
  they see neither names nor values, and cannot forge or move a sealed
  object.
- **Does not protect against** whoever can write the bucket: they can
  deploy code that reads `env.get` and sends the values out.
- **It seals the private keys of [the app's certificates](deploy/https.md#where-the-key-is)
  too**, those that the nodes order. Whoever has the secrets key and can read the bucket
  can pass for the app's hostnames until those certificates end. After such a compromise
  change the key, have others ordered (`wasmkeep certificate retry --replace`), and revoke
  the old ones at the authority.
- **Changing the key** (`secrets rotate-key`, then `rotate-key --finish`
  once no node holds the old key, which deletes the objects it sealed)
  does not change the values. Whoever held the old key, or a copy of the
  bucket from before, can still open them: after a key compromise, rotate
  the values themselves too ([Changing the key](cluster-deploying.md#secrets-in-the-bucket)). Finish with
  the version of `wasmkeep` that ran the first step: an older one does not
  look at an app's data keys
  ([Finishing a key change](cluster-deploying.md#secrets-in-the-bucket)).
- **A node that cannot open the current secrets** (no key, another key, an
  altered object at once; 30 s without reaching the current set) refuses
  the app's events with 503, hands its actors to a node that can, takes
  none, and reports not ready. Past those windows it never runs an actor
  with an older or empty set; when no node can open them, the app's events
  are all 503.
- `cluster/secret` (node-call signing) is still stored in the clear; a
  bucket reader can sign node calls on a node started with
  `--cluster-plaintext accept`. With `refuse` (the default) node calls
  are honoured only on the mutual-TLS cluster port, whose peers are
  pinned in their heartbeats.
- The same secret signs [links to a node](files.md) for an app's files,
  so a bucket reader who reaches a node can make one, in either mode:
  it downloads what the bucket shows already, or uploads a new file
  where none is (never over one). Not for an app whose
  [files are encrypted](deploy/encrypting-an-app.md#a-new-app-with-its-files):
  its links are signed under the secrets key, and a link signed under
  `cluster/secret` is refused.

Access rules travel with the deployed version too: a node following an app
applies the version's rules, decided with the class each event takes, so
no event runs new code under an old rule or the reverse. `--access` is
refused with `--app` once rules are deployed. A rollback that reopens a
class needs `--allow-reopen`.

## Several apps in one process

A process serving several apps ([the node file](reference/node-file.md))
shares one cluster certificate between its apps' node ids, each of which
publishes its pin. Trust is per node id, not per certificate:

- every hop a node signs names its sender, bound to the hop's signature
  under the cluster secret; on the cluster port the sender's own live
  heartbeat must publish the pin the connection presented, and its answer
  or relayed socket stays trusted only while it does. A healthy app's
  heartbeat never keeps a lapsed sibling's hops or relays trusted;
- a process of several apps requires the sender on every hop and a signed
  proof on every forward, and refuses a refused hop with 503: it never
  runs as a client's request;
- the public port of such a process removes every `x-wasmkeep-*` header,
  and routes by hostname only;
- `--cluster-plaintext accept` is refused with several apps.

The apps share the process's crashes, engine and memory: per-app floors
and ceilings protect against a noisy neighbour, not a hostile one. Put
apps of different trust in different processes.

## Channels

A channel socket ([ADR 0050](adr/0050-channels-several-actors-over-one-websocket.md))
carries many actors over one client connection, so its rules are worth
stating:

- **The front decides each channel.** Accepting a channel socket
  authorises no actor. Each subscribe is checked in one order: its path
  must be one the front's accept listed, and never under `/actor/` or
  `/_wasmkeep/` (raw and resolved forms both tested); the socket's and the
  node's ceilings; the app's rate limits, charged as a `GET` of the path
  with the socket's peer; then the front, on a request the host builds.
  Only the front's hand-off opens a channel. Each channel is its own
  socket to its actor, opened as the front's (inside).
- **Only named headers are shown again.** A subscribe's request carries
  the path, the handshake's `Host` and `Origin`, and the headers the
  front named in `x-wasmkeep-channels-keep`; no other header of the
  client's, nor of a proxy's (a user it authenticated for the handshake's
  path is not vouched for on another path). A rate-limit rule keyed on a
  header reads the handshake's header of that name, which the host keeps
  for that rule only.
- **A kept credential ages.** A cookie valid at the handshake proves
  nothing at a later subscribe: a front that keeps one must check the
  session at each subscribe, and check `Origin` at the handshake. A
  credential that must be fresh goes in the subscribe's query.
- **A proxy's path rules do not see a channel's path.** The front's list
  of paths is where an app states what one socket may reach: leave a path
  a proxy closes out of it, or check it in the front.
- **Ending a grant is the app's.** The host keeps no grant: a session
  that expires does not close the channels it opened. The app revokes
  through its actor, which closes the user's connections (every one of
  them); in a big room with
  [`disconnect`](designing-for-hot-actors.md#take-a-clients-access-away); a new deploy of the front tells every channel socket an older
  front accepted to reconnect.
- **One connection, many sessions.** A channel socket holds a session for
  itself and one per channel (33 at the defaults) and may run 4 fronts at
  once for its subscribes, where a plain socket holds one session.
  `--max-channels-per-socket` lowers both. What those sessions queue is
  bounded by the client address's share of the app's bytes (an eighth),
  and the control frames a socket owes its client are bounded too (past
  them the socket is closed, 1008).
- **The client cannot reach other channels.** Channel numbers are the
  client's and never reach an actor; connection ids never reach the
  client; a frame for a number the socket never subscribed closes the
  socket, and a closed number's frames are dropped.

## Ingress rate limits

An app's [project-file limits](project-file.md#ingress-limits) run before body
consumption, front instance allocation and guest actor work, including
public actor routes and WebSocket handshakes. Forged `x-wasmkeep-*` headers
do not exempt public requests. Cluster-port traffic is authenticated by
mutual TLS. Quotas are local to a node and reset when its process restarts.

Read-only owner hints may precede admission. The `remote_owner` lookup in
`actor/routing.rs` still performs one bucket GET per cold actor name before the
limit check. Over-limit clients cycling random names can therefore cost bucket
reads and owner-hint cache churn, without creating actor state.
If routing selects a remote owner,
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

IP keys use only the TCP peer, with IPv6 aggregated to 64-bit subnet prefixes; IPv4-mapped IPv6
uses the IPv4 key. Forwarded addresses are not trusted or parsed. Behind a proxy,
use its shared IP quota or an edge-overwritten header and restrict direct access
to the node. Header keys are not credentials; a client allowed to choose one can
rotate identities. Header values are hashed and absent from logs and metric labels.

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

If its current or pending version has policies, a node that cannot apply the
deployment refuses public intake with 503, including direct actor requests.
Undecodable manifests also fail closed.

With neither current nor pending policies, ingress admission returns immediately:
it does not change response ordering, capture a front snapshot, or increment rate
counters. Bucket read errors do not invent pending policies; corrupt manifests do.
The metrics endpoint still registers `wasmkeep_rate_limit_requests_total` and
`wasmkeep_rate_limit_active_keys` even when no policy exists, plus the `ingress`
record label in `wasmkeep_signatures_refused_full_total`. These metrics are the
intentional exception to no-policy compatibility.

These limits control app admission. Use edge filtering and connection
limits for floods that can overwhelm the listener or the network before
app admission runs.

## Known gaps

- Hostile multi-tenancy: every actor of a node shares one process (see the note above).
- Node-to-node traffic goes over mutual TLS by default
  ([ADR 0011](adr/0011-node-to-node-mtls.md)): a node in a cluster needs
  `--cluster-listen` and `--cluster-advertise`, and refuses plain HTTP
  between nodes. A node started with `--cluster-plaintext accept` opens
  the plaintext path again: without a listener it reaches peers at their
  plain address, and with one it stays reachable, signed calls included,
  on its public port; there a response to a call is not signed, and
  someone on the path can read traffic and change responses. Refusing
  nodes still serve outside clients on the public port as usual, and the
  mode is not published: nothing stops a node from being started in
  `accept` mode later, so each node's flags are what count.
- Host work other than SQL (encoding sends and HTTP, WebSocket frames) is
  not charged to any CPU budget; it is small per call, and the wall clock
  bounds it. One call is not small: `webhook.verify` hashes its body once
  for each secret, up to 8 times 16 MiB (some tenths of a second), on a
  thread of its own, as often as an event calls it within its wall clock.
  An app that does so on many actors at once takes threads that SQLite
  and name lookups of the other apps wait for.
- In a cluster, a deleted actor of an `existing` class can be woken from
  outside (as an empty actor) until its ownership record is removed, a day
  after its last write by default (`--ended-record-age-secs`).
- Limits are per node unless the table above says per app or per actor.
  Within an app, one class or actor can use the node's whole
  share (instance pool, connections, sockets), bounded per actor only where
  noted above. Apps of one process, of one tenant or of several, share the process's limits, and per-app
  limits keep one app from using another's share, not from a hostile one.

## Audits

Internal reviews have covered the front door, guest boundary, cluster
signatures, uploads and local files. There has been no independent
third-party audit.

## Reporting a vulnerability

Report privately through the repository's security advisories, not in a
public issue.
