# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- [Schedule a backup](../deploy/backup-and-restore.md#schedule-a-backup)
  daily or every few hours. The timer checks the full copy in the archive
  and reports the last verified time. Retention is optional.

- Operators can [limit each app](../deploy/several-apps.md) on a node.
  Set its request rate and burst, guest and SQLite CPU per event, and the
  number of SQLite calls at once. Metrics show limits, refusals and waits.

- **[Scheduled jobs](../scheduled-jobs.md)** call an internal actor on a cron
  schedule, with saved retries and run IDs for deduplication. `app jobs` lists,
  inspects, pauses, resumes and starts runs. Jobs require a versioned app,
  upgrade floor 0.26 and support on every live node; local `wasmkeep dev` does
  not run them. Examples cover Rust, TypeScript, Go, Python, C and Zig.

- Nodes and commands [prefer fast bucket connections](../deploy/buckets.md#connection-choice)
  and close idle ones that stay slow. Busy lanes never hold up a request.
  Set `WASMKEEP_BUCKET_PREFER_FAST=0`
  to turn this off (#1153).

- Two metrics say what the pause after a node's death is made of:
  [`wasmkeep_takeover_seconds`](../monitoring.md) (how long after the actors were
  free they were fenced and taken) and `wasmkeep_restore_part_seconds` (the listing,
  the reads, what the witness held).

- **A node can serve HTTPS itself**, for a server without a proxy in front:
  `serve --https-listen` with a certificate that you bring (`--tls-cert`,
  `--tls-key`). A renewed one is taken without a restart, and no connection
  closes for it. `--http-listen` sends clients on from plain HTTP and answers
  certbot's challenges. On this port the node tells the app the client's address,
  the host and the scheme itself, whatever the client says of them, and one
  client address may hold 256 connections. The end of a certificate is a metric,
  a line of `wasmkeep cluster status` and an alert. [The guide](../deploy/https.md),
  and [when a proxy is less work](../deploy/https.md#https-without-a-proxy).

- A node says how far its **clock is off** from the other nodes', and warns from 1 s on. `cluster
  status` and `wasmkeep_clock_offset_milliseconds` show it, and the alert `WasmKeepClockOff` tells you
  after five minutes. Nothing else changes: it is for you to set the clock
  ([details](../protocols/leases.md#a-clock-that-is-off)).

- **An app can be encrypted in the bucket from its first deploy on, with its files:**
  `wasmkeep deploy --encrypt --secrets-key FILE --key-is-backed-up COPY`, or `encrypt = true` in the
  project file, on the first deploy or with `--recreate`. What its actors store and what it writes
  as files is then encrypted before it leaves a node, in the bucket and so in your backups, and it
  takes nothing in the clear. The app's code does not change. Every download goes through a node,
  and a file that is written again gets another `etag` each time, also with the same content. For
  good, and only for an app that begins so: the files of one that is there cannot be encrypted yet.
  [How, and what it costs](../deploy/encrypting-an-app.md#a-new-app-with-its-files).

### Changed

- A dead node's actors are free **when its lease and the grace end**, about 15 s after
  its last heartbeat, and not at the next round of heartbeat reads, up to 3 s
  later. The other nodes look at that moment, with one read for each dead node, and
  not all at once.

- An actor with a **long history** is taken over sooner after its node died. The
  bucket lists 1,000 objects at a time, and a restore now asks for all parts of that
  listing at once if one takes 100 ms or longer. With a bucket at a provider in another
  town, 10,000 objects were listed in 0.8 s and not in 4.2 s. Such
  an actor's history is now also read while its node is only suspected dead, which
  was left out for more than 4,096 objects. Such a restore makes one
  listing request more, and `wasmkeep_bucket_requests_total` counts each part.

### Fixed

- **Security: a header `x_wasmkeep_caller`, with `_` for `-`, reached an actor and the front** on
  `--listen`, in a process of one app, since 0.1.0. The node removed only `x-wasmkeep-…`. Some
  libraries read both spellings as one, so a client behind a proxy that lets such headers
  through could pass for another actor to a guest that uses one. Both spellings are removed now,
  on every port, and from what a guest sends with `actors.call` (but the SDKs' five names, as
  they are spelled). The SDKs of WasmKeep read the exact name and were not concerned.

- **A link to a file of an app whose files are encrypted is signed under the secrets key.** Links
  to a node were signed under a key from `cluster/secret` alone, which lies in the bucket: with it,
  whoever can read the bucket and reach a node could have made a link, and had the node open any
  file. No release encrypted files, so nothing that was given out changes; for every other app
  links stay as they are, and [what a reader of the bucket can do with one](../security.md#configuration-and-secrets)
  is written down. `webhook.verify` is named in the security model as host work that no budget
  counts.

- **`wasmkeep secrets set`, `unset`, `reset` and `rotate-key` tell the age of what they delete by
  the bucket's clock,** and no more by the clock of the machine they run on. With a clock an hour
  ahead, the tidy-up at the end of one command could delete the set that a second command had just
  written and not yet made current, and `secrets/current` then named nothing: the app's nodes
  stopped it after 30 s, until the next `secrets set` or `reset`. `rotate-key --finish` could
  likewise delete the set before the current one, or one above it, too early. Each of these
  commands now writes and removes one small object under `probe/clock/`.

- **Commands tell which nodes are live by the bucket's clock,** and no more by the clock of the
  machine they run on. With that clock 10 s ahead, every node passed for stopped, and the checks
  that ask something of each live node passed with nobody asked: `state seal` encrypted an app
  beside a node without a secrets key, which then refused it; `cluster upgrade finalize` raised a
  floor beside an older node; `app format --enable`, a minute ahead, switched the format while
  nodes ran. With the clock behind, nodes that had stopped passed for live. This holds for
  `deploy`, `app delete`, `state`, `secrets`, `app format --enable`, `cluster upgrade finalize`,
  `cluster drain`, `actor move`, `actor restore` and `map`. Each writes and removes one small
  object under `probe/clock/` and takes its date; if the bucket gives none, the command stops and
  says so. `cluster status`, `diagnose` and the other commands that only read still go by the
  machine's clock, and so does `backup restore` where it asks which nodes are live (its waits
  already count by the bucket's dates). A node goes by its own.

- `wasmkeep cluster forget` tells how long ago a node stopped by the date the bucket gave its
  lease, against the bucket's clock. On a machine 41 s ahead it removed the lease of a node right
  after its stop, and a `backup restore` of the whole app begun then did not wait for what that
  node had still sent. An object under `nodes/` that cannot be read is now removed as a released
  lease is, by a mark written on the version that was read: a node that started under that id
  meanwhile keeps its lease.

- `wasmkeep app delete` says when its two late listings are due by the bucket's clock.

- **`wasmkeep app delete` beside `wasmkeep deploy --recreate`.** A delete that had read the
  tombstone, and then stood still or was overtaken by a second delete and a `--recreate`, went on
  to delete the objects of the new app and its `recreated` marker. Now each round of deletes
  begins with a write of the app's change marker and a new look at the tombstone, and sends
  nothing later than 20 s after, counted on a clock that goes on while the machine sleeps, by a
  client that sends no request twice. `--recreate` waits 41 s after that marker, as after the
  tombstone, and looks at it once more before it takes the tombstone away. `recreated` is left
  alone by a delete. A `--recreate` of 0.25 or earlier does not wait for the marker.

- `wasmkeep state seal --rewrite-current` without `--oldest` wrote the line when a live node
  remembered the number, though its help says that it only shows. It writes nothing now, and
  names the number to pass.

- `wasmkeep state status --help` said that files are never encrypted.

- `wasmkeep state seal --rewrite-current` no longer marks an app as encrypted when the line it
  writes says `unused`. After a full stop of such an app its nodes refused it (`refused=half-way`),
  until `state give-up-sealing` or `state seal`.

- A node whose **disk is full** can now free what it holds for other nodes, and hand over the
  writes of a node that died. Both had to write a few bytes first, so actors with `writes = "peer-held"`
  could stay down until somebody made room (#1154). The node keeps 4 MiB for this, and
  `wasmkeep_witness_reserve_missing` says when they are used ([details](../protocols/witnesses.md#a-full-disk)).
  **A node on an almost full disk now holds no new writes for others,** where one of 0.25 did until the
  disk was full. Those writes wait for the bucket. The node logs it once.

- A **stop within 40 s after a start** was never complete, on a bucket that honours `If-Match`
  on a delete, so the next start waited about 15 s. A delete that the bucket refused counted as one
  that may still land, and each start of 0.21.0 and later sends one to find out what the bucket
  honours.

- Successfully loaded compiled components refresh their cache timestamp,
  so unchanged components reused by deployments are not always the first
  evicted when the cache reaches its size or entry limit (#1122).

- Lease reads that cross a fence write are distinguished from older bucket
  copies in logs and monitoring guidance, without changing lease decisions
  or aggregate read counters (#1136).

- A failed command-marker read preserves pending operator-command retries,
  so the next successful read can retry even when the marker is unchanged.

- A node still checking its app during startup leaves `map check` requests
  available for a ready node, or for retry within the command's time limit,
  instead of claiming them and immediately reporting "not checked" (#1134).

- `state give-up-sealing` bounds each attempt to restore the encryption marker
  when sealing finishes concurrently. A silent bucket now leads to an explicit
  warning that the marker may be off, even with the bucket client's timeout
  disabled, rather than leaving the command stuck (#1142).

- `app usage` no longer warns just because the latest run has not ended.
  In the current reporting period it warns once samples are more than two
  sampling intervals overdue. Unfinished earlier runs and past periods remain
  visible, as do gaps while peers were writing.

- A sharded-map repair waits for a restored target to resolve its closed range
  before finishing. If the target cannot answer in time, the repair asks to be
  continued with the map held; its final report includes any older rows that
  block the incoming copy.

- A file that a guest was writing in parts when its node crashed stayed on that node's disk, if
  the app moved away and did not start there again. Any start on that data directory
  removes it now. While it is written, only the node's own user can read it.

- The guide for [three nodes behind one DNS name with Caddy](../deploy/front-door.md#dns-round-robin-with-caddy)
  said that each node gets a certificate of its own. That can fail, at the first one or weeks later at the
  renewal. It says now what the three need: one shared place, the DNS challenge, or a certificate you bring.

- A test that runs [once for each death](../build/testing.md) failed now and then with "does not save the
  same each time it runs" where two actors worked at once and saved in another order. Each actor's saves
  are now counted by themselves.

- A node whose **clock was set back** while the bucket did not answer kept its actors for
  longer than its lease allowed, and another node could take them meanwhile. Its lease now
  also ends by a clock that nobody can set.

- **An app whose state was encrypted, deleted and created again under the same name, still
  opened the old app's state** if somebody with write access to the bucket had kept a copy and put
  it back. Our record of the encryption said that it does not. `deploy --recreate` now gives such an
  app a new data key and takes nothing under an older one. For that it needs the
  secrets key: `wasmkeep deploy --recreate --secrets-key FILE`. Without it, it refuses and
  changes nothing. Use the command of 0.26 for it: an older one still creates the app without a
  new data key. Did you do this with 0.22 to 0.25?
  [Two commands close it](../deploy/encrypting-an-app.md#deleting-the-app-and-using-its-name-again).
