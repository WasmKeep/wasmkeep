# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- [Dead letters page by page](../kv-and-queues.md#queues), from any place, and their deletion, in every SDK
  with a queue client (#480). The queue's class needs the new SDK too; an older one refuses the calls, and the error says so.
  A dead letter has a new field, `body_omitted`: its body did not fit in the call, and [must not be sent again](../kv-and-queues.md#queues) as the empty one that came.

- [Schedule a backup](../deploy/backup-and-restore.md#schedule-a-backup)
  daily or every few hours. The timer checks the full copy in the archive
  and reports how old the last verified one is, from when its copy began. Retention is optional.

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

- **Before you finalize a cluster to 0.27, upgrade every machine that runs `wasmkeep` commands**, a backup host for one. From
  that floor on, an encrypted app's floor record [numbers its mark](../cluster-upgrades.md), so that a late request cannot take it off. A
  `wasmkeep backup` older than 0.27 does not read that, and completes no run. The plan of `cluster upgrade finalize` names those apps.

- A workflow instance says which SDK wrote its values. A class that moved between Rust and TypeScript now
  [refuses the other's instances](../languages.md#the-sdks-own-tables), and does not go on with wrong values. Instances from before go on as they are (#480).

- A queue, a key-value store and a workflow class answer a call that their SDK does not know with `501` and the
  class to build again. It was `404`, which a caller could take for a missing key or instance (#480).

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

- **A database actor took `COMMIT` after a byte order mark for an ordinary statement.** The handler of
  `wasmkeep_sdk::db` refuses `BEGIN`, `COMMIT`, `ROLLBACK` and the like, since each request is one
  transaction. SQLite reads a byte order mark (U+FEFF) as a space, the check did not: such a statement
  ran, ended the request's transaction, and what came before it in the batch was kept while the rest ran
  each on its own. A read request could keep a write that way. The check now reads the mark as SQLite
  does, in requests and in migrations.

- **The MySQL example gave a customer the order number of somebody else** if both sent the same `Idempotency-Key`.
  It compares the key, the customer and the item now, and answers 409 if one differs; so does the SQLite example. The
  NATS example answers 409 for a key that the stream knows, as the stream cannot say what was sent under it. **If you
  copied one of them, copy the change** ([MySQL](../connect-mysql.md)).

- **`backup prune` with the wrong prefix could delete another app's backups.** Of a `--from` that holds
  no archive, it took the folder `data/` for one and removed everything in it that was older than a day.
  It now removes nothing unless it finds an archive there, and refuses one with
  something else in `data/` or `runs/` ([details](../deploy/backup-and-restore.md#prune-an-online-archive)).
  0.25 and older do this: check the prefix before you prune with one.

- `backup prune` took any folder under `runs/` of an archive for a backup that did not end, and removed
  it, so **what somebody else had put there was lost**. It now removes a run only if its `started` or
  `complete` names it, as a backup writes them, and says what it leaves alone. A name that no backup
  writes stops it, and nothing is removed.

- A backup of an app with **encrypted files** was made, and verified, without the data key of a file if
  the bucket had lost that key and no actor needed it. No backup is made now: the error names the key
  and the file. `backup verify` refuses such a backup
  ([details](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket)).

- A backup of an **encrypted app whose data keys could not be read** was made without them if the app
  had encrypted files and no actors, so its files could not be opened. No backup is made now.
  Give the credentials that read `formats/<tenant>/<app>/state-keys/`.

- **`wasmkeep app delete` could delete objects of an app that was created again meanwhile,** if it stood still, as on a
  laptop that sleeps, or ran beside a second `app delete` and a `deploy --recreate`. It now deletes in rounds of 20 s at
  most, each after a new look at the app, and `--recreate` waits until 41 s after the last round began (it is written down under `probe/delete/`). A `--recreate` of 0.25 or
  older does not wait: do not run one beside an `app delete`.

- **Commands tell which nodes run by the bucket's clock,** and no more by the clock of the machine they run on. With
  that clock 10 s ahead, every node passed for stopped, so the checks that ask something of each node asked nobody:
  `state seal` could encrypt an app beside a node without a secrets key, and `cluster upgrade finalize` could raise a
  floor beside an older node. With `app format --enable` it took a minute. This holds for the commands that write; each
  writes and removes one small object under `probe/clock/`, and stops if the bucket gives no date. `cluster status`,
  `diagnose` and `backup restore`, where it asks which nodes run, still go by the machine's clock, so keep that one right.

- **`wasmkeep secrets set`, `unset`, `reset` and `rotate-key` tell the age of what they delete by
  the bucket's clock,** and no more by the clock of the machine they run on. With a clock an hour
  ahead, the tidy-up at the end of one command could delete the set that a second command had just
  written and not yet made current, and `secrets/current` then named nothing: the app's nodes
  stopped it after 30 s, until the next `secrets set` or `reset`. `rotate-key --finish` could
  likewise delete the set before the current one, or one above it, too early. Each of these
  commands now writes and removes one small object under `probe/clock/`.

- **An app whose state was encrypted, deleted and created again under the same name, still
  opened the old app's state** if somebody with write access to the bucket had kept a copy and put
  it back. Our record of the encryption said that it does not. `deploy --recreate` now gives such an
  app a new data key and takes nothing under an older one. For that it needs the
  secrets key: `wasmkeep deploy --recreate --secrets-key FILE`. Without it, it refuses and
  changes nothing. Use the command of 0.26 for it: an older one still creates the app without a
  new data key. Did you do this with 0.22 to 0.25?
  [Two commands close it](../deploy/encrypting-an-app.md#deleting-the-app-and-using-its-name-again).

- A node whose **clock was set back** while the bucket did not answer kept its actors for
  longer than its lease allowed, and another node could take them meanwhile. Its lease now
  also ends by a clock that nobody can set.

- **An alarm of a `peer-held` class could stay undelivered after an accepted loss.** An alarm that came due
  just as an event moved or cleared it had its old index entry removed while that event was on the witness
  alone. If owner and witness were then both lost and the loss accepted, the state that came back still had
  the old alarm, and nothing listed it. The entry now stays until the bucket has the event.

- **Queues could lose or repeat work after a crash.** A push queue answered a send before its alarm was kept, so if the
  node died just then the message waited until the next send. A lease could be forgotten after it was handed out, and an old or
  settled one could still remove a message. Each of these is one durable write now, so a lease costs one too
  ([details](../kv-and-queues.md)). Queues that are there already need nothing. **Build your app again with the new SDK.**

- **A write to KV or a queue that may have been made was called refused** when the storage failed after it, or the answer
  could not be read. All SDKs now say that the call failed, which means "it may have happened".

- **Redis Cluster:** a write that was sent on to another node could run after a later write to the same slot, and
  win. Such a command now answers `TRYAGAIN` instead.

- **PostgreSQL, MySQL and Redis Sentinel:** work could still go to a server that was no longer the primary, after a
  failed batch or during a change of primary. The change is now seen before anything is sent.

- A **stalled clean-up of a connection** could turn a confirmed commit, or another complete answer, into a timeout.
  The answer now stands.

- **`actor export --require-owner-match` and `actor read` with it accepted a write that no client was
  told of.** A segment whose upload got no answer, given up by its owner and landed afterwards, was
  exported if the ownership record was still at its generation. The record says where the acknowledged
  writes ended, and the export is now refused if the newest segment is not there.

- **A page of a room that had no message yet could stop receiving for good.** A page that was away for
  longer than the room keeps epochs (65 wake-ups, about an hour in a quiet room) was told a reset at
  position 0, took the position before it, and had every later request refused with `400`: it joined
  again for ever and showed nothing that was published afterwards, until it was reloaded. The room now
  names the position after its head when it has no message, which keeps a page of an older
  `@wasmkeep/sdk` right too. The room handler of every SDK reads the `n=-1` of a page that is in that
  state as a position before all others, and the reset it is answered puts the page right without a
  reload. The browser client stands at the head after a reset, with a room of an older release too, and
  reads a kept position below 0 as 0. Deploy the app's rooms and front; pages need nothing.

- **[Channels](../concepts.md#channels-several-actors-over-one-socket):** a message could arrive before its channel was open; a message sent while the actor
  moved could end the subscription for good; credit could stay unsent; and the notice before a node stops could be
  shorter than announced. A message over 1 MiB is now refused to the actor that sends it, and the other channels of
  the socket stay open.

- **A KV client's read cache could be older than its limit:** the time that a call took did not count. It counts
  from before the call now, in every SDK.

- **KV values close to 16 MiB that an older release stored** could not be read by a client. They come in two calls
  now; shard and client need this release.

- **A workflow's input close to 16 MiB** was accepted and could then not be read again. It is read in parts, and an
  input over 16 MiB less 256 bytes is refused with `413` before anything is stored.

- `wasmkeep map repair` that ended could delete the note of the next repair, which had begun in between.

- **An HTTPS certificate renewed without one of its IP addresses** was taken, and that address stopped working. It is
  refused as one that lacks a name is.

- **Two runs of `install.sh` at once** could each install what the other had downloaded. Each has its own file now, and
  one at a time puts it in place.

- Calls to databases, message servers and actors that had **run out of time while they waited** could still be sent.
  The time limit is checked again just before; for a PostgreSQL transaction it includes the wait for a connection.

- NATS, S3, Redis Cluster and PostgreSQL answers with a malformed field are refused instead of read as a default,
  such as a JetStream message taken for new. A range that S3 refuses inside a file is an error, not an empty file.

- The NATS guide and SDKs called a request without responders **safe to send again**. That holds only if your
  services never answer a bare 503 themselves ([details](../connect-nats.md)).

- Two channel paths with a rate limit on the same header made its value count as sent twice, and the socket was
  refused.

- A node with several apps started with more `min-resident` places promised than its open-file limit allows. It now
  says so and does not start.

- With few connection places left, a port that nobody used could hold the last one, and another port took no
  connection.

- A call in a batch that was given up kept its part of the size limit, so another call could fail as too large.

- A node that withdrew `witness` could be overlooked for 10 s more. Of two readings at once, the
  slower one could replace the newer answer with its older one, and an answer counted from its
  arrival, not from its question. Tenures of a `peer-held` class named a witness meanwhile.

- The sweep of a deleted actor's files could take a `peer-held` actor for not deleted while its
  witness alone had the write that says so. It now waits for the bucket to have it.

- **A message could reach a page up to 45 s late on a room edge that had just started.** A page that
  joined before the edge had its first push read the head over HTTP. A message published between that
  and a first push without messages was in neither, and the page got it only with the next message or
  its next keepalive. The edge now tells such a page the head, as it tells the sockets it kept through
  a hibernation, and the page fetches what it lacks.

- **A channel could stay closed after a network loss during a move.** When a node asks the browser's
  channel client to move to a new socket, some channels are still on the old one for a moment. If both
  sockets were then lost, the second loss replaced the first one's delay, and the channels of the first
  were never subscribed again. Every channel that is nowhere is now subscribed again when the delay ends.

- **A migration whose commit could not be made durable was reported as failed.** The database actor
  answered `migration-failed` with "nothing of the request ran" and refused the same list for 30 s,
  though the migration was applied on the node and usually became durable soon after. It now answers
  `unknown-outcome`, which every client reads as a call whose outcome is not known, and remembers
  nothing: the next request reads what is applied. `db::migrate` in an actor's own `on_init` says the
  same.

- **A link to a file of an app whose files are encrypted is signed under the secrets key.** Links
  to a node were signed under a key from `cluster/secret` alone, which lies in the bucket: with it,
  whoever can read the bucket and reach a node could have made a link, and had the node open any
  file. No release encrypted files, so nothing that was given out changes; for every other app
  links stay as they are, and [what a reader of the bucket can do with one](../security.md#configuration-and-secrets)
  is written down. `webhook.verify` is named in the security model as host work that no budget
  counts.

- `backup verify --deep` ended well for a backup that has encrypted files and no data keys, though it
  opened none of them. It gives no verdict now and exits 2.

- Messages and values near 16 MiB were stored and could then not be read. The limit is 16 MiB less 64 KiB now, and what
  is stored already can be read. A lease returns fewer messages when they would not fit in one answer.
  A stored message that fits in no call stopped its queue. It goes to the dead letters now, without
  counting an attempt ([details](../kv-and-queues.md#queues)).

- A KV cache kept a value for longer than its lifetime if the write had waited. It takes the time from the shard now.

- **An HTTPS certificate that is renewed for fewer names** was taken, and the names that it lacks stopped working. It is refused
  now, the one before stays, and the log and `wasmkeep_https_certificate_refused` name what would be lost.

- `install.sh --require-signature` accepted a program that was there already, if it only said that it was of the right version. It
  compares it with the signed release now.

- The [copy script for one server](../deploy/single-node.md) could miss a file that changed while it ran, without a word. It
  now stops with an error. **If you use it, save the new one.**

- Workflows in Rust and TypeScript with more than 16 MiB of saved results could not go on. They are read in parts now;
  nothing changes in what is stored.

- The TypeScript SDK dropped a U+FEFF at the beginning of a text, so two names of events could become one.

- `wasmkeep map repair` could set aside the shard to which it had just moved a range. A check reads the shards
  of a map at once but not at one moment, and could show the target from before the end of the move and the source from after
  it. Nobody then served that range until it was opened again with `clear-aside`. No row was lost.

- `wasmkeep map repair` stopped with Ctrl-C said "run this again", and the next run could be refused until it was given
  `--take-over`.

- The time that actors are in memory, in `app usage`, stopped at a limit after some months on a busy node.

- `backup restore --resume` with the ID of a restore into an empty prefix that was **aborted** said that
  it was done. It fails now, and says that it was aborted.

- `backup verify` without the secrets key ended well for an encrypted app that has files and no actors,
  though nothing was opened. It gives no verdict now and exits 2.

- A backup kept the **old content type** of a file that was stored again with the same bytes and
  another one. The next backup now has the new one. For that it asks the bucket once for each file that it does
  not read again (a `HEAD`), and later only for those written since.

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

- A failed command-marker read preserves pending operator-command retries,
  so the next successful read can retry even when the marker is unchanged.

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

- `--cache-dir` removed the compiled component of an app that never changes before those of apps deployed later, also while it was
  running, so the next start compiled it again. What the node runs now stays, and what is used is not old (#1122).

- `wasmkeep map check`, `map repair` and the commands for jobs could end with `this node has not yet checked whether its app was
  deleted` seconds after a node had started. Another node takes the call now, or the command waits (#1134).

- Two reads of a node's lease that crossed while another node fenced it were logged and counted as old answers of the bucket.
  They no longer are; what a node decides has not changed (#1136).

- `wasmkeep state seal` and `state give-up-sealing` could wait without end while they put the mark of an encrypted app back.
  Each try has a limit now, and the message says how to look and what to run (#1142).

- `wasmkeep cluster forget` tells how long ago a node stopped by the bucket's dates. On a machine 41 s ahead it removed
  the lease of a node right after its stop, so a `backup restore` begun then did not wait for what that node had still
  sent. An object under `nodes/` that cannot be read is removed only in the version that was read.

- `wasmkeep app delete` says by the bucket's clock when its two late listings are due.

- `wasmkeep state seal --rewrite-current` without `--oldest` wrote the line with the number that a live node
  remembered, though its help says that it only shows. It names that number now, and writes nothing.
