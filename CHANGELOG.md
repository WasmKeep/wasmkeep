# Changelog

Changes to WasmKeep, newest first. Before 1.0, any minor version (0.x) may
change the `wasmkeep:actor` WIT world, the formats in the bucket or the
command line; its notes say what changed and how to move.

The text under a version's heading is its GitHub release text
(`.github/workflows/release.yml` copies it).

## 0.17.5 (2026-12-22)

**Upgrade soon if a node runs guests you do not fully trust and gives them a
Redis, Valkey, MySQL, MariaDB or PostgreSQL connection:** what those
connectors let through is checked more strictly.

### Added

- **`wasmkeep backup restore --from-env FILE`** opens the archive with its
  own `AWS_*` settings, read as `backup create --to-env` reads its file and
  with the same refusals. An archive in another account, region or endpoint
  than the target no longer has to be copied next to it first. The pin and
  an in-place restore's undo run are written to the archive, everything else
  to the target. A restore begun with it records the archive's endpoint, and
  is resumed only from there. Without the flag nothing changes.
- **`wasmkeep actor restore --from ARCHIVE --from-env FILE`**: the same for one
  actor. The run's pin is written to the archive; the staged database and the
  request go to the live bucket, where `--resume` finds them.

### Changed

- **Redis: the words of a command are checked.** A command's name is
  limited to the characters a command can have: 1 to 64 of `A-Z`, `a-z`,
  `0-9`, `_`, `.`, `|` and `-`, which module commands (`JSON.GET`) fit.
  So are a sub-command of `SCRIPT` or `FUNCTION` and the options of `XREAD`
  and `XREADGROUP`, which are now read with their values: a group or a
  consumer may have any name, and an option the node does not know is
  refused. Keys, values and other data are not restricted.
- **Redis: `SWAPDB` is refused,** and so are `PUBLISH` and `SPUBLISH` to a
  channel starting with `__sentinel__:`. The guide says why the database
  index is not a boundary, and which channels to give a script's user.
- **SQL connectors: the statement checks follow each server's own rules**
  for comments and white space (MySQL, MariaDB and PostgreSQL). A statement
  with an executable comment (`/*!`) holds no `;` after it but a last one.
  On MySQL and MariaDB, a block of statements (`IF`, `CASE`, `LOOP`,
  `WHILE`, `REPEAT`, `FOR`) is refused, and a statement other than a plain one (`SELECT`,
  `INSERT`, `CREATE`...) must be one statement whatever the server's
  `sql_mode` makes of a backslash.
- **A connection URL file others can open is warned about,** once at start:
  a `--connection` file, or `wasmkeep dev`'s `[dev] connections` file, that
  fails the check `--env` files have (other users can open it, its group can
  write it, or its group can read it while it is the server's user's own).
  It is still read. **0.18 will refuse it.** The warning gives the fix:
  `chmod 600`, or `0640` for root's with the server's group.
- **Guest SQL cannot read `dbstat`** (nor `sqlite_dbpage`), or create a table
  of that name. `wasmkeep actor sql` still can.
- **`trim(x, set)` takes no memory beside its arguments,** however large the
  set.

### Fixed

- **`wasmkeep actor restore` of a large actor works in a bucket with a
  prefix.** Since 0.5.0, when the database to restore made 8 MiB or more and
  `--bucket` had a prefix (`s3://live/prod`), the command sent it to the wrong
  key, next to the prefix instead of under it. It printed `Restore requested`
  and exited 0, no node ever found the database, and the request expired after
  50 minutes (`--resume` then says that it left no outcome). The actor was not
  restored; it kept its data and went on serving. Run such a restore again with
  the `wasmkeep` of 0.17.5; the nodes need no upgrade for it. Each attempt left
  a copy of the actor's database in the bucket, in the clear, which nothing
  removes: for `s3://live/prod`, list `s3://live/prodstate/` and delete what is
  under its `<tenant>/<app>/restores/`. A bucket without a prefix was not
  affected.
- **A failed `wasmkeep actor restore` removes what it staged**, whichever
  request failed. Before, a request that could not be written left the database
  until a node removed it, an hour later at most.
- **`backup create`, `backup restore` and `backup prune` read `AWS_*`
  variables only**, as every other command does. Since 0.5.0 they also took a
  setting's name without its `AWS_`: a `BUCKET` in the environment made them
  refuse to run (`bucket override forbidden`), and an `ENDPOINT`, `REGION` or
  `TOKEN` meant for another program changed the bucket's settings.
- **A malformed line of a `--to-env` file no longer prints its text.** A line
  such as `AWS_SESSION_TOKEN: abc==` split at the `=` inside the value, and the
  error repeated the token. Errors now give the file and the line number, never
  any part of the line; so do those of the S3 client about a value. The same
  slip in an `--env`, `--front-env`, `--config` or `[dev] env` file could show
  a name, only for a value with a control character: fixed too.
- **An archive copied under another prefix is read.** A run names its chunks
  with the prefix it was written under, so a copy elsewhere was refused as
  `invalid/duplicate chunk`, and listed as `incomplete or invalid`. Each
  chunk is now read at its place in the copy, under the same digest and
  membership checks. The archive format is unchanged: older versions read new
  archives, but still refuse a moved one.
- **The install guides verify the current release.** The signing identity in
  the single-node and the container guide's `cosign` commands was v0.9.0's,
  so the check failed on a genuine download. The version bump now moves it.

## 0.17.4 (2026-12-22)

### Fixed

- **`Admin::clear_aside` no longer reopens a range while a shard is
  silent.** It refuses to reopen a target's incomplete copy while the
  source holds a range over it, but a source that did not answer `check`
  was not counted. Reopened then, the map read clean once the source was
  back, and dropping the source's copy lost the rows only it held. It now
  refuses until `check` is complete. Rebuild the class that calls it with
  the 0.17.4 SDK.
- **Secret-store errors say why a bucket request failed.** Since 0.17.1
  every failure without a category of its own read `provider request
  failed`. It is now followed by the reason: cannot connect, timed out,
  interrupted, a wrong region's redirect, or the HTTP status. The
  provider's own text and the request's URL are still left out.
- **The docs name the current release again.** README's install command,
  the C and Zig SDK archives, the roadmap and the limitations page still
  said 0.17.1 after 0.17.2 and 0.17.3, and the toolchain page 0.14.1. The
  version bump now changes them, and the version check fails when one of
  them names another version.

### Development

- The mixed-version check knows 0.17.2 and 0.17.3, and starts from 0.17.2
  by default. The release job's `docutils` is updated to 0.23.2, past
  two advisories in its HTML and LaTeX writers.

## 0.17.3 (2026-12-22)

### Fixed

- **A secret set just before a deploy that requires it is open when the deploy
  is.** A node's secrets follower waited for its own period after the deploy
  follower saw the app's change marker, so a class that a deploy made require
  a value set a moment earlier refused its events (503) for up to one period
  on every node. The deploy follower now has the secrets follower read
  `secrets/current` first, and waits for that read (at most 2 s) before it
  applies the version. This was the nightly failure of the going-to-production
  tutorial.

## 0.17.2 (2026-12-21)

### Changed

- `wasmkeep inspect` writes its one-time launch URL to a private temporary
  file instead of terminal output. Open the printed file path locally and
  paste the URL into the browser; captured stdout and stderr no longer
  contain the bootstrap credential.

### Fixed

- **Move bookkeeping is released on cancellation before the first poll** (#856).
  Home and load moves own their bookkeeping before scheduling, and scheduling
  happens after releasing the pass lock so runtime shutdown can settle the
  reservation without deadlocking.
- **Placement forgets departed peers' expired history** (#856), preserving
  the full three-heartbeat no-return window during a temporary disappearance.
- Rust integration checks report missing TypeScript guest-build dependencies
  before compiling or running the suite, with the installation command needed
  to continue.

### Development

- Opt-in TypeScript interoperability validation and read-only change
  classification make targeted checks available without narrowing the default
  validation route.
- Server-error log-budget tests use a controlled clock. Alarm-placement tests
  hold delivery until the actor and WebSocket fixture are ready, replacing
  timing retries while retaining the placement assertions.
- Release pins, upgrade examples, roadmap and current-limit documentation now
  reflect 0.17.1 and the supported release procedure.

## 0.17.1 (2026-12-20)

### Added

- **`wasmkeep_unverified_markers_refused_total`** (#484): actor requests
  and WebSocket upgrades refused by the take or alarm hand-off marker
  check, including on standalone nodes.

### Changed

- **`serve --node-file` rejects the three trace flags** (#484). Move
  `otlp-endpoint`, `trace-sample` and `trace-trust-incoming` to
  `[process]` before upgrading. Previously the file silently took precedence.

### Fixed

- **Moves and drains: follow-ups** (#848).
  - A move's job checks once more, after its flush and just before it
    releases the actor, that the node is not draining and that the
    target can still take actors. The last check ran before the job was
    queued, up to the queue's wait and the flush earlier. If the target
    started draining meanwhile, it refused the take, and the actor was
    held by no node until its next event. The job now keeps the actor
    instead, and the move is tried again later.
  - A drain's hand-over waits for its job as a move does: its 30 s cover
    the queue and the job's start, and a job that started is waited for
    while the actor stays marked closing. Before, a hand-over whose job
    ran past the wait dropped that mark while the job still flushed. A
    client reconnecting in that gap opened a socket that the next pass
    closed with 1012, and that socket's close event was lost. A job that
    starts after the wait now does nothing, and the next pass hands the
    actor over.
  - A move task that panics now gives back its slot among the moves
    under way and its socket reservation. Before, both were kept for
    good, and the actor was never moved again by that node. The
    reservation is charged in full, since what the move closed is
    unknown.
  - Placement's per-peer budget forgets nodes gone from the view, as
    the budget of moves by load does. A cluster whose nodes keep coming
    back under new ids no longer grows it.
- TypeScript build tooling updates weval to 0.5.2, removing the vulnerable
  `tar` dependency and its archive helpers from the npm lockfile (#863).
  SDK interfaces and runtime behavior are unchanged.
- Secrets commands and follower logs report bucket-error categories without
  copying raw provider diagnostics, response bodies or request URLs.
- **Idle refused-actor cooldowns are swept without another refusal**
  (#484). The expiry timer also removes entries whose last step ended
  more than a minute ago. Forgetting an entry can only delay expiry.
- **A bad actor-marker signature produces one warning per cause per
  minute** (#484), including early refusals, instead of duplicate warnings.

- **`repair` on a clean report raises a plan error other than a refusal**
  (#850). The loop that plans on a clean report (#835) returned the
  report on any error of the plan, in all five SDKs; it now does so only
  when the plan is refused (a shard not held), and raises any other
  error instead of reading a map as clean. `Admin::clear_aside` now
  raises any range it reopens to the map version its shard knows
  (`max(version, 1, meta)`), not only a copy that was never opened: a
  reopened copy no longer reads as never opened (version 0). The C SDK
  adds `wk_shard_repair_run`, the loop over a `wk_shard_repair_io`, for
  tests; Go, Python and C test the loop over a fake io. ADR 0049 and the
  runbook name the two other actions `repair` takes on a clean report,
  and the ADR a cause of a target round ahead of its source with no
  restore.
- Release and mixed-version checks now require cosign 3 to verify the
  signed checksums. The mixed-version check preserves unmarked source
  directories and extracts the verified binary afresh on every run.

### Known limitations

- Shard restores still require the documented hold, check and repair
  procedure. The remaining restore-safety cases in #835 and #836 are not
  fixed by this patch. See [backup and restore](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
- Automatic moves by load remain off by default while #799's acceptance
  checks are incomplete.

## 0.17.0 (2026-12-20)

### Added

- **`wasmkeep_connect_rollback_seconds{binding}`** (#631): how long each
  rollback the node runs of a PostgreSQL transaction across calls took,
  from its `ROLLBACK` until the connection was given back or closed; a
  connection closed under its transaction is not observed.
- **The scaling patterns' callers in C and Zig.** The C SDK
  (`wasmkeep_patterns.h`, `wasmkeep_patterns.c`) has `wk_directory`,
  `wk_aggregate`, the mapped key-value client `wk_kv_map` and
  `wk_shard_admin`, a port of the Go SDK's, and the Zig SDK wraps them as
  `wk.directory`, `wk.aggregate`, `wk.kv.MapClient` and `wk.shard.Admin`.
  The C tests run the shared pattern vectors, and the new examples
  `c-sharded-kv` and `zig-sharded-kv` pass the cross-language map and
  tree tests. Builds now compile
  `wasmkeep_patterns.c` with the other SDK files; `wasmkeep.h` adds
  `wk_call_response_header_count` and `wk_call_response_header`, and
  `WK_KV_CLOSED` (Zig: `error.Closed`) is new.
- **A map can reshard itself, by size** (ADR 0049, amendment of
  2026-12-18). `Admin::auto(policy)` gives a map a policy: at each
  interval its keeper reads every shard's size and splits a shard above
  `split_above` (64 MiB by default), or merges two neighbours that stayed
  under `merge_below` together for `merge_after` readings, one change at
  a time and never within `gap` of the last. An automatic change is an
  ordinary one, which the keeper asks of itself. Off by default. The
  policy stops rather than insist (a held map, an unclean `check`, a
  single key larger than `split_above`, a change not committed, too many
  shard numbers), and `Admin::summary()` says why in its new `auto`
  field; only `auto` starts it again, and `auto_off()` turns it off. The
  keeper's rows are a new pattern, `shard.auto` version 1, created at
  the next `init`; the keeper's and shards' tables are unchanged, and an
  SDK of 0.16 ignores the new ones. TypeScript, Go and Python have the
  `Admin` calls and the summary's field; the policy runs on a Rust
  keeper only.
- **An `aside` range can be cleared** (#686). For a held map,
  `Admin::clear_aside` reopens a range a repair set aside on the shard the
  map names for it, or drops its rows once `check` shows another shard
  serving all of it, given the row count `check` reported.
- **Moving running actors by load**, off by default (`serve
  --rebalance-by-load`, `[process] rebalance-by-load = true`; ADR 0057).
  A node that stays above its app's fill for five minutes, by a quarter
  over a lighter node, moves ordinary actors to lighter nodes with the
  owner's move: one start per 3 s at most, two moves in flight shared
  with the rebalance's moves home (which go first), the same socket
  budget, and no actor moved again within ten minutes of a take. Spread
  actors, actors kept apart, actors in an event, with more than 100
  sockets or resident under five minutes stay. Paused as the rebalance
  is, while a live node's load is too old, and while a move home can
  start. Nodes with it on announce the word `load-moves` and write
  `above=` on the load line; only they receive such moves, so a cluster
  can turn it on node by node. Metrics: `wasmkeep_load_moves_started_total`,
  `wasmkeep_load_moves_total{outcome}`,
  `wasmkeep_load_moves_kept_total{reason}`,
  `wasmkeep_load_moves_paused{reason}`,
  `wasmkeep_load_moves_above_seconds` and
  `wasmkeep_load_moves_sockets_closed_total`. `cluster status` does not
  show it yet.
- **`wasmkeep_witness_acquired_not_set_below_total`** (#684): an
  acquisition whose ownership record is not set below its generation,
  which none should write, is counted and logged as a `WARN` with the
  record's key. Such a tenure counts its acquired record as its "no
  witness", so it cannot write one after naming a store that then leaves.
  Debug builds still assert it never happens; nothing is refused.

### Changed

- **A strict snapshot reads the database once** (#727). It used to read
  the whole file twice, once to check it against the capture's checksums
  and once to copy it, holding a second copy of the database in memory
  while it did. It now reads it once, page by page, checks each page
  against the checksum the capture recorded for it, and ships the pages
  it checked: peak memory is the database's size instead of twice that,
  and nothing read after the check can reach the snapshot. Every check of
  the old one is kept: a length that is not a whole number of pages is
  torn, and a page count or a page that differs from the capture loses
  the capture, as before. No format changes; snapshots are byte for byte
  the same.

- The Rust and TypeScript Redis clients now report an unknown outcome
  for server errors from `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `FCALL`
  and `FCALL_RO` only. A script or function can write before returning an
  error. A plain command that returns a server error still did not run.
  Rust callers matching `Error` must handle the new `ScriptServer` variant.
- **A SQL server's error text no longer reaches the guest** (#608, ADR
  0032, amendment of 2026-12-18). A PostgreSQL or MySQL error carries its
  SQLSTATE (and MySQL's error number) and the node's own text, such as
  `unique violation (integrity constraint violation); the server's text
  is in the node's log`; PostgreSQL's `detail` is always empty. A
  compromised server could have written the binding's credentials into
  that text. The server's message and detail go to the node's log at
  `info`, one line per error, with the app, the binding and the codes,
  escaped, cut at 4,096 bytes once escaped, with the binding's password
  replaced if it is 8 bytes or more (a shorter one would be confirmed by
  the marker), each whole occurrence, before the text is cut (a start of
  it at the cut is left as written); a guest chooses much of that text, so these lines have their
  own rate (50 a second per app, 1,000 per process), and those past it
  are dropped and counted in a warning.

  **Breaking for guests.** An error's `message` is the node's text, and
  PostgreSQL's `detail` is always none: constraint names, `RAISE` and
  `SIGNAL` messages no longer reach the guest. Code that read them uses
  its own SQLSTATEs (`RAISE ... USING ERRCODE`, `SIGNAL SQLSTATE`) or
  MySQL error numbers instead, and matches `sqlstate` or `code`, never
  the text. The error strings of the Rust and TypeScript SDKs change with
  it. A SQLSTATE that is not five characters of `0-9` and `A-Z` is given
  as `XX000` (PostgreSQL) or `HY000` (MySQL). Where a SQL error is
  given as `not-allowed` (the connect interface's own error), its text
  is now `SQLSTATE 23505: unique violation (...)`, or `error 1062,
  SQLSTATE 23000: ...` for MySQL, instead of the server's message.

  **For operators.** The node's log now holds what those texts quote at
  `info`: row values, and MySQL's `'user'@'host'`. A MySQL session sends
  one more statement when it opens (`SELECT CONNECTION_ID()`, in the
  round trip of its settings), and its connect now fails if the server
  answers that with anything but one number or an error.
- **A Redis server's error text no longer reaches the guest** (#808, ADR
  0032, amendment of 2026-12-19). As for SQL: a Redis or Valkey error
  keeps its first word when it is 1 to 16 letters `A-Z` (`WRONGTYPE`,
  `NOSCRIPT`, `BUSYGROUP`; else `ERR`), then the node's text, such as
  `WRONGTYPE wrong kind of value for the command; the server's text is
  in the node's log`. That holds for `command`'s `server` error, a
  `pipeline`'s and an `atomic`'s results, an error inside an array and
  a block refused at `MULTI` or while queueing (`command 1 was refused
  while queueing: ERR ...`). The server's text goes to the node's log at
  `info` with the app, the binding and the word, escaped, cut and with
  the binding's password replaced as a SQL error's is, under the same
  rate, which the two kinds share.

  **Breaking for guests.** The message text changes and only the leading
  word is kept: code that matched more than the first word (`ERR value
  is not an integer`, a script's own `error_reply` text) matches the
  word instead, and a script's error word of anything but capital
  letters (`MYAPP_LIMIT`) reads `ERR`. The error strings of the Rust and
  TypeScript SDKs change with it.

  **For operators.** The node's log now holds Redis error texts at
  `info`, which can quote keys and values. The kept word is the
  server's: an all-capital password of 16 letters or fewer, reflected as
  the first word, could still reach the guest, so a binding's password
  should not be one all-capital word.
- **A process with several apps reads each node's heartbeat once a round,
  not once per app** (ADR 0020, amendment of 2026-12-18; ADR 0038). One
  task of the process reads every node for all its runtimes, and each
  runtime applies every read as it lands and keeps its own verdicts. With
  two apps on three processes, the reads of `nodes/*` drop from 4 to 2
  GET/s per process (apps × nodes a round, not apps² × nodes). A runtime
  that stops does not stop the reads for the others, and should the
  process's reads stop (a fault in them), each runtime reads the nodes
  itself after a period and a quarter, as before. No format or protocol
  change; a process with one app reads as before, with one more round as
  it starts. `wasmkeep_listing_seconds` now times each round of the
  process, and `wasmkeep_heartbeat_age_milliseconds` is observed once per
  read for the process, leaving out all of its node ids (each app's
  runtime used to observe its siblings' heartbeats too).
- ADR 0046 states what the rule of #681 leaves: after its one "no
  witness", a tenure that names a new store which then leaves is `spent`
  and keeps naming it (`cluster forget` refuses that node) until the actor
  moves or hibernates. The witness simulation gains the case where a
  rewritten "no witness" differs from the acquired record in `set-at`
  alone, with its mutant.
- **One change marker per app: a node at rest reads one key of its app a
  period, not six** (ADR 0056, option 3; ADR 0028, amendment of
  2026-12-18). Every command that writes `current`, the tombstone, a
  restore's fence, `recreated`, `restored` or `secrets/current` then
  rewrites `apps/<tenant>/<app>/changed`. If that write fails, the command
  fails, except after a restore fence is removed. At that point the restore
  or `--abort` has succeeded and warns instead. Do not run it again.
  To raise the app's upgrade floor to 0.17, run
  `wasmkeep cluster upgrade finalize` with the 0.17 CLI and `--yes`.
  Once the floor is raised, nodes read the six keys only when the marker
  changed, at their start and once a minute: about 0.43 GET/s per app and
  node at rest instead of 2, almost none of them answered "not found".
  Before the finalize nothing changes, so a delete by a 0.16 `wasmkeep` is
  still seen within a period; the finalize writes each app's marker.
  `secrets rotate-key` and `deploy --recreate` now check the app's
  upgrade floor, as the other writers do
  ([upgrading to 0.17](docs/deploy/upgrading-to-0.17.md#one-change-marker-per-app-fewer-reads-at-rest-after-the-finalize)).

### Fixed

- **Connect follow-ups.** A call on a PostgreSQL transaction while the
  node's timer rolls it back, including while the timer waits for the
  preceding statement, now answers `timeout`, as one on an expired
  transaction does, not "a call on this transaction is already in
  flight". The reset after a `COMMIT` that answered is waited for no
  longer than the call has left (at most 1 s, as before). The docs say
  which rollbacks `wasmkeep_connect_rollback_seconds` observes, and the
  MySQL page gives the order of the password replacement and the cut.
- **A server-closed WebSocket keeps its slot until the client replies or
  the close wait expires**, even when its writer finishes before the
  reader observes the close notification. A load move or drain can no
  longer pass that socket's close wait because of this race.
- **`repair` no longer drops a target's copy when it cancels a change**
  (#830, ADR 0049, amendment of 2026-12-19). When a shard was put back
  behind its change's target and the keeper no longer held the grant,
  `repair` cancelled the change, and the target dropped the copy it had
  not opened. That copy could hold acknowledged writes newer than the
  source's restore point, and `check` then read clean. `repair` now sets
  the target's range `aside` before it cancels the change: kept, listed by
  `check`, the operator's to export and clear (`Admin::clear_aside`). All
  five SDKs' plans agree (`repair-vectors.txt`). A map where only the
  keeper was put back now gets the aside too: the plan cannot tell the two
  cases apart. When the directory already names the target, the source's
  range is then set aside as well, and a repair that used to end clean
  ends with the range served by none: neither copy is complete, and
  `docs/deploy/backup-and-restore.md` says what to do. This covers the
  cancel only: a change `repair` takes on from its commit, and the
  protocol's own guard after the hold is lifted, could still empty a
  target copy that is ahead of its source (#835, below).
- **C and Zig scaling-pattern callers: bounds, ownership and limits.**
  `wk_shard_line_format` (Zig `Report.line`) no longer reads or writes past
  a zero-length or small buffer; a mapped listing keeps at most `limit` keys
  while it merges the shards' pages and refuses a page larger than asked;
  a snapshot-routed `wk_kv_map` is single-owner (new `wk_kv_map_copy`, Zig
  `MapClient.clone`) and frees its old snapshot on a change of route; a
  routing hint with an embedded NUL names no shard; and the policy check
  accepts `max_shards` up to 4,096, as the Rust SDK does. The C and Zig
  sharded-kv examples no longer truncate a key over 1,019 bytes or a
  listing over 256 KiB. CI runs the Zig SDK's unit tests, the C sanitizer
  run stops on undefined behaviour, and the adapter inspection fails when
  `wasm-tools print` fails.
- **A deleted actor can be removed after another holder fenced its
  pending delete** (#661). The removal pass now recognizes a single
  fence directly above the delete when the restored database still
  holds only the delete and fence state. For older actors missing an
  ended entry, `wasmkeep cluster records backfill` now includes this
  history shape for the pass to check.
- **Shared heartbeat reads with more than 32 node IDs.** Slow reads
  could trigger a false stall warning and make each runtime repeat the
  reads on its own. Each batch that lands now counts as progress.

- **A move whose job runs past the move's 30 s wait is followed
  through.** The wait covered both the events queued before the move's
  job and the job itself. A job that started in time but whose flush or
  release ran past the wait could still release the actor's lease after
  the move was reported `busy`: nobody sent the take, and the actor was
  held by no node until its next event. The wait now covers only the
  queue and the job's start. A job that has started is waited for, then
  followed by the take and the usual cleanup, and the move reports how
  it really ended. A job that starts after the wait does nothing. This
  applies to an operator's move, a move home after a rejoin and a move
  by load.
- **A move of an actor with no socket checks that it may still go on.**
  A move that found no socket to close went on without checking again
  that it was still wanted and that its target could still take actors.
  A drain asked meanwhile, or a target that started draining, did not
  call it off (ADR 0057, section 6). It now checks both before the move's
  job is queued. A move that already closed sockets keeps waiting, within
  its window, for a target that blinks.
- Concurrent admissions now respect other apps' resident floors and
  can choose another idle actor when work interrupts an eviction.
- `secrets rotate-key` refuses deleted and restoring apps and reports a
  deletion racing the write. With `--all`, it reports each failure,
  attempts the remaining apps and fails at the end.
- `actor list` now reads bucket prefixes containing characters such as `%`.
- Aggregate roots in Rust and TypeScript log directory setup failures and
  wait one flush interval before retrying.
- A plain `delete-self` now counts as failed if replication gives up the
  actor or the database worker fails before the reset is recorded.
- An alarm that loses its batched hold while checking for state now
  retries later instead of reopening the database and running the guest
  without ownership.
- **`repair` no longer lets a target's copy ahead of its source be
  emptied** (#835, ADR 0049, second amendment of 2026-12-19). A source
  put back past a reopening, behind a target that took the new round's
  rows, was taken on from its commit; the target refused to open a copy
  not sealed, and the protocol's guard emptied it. A source put back
  inside its copy while the keeper still granted it read clean, and the
  guard emptied the target's copy once the hold was lifted. In both
  cases `repair` now sets the target's copy `aside` and cancels the
  change (or forgets the ask) under the hold. It plans on a clean report
  too, and acts when the plan has a step past the counters, so a change
  that was running when the map was held is cancelled once its target
  holds a copy: a copy and a `clear_aside`, never a row.
  `Admin::clear_aside` refuses to reopen a copy that was never opened
  while another shard holds a range over it, and names that shard. All
  five SDKs' plans agree (`repair-vectors.txt`, whose grammar gains a
  change's round and a grant's target). `actor restore` on a map that
  is not held, and a source that cancelled itself before the hold, can
  still lose a target's newer copy, until the guard itself sets the
  copy aside.
- **An `actors.call` whose callee gave no answer now says why** (#814).
  If the callee's event ended without answering, the caller got
  `failed:callee unavailable` with no cause, and the node neither
  counted nor logged it. The caller now gets
  `failed:callee unavailable: <why>`, and the node counts it in
  `wasmkeep_admission_unavailable_total` by one of these causes:
  - `cut`: the callee's wall clock, a lease lapse, a failed batched
    upload, or a stop's deadline cut the event.
  - `trapped`: the guest trapped, or the host failed the event.
  - `no_response`: the guest returned without setting a response.
  - `panicked`: the event panicked.
  - `interrupted`: the event was dropped with its actor while the node
    stopped.

  It is also logged at the rate-limited WARN of #663, with a line that
  says the event may have partly run, never as a retryable refusal. A
  call refused
  because the node is stopping (`stopping`), or because the callee's
  state could not be created (`init`), keeps its error text and is now
  counted and logged by cause too.
- **A PostgreSQL transaction's call dropped before it answered is
  counted** (#631): as `unknown_outcome` in
  `wasmkeep_connect_calls_total`, as a plain call is when its event is cut
  at its wall time. A transaction's `begin`, statements and `commit` also
  get a `connect` trace span each, as plain calls do.
- **A MySQL `KILL QUERY` names the session's id as `CONNECTION_ID()`
  answers it** (#608). A session reads `CONNECTION_ID()` when it opens, in
  the round trip of its settings: the handshake's id is a 32-bit field,
  and neither MySQL nor MariaDB documents that a session's id stays within
  it. The answer is used only when its low 32 bits are the handshake's id;
  otherwise (a proxy answering with its own session's id) the handshake's
  id is kept and the node warns once.
- **An app runtime whose start fails frees its node id at once** in a
  process serving several apps (#815). A start refused by the start
  check (the node's previous process still stopping, for one) kept its
  place in the process until every background loop holding its cluster
  state woke and saw it was gone (up to the expiry pass's 10 minutes),
  so the supervisor's retries failed with "node X already runs in this
  process" even after the other process had released the id. A failed
  start is now stopped as a stopped runtime is (its actors ended, its
  node lease released), and its place freed, so the next try starts as
  soon as the id is free.
- **An early read of a peer's heartbeat that never ends no longer holds
  up the other apps of its process** (ADR 0020, amendment of
  2026-12-18). If such a read was cancelled or panicked, the read stayed
  marked under way for that heartbeat, and the process's other runtimes
  waited for it until the peer wrote again. It now counts as failed, so
  the next runtime due reads the peer itself. A runtime still waiting for
  another's early read when its period ends also plans that read again
  in its next period.
- **A source put back by a restore never leaves its target a copy of the
  history the restore took back** (#686): `page` and `progress` carry the
  source's round after the fields of 0.16, a target refuses a page or an
  `open` of an older round, and a source empties a target whose copy is
  past the last page it sent or past its round, then copies again. A
  source records each attempt at a page (its seq and id) in its change
  row before the page leaves, and a mark of no page when the keeper grants
  the change, so a target holding another attempt at the same page, or a
  page the source never sent, is emptied too. `reset` carries the new
  round, and a late `reset` of a round the target already holds empties
  nothing. Rust and TypeScript. The protections need both the source and
  the target on this version: a change granted before the upgrade
  compares rounds alone until its next page. A target of 0.15 refuses the
  new `page` and `progress` (the round after their fields), and has no
  `reset` at all (0.16 added it); upgrade every shard before
  resharding.
- **`check` reports a range lost when a restore puts its target back
  behind a committed source** (#786): its source has cleaned the rows and
  no shard serves it. The new line `lost SOURCE OP RANGE` blocks, in the
  Rust, TypeScript, Go and Python analysers; the map no longer reads
  clean while those writes are missing. A target holding the copy sealed
  in the source's round is opened again instead. A source cleaning its
  rows sends `open` again before each batch, so it deletes nothing more
  once its target no longer serves the range (Rust and TypeScript). A
  target put back to a point where it served the range itself, before
  the change, is the line `stale SOURCE OP RANGE`, which blocks too.
  Each line names the newest change past its commit over the range, and
  `repair` refuses while either is reported (its rules would finish the
  change and hide the range).
- **`repair` sets a range aside only when the map names the source for
  none of it** (#686): a range it names in part serves again instead.
  Rust, TypeScript, Go and Python planners, with a shared vector.
- **A merge's keeper checks the target too** (#686): a change is held by
  the map only when the range's neighbour is the target it was granted
  for.
- **A mapped KV shard's size reads only the lengths**: `size` and
  `middle` (Rust) and `size` (TypeScript) scan the table instead of a
  lookup per row through the `(point, key)` index, which read every value's
  overflow pages. Same answers; a query-plan test checks the shape on the
  host's SQLite and node's.
- **A take or an alarm hand-off whose signature does not verify is
  refused, on every port** (issue #484, item 2; ADR 0043's table,
  amendment of 2026-12-18). On a port other than the cluster port, with
  `--cluster-plaintext accept`, such a request (from a peer whose clock
  was more than a minute off, for one) had its marker stripped and was
  served as a client's request: a guest's 200 then read as "held" or
  "armed" to the sending node. Any request carrying `x-wasmkeep-take` or
  `x-wasmkeep-alarm-handoff` that is not a verified node call now gets a
  503, which a take retries and then reports as the node unavailable.
  The node logs why, once a minute per cause (no signature, no secret
  loaded yet, the public port under `refuse`, or a bad, expired or
  misaddressed signature). A client sending either header also gets the
  503 now, where it was served before.
- **The cooldowns of actors refused here are bounded** (issue #484,
  item 4). An actor whose takeover waited on a recorded head that was
  not visible, or on its witness's store, kept its entry until it
  activated on this node again, for the life of the process. Past 10,000
  entries, a refusal of a new actor now drops those whose last step ended
  more than a minute ago (at most one such sweep every 5 seconds). An actor still cooling down is never dropped;
  one dropped starts its backoff again from the first step, and an idle
  expiry pass then reads its record's last write as its idle origin, so
  it expires later, never sooner.
- **A batched hold no longer loses its database's connection when the
  instance is replaced while database work is still running** (#757).
  When a hibernation's flush was cut short by a new event and that event
  then dropped the instance (its class gone or replaced by new code, a
  newer deploy already on the actor, a failed activation, or a WASI 0.3
  instance after `on-init`), the connection stayed with the cut work and
  closed on its own once that work ended, under the hold. The next
  instance would then open the file again and start a new capture, whose
  first checkpoint moves the commits not yet captured into the main file,
  where no segment holds them. The instance now waits for that work and
  keeps the connection. Database work a shutting-down runtime
  drops before it runs no longer trips the debug check on a database
  closed under a live hold: the process is ending, and the commits stay
  in the WAL for the next hold.
- **Opening a database recorded under another actor's address is
  refused, naming both actors** (#648). It used to rewrite the address in
  a local commit no segment held, so a history copied by hand under
  another actor's name served reads, then answered every write with 503
  "local database is ahead of the bucket" without saying why. Each event
  now fails with an actor error whose log line names the database, the
  actor it belongs to and the actor it was opened for. `actor delete`
  fails at the same open, and removing the node's local files alone is
  no remedy: the copied objects must leave the bucket prefix, and below
  the 0.15 upgrade floor the node's copy too
  ([Troubleshooting](docs/troubleshooting.md#a-database-that-belongs-to-another-actor)).
- **The remaining paths that could close a batched hold's database under
  it now keep the connection or give the hold up** (#812). An event's end
  that dropped the instance (a trap, a delete, a WASI 0.3 event) after a
  clean stop's deadline cut its capture's hand-off now waits for that
  work, as #757 did for the other sites. An activation that failed after
  taking the kept database (reading its metadata, starting capture or the
  first snapshot, or a component missing the actor's exports) gives the
  connection back. As a backstop, a batched hold whose database closed
  while its capture was on, or with boundaries marked and not captured,
  is given up (counted `failure`) instead of reported flushed: nothing
  opens the file again under that hold (an event, or a job that reads its
  alarm or metadata without an instance, such as a WebSocket upgrade's
  alarm probe, a move or an operator delete), and the next event restores
  from the bucket. An event's end whose instance could not be recovered
  counts a `delete-self` it asked for as a failed delete. The read of an
  operator delete's marks, dropped by a shutting-down runtime, no longer
  trips the debug check.
- **Local evidence of an actor's head is dropped on a record below its
  generation** (ADR 0035, hardening of 2026-12-18). A process that kept
  an actor's head from a hold, then read the actor's record at a lower
  generation (the app deleted and created again under a node without
  `--app`, its prefix removed by hand while the node ran), carried the
  old incarnation's floor into the new record. It now carries nothing,
  as on an absent record.
- **A crashed node that ownership records still name no longer costs a
  sweep of every record each ten minutes** (#600, ADR 0054, amendment
  29). The lease remover kept such a node's lease, as it must, but swept
  the records of the whole prefix again at each hold-back, for good:
  about one listing request per 1,000 records every ten minutes per such
  node. It now reads only the record that named the node: while that
  record still names it, the lease is held back again with that one
  read; once it no longer does, a full sweep judges the lease again, as
  before. Nothing is removed on that read alone.

## 0.16.1 (2026-12-19)

### Added

- `wasmkeep build MODULE -o OUT`: wraps a WASI 0.1 reactor core module into a
  WASI 0.2 component with the preview1 adapter the binary embeds (Wasmtime
  50.0.1's, checked against its pinned SHA-256 before every use; no other
  adapter can be named), then runs the checks a deploy runs on a class. It
  refuses command modules, components and modules without the actor bindings
  by name, writes the same bytes for the same module, and stamps the
  `wasmkeep`, adapter and encoder versions in a `wasmkeep-build` custom
  section. `scripts/componentize-core.sh` now also checks the adapter's own
  SHA-256 on every run.
- **`Admin::summary`, `Admin::source` and `Admin::sizes`** on sharded maps
  (Rust, TypeScript, Go `Summary`/`Source`/`Sizes`, Python
  `summary`/`source`/`sizes`). `summary` reads the keeper and the map and
  asks no shard: poll it instead of `status`. `source` adds the source's
  view of the change (step, pages, `delta`) without counting sizes;
  `sizes` counts every shard's rows; `status` is `source` and `sizes`.
- **Which shard answered a map request.** A shard of a map names, on
  every key request it served, the map version of the range that served
  it (`wasmkeep-shard-version` response header), and the map client keeps
  the last answer's shard and version: Rust `MapClient::last_answered()`,
  TypeScript `lastAnswered()`, Python `last_answered()`, Go
  `LastAnswered()` (shard only). A shard before 0.16.1 names no version.
- **`wasmkeep-runtime`: wait classes** (#716): `WaitClass`,
  `PATIENT_SHARE`, `Mailboxes::submit_wait_as` and
  `Mailboxes::submit_wait_timed_as`.
- **Outbound HTTP in the Python SDK**: `http.fetch(url, method=, headers=,
  body=, timeout_ms=, limit=)` sends one request and returns a `Fetched`
  (`status`, `headers`, `header_list`, `fields`, `body`, `text()`,
  `json()`), raising `http.FetchError` when there is no response or its
  body breaks before its end; `http.fetch_all([http.FetchRequest(...)])`
  sends several at once (at most 16 open, the host's limit per actor) and
  returns one `FetchResult` per request, in order. Both have the Rust,
  TypeScript and Go SDKs' semantics and pass the same `fetch_langs` cases
  (a new Python guest, `tests/guests/py-fetch`), with a stalled-body
  timeout case added for Rust and Python. This ends Python's language
  support exception (criterion 4): Python is plainly Supported. The
  counter component grows by 41 KB (18.81 to 18.85 MB).
- **Outbound HTTP in the C and Zig SDKs**: `wk_http_fetch(&request,
  &response)` sends one request (`wk_http_request`: `url`, `method`,
  `headers`, `body`, `timeout_ms`, `limit`) and returns false when there is
  no response or its body breaks before its end (`response.error`, and
  `wk_error()` with kind `fetch`); `wk_http_fetch_all(requests, count,
  responses)` sends several at once (at most 16 open) and fills one
  response per request, in order; free each with `wk_http_response_free`.
  Zig wraps them as `wk.fetch(url, options)` (`error.Fetch`) and
  `wk.fetchAll(requests, out)`. Both pass the same `fetch_langs` cases as
  the other SDKs (new guests `tests/guests/c-fetch` and `zig-fetch`),
  timeouts included. This ends the C / C++ and Zig language support
  exceptions (criterion 4): both are plainly Supported. The C counter
  component does not change in size (the linker drops what it does not
  call); the Zig counter grows by 8 bytes.

### Changed

- **An alarm moved a little later keeps its index entry** (ADR 0009,
  amendment of 2026-12-18). An event that moves the alarm later by less
  than the sweep period, or the overdue age if that is shorter (10 s at
  the defaults), no longer writes a new entry to the bucket's alarm index
  and deletes the old one: the earlier entry stays. The same holds for
  `exec-durable` and `storage.flush` in the middle of an event. An actor that re-arms at every event, such as a room at
  each round, now uploads one object per segment instead of two plus a
  DELETE. An entry is never kept later than its alarm, so a node that
  takes over an orphaned alarm finds it no later than before; at worst it
  wakes the actor once early, and that wake writes the entry at the
  alarm's own time. No format changes; nodes of earlier versions read
  such state and simply write a new entry.
- **Sharded maps: a source copying a range keeps answering the ranges it
  keeps** (#727). After each page of the walk it waits three times what
  the page's event took (1 ms to 5 s) before the next, so requests queued
  for its other ranges run in between: the walk takes at most about a
  quarter of the source's time and is about four times as long as its own
  pages (longer under write load, since each page's flush counts). A
  request that arrives during a page still waits for it. Writes to the
  moving range that outrun a page are still caught up at once, so a
  change fences at the same write rates as before. A held shard (a
  repair's move) does not wait. Nothing changes for the moving range
  (served until the fence, `503 closed` from it). ADR 0049, section 6.
- **ADR 0049 section 11's knee bound** is now `max(500 ms, 2 × B)`, `B`
  the p99 of a direct durable write of the cell's value size (256 bytes)
  to the same bucket, measured in the same session.
- **`bench/shardload`**: `--value-bytes`, `--reads`, `--phase`,
  `--actors-per-rate`, bounded retries with backoff that never overlap a
  timed-out attempt, `--scrape`; `bench/shardcheck.py` checks that no two
  shards answer one key; `bench/shardwindow.py` and
  `bench/metrics_delta.py` are new.
- **`bench/aggload`**: lines written as they happen; the probe stops at a
  deadline, with its input or its parent, and can probe leaves under a
  middle; `bench/aggcheck.py` names unlogged series and can wait for the
  tree to catch up.
- **`examples/sharded-kv`**: the shape from `SHARDS`; the source's
  counters in `admin/status`.
- **`bench/run.sh` builds the benches' guests first**; the restart bench
  removes its data on exit and on a signal.
- **The C and C++ SDK links with wasi-sdk's `wasm32-wasip2` target.**
  clang and `wasm-component-ld` write the component directly, so the
  WASI 0.1 adapter and `scripts/componentize-core.sh` are out of the C
  path (build class N). The counter is 63 KB instead of 151 KB; the
  component imports a few more `wasi:cli` and `wasi:io/poll` interfaces
  from wasi-libc, which the host already links. Building needs wasi-sdk 25
  or later (`WASI_SDK`, or `scripts/install-wasi-sdk.sh DIR` on Linux
  x86_64); Debian's and Ubuntu's `wasi-libc` package has no
  `wasm32-wasip2`. The C SDK archive no longer holds
  `scripts/componentize-core.sh`. Zig and D keep the adapter.
- **Standard Go (componentize-go) is Supported, by exception until
  2027-03-10.** Every criterion of the
  [language support policy](docs/language-support.md#5-the-tiers) holds
  but the 90 days of green nightly CI (criterion 5): its chat room and
  jobs app entered nightly CI on 2026-12-10, so that window closes on
  2027-03-10. Its numbers come from `bench/run.sh`, which now measures
  the standard-Go counter (`wasmkeep-go-std`) beside the others
  ([languages](docs/languages.md#standard-go-through-componentize-go),
  [benchmarks](docs/benchmarks.md)). The shared tests now call
  `SetAlarm`, `GetAlarm`, `ClearAlarm` and the `Alarm` hook from Go, on
  TinyGo and standard Go. `scripts/install-standard-go.sh DIR` installs
  Go 1.27.4 and the componentize-go 0.5.4 binary, each checked by
  SHA-256; CI builds with them instead of `go install`, whose wrapper
  downloads the binary unchecked. A released Go builds the actor world:
  componentize-go needs a patched Go (golang/go#76775) only for
  component-model async, so WASI 0.3 stays "Limited".

- **Go on TinyGo is Supported, its exception ended.** The Go SDK's TinyGo
  side now wraps the bindings `wit-bindgen go` generates, the same
  generator as its standard-Go side, instead of wit-bindgen-go and
  `go.bytecodealliance.org/cm`, which are unmaintained upstream. Their
  runtime support (`go.bytecodealliance.org/pkg`) does not build with
  TinyGo, so the module carries a patched copy in `internal/wit`; its
  README says what differs and when it can go. The `wasmkeep` package's API
  is unchanged; apps rebuild with no change to their code. The counter
  grows from 116 KB to 185 KB. `scripts/generate.sh` needs only
  componentize-go now, and `go vet` skips its unsafe-pointer check on the
  generated bindings. **The SDK now needs TinyGo 0.45 or newer**, up from
  0.43: the new bindings use `runtime.Pinner`, which TinyGo added in 0.45.
  `scripts/doctor.sh` reports an older `tinygo`.
- **Bucket requests by key family** (ADR 0056, option 1).
  `wasmkeep_bucket_requests_total` has a third label, `family`: what the
  key holds. Its values are `nodes`, `control`, `formats`, `apps`,
  `assets`, `wal`, `snapshot`, `history`, `owners`, `leases`, `alarms`,
  `moves`, `deletes`, `restores`, `ended`, `blobs` and `other`, the fixed
  set the `bucket` trace span already used. Two changes to that set:
  `control/` (drain intents and `control/changed`) now has its own
  `control` family, and the file sweep records are counted under `blobs`;
  both used to fall under `other`. The counter is seeded with every
  combination at 0, so it goes from 32 series to 544.
  - **What to update:** a query that sums by operation or status reads
    the same as before. A scrape, script or rule that matches the exact
    labels `{operation,status}` must now sum over `family`.
  - `wasmkeep_bucket_request_seconds` keeps `operation` and `status` only.
- **`bench/idle-requests.py` reads by family.** For each operation,
  family and status, it compares the server's count with the family of
  each key seen on the wire. It fails when they differ, and when any
  request falls under `other`.
  - **Peer bodies are counted per process.** Each `nodes/` body must be
    read the same number of times: once a period, plus once at each
    scheduled listing. That count may be once per app's runtime or once
    per process; both pass. The CSV names which one it measured and
    gains a `family` column.
  - **The soak** keeps each node's metrics page when its kills start, and
    the killed node's page just before each kill.
    `bench/soak_samples.py --requests DIR` sums the run's bucket requests
    by operation, family and status, across restarts.
- **The removal of ended actors keeps up with a backlog** (#669; ADR
  0054, amendment 26). The collecting node's pass takes the classes of
  the ended index in turn, so one class's backlog no longer holds back
  the classes that sort after it. It runs from 4 to 16 removals at once
  as many are due, above 4 only into the resident room the node has to
  spare. A pass cut short while it removed is followed by the next at
  once instead of after a pass period, until every class was listed to
  its end since the last pause. Once the app's generation floor
  is above 0, it is raised once per round of up to 64 removals, before
  any of them, not read by each. A record read too young to be due is not read again
  before it can be. No new format and no gate: 0.16 nodes are
  unaffected.
- **The C# counter (Experimental)** uses much less memory per resident
  actor, has a `bench/compare` target, and builds from pinned inputs.
  - **Memory:** `examples/csharp-counter/Counter.csproj` sets a smaller
    GC segment (`--runtimeopt:GCSegmentSize=400000`). At the default, the
    GC's first segment stayed resident in every instance. `bench/compare`
    showed no throughput cost.
  - **Benchmarks:** `bench/compare` takes `wasmkeep-csharp`, and
    `bench/run.sh` adds it when `examples/csharp-counter/build.sh`
    succeeds (it needs the .NET 10 SDK).
  - **Supply chain:** `build.sh` hands componentize-dotnet a wasi-sdk 29
    checked by SHA-256 (`WASI_SDK`, or `scripts/install-wasi-sdk.sh`
    into `~/.wasi-sdk`), where it used to download one with no checksum.
    `packages.lock.json` pins every NuGet package by content hash; CI
    restores in locked mode and installs exactly .NET SDK 10.0.405, whose
    runtime patch the lock file records.

### Fixed

- **Idle expiry forgets one remembered record at its cap, not all of them,
  and visits that keep an actor for an alarm no longer spend the pass's
  expiries** (#702; ADR 0054, amendment 28). At 100,000 records the memory
  of deleted actors and of actors kept for an alarm was cleared, so every one
  was visited again. Now the oldest is forgotten, one at a time. Visits that
  find an alarm in the actor's database have their own cap of 1,000 a pass,
  so a collector that restarted reaches the actors behind them in the same
  pass.
- **The removal pass reads no empty entries of an actor whose name is
  shortened with a hash, and clears them once its record is gone** (#702;
  ADR 0054, amendment 27). Such an actor's empty entries (written by 0.15
  or the backfill) cost a listing and a GET per entry on every pass, and
  stayed for good. The pass now reads entry sizes from its listing, looks
  for a name only when an entry has a body, and reads the record by its
  key segment, so a record found absent clears the entries with no name.
  An entry with a body whose write fails is now tried for an hour or more,
  not a minute, since nothing else finds such an actor. The warnings
  logged when such an entry is dropped no longer say that expiry or the
  backfill finds it.

- **The restart and alarm-recovery benches retry admission refusals while
  they grow their actors.** On a 4-core machine with the data directory on
  disk, a POST that set a new actor's alarm could be refused with 503
  "actor capacity unavailable" and `Retry-After: 1`: idle actors were not
  hibernating fast enough to make room for the next cold activation. The
  event had not run and no alarm was set, but the bench treated the
  refusal as a failure and stopped. The bench client now sends a 503 that
  carries `Retry-After` again after the time it names, for up to two
  minutes, and says on stderr how many refusals it retried. Any other
  answer that is not a 200, a 500 included, still stops the bench at
  once, and the panic message now carries the start of the answer's body.
  Waiting for a node to serve also stops at a 500 instead of retrying it
  for two minutes. `tests/bench_client.rs` covers both rules.

- **Removal follow-ups** (#724). A release that conflicts is judged on
  the read it already made of the record: no second read follows. Under a
  mass lapse, an actor taken over costs two requests instead of three, and
  `LeaseHold::release` no longer runs up to a second past its own bound.
  During a rolling upgrade (the gate of `records-removed` closed), idle
  expiry no longer remembers a young deleted actor as deleted, so a visit
  once the gate opens removes it or writes its ended entry; before, it was
  skipped until the collecting node restarted (or `cluster records
  backfill` ran). The release of an earlier hold of an actor, handled
  after a later hold of it was noted (its answer slow, or read back), now
  leaves that later hold's notes (its ended shape, a removal's judgement,
  an erase owed) for its own release.

- **Through PgBouncer, a batch cut by a server crash answers
  `unknown-outcome`, not the pooler's `08P01`** (#665). When the server
  session under a batch was lost, PgBouncer answered its own error
  (SQLSTATE `08P01`, "server conn crashed?") and closed the connection,
  and the batch returned that error as `sql`, where a direct connection
  cut the same way answers `unknown-outcome`. An error inside a batch is
  now its `sql` answer only if the session lived through it (the server's
  `ReadyForQuery` follows); otherwise the batch answers `unknown-outcome`
  with the node's own text, which says the server rolls it back. The
  pooler's text is not passed on. Single statements, transactions across
  calls and `COMMIT` already answered so. An error larger than what is
  left of the answer's bytes, which cannot be read to tell, now answers
  `unknown-outcome` too, not `too-large`. The guide now says what a
  pooler's own errors become.

- **A TypeScript root reads many long names within its budget** (#734).
  A `read` decoded each name with a new decoder, encoded it again to
  check its length and ran a regular expression over it: on QuickJS a
  read of 1,000 names of about 110 bytes cost about 454 M fuel (45 ms on a
  fast machine), most of it decoding, and could pass the 50 ms CPU budget.
  The names are now framed in one pass, and printable ASCII names are
  converted and checked natively, all at once. The same read now costs
  about 127 M fuel (18 ms). The wire and its checks do not change.
  Rebuild the sum class to take it.

- **Removal: every node now reclaims its own local files of an actor that
  another node removed** (#719). A node keeps a database of an actor it
  held as a cache, and the removal deleted only the collecting node's
  copy, so short-lived actors left their databases on every other node
  for good (about 1,200 per node in a 24 h soak). Each node now sweeps its
  databases every 10 minutes, 1,000 a pass. It removes an actor's files
  when the actor's record and history are gone from the bucket and the
  file is an exact copy this node wrote to this bucket root (a marker in
  the app's folder; a new write-once object
  `apps/<tenant>/<app>/reclaim-root`). The removal runs in the actor's
  mailbox, so no acquisition races it. Files with no sidecar or changed
  since, copies set aside, copies from before 0.16.1 or from another
  bucket root, and hashed long names are kept. New metrics:
  `wasmkeep_local_reclaimed_total`, `wasmkeep_local_reclaimed_bytes_total`.
  ADR 0054, amendment 25.
- **Aggregation trees always make progress** (#728). A node seals at most
  128 series into a batch, taking its series in turn, and sends one new
  batch per apply call, oldest first, so a root applies one capped batch
  per event: on TypeScript (QuickJS) 128 new series cost about 34 M fuel,
  against 368 M in 0.16.0. An add reads and writes only its own series,
  so a leaf with thousands of series pending stays within its budget. The
  confirm wait starts over when a batch is confirmed or sealed: the last
  batch after the adds stop is confirmed in about 4 s, not up to 60 s. A
  child logs when its parent has stopped confirming its batches. The wire
  does not change. Rebuild the sum class before the leaves (a 0.16.0
  TypeScript root can stop under 0.16.1 leaves); batches a 0.16.0 leaf
  sealed are not cut again (a stuck tree drains with `--cpu-budget-ms`
  raised). Once 0.16.1 has run, leaf and sum classes roll back to 0.16.0
  only.
- **Sharded maps: the hint in `409 moved` reaches the shard through a
  node** (#738). The host now keeps `x-wasmkeep-shard-hint` on a call
  between actors, beside the key-value and queue names (ADR 0023), so a
  shard can name the shard a range went to, and a client holding an older
  map goes there in one call.
- **"this node cannot run the actor now" is logged with why** (#663). A
  request answered that 503, or an actor call failed for the same reason,
  was logged at most at debug for most causes. Now each is logged at WARN
  with the actor, the cause and why: the first of each cause in a minute,
  then one line with how many more. A new counter,
  `wasmkeep_admission_unavailable_total{cause}`, splits them by cause:
  `unconfigured`, `existence`, `ownership`, `refused`, `deploy` and
  `activation`. The two INFO lines `event refused for now; retry`, logged
  for every such event of two causes, are replaced by it.
- **A connector's breaker reaches a server back up within 5 s** (#667).
  The pause between its probes doubled up to 30 s, so after an outage of
  about 20 s the first call that reached the server came about 11 s after
  its return (14 s was seen on a MariaDB binding; another stop, the same
  length, recovered in 0.1 s, depending on where the doubling stood). The
  longest pause is now 5 s: a server back up is used again within 5 s,
  and a server still down costs a node one connect every 5 s per binding.
- **At capacity, requests, calls and alarms no longer queue behind socket
  wakes** (#716). Since 0.16.0 a freed slot goes to the caller that has
  waited longest (#714). A WebSocket open or message waking an actor may
  wait up to the event wall time (30 s), while the others wait 250 ms.
  Under a storm of socket wakes, a request with more socket waiters ahead
  of it than slots freed in 250 ms was refused. Socket wakes and close
  callbacks now give way to the 250 ms callers, and still get at least
  one freed slot in four while both wait. On a two-slot node with 192
  sockets waking their actors, 7 to 12 of 13 sequential requests were
  refused; now none of about 920 are.

- **A Go actor no longer keeps everything the host wrote into it.** On
  TinyGo, every string, list and row the host returned (query results,
  request bodies, fetched bodies, call replies) stayed allocated for the
  instance's life: the generated bindings never freed TinyGo's
  `cabi_realloc` allocations. A Go actor's heap grew by about 10.7 MB per
  40 reads of 260 KB, collection or not, until its instance ran out of
  memory and was restarted. `scripts/generate.sh` now rewrites the lifting
  to copy each value into memory the collector owns and free the host's
  allocation; the same reads leave the heap flat at about 5 MB. Standard
  Go had the same leak another way (upstream's `cabi_realloc` keeps every
  allocation pinned until an export with parameters unpins it, which an
  HTTP request never does); its bindings now unpin once each lift ends.
  Rebuild a Go actor to pick it up. The TinyGo counter grows from 185 KB
  to 192 KB.

### Security

- Wasmtime 50.0.5 fixes three advisories, none of which reaches WasmKeep's
  configuration. RUSTSEC-2026-0691 (GHSA-gcf4-4grr-pjg8): a guest
  re-entered on an async fiber could use about twice `max_wasm_stack` and
  abort the host; WasmKeep keeps Wasmtime's default stack sizes, which the
  advisory lists as not affected. RUSTSEC-2026-0692 (GHSA-pjcp-54pf-p75p):
  the Winch compiler miscompiles `table.copy`, `table.fill` and
  `table.init`; WasmKeep builds only Cranelift. RUSTSEC-2026-0693
  (GHSA-2fwf-9c8x-wc25): a garbage collection on another thread misses Wasm
  stack roots; WasmKeep compiles Wasmtime without its `gc` feature, so
  there is no GC heap.

## 0.16.0 (2026-12-18)

Aggregation trees keep "preview": on TypeScript nodes a root stops
applying past about 150 new series per apply under the default 50 ms CPU
budget (#728), and a fix that guarantees progress is planned for 0.16.1.
Sharded maps keep "preview": their tests pass on three servers, but the
latency target (p99 at or below 500 ms) was not met on a bucket whose own
durable write is 0.42 s at p99 (#727). Wasmtime stays 50.0.4.

### Added

- **A pool limit for the whole cluster: `pool-total`** (ADR 0055). A
  binding may state the most connections all the nodes of the app hold
  for it together. Each node publishes a claim on its lease and asks for
  an equal part. It lowers the claim at once, and raises it only after
  writing it and reading every node's lease to check that the claims fit.
  So the nodes with a valid lease never hold more than the total, not
  while a node joins, leaves or goes silent, and not during a rotation.
  Adding a node no longer adds connections at the database. `pool` becomes
  each node's ceiling. A node with no share, one that just started or one
  the total is too small for, answers `unavailable("no pool share")` at
  once. `cluster status` shows each node's claim, with new metrics
  `wasmkeep_connect_pool_total`, `wasmkeep_connect_pool_claim`,
  `wasmkeep_connect_pool_claims_sum`,
  `wasmkeep_connect_pool_raises_total` and
  `wasmkeep_connect_no_share_total`. A deploy with `pool-total` needs
  every node of the app on 0.16 and the upgrade finalized
  ([upgrading to 0.16](docs/deploy/upgrading-to-0.16.md#pool-limits-for-a-whole-cluster-pool-total)).
- **A binding can narrow where its credentials go: `allow-connection`**
  (#627; ADR 0032, amendment of 2026-12-15). A binding may list the
  addresses and ranges it may connect to, in the forms of the node's
  `--allow-connection`. An address is reached only when the node's policy
  and the binding's list both admit it, for every socket the binding
  opens: its URL's hosts, Redis Sentinels and the primary they name, a
  Redis cluster's nodes and redirects, multi-host PostgreSQL and MySQL
  URLs, and cancels. A server outside the list is refused before
  anything is sent to it, so a misconfigured or compromised Sentinel or
  cluster can no longer hand the binding's password to another server of
  the node's ranges. The call answers `not-allowed` naming the binding
  and `allow-connection`. A deploy with it needs every node of the app on
  0.16 and the upgrade finalized
  ([connections](docs/connections.md#where-a-bindings-credentials-may-go-allow-connection)).

- **The scaling patterns' wire is specified by its vectors** (ADR 0047,
  ADR 0049). `conformance/patterns/README.md` lists the vector files that
  any SDK's aggregation or sharding client reads in its tests, among them
  two new files per pattern: every message's bytes and what a decoder
  reads from them, and the clients' errors.
- **A `409 moved` can name the shard the range went to** (ADR 0049). A
  0.16 client asks for it (`x-wasmkeep-shard-hint: 1`) and goes to that
  shard once before it reads the map. The hint is advice: the shard it
  names checks its own rows. A 0.16 shard names the target only from its
  own change row, which in practice is the change's last step, so it is
  rarely sent yet; the field is settled so that a later shard can send it
  more often without a new prefix. Through a node the request header does
  not reach the shard yet (the host drops it with the rest of its
  reserved range, #738), so a 0.16.0 shard never names a target outside
  tests; 0.16.1 lets it through.
- **A sharded map can be checked after a restore** (ADR 0049, section 9).
  `WASMKEEP_SHARD_HOLD` in the shard class's deployed configuration holds
  the maps it names: their shards answer `503 held` to keys and listings
  and take no step of a change. `wasmkeep actor list TENANT/APP CLASS
  --map MAP` prints a map's shards from the bucket's listing and the
  highest number, and `Admin::check` reads every shard up to it, the keeper
  and the directory, and reports each range served by two shards, by none,
  held `incoming`, or served by a shard the map does not name; it is never
  clean without the number or with a shard silent. Restoring an app with a
  sharded map is no longer refused by the docs: hold, check, repair, then
  lift the hold ([back up and restore](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **`Admin::repair` after a restore** (ADR 0049, section 9). With the map
  held and after `check`, it applies the record's one rule: the directory
  decides who serves, rows travel only by the protocol, and nothing is
  deleted outside it. A range a shard serves and the map gives to another
  shard moves there by a change without the directory's step; of two
  shards serving one range, the one the map does not name sets it aside
  (refused, kept, listed by `check`); an `incoming` range no change brings
  is opened when sealed and named by the map, and set aside otherwise; a
  grant whose source has none is ended, and the keeper's counters are
  raised past what the shards know. What no rule can choose stays in the
  report for the operator. A source whose target was put back behind its
  copy empties it and copies again. The example has `POST admin/repair`.
- **Go calls aggregation trees and sharded maps** (ADR 0047, ADR 0049).
  The Go SDK (TinyGo and standard Go) gains the callers of both patterns:
  `directory` (a map's lookup), `aggregate` (adds with the next-leaf
  retry, reads, lists, setup, the three routes), the mapped `kv` client
  (`kv.NewMapped`, which follows a shard's refusals and the moved hint)
  and `shard.Admin` (setup, split, merge, `MoveBoundary`, status, cancel,
  `Check`, `Repair`). The node classes stay Rust or TypeScript. The aggregation
  client sends through the new `wasmkeep.HeaderCaller`, which keeps the
  answer's headers. Their tests read the shared vectors; a Go front
  writes to a map split under its writes, and adds to a growing tree,
  against the Rust classes in CI. Example:
  [`examples/go-page-views`](examples/go-page-views).
- **Python calls aggregation trees and sharded maps** (ADR 0047,
  ADR 0049). The Python SDK gains the callers of both patterns:
  `directory` (a map's lookup), `aggregate` (adds with the next-leaf
  retry, reads, lists, setup, the three routes), the mapped
  `kv.MapClient` (which follows a shard's refusals and the moved hint) and
  `shard.Admin` (setup, split, merge, `move_boundary`, status, cancel,
  `check`, `repair`). The node classes stay Rust or TypeScript. Their
  tests read the shared vectors; a Python front writes to a map split
  under its writes, against the Rust classes in CI. Example:
  [`examples/py-sharded-kv`](examples/py-sharded-kv).
- **`Admin::move_boundary(lo, at)`** moves the boundary after an entry, a
  split and a merge one after the other; run again, it goes on from the
  keeper's last change. **`Admin::status`** gives each shard's rows and
  bytes.

### Changed

- **An open circuit breaker answers `unavailable("breaker open")`**
  (#674), no longer `unavailable("pool busy")`, so a log tells a server
  that is down from a pool that is full. Both are safe to retry; code
  that matched the text `pool busy` to spot a down server matches
  `breaker open` now. A half-open breaker's probe is no longer held back
  by the connect backoff (#637), once per opening of the breaker: a
  server back up is tried once the breaker's pause has passed, not up to
  10 s later, and a server that refuses the login is still tried no
  faster than the backoff.
- **Language support tiers and the WASI 0.3 column are published**
  (docs). The new [language support policy](docs/language-support.md)
  defines the tiers (Supported, Experimental, Partial / community,
  Unlisted), the build classes and the WASI 0.3 status of each language;
  [Languages](docs/languages.md) follows it. Python, C and C++, Zig and
  Go (TinyGo) are Supported under time-boxed exceptions until 0.18, Go
  (standard), D, MoonBit and C# are Experimental, and the rest are
  Unlisted.
- **The aggregation and sharding wires are frozen at `v1`** (ADR 0047,
  ADR 0049). `wasmkeep-aggregate/v1/` and `wasmkeep-shard/v1/` no longer
  change with the SDK: a caller and a node built from different SDK
  releases work together, and classes and callers can be rebuilt in any
  order (a 0.15 node with a 0.16 caller, and the other way round, is
  tested). A decoder now ignores bytes after the fields it knows, so a
  later optional field needs no new prefix; a body cut short is still
  refused. Tables stay at version 1.
- **An aggregation add tries the next leaf once** when its leaf never ran
  it: the leaf's queue was full (`callee overloaded`, or `429` from
  another node) or its series were full (`503`). Any leaf is the right
  leaf; a call that failed otherwise or timed out is still not retried.
- **A room's edge with connected clients is no longer merged away**
  (#607, ADR 0040, section 7). After a large leave every edge of a room
  fell below 30% of `edge_cap`, and the scale pass merged one a minute:
  the edge that drained closed its remaining clients with 4801 `moved`,
  in a burst a minute or more after the leave, with no node joining,
  leaving or moving an edge. Only an edge that held no socket for the
  whole minute now drains into its neighbour; one that keeps clients
  keeps its range. A room therefore shrinks as its edges empty, and its
  pusher keeps pushing to every edge that still holds a client. Points
  being hashed, an edge with a few clients left almost never empties, so
  a long-lived room effectively stays at the edges of its peak. The
  neighbour that takes a merged edge's range no longer closes its own
  clients when it hibernated since they opened (it read their points,
  kept in memory only, as unknown). Both SDKs (Rust and TypeScript); an
  app takes it once rebuilt.

### Fixed

- **A call whose answer says its outcome is unknown no longer counts an
  aggregation add twice** (ADR 0023, amendment of 2026-12-17). When the
  calling node's pin lapsed while a call ran on another node, that node
  answered `503` with `x-wasmkeep-outcome: unknown` (the call may have
  run), but `actors.call` dropped every `x-wasmkeep-` header of an
  answer, that one included. The calling guest saw a plain `503`, and the
  aggregation clients (Rust, TypeScript, Go, Python) sent the add to the
  next leaf as one that never ran, so it counted twice. A hop's answer
  the host made now keeps `x-wasmkeep-outcome: unknown` for the calling
  guest; a guest's answer still passes no name of the range on.
- **An aggregation leaf under steady adds flushes every `flushEveryMs`
  again, not about once a minute** (#728, ADR 0047, amendment of
  2026-12-17). After a seal and a send the leaf's alarm waited for the
  confirm wait (4 s doubling to 60 s), and adds did not pull it in, so
  each batch held up to a minute of adds. An add (or an apply at a
  middle) now pulls a later alarm in to `now + flushEveryMs`, in the
  Rust and TypeScript SDKs, so a batch holds about `flushEveryMs` of
  adds; with nothing new the confirm wait still backs off. The wire, the
  vectors and the seal (1,024 series) are unchanged. Trees stay a
  preview: on TypeScript nodes a root apply fits about 150 series
  within the default CPU budget, a limit stated in the SDK's README.
- **A deleted actor whose `ended/` entry was never written is removed**
  (#718). A release tried for a second can land with its answer lost;
  the next try then conflicts with it and comes back superseded, and a
  delete's release ending that way wrote no entry and skipped the
  delete's second erase. Its record and two objects stayed: in a class
  with an idle limit until the collector restarted (idle expiry kept the
  actor as deleted while its record was young, then skipped it), and in
  a class without one for good. A release that comes back superseded now
  reads the record back (again from the background while the read gets
  no answer), and one that landed is handled as landed, entry and second
  erase included; idle expiry that keeps a young deleted actor has its
  hold's release write the entry if the delete's own is missing; and an
  entry whose write fails is put back on the queue instead of dropped
  (dropped after a minute of tries, logged at WARN). Both read-backs and
  expiry's entries are logged at INFO. Actors left by 0.15 in a class
  without an idle limit need `wasmkeep cluster records backfill` once
  (ADR 0054, amendment 24; see the upgrading notes).
- **At capacity, a freed slot goes to the caller that has waited longest**
  (#714). Callers waiting for a slot (requests, actor calls, due alarms)
  were woken together, and the newest of them usually took it. With new
  names arriving all the time, one that missed its first chance kept
  losing until its 250 ms ran out: a due alarm was refused wait after
  wait, and its backoff put it seconds to tens of seconds late (16 waits
  in a row, about 40 s, on a two-slot node with six request streams and a
  real disk). Waiters now take free slots in the order they started
  waiting. In that test, alarm and request refusals fell from about 50%
  and 20% of tries to under 1%.
- **Redis cluster: a binding no longer reopens connections under steady
  calls** (#662). With the pool full, a call to a primary whose
  connection was in use closed another primary's idle connection to
  open its own, so calls spread over every primary reopened connections
  continuously (about 70 a second per node in a test cluster, with
  nothing moving). Such a call now waits for its primary's connection,
  and closes another primary's idle one only when its primary has none,
  when that connection has been idle 250 ms, or, after waiting 500 ms
  itself, when that primary keeps another connection. In a test of 360
  calls over three primaries on `pool = 4`, 214 to 247 connections were
  opened before, at most 4 beyond the first three now (8 to 10 with the
  pool saturated by slow calls). The bound per node is unchanged.
- **Closing an app's connectors ends the transactions they lent** (#631).
  When an app is deleted, or the node stops, a PostgreSQL transaction
  across calls still open is rolled back at once (a statement running in
  it cancelled, answering `unknown-outcome`) instead of running on to its
  timeout; its handle answers `not-allowed`, and
  `wasmkeep_connect_rollbacks_total{reason="closed"}` counts it.
- **A batch whose `COMMIT` got no answer in time is `unknown-outcome`**
  (#608), saying it may have been kept, as for a lost answer; it was
  `timeout`. A MySQL connection that breaks at a statement's prepare (an
  idle session the server had closed) now answers `unavailable`, safe to
  retry, instead of `unknown-outcome`: nothing of the statement ran.
- **A take refused at the TLS handshake is sent again, not failed**
  (#655, ADR 0040, section 14, amendment of 2026-12-15). Just after a
  node restarted, its peer could refuse a move's take at the handshake
  (it did not yet see the mover's heartbeat live), and the move failed:
  the target was suspected and left out for a heartbeat horizon or more.
  Such a take was never read, so it is now signed and sent again as a
  take answered `503` is, every 250 ms for 2 s; refused throughout, the
  move ends `busy` and the target is backed off without being
  suspected. A socket's cold take is retried the same way. Other
  failures on a first try (no connection, no answer in time, a target
  no longer trusted, a `403`, `404` or `409`) are unchanged; after a
  refused handshake, as after a `503`, a try that fails another way
  ends the take `unavailable`.
- **A stopped node no longer takes its successor for a twin** (#642,
  ADR 0020, amendment of 2026-12-15). A node stopped cleanly and started
  again on its data directory could log "another process runs with this
  node id" about 100 ms later: the stopped runtime's heartbeat reads, still
  running for a moment after its server ended, found the new process's
  first write under its id and judged it. The new process was never
  affected. A runtime whose node lease task has ended (released or lost)
  now runs no twin check; until then the check is unchanged, during a
  clean stop's release included.
- **Tests: the rebalance simulation stops a node for good during the
  faults** (#348), at a moment of their second half, while the other
  nodes go on draining, dying and restarting; it was stopped only when the
  faults ended. ADR 0040 now also says that a socket waiting for its
  home's take waits up to the take's 10 s whatever `--failover-wait-secs`
  says, and that nodes started under new ids at least every ten minutes
  keep the rebalance paused.
- **NATS: a responder's own `503` is no longer `no-responders`** (#619).
  Only the server's own status (`NATS/1.0 503`, no description, no body,
  no header but `Nats-Subject`) reads as nobody listening, which both
  SDKs mark safe to retry. A responder that answers a `503` itself, with
  a description or a header of its own, may have acted on the request:
  it is now `unknown-outcome`.
- **`wasmkeep_connect_rollbacks_total` counts a refused `COMMIT` and a broken
  transaction** (#638): `commit_refused` for a `COMMIT` that rolled back (the
  server refused it, or an earlier error had aborted the transaction),
  `broken` for a transaction ended by a call that broke, timed out or
  passed a cap. A later call on a transaction whose `COMMIT` was refused
  says so. A call cut by its event's wall clock still leaves its
  transaction uncounted.
- **Redis: a control reply is charged its framing** (#626). A reply the
  node reads for itself (a sentinel's answer, `ROLE`, a cluster's
  topology, a handshake's, a block's `MULTI` and `QUEUED`) could make it
  buffer a line of up to 1 MiB whatever its budget; such a line is now
  read no further than the reply's budget, every byte on the wire is
  charged against it, and a length header longer than any number is a
  protocol error.
- **MySQL: a `VECTOR` column (MySQL 9) reads as `bytes`** (#608), instead
  of ending the call as a protocol error that closed the session.
- **A URL rotation no longer doubles a binding's connections** (#595,
  ADR 0032, amendment of 2026-12-15). A new URL, or a deploy that changes
  `pool`, built a new pool that counted from zero while the old one
  finished its calls, so a node could hold twice `pool` for that time.
  Every pool generation of a binding now shares one count, and the new
  pool opens a connection only as the old one closes one: calls may wait,
  or answer `pool busy`, while the old URL's calls end. An idle
  connection reaped after 60 s is also counted until its socket is
  closed. Size the database's limit above nodes x `pool`, no longer twice
  that.
- **Redis: `MIGRATE` and `SENTINEL` are refused on every binding**
  (#604, ADR 0032, section 9). `MIGRATE` makes the Redis server connect
  to a host and port the guest names and send it a key's value, from the
  server's network position, which the node's `--allow-connection`
  policy never checked; outside cluster mode it was allowed. It is now
  `not-allowed` in any mode, as is `SENTINEL` (`SENTINEL MONITOR` on a
  binding that points at a sentinel). `REPLICAOF`, `SLAVEOF`, `FAILOVER`
  and `CLUSTER` were already refused.
- **Redis: scripts and functions are refused with `not-allowed` unless
  the binding's Redis user cannot run `MIGRATE` and `CLUSTER MEET`**
  (#604). A script can call either, and the node cannot see inside it.
  Each connection now probes the user's ACL when it opens, and while
  either command is open to the user, `EVAL`, `EVAL_RO`, `EVALSHA`,
  `EVALSHA_RO`, `FCALL` and `FCALL_RO` answer `not-allowed` without being
  sent; everything else is served. An app that uses scripts needs
  `ACL SETUSER <user> -migrate -cluster|meet` on the server before
  upgrading; on the `default` user, scripts stop at the call.
- **NATS: no server text reaches the guest in an error** (#618). A
  permissions refusal is now `server` with the text `publishing to
  "SUBJECT" is refused by the server's permissions`, the subject the guest sent,
  and a stream's refusal (`jetstream`) carries its two codes and the
  node's description of the `err_code` (`wrong last sequence` for
  `10071`; `the stream refused the message` for a code it does not
  know), not the server's text. A compromised server that holds the
  binding's credentials can no longer reflect them to the guest in an
  error.
- **The PostgreSQL cancel and MySQL's `KILL QUERY` are dialled through
  the connection policy** (#597, ADR 0032, section 9). They went to the
  address the first connection was checked for without asking the
  policy again; they now go through it like every other connector
  socket. No behaviour changes while a pool's policy is the one it was
  opened under.
- **A mapped key request ends as `closed` once its retry time is spent**
  (ADR 0049). The client checked the time only before a wait, so a hint,
  a read of the map, or a wait cut at the deadline could still send the
  request once more past it. No attempt after the first is now sent past
  `retry_for` (Rust and TypeScript; `shard/client-vectors.txt` gains the
  `budget` lines).
- **An aggregation add reads every `x-wasmkeep-outcome` header** (ADR 0047).
  The Rust client read only the first, so an answer that carried another
  value before `unknown` could have its add sent to the next leaf, and
  counted twice. `aggregate/client-vectors.txt` gains answers with two such
  headers.
- **A `peer-held` owner lost during its restore no longer leaves its actor
  waiting for `accept-loss`** (#579, #581, ADR 0046, amendment of
  2026-12-14). An acquisition named the tenure's witness in the ownership
  record before the tenure could acknowledge anything, from a view that
  could still list a node that was stopping. If the new owner was lost
  before its restore finished and that node's store was replaced
  meanwhile, the takeover waited for a tail the store never held. Once
  the upgrade to `0.13` is finalized, the acquisition now names no
  witness: the owner names it by writing its record again right after
  its restore, once the store answered under its id, with no 10 s wait.
  Each `peer-held` tenure costs one more record write, and acknowledges
  at the bucket until it lands (`wasmkeep_witness_rewrites_total{why="unnamed"}`
  counts one per tenure). Such a tenure can still drop its witness for
  "no witness" once when that node drains or stays away with no other to
  name (#681): the record it acquired with does not count as its "no
  witness", since no rewrite can repeat its bytes.
- **An ended actor with a long name now gets removed** (#610, ADR 0054,
  amendment 18). A name whose escaped form is over 200 bytes is shortened
  with a hash in the bucket's keys, so the removal pass could not tell
  the actor back from its `ended/` entry and kept its record, its last
  two objects and its entry, as before 0.15. The entry written when such
  an actor ends now carries its name in its body (`wasmkeep-ended 1`),
  and the pass uses it, checked against the key. Every other entry stays
  empty, as 0.15 writes it, and a 0.15 node never reads an entry's body,
  so nothing is gated. An entry written without the name (by 0.15, or by
  `cluster records backfill`, which now leaves such records and counts
  them) is left until the actor is woken and ended again on 0.16. Idle
  expiry still does not visit such an actor.
- **Idle expiry reaches every record of a class across restarts** (#599,
  ADR 0054, amendment 21). Each class's cursor is kept in memory, so a
  restart of the collecting node, or a change of collector, started the
  class over from its first record; with restarts more often than a full
  cycle, the actors late in key order never expired. A collector's first
  pass of a class now starts at a point drawn among its records (at most
  48 listings of one key per class).
- **An alarm cleared on another node no longer defers an idle actor's
  expiry** (#633, #634, ADR 0054, amendment 22). A pass left out an
  actor whose alarm the collecting node's timer held, a registration no
  other node clears, so an actor woken elsewhere with its alarm cleared
  waited until that alarm's old time. Idle expiry now skips such a record
  only while it is the version its own job left, and a `--no-alarms`
  collector no longer visits the actor every pass nor leaves a
  registration that never ends.
- **The lease remover keeps its judgments by 128-bit keyed hashes**
  (#600), and a listing page that gives no key is an error, never the
  folder's end.
- **A removal no longer waits on a slow bucket** (#612, ADR 0054,
  amendment 20). Each request of a removal, and of the finish of a stale
  mark that an acquisition runs under the actor's lock, is now bounded by
  the node's lease attempt, as its other bucket calls are; a slow bucket
  could hold that acquisition for the client's own timeout.
- **The hidden `--ended-record-age-ms-for-tests` refuses a value below
  40 s** (#611, ADR 0054, amendment 19), the bound on a late request:
  below it, a first ownership record sent before a removal could land
  after it.
- **A restore in place that meets an old per-actor lease says how to go
  on** (#641): after `wasmkeep cluster markers clean` with a 0.14
  `wasmkeep`, resume the restore with `--resume <id>`, or cancel it with
  `--abort`. It stops in its first phase, with nothing cleared.
- **The witness store's sweep no longer holds the store for a whole
  tenure** (#620, ADR 0046, amendment of 2026-12-15). Dropping a large
  tenure (a remove and a directory fsync per segment, up to 8,192) ran
  under the store's lock, so appends of every app on that store could
  miss the owner's one second wait behind it. It now runs on a blocking
  thread, as every other call of the store does, and drops at most 64
  segments under one turn of the lock, each step a landing at an
  intermediate segment; it stops if a call comes about the tenure
  between two steps.
- **The witness store's sweep checks every segment it drops, not the
  last one alone** (#621, ADR 0046, amendment of 2026-12-15). It now also
  lists the actor's history from the tenure's first held segment, and
  keeps the tenure if an earlier segment is not listed. Every uploader
  lands a tenure's segments in order, so this changes nothing today; a
  writer that did not would have let the sweep drop a segment the bucket
  never held.

## 0.15.1 (2026-12-15)

### Fixed

- **A witness whose process stops is no longer taken for one that left**
  (#654, ADR 0046). While a node's process stops it says `draining` in
  its heartbeats until its ports close; a holder whose standing look fell
  in that window read the witness as leaving, ended the level and wrote
  its ownership record again with another witness, spending a store. A
  node that says `draining` without being asked to drain is now away: the
  holder waits for it, resumes when it is back, and leaves its store
  after two minutes. A node asked to drain, drained or stuck is still
  left at once.
- **A deleted actor taken by a second node is removed again** (ADR 0054,
  amendment 17). Every node acts on its copy of the delete requests, so
  a node whose copy predated a request's end took the deleted actor,
  found the delete carried out and fenced: an upload above the delete's
  reset, after which the removal of 0.15 never judged the actor ended and
  its record and history stayed. Such a node now writes nothing when the
  request's outcome is already written or its key is gone, and the node
  that carried out a delete keeps the actor until its outcome is
  written. Actors fenced this way before this release stay: `cluster
  records backfill` counts them "with history"; delete each again
  (`wasmkeep actor delete`) and it is removed once its record is old
  enough.
- **A NATS request answered "no responders" no longer leaves its inbox
  subscription behind** (#666). The server's 503 status does not count
  against the `UNSUB <sid> 1` a request's inbox is made with, so each such
  request left a subscription on the pooled connection, without bound.
  After any reply with a status, the connector now ends the subscription
  with an `UNSUB <sid>` of its own before the connection is reused.

## 0.15.0 (2026-12-13)

### Added

- **The ownership records of ended actors are removed** (ADR 0054; #478,
  #479, #473, #483, #521). A deleted actor (and one acquired and never
  written) keeps its record, its reset segment and the snapshot at it
  only until its record has not been written for `ended_record_age` (a
  day by default; `serve --ended-record-age-secs`, two hours at least).
  Then the app's collecting node takes it under a hold, checks that its
  database is a delete's own (or empty) with nothing written since, no
  alarm, no witness or tail and no delete or move request pending,
  raises the app's generation floor to the hold's generation, writes the
  mark `wasmkeep-owner-removed 1` over the record, deletes the history
  (only keys at or below that generation), then the mark. A removal
  stopped after its mark is finished by the next node that meets it once
  the mark is stale, after claiming it. `owners/` and every pass over it
  now cost what exists, not what ever existed, and a restart of the
  collecting node no longer acquires every deleted actor again.
  - **The ended index** (`state/<tenant>/<app>/ended/<class>/<record>/<generation>`,
    an empty object) is written after the release of a delete's hold,
    and lists what the removal looks at; idle expiry takes no actor that
    has an entry.
  - **`wasmkeep cluster records backfill --bucket URL --app TENANT/APP
    [--yes]`** writes the entries of the actors that ended before 0.15
    (deleted, or never written). It removes nothing; resumable with
    `--after`, idempotent.
  - Idle expiry removes a deleted actor it visits inline, once its record
    is old enough. `wasmkeep_records_removed_total{by}` counts removals
    by the pass, by expiry and by a finisher of a stale mark;
    `cluster verify` notes a mark older than a removal takes.
  - Idle expiry reads at most ten pages of the alarm index a pass, from
    where the previous pass stopped, instead of the whole index into
    memory (#479, #473). An actor whose entry it did not read is still
    kept by its expiry job's check of its database, which arms the alarm
    on the collecting node; that node's timer then keeps the actor out of
    later passes until the alarm is delivered (not with `--no-alarms`).
  - Gated on the app's upgrade floor at 0.15 and the capability word
    `records-removed`: before the finalize a 0.15 node writes exactly what
    0.14 does.

- **PostgreSQL transactions across calls** (ADR 0032, section 6;
  [guide](docs/connect-postgres.md#transactions-across-calls)): `begin`
  lends one pooled connection to the event; `query` and `exec` on the
  transaction, then `commit` or `rollback`. One open transaction per event
  (and no plain `query`, `exec` or `batch` on its binding meanwhile); it
  lives at most `transaction-timeout-ms` from `begin` (a new key of a
  postgres binding: 5,000 by default, at most 10,000) and never past the
  event, the node's own timer rolling it back, every later call answering
  `timeout`; rolled back when dropped, or when its event ends or traps;
  `commit` is ok only on the server's `COMMIT` tag, and `unknown-outcome`
  when its answer is lost. Refused on a `read-only` binding before
  anything is sent. Allowed through PgBouncer in transaction mode
  (`pooler = "transaction"`), which keeps one server session per
  transaction; there a rolled-back connection is closed, not reset. A
  binding lends at most `pool - 1` connections at once (one for a pool of
  1), so its other calls keep one. The new interface
  `wasmkeep:connect/postgres-transactions` (a `transaction` resource and
  `begin`), Rust (`wasmkeep_sdk::pg::begin`) and TypeScript
  (`@wasmkeep/sdk/pg-transactions`) functions. Gated on the floor at 0.15
  and the capability word `connect-postgres-transactions`.

- **NATS through a connection** (`kind = "nats"`,
  [guide](docs/connect-nats.md)): `publish`, which returns once the
  server answered a `PING` sent after the message, or with `jetstream`
  in its options once the JetStream stream acknowledged it (stream,
  sequence, `duplicate` for a `Nats-Msg-Id` it already held); and
  `request`, which sends the message with a reply subject of the call's
  own and returns the first reply. No subscribe. Nobody listening is
  `no-responders`; a stream's refusal is `jetstream` with its codes; a
  permissions refusal is `server`. The URL is `nats://` (plain) or
  `tls://`, with `user:password@` or `token@` and up to eight servers of
  one cluster (port 4222), the first that opens; the servers a server
  names in its `INFO` are never connected to. No NKey or JWT. The node
  speaks the protocol itself (no client crate): TLS after the server's
  `INFO` and before anything else, `CONNECT` written by a JSON encoder,
  a message's announced size checked against the caps before its body is
  read, a reply taken only on the call's own subject. Subjects of the
  server's own (`$SYS.`, `$JS.`, `$JSC.`), `_INBOX.`, wildcards and
  headers that could break a line are refused before anything is sent.
  Rust (`wasmkeep_sdk::nats`) and TypeScript (`@wasmkeep/sdk/nats`)
  functions, and `examples/nats`. Gated on the floor at 0.15 and the
  capability word `connect-nats`.

- **MySQL and MariaDB through a connection** (`kind = "mysql"`,
  [guide](docs/connect-mysql.md)): `query`, `exec` and `batch` as for
  PostgreSQL, with prepared statements over MySQL's binary protocol,
  `exec` answering the rows matched and the `AUTO_INCREMENT` value
  generated, and errors carrying the MySQL error number and SQLSTATE.
  The URL is `mysql://user:password@host:3306/db` (`ssl-mode`,
  `connect_timeout`), up to eight hosts: the binding connects to one that
  takes writes (`@@global.read_only` and `super_read_only` off) and
  follows a server that turns read-only without a restart; `read-only =
  true` prefers a read-only server and refuses `exec` and `batch` before
  anything is sent. The node speaks the protocol itself (no driver crate):
  `caching_sha2_password` and `mysql_native_password` only, the full
  `caching_sha2_password` exchange only over TLS (no RSA key exchange),
  `COM_RESET_CONNECTION` and the session's settings after every call, a
  timeout ended with `KILL QUERY` on a second connection counted against
  the node's sockets. Statements that control the transaction or the
  session are refused, and in a `batch` the ones MySQL commits on its own.
  Rust (`wasmkeep_sdk::mysql`) and TypeScript (`@wasmkeep/sdk/mysql`)
  functions, and `examples/mysql`. Gated on the floor at 0.15 and the
  capability word `connect-mysql`. The TypeScript build now writes the
  world it targets (the base, plus files and each connector the code
  imports) instead of picking one of the package's narrow worlds.

- **The `mysql` and `nats` interfaces of `wasmkeep:connect`.** `mysql`
  has the shape of `postgres` (`query`, `exec`, `batch`) with its own
  value type, `exec` answering the rows matched and the `AUTO_INCREMENT`
  value generated, and errors carrying the MySQL error number and
  SQLSTATE. `nats` has `publish`, which returns once the server has the
  message or, when its options ask, once a JetStream stream acknowledged
  it, and `request`, which waits for one reply. Both are added to the
  `actor`, `actor-core`, `front` and `front-core` worlds; a component
  that does not call them does not import them (the narrow worlds
  `actor-without-mysql-nats` and `front-without-mysql-nats` are the
  package's files, PostgreSQL and Redis). The node links both (above).

- **A connection's URL may list several hosts.** `postgres://`,
  `redis://` and `rediss://` URLs take up to eight hosts separated by
  commas, each with its own port (`u:p@db1:5432,db2` before the database). A
  new connection goes to the first host that accepts it; every address of
  every host is checked against `--allow-connection` before anything
  connects to it, and TLS is verified against the name of the host
  connected to. An empty entry or a repeated host is refused. A binding
  keeps at most its `pool` connections across all its hosts. Such a URL
  is written by `wasmkeep secrets set` and `reset` only once every node
  of the app runs 0.15 and the app's upgrade floor is at 0.15: a node of
  0.14 refuses the URL and would fail that binding's calls
  ([connections](docs/connect-postgres.md#declare-the-binding-set-its-url),
  ADR 0032's amendment of 2026-12-12).
- **PostgreSQL failover.** A `postgres` binding whose URL lists several
  hosts connects to the one that takes writes (libpq's
  `target_session_attrs=read-write`: the `in_hot_standby` and
  `default_transaction_read_only` the server reports, or one query), and
  follows a promoted standby without a restart. A connection whose server
  stops taking writes (a write refused with SQLSTATE 25006) is closed with
  the other idle connections to that host. A call cut by the failover
  answers `unknown-outcome` once a byte of it left, `unavailable`
  otherwise ([failover](docs/connect-postgres.md#failover)).
- **`read-only = true` on a PostgreSQL binding.** `exec` and `batch` are
  refused before anything is sent; every `query` runs in a read-only
  transaction; with several hosts a standby is preferred
  ([a read-only binding](docs/connect-postgres.md#a-read-only-binding)).
- **`pooler = "transaction"` on a PostgreSQL binding,** for PgBouncer in
  transaction mode: no `DISCARD ALL` between calls, and only the startup
  parameters PgBouncer passes. The guide says what is lost
  ([through PgBouncer](docs/connect-postgres.md#through-pgbouncer)). A
  version with `read-only` or `pooler` is deployed only once every node
  of the app runs 0.15 and the app's upgrade floor is at 0.15
  (`connection keys`, ADR 0043).

- **Redis and Valkey clusters: `mode = "cluster"` on a Redis binding.**
  The URL's hosts are seeds; the slot map comes from `CLUSTER SHARDS`
  (`CLUSTER SLOTS` before Redis 7). Each command goes to the primary of
  its key's slot (a command whose keys the node does not know where to
  find, or that reads one node only such as `KEYS` and `SCAN`, is refused
  with `not-allowed`); `MOVED` is followed and the map updated, `ASK`
  followed once with `ASKING`; a pipeline is split by node and its
  replies put back in order; an `atomic` block whose keys hash to several
  slots is refused before anything is sent. One pool per binding holds
  the connections to every primary under its `pool` bound. Every node a
  redirect or the cluster's answer names is checked against
  `--allow-connection` before it is dialled, and one outside it answers
  `not-allowed`. Deployed under the same floor as `read-only` and
  `pooler` ([a Redis or Valkey cluster](docs/connect-redis.md#a-redis-or-valkey-cluster)).

- **Redis and Valkey through Sentinel: `mode = "sentinel"` and `master`
  on a Redis binding.** The URL's hosts are sentinels, asked in order for
  the primary they monitor under `master`
  (`SENTINEL get-master-addr-by-name`) with the URL's credentials and
  TLS; the address they give is checked against `--allow-connection`
  before it is dialled, and a call whose sentinels name only primaries
  outside it answers `not-allowed`. A new connection is kept only on a
  server that answers `ROLE` as a primary, and a pooled one asks again
  before a call once a second has passed; one that meets `READONLY` is
  closed and the sentinels asked again, as they are after a connect that
  failed or a call cut short, and every two seconds while calls come.
  Commands, pipelines and atomic blocks otherwise behave as without a
  mode; a write cut by a failover answers `unknown-outcome`. Deployed
  under the same floor as `mode = "cluster"`
  ([Redis or Valkey Sentinel](docs/connect-redis.md#redis-or-valkey-sentinel)).
- **A circuit breaker per binding** ([when the server is down](docs/connect-postgres.md#when-the-server-is-down)).
  After 5 failures in a row to reach a binding's server (a failed
  connect, or a call sent that heard nothing back for a second before it
  timed out), the binding answers `unavailable("pool busy")` at once,
  dialling and sending nothing, for 1 s; then one call goes through, and
  the pause doubles up to 30 s while that call fails. Any answer from the
  server closes it. Errors the server answers, refusals by the node, a
  refused login or TLS handshake and `unknown-outcome` never count. Every
  kind, `begin` included; a new URL starts closed. Not gated.
- **Connector metrics per binding:** `wasmkeep_connect_errors_total`
  (by the failure's kind), `wasmkeep_connect_failovers_total` (`primary`,
  `server`, `topology`, `moved`), `wasmkeep_connect_breaker_state` and
  `wasmkeep_connect_breaker_trips_total`, and for transactions
  `wasmkeep_connect_lent_connections`,
  `wasmkeep_connect_begin_wait_seconds` and
  `wasmkeep_connect_rollbacks_total` (`rollback`, `timeout`,
  `event_end`, `dropped`) ([metrics](docs/reference/metrics.md)).

### Changed

- **Under `existing` access, a deleted name is unknown again** once its
  record is removed, `ended_record_age` (a day by default) after its last
  write: as on a single node. An app that relied on a deleted name
  staying reachable must use `open` or an `existing:NAME` list for it
  (ADR 0054, ADR 0010).
- **Once the app's upgrade floor is 0.15 and its generation floor above
  0, a node no longer adopts a local database over an empty history**:
  the file is set aside as `<name>.db.replaced`, since the actor may have
  been removed and the file be its old data. An app no removal ever ran
  in (a new bucket under an existing node's data) still adopts them.
- **A backup that meets an ended actor's history removed during its
  run** leaves that actor out and completes, instead of failing the run
  as partial.
- **A `MOVED` or `ASK` answer no longer reaches the guest with the
  address it names** (#596). Outside cluster mode it comes back as a
  server error with a fixed text that says to set `mode = "cluster"`.
- **A block refused while queueing with `TRYAGAIN` or `CLUSTERDOWN`
  answers `unavailable`** (nothing ran; try again), no longer
  `not-allowed`.
- **Passes over ownership records cost what they find, not what the app
  ever created** (ADR 0054, sections 6 and 8; #478, #479, #473, #483).
  No new object or format in the bucket: a 0.14 node beside a 0.15 one
  sees no difference.
  - **Idle expiry** lists a window of `owners/<class>/` per class and
    pass, at most ten pages of 1,000 records, from a cursor that
    survives passes and wraps at the class's end, and ends up to 1,000
    actors a pass (was 100), starting none once the pass period has
    passed. A pass cut short goes on next time from just after the last
    actor it visited, and the classes take turns being listed first.
    `wasmkeep_expiry_due` now counts the records past their limit in the
    windows a pass listed.
  - **The idle sweep** streams its listing of `owners/` and keeps only
    the oldest records it may judge in a bounded heap, and the cached
    judgments still listed: its memory is bounded by its caps, not by the
    number of records.
  - **The removal of node leases** reads the ownership records of every
    app in pages of 1,000, at most ten pages a round and inside the
    round's time budget, eight reads at once, with a cursor that survives
    rounds and failed requests. A sweep answers for the leases due when
    it began; one due later waits for the next. What a record names is
    kept by the `ETag` of the body read, so a later sweep reads only the
    records written since (up to a million kept). With 100,000 records
    a round stays inside its budget.
  - **Fenced and stale node leases are removed** (#483). A `fenced`
    lease older than the removal period (a day by default) is removed by
    the same steps as a `released` one, once no record names its node. A
    `live` lease not written for the removal period, by its own date and
    by the bucket's, is first fenced by the conditional write a takeover
    makes; a later round removes it. Counted by
    `wasmkeep_node_lease_removals_total{outcome="fenced"}`.

- **Wasmtime stays at 50.0.4 in 0.15.** Wasmtime 51 was measured and
  moves to 0.16 (#614); WASI 0.3 stays experimental
  ([ADR 0048](docs/adr/0048-wasi-0-3-beside-0-2.md), re-checked against
  51.0.1).

### Fixed

- **A witness store no longer keeps for good the bytes of a tenure whose
  last landing it was never told** (ADR 0046, amendment of 2026-12-12;
  #550). Such bytes (the owner's one-second notice lost while the
  witness restarted, or sent to a version that is not told again) stayed
  until the app was deleted, counted against the store's 256 MiB and the
  app's share, and made every drain of the node wait 30 s and warn. Each
  node now sweeps the tenures of the apps it serves: one that holds bytes
  and that no owner or takeover has called about for a day has its last
  segment read back from the actor's history in the bucket (one GET), and
  only once the bucket returns it with the same bytes is what the tenure
  holds up to there dropped, as the lost landing would have dropped it.
  A segment the bucket does not return (not there, a history removed with
  its actor, other bytes), an actor named by a digest, or a bucket that
  does not answer keeps the bytes, judged again a day later. At most 16
  tenures every ten minutes. No new format, nothing gated.
  `wasmkeep_witness_sweeps_total{outcome}` and
  `wasmkeep_witness_swept_bytes_total` count it.

- **A WebSocket closed by the node, during a shutdown or when a channel's
  grant is revoked, could be sent a close frame with no code** (#644). A
  close racing the end of the socket's outgoing queue was missed by the
  writer, which then ended the socket with a bare close frame (shown as
  1005 by a client) instead of the code the node chose (1012 for a
  shutdown), and a channel's leg that was ended this way could wait for
  its client's close and not tell the channel. The writer now looks for
  the close once more when the queue has ended.

### Removed

- **`wasmkeep cluster markers clean`** (ADR 0045; last carried by
  0.14.x). Nodes have read no per-actor lease marker since 0.11 and
  refuse an app whose generation floor does not say `markers none`;
  that refusal stays, and every message that names the cleanup (a
  node's start, `cluster upgrade status`, `backup restore`, a first
  acquisition) now says to run it with a `wasmkeep` of 0.14. Clean every
  app `cluster upgrade status` lists as `not cleaned` with the 0.14 CLI
  before the first node moves to 0.15
  ([upgrading to 0.15](docs/deploy/upgrading-to-0.15.md#before-you-start)).
  `backup restore --in-place` still collects a marker's generation, and
  `cluster verify` still counts markers.
- **The per-actor lease of the protocol before node leases** (ADR 0020;
  last written before 0.11, last read by 0.14's `cluster markers
  clean`): its operations, its record (`wasmkeep-lease 1`) and
  `madsim_lease`, the simulation of that retired protocol. A restore in
  place that meets such a record fails, naming 0.14's cleanup.
- **The migration tombstones are no longer decoded** (ADR 0022; written
  by a 0.8.x `cluster migrate`). They sit at the bare keys of the layout
  before 0.4.0, which no reader lists; one met elsewhere reads as an
  object this version does not know, never as a record. The start check
  stays: a tenant left in that layout, or a prefix a 0.8.x migration
  holds, is refused, and the message now names each release to pass
  through (0.8.1, then one minor version at a time up to 0.14).

## 0.14.1 (2026-12-11)

### Added

- **`wasmkeep dev --experimental-wasi-0-3`.** `dev` runs actor classes
  built for the experimental WASI 0.3 world, with crate directories or a
  project file, as `serve` does with the same flag; without it such a
  class is refused at start, naming the flag. docs/languages.md lists
  Rust's 0.3 world, Experimental (#548).
- **The Rust and TypeScript SDKs record the form of their own tables**
  (#480, the SDK side). Each pattern (key-value store, queue, workflow,
  room, directory, shard, aggregation, `db` migrations) has a row in the
  table `wasmkeep_schema` (`pattern`, `version`), written when it creates
  its tables, and its init refuses a later version, naming it, rather
  than misread tables a later SDK release changed. No row is the form
  the 0.14.0 SDKs wrote (version 1): an existing database opens
  unchanged, with no write. The init also refuses tables another SDK
  wrote with other column types: a scaled pusher's state, bytes in Rust
  and text in TypeScript, is no longer loaded as nothing and overwritten
  when a class changes language. The forms are listed in
  `conformance/schema/patterns.json`, checked by both SDKs' tests;
  docs/languages.md says what moves between SDK languages (no pattern
  data). No change to the bucket, the WIT world or the capability words.

### Changed

- **An actor's activation is logged at INFO** (#579). When a node
  acquires an actor and restores it before it serves, it logs one line
  as the restore starts (`restoring the acquired actor before it
  serves`: the actor, the generation, whether it restores from the
  bucket alone or first from a witness store holding a tail, and the
  witness the record names) and one as it ends, with its duration, head
  and segments after the snapshot, or the reason it did not activate.
  An end past 5 seconds is a WARN. A long activation, during which the
  actor acknowledges nothing, used to be silent at INFO; a start line
  without an end line now shows one that never finished.

### Fixed

- **`backup restore` and an app deleted and deployed again no longer
  race a collection of the same app** (#563). A collection pass
  (`wasmkeep deploy`, `assets collect`) now reads the app's `current`,
  tombstone and restore fence again before each object it deletes, not
  once per version, and sends no delete once the app is being deleted
  or restored. `backup restore --deploy backup` waits the bucket
  client's timeout after its fence before it writes a version, as
  `deploy --recreate` already waits after the tombstone. And every
  command that writes `current` (a deploy, a rollback, a restore) then
  checks that each object of the version it names is there: a deploy
  or a restore writes a missing one again, and a rollback puts
  `current` back and fails. All `wasmkeep` commands that touch the app
  must be 0.14.1 or later for this to hold.

- **The collection of static assets stops for an app's delete or
  restore too** (#576). `assets collect`, and the asset pass of
  `wasmkeep deploy`, read the app's `current`, tombstone and restore
  fence right before each asset object they delete, and plan nothing
  while the app is being deleted or restored; a restore waits after its
  fence when the app holds static assets. A restore or an app deleted
  and deployed again may now run beside either for an app with static
  assets as well. Every collection (versions and assets) now stops
  rather than delete after a read of the app slower than 2 s, so that
  read and delete together stay within the wait of `--recreate` and of
  a restore. Not covered, as before: a collecting process stalled
  between that read and its delete, and a delete the bucket client
  retries (ADR 0012).

- **`deploy --recreate` times its wait on the bucket's clock** (#577).
  It used to compare its own machine's clock with the tombstone's time
  and the app's last heartbeats: run from a machine whose clock was
  ahead, it went ahead at once, and a delete a collection sent before the
  tombstone could still land on the recreated app's first version. It
  now waits until the bucket's stamps of those writes are 41 s old, by
  the stamp of a small probe object it writes outside the app.

- **A collection's deletes are bounded on its own side** (#577). The
  bucket client of `wasmkeep deploy`'s collection and of `assets
  collect` resent a delete answered 5xx, 429 or 408 for up to 3 minutes
  without reading the app again, so a delete could land long after the
  wait of `--recreate` or a restore. Collections now send deletes
  through a client with no retries, give each up 10 s after the read
  of the app before it whatever `AWS_TIMEOUT` says, and send a failed
  one again only behind a fresh read (three times in all). Those times
  and the pass's 5-minute limit count by the wall clock as well, since
  the monotonic clock stops while a machine is suspended.

- **A deploy of what is already current checks and repairs it** (#577).
  It used to return "unchanged" before the check every other deploy
  makes, so a component a late delete took from the current version
  stayed missing. It now writes again a missing component or front it
  was given, and fails, naming it, for one it was not given (kept from
  the current version): deploy again giving every component. A deploy
  that gives one class twice is now refused: its manifest named the
  last bytes while the bucket kept the first.

- **WASI 0.3: asynchronous code is never run as WASI 0.2.** A component
  whose own imports and exports are all WASI 0.2 but which uses the
  component model's asynchronous ABI, in itself or in a component it
  nests, was classed 0.2 on a node started with
  `--experimental-wasi-0-3`, and ran under rules it does not keep. It is
  now refused when loaded, and by a deploy, with an error that says to
  build it for the 0.3 world (#545).
- **WASI 0.3: a whole-app restore checks the `wasi3` word.** A restore
  whose deployed version holds a component built for WASI 0.3 is now
  refused before anything is written, as a deploy is, while a node
  registered for the app does not announce `wasi3`; the error names the
  nodes and the flag. It used to go through, and the node without the
  opt-in was then not ready on the version (#547).
- **WASI 0.3: restoring a backup with no file manifest reads 0.3
  components.** Such a restore compiles the current version's components
  to find whether they import blobs; a component built for WASI 0.3 failed
  there with "failed to parse WebAssembly module". It now compiles on an
  engine that reads either world, as a deploy does (#574).

## 0.14.0 (2026-12-11)

**WASI 0.3, experimental and opt-in: an actor class built for the WASI
0.3 world runs beside 0.2 classes on a node started with
`--experimental-wasi-0-3`, for code its operator trusts; without the
flag nothing changes. And Redis and Valkey through a connection: an app
declares a `kind = "redis"` binding, and its actors and front send
commands, pipelines and atomic blocks over a pool the node keeps, the
URL never in the guest, with SDK functions in Rust and TypeScript.**
Also: the Go SDK builds on standard Go as well as TinyGo; D and MoonBit
get outbound HTTP and the key-value, queue and workflow clients (all
three Experimental); `actor move` can be asked again safely; an
immutable asset name keeps its bytes across later deploys; and fixes to
storage (a failed WAL read is retried, the actor database records its
format), deletion (erases and collectors that finish what they owe),
and placement (a stopping node takes no actor). The sixth rolling
upgrade, from 0.13.x: run `wasmkeep cluster upgrade finalize` while
every node still runs 0.13.x, then move one node at a time. The steps
are in [upgrading to 0.14.0](docs/deploy/upgrading-to-0.14.md). Still a
**pre-alpha pre-release**.

### Added

- **The `redis` interface of `wasmkeep:connect`**, for Redis and Valkey:
  `command` (one command), `pipeline` (several in one round trip, not
  atomic) and `atomic` (several as `MULTI` ... `EXEC`), each on a
  pooled connection, with replies as a flat list of nodes the SDKs
  rebuild into a tree. The interface is added to `wasmkeep:connect@0.1.0`
  and to the `actor`, `actor-core`, `front` and `front-core` worlds; a
  component that does not call it does not import it. Four narrow worlds
  per kind (`actor-without-redis`, `actor-without-postgres`,
  `actor-redis-without-files`, `actor-postgres-redis-without-files`, and
  the same for `front`) let the TypeScript build import each connector
  only when the code calls it: an actor that calls PostgreSQL alone
  imports exactly what it imported in 0.13. The node links the interface
  with the connector itself, later in this release.
- **Redis and Valkey through a connection** (`kind = "redis"` in
  `[connections]`, ADR 0032): actors and the front call `command`,
  `pipeline` and `atomic` on a binding whose `redis://` or `rediss://`
  URL is a `_connection` secret, over a pool the node keeps, with the
  PostgreSQL connector's allowlist (`--allow-connection`), caps, metrics
  (`kind="redis"`) and failure list. Blocking commands, the subscribe
  family, `MULTI`, `SELECT`, `CLIENT`, the replication and the
  administrative commands are refused before anything is sent. `atomic`
  sends `MULTI` alone, then the block and `EXEC` in one write: a block
  is run whole or not at all. The Rust SDK has `wasmkeep_sdk::redis`;
  the guide is [Redis and Valkey through a connection](docs/connect-redis.md)
  and the example `examples/redis`. A version with a `redis` binding,
  and a component importing `wasmkeep:connect/redis`, are accepted only
  once every node of the app announces a new capability word,
  `connect-redis`, and the app's upgrade floor is at 0.14; a node of 0.13
  would refuse the version. `scripts/connect-suites.sh` starts a Valkey
  beside the PostgreSQL, and CI runs the suite against a Valkey service.

- **The TypeScript SDK's Redis functions**: `@wasmkeep/sdk/redis` has
  `command`, `pipeline` and `atomic`, replies as a tree of `{ tag, val }`
  values (`asString`, `asBytes`, `asInteger`, `asArray`, `isNil` read
  them), one `{ ok, value | error }` result per command of a pipeline or
  a block, and `RedisError` with `safeToRetry` and `unknownOutcome`, as
  the Rust SDK's `redis` module. A module of its own: an actor that calls
  Redis alone imports `wasmkeep:connect/redis` and no `postgres`, and one
  that calls neither connector imports no `wasmkeep:connect`. The example `examples/ts-redis`
  is `examples/redis` in TypeScript, with the same answers on QuickJS and
  StarlingMonkey.

- **The Go SDK builds on standard Go** (Experimental), through
  componentize-go 0.5.4 with Go 1.27: the same app source as on TinyGo,
  the same API, and the same `kv`, `queue` and `workflow` clients. A
  build constraint picks the bindings the `wasmkeep` package wraps, and
  the module's `componentize-go.toml` names the world, so an app builds
  with `componentize-go build`. The counter, chat room and jobs app pass
  the shared tests, and `Fetch` and `FetchAll` give the TinyGo answers
  (`examples/go-std-*`, [standard Go](docs/languages.md#standard-go-through-componentize-go)).
  It stays Experimental until `bench/run.sh` measures it.

- **D and MoonBit: outbound HTTP and the key-value, queue and workflow
  clients.** The D SDK's `fetchUrl` and the MoonBit SDK's `fetch_url`
  send one outbound request with the Rust SDK's rules (a timeout, a limit
  on the bytes kept, a body cut short is an error); a batch helper is not
  there yet. Their `kv`, `queue` and `workflow` clients speak the same
  protocols as the other SDKs, checked against the same golden bytes, and
  a jobs app in each language (`examples/d-jobs`, `examples/moonbit-jobs`)
  passes the shared tests. Both languages stay Experimental until
  `bench/run.sh` measures them. In D, the clients are in
  `sdks/d/wasmkeep_clients.d` and `wasmkeep_wire.d`: compile `sdks/d/*.d`.

- **WASI 0.3, experimental.** An actor class can be built for WASI 0.3
  (`wasi:http/handler@0.3.0`, an `async` handler) and runs beside 0.2
  classes on a node started with `--experimental-wasi-0-3` (or
  `[process] experimental-wasi-0-3 = true`), for code its operator
  trusts. Without it nothing changes: the engine is built as before, and
  a 0.3 component is refused naming the import and the flag. A node that
  opted in announces `wasi3`; a deploy or rollback holding a 0.3
  component is refused while a live node of the app does not. One event
  at a time as before; the instance is discarded after every event, so
  no task outlives it; outbound HTTP goes through the same egress check;
  no `wasi:sockets` or `wasi:filesystem` at 0.3; fronts stay on 0.2. Rust
  first: [`examples/counter-p3`](examples/counter-p3), and
  [WASI 0.3](docs/wasi-0-3.md) for what it does and does not promise.

### Changed

- **A deploy refuses a component built for a newer `wasmkeep`.** Every
  component a deploy, a rollback or a whole-app restore publishes or
  brings back (given, kept, rolled back to, restored) is refused if it
  imports a `wasmkeep:*` interface, or a version of one, this `wasmkeep`
  does not link, whatever the live nodes announce. Before, only the
  components given were link-checked, so an older `wasmkeep` could bring
  back a kept or earlier component whose new imports it could not judge.
  Deploy, roll back and restore with the `wasmkeep` of the nodes'
  release or a newer one.
- **Asking again after `actor move` exits with code 3 is safe once an
  app's upgrade to 0.14 is finalized** (#342). Each move request then
  carries an id of its own in its key (`<target>.<id>`), so a node
  deletes exactly the request it acted on or set aside, never one asked
  again meanwhile: a command run one after another always counts, and
  the wait-and-check advice of 0.10 becomes "check, and ask again if need
  be". Code 3 stays for commands run at the same time and a failed
  listing after the write: which request the nodes keep, if any, is
  still theirs to decide. The key is gated on the floor at 0.14 (a node
  of 0.13 skips it); before the finalize, requests are those of 0.13.
  Nodes read both shapes, and a move under way is matched by actor and
  target, so a request asked again joins it. The five ungated items of
  #342 shipped in 0.11.0.
- **`scripts/release.sh tag X.Y.Z --at <sha>`** tags a later commit when a
  fix had to land after the release commit: only one on the base branch
  that descends from it, whose versions still say X.Y.Z, and whose full
  suite passed. `scripts/mixed-version.sh` now starts from v0.13.1 by
  default.
- **The Go SDK needs Go 1.27.1 or newer** (TinyGo 0.43 or newer), up from
  Go 1.24: it now requires `go.bytecodealliance.org/pkg`, the runtime
  package of componentize-go's bindings, whose minimum is Go 1.27.1. An
  app's `go.mod` gets `go 1.27.1` when it updates the module. CI builds
  with TinyGo 0.45 and Go 1.27.4.
- **`cluster status` says `paused (<id> stopped or silent)`** where it
  said `paused (<id> stopped)`: a node that crashed or whose heartbeat
  went stale reads the same as one stopped cleanly (#348). The JSON
  output's reason string changes with it.
- **An actor database records its format.** A database created by 0.14
  holds a `format` key in its host metadata (format 1); one created
  earlier has none and reads as format 1. Opening a database of a later
  format, or one whose format is not a number, is refused with an error
  naming it, rather than read as a form this build knows. 0.13 nodes
  ignore the key, so nothing is gated and a rollback reads these
  databases.
- **Version collection also deletes versions outside the rollback chain**
  (#483): a version rolled back from, or a deploy that failed after its
  manifest, once the version before it has left the chain, and what
  hangs from such versions. A directory goes only when no rollback and no
  deploy can ever make it current again (version ids hash their previous
  version), and once every object in it is older than
  `--version-retention-secs`. A directory without a manifest never goes
  (a retried deploy may reuse it), and nothing outside the chain goes
  while a manifest in it cannot be read. ADR 0012 and the operations
  page say what the bucket still keeps.
- **Idle expiry: visits to actors already deleted have a cap of their
  own** (#521), 1,000 a pass, and no longer spend the 100 expiries. A
  collecting node that restarted (its memory of deleted records gone)
  reaches the live actors behind them in the same pass instead of after
  weeks of passes. The new gauge `wasmkeep_expiry_due` shows the backlog:
  the records past their limit the last pass listed (#479).

### Fixed

- **An upload landing between a delete's second erase and the end of the
  retention window is erased** (#520). For a class without an idle
  limit, the second erase took the place of the pass one retention window
  after the delete; it now arms that pass too, for the same generation,
  so a late upload of an earlier holder (a paused process) no longer
  stays for good.
- **The second erase after a delete waits as long as the bucket client
  may** (#522): `serve` reads the client's request timeout from the
  environment (`AWS_TIMEOUT`) and waits that long, never less than 30 s,
  instead of assuming the default.
- **A node whose metrics are never scraped no longer keeps an entry per
  peer-held tenure** (#473): the registry behind the witness backlog
  gauges is pruned as entries are added, as the tenure registry is.

- **A stopping node takes no actor** (#484, item 1). From its shutdown
  signal until its listener closes, a node still accepted a peer's take,
  a placed wake-up and claims of its own (those gates read the drain
  only), then released what it took at its stop: each such actor paid
  two restores. One rule, `takes_actors`, now answers for all three
  (false while draining or stopping), and a stopping node's heartbeats
  say `draining`, so peers stop choosing it.
- **A stopped node's lease dated ahead no longer pauses the rebalance
  for the clock skew as well** (#348). The away bound is counted from
  when a node first read that lease when its date is later, as the rest
  of the view already judges heartbeats.
- **An immutable asset name keeps its bytes across later deploys once an
  app's upgrade to 0.14 is finalized** (#487). 0.13.1 compared a deploy
  with the version it replaces only, so dropping an `immutable` prefix
  while keeping the bytes, then changing them, or removing a name and
  adding it again with other bytes, was accepted while browsers still
  held the old bytes for a year. The deploy now carries the names earlier
  versions served immutable, with their digests, in the assets index
  (`wasmkeep-assets 2`, a `protected` line each; ADR 0030, amendment of
  2026-12-11) and refuses other bytes at any of them; to change one, give
  the new bytes a new name. The second form is written only for an index
  that carries a name, and only once the floor is at 0.14 (a node of
  0.13 refuses it); before the finalize, 0.13.1's check holds. At most
  20,000 names are carried, the oldest dropped first with a warning. The
  set is not carried across `--no-assets`, a missing previous index
  or a rollback.
- **A capture that fails reading the WAL is tried again before
  replication stops.** Twice, within 60 ms, after a durable write, a
  flush or an event: a failed capture consumes nothing, so the retry
  uploads the same commits. Before, one failed read gave the actor up,
  and its next event restored it from the bucket without the event's
  plain writes. A test also shows that one guest statement filling the
  SQLite heap at its smallest setting is refused alone: the host's
  statements and captures on other actors go on.

- **D: a hooks struct without `init` builds.** The `Actor` mixin took
  every struct's `init` property for the hook.
- **A rollback's import check builds a one-slot engine.** It compiled the
  kept components in an engine with the default 1,000-instance pool, a
  large virtual reservation beside the node's own, only to read their
  imports (#374).

### Security

- No advisory is fixed by this release. The two Wasmtime advisories on
  WASI 0.3 paths listed in Wasmtime 51's notes are already fixed in the
  pinned 50.0.4 ([WASI 0.3](docs/wasi-0-3.md#known-wasmtime-advisories-on-these-paths)).
  The tar advisories in the TypeScript SDK's build tools, described
  under 0.12.0, stay open: tar does not run during an SDK build.

### Known issues

- **Host calls are about 4% slower on a node that has not opted in to
  WASI 0.3** (#566), since the engine is built with the 0.3 world's
  support: pure guest compute is unchanged, and the HTTP, instantiation
  and actor benchmarks stayed within 5%. To be found and removed in a
  later release.
- **`backup restore --in-place` and an app deleted and deployed again
  can race a collection of the same app** (#563). A version-directory
  delete a collector sent while `current` was gone can land after it is
  written back, leaving `current` naming a version with one object
  missing when the restored or recreated app reuses the same version
  id. Do not run either beside a deploy or `assets collect` of the same
  app.
- **WASI 0.3 follow-ups**, all on nodes that opted in:
  - a component whose own imports and exports are all 0.2 but which
    nests a component lifted with async options is classed as 0.2, and
    runs on the 0.2 path (#545);
  - the instance pool's fiber stacks are sized for 0.2 actors, not
    measured for the concurrent tasks of a 0.3 actor (#546);
  - a whole-app restore does not check that every live node announces
    `wasi3`: it fails closed (a node without the opt-in is not ready
    and names the flag) but is not refused up front as a deploy is
    (#547);
  - `wasmkeep dev` cannot turn the 0.3 world on, and the languages page
    has no 0.3 row yet (#548).
- **`peer-held` classes: a witness store can keep a superseded
  tenure's bytes** when that tenure's landing notice was lost, for
  example during a rolling upgrade from 0.12 (#550). No write is at
  risk (the bucket holds them); the bytes count against the store's and
  the app's shares until the app is deleted or the data directory is
  replaced.
- **A class whose writes are strict pays one bucket write per event,
  and an object store has a write ceiling**, as in 0.13: for actors
  that write on every message, deploy the class `batched`.

## 0.13.1 (2026-12-10)

### Changed

- **A tenure gets its level back without a release**
  (`writes = "peer-held"`). In 0.12 and 0.13.0 a tenure whose witness
  stopped answering, one that took an actor over after an unclean stop,
  and one acquired while no witness could be named acknowledged at the
  bucket until the actor was next released. In an app whose upgrade to
  0.13 is finalized, on nodes of 0.13.1, the level comes back on the same witness when it answers
  again, with nothing written to the bucket, and an owner whose witness
  is gone, draining or away for 2 minutes, or that had none, writes its
  ownership record again at the same generation to name a store that is
  there. A record whose owner is running then stops naming a node whose
  data directory was replaced, so the wait after two failures (a
  witness's store lost, then its owner) is narrower, not gone: it is
  left for an owner lost before that write, for an actor that hibernated
  with sockets open, and for a tenure with nothing left to name. When an
  owner may write, and what keeps it from it, is in
  [cluster operations](docs/cluster-operations.md#a-tenure-that-gets-its-level-back).
  New: `wasmkeep_witness_rewrites_total{why,to,outcome}`,
  `wasmkeep_witness_resumes_total`, and the reason `spent` of
  `wasmkeep_witness_tenures`. No new format; before the finalize a node
  holds its tenures as 0.12 does. A node of 0.13.1 that announces
  `witness` (a cluster listener, and not `--no-witness`) also announces a
  new capability word, `witness-open`: its witness store answers a holder
  that has landed nothing of its own generation yet, where the store of
  0.13.0 refuses it. Such a holder resumes on a store, or names it in a
  second write of its record, only while that store's node announces the
  word, so 0.13.0 and 0.13.1 nodes can run side by side in either
  direction; it gates no format.
- **A body kept past its event reads nothing more past one chunk.**
  Outbound HTTP: in 0.13.0 a response body an actor kept in a global
  past its event could still be read in a later event up to what had
  arrived, and in full if the server had sent it all. Reading it in a
  later event now fails, like reading past what had arrived did, except
  for the one chunk its stream had already fetched in the event (by a
  read, or by waiting for the stream to be ready): that chunk is held by
  `wasi:http` itself and can still be read. Read a response within the
  event that sent its request.

- **One host call is bounded before the host copies it** (#474). Any
  one call from a guest to the host (and any export's results) now
  carries at most 36 MiB of strings and lists, where Wasmtime's default
  was 128 MiB, copied on a node worker before any check ran; past it the
  call traps and the event fails. One `exec`, `exec-durable` or `query`
  call carries at most 32 MiB, its SQL, 32 bytes per parameter and its
  text and blob parameters together; past that it is refused with
  `quota-exceeded` before it runs (two 15 MiB blobs in one statement fit,
  three 11 MiB ones do not, nor do two values at the full 16 MiB cap). Both are new limits a guest can meet:
  `RuntimeConfig::max_hostcall_bytes` and `StorageConfig::max_call_bytes`
  for embedders, and a service refuses to start with a host-call limit
  under its storage call bound plus 4 MiB. A PostgreSQL connector call
  stays under both while it is under its own 4 MiB request cap (each
  parameter counts at least 8 bytes there), and is also refused with
  `too-large` past 32 MiB as copied, before anything is sent; one far
  past the caps (about 900,000 empty parameters) now traps the event
  where 0.13.0 answered `too-large`.

### Fixed

- **Outbound HTTP: the event right after one that kept requests open is
  no longer refused `connection limit reached`.** The end of an event now
  gives back its open requests' slots itself, rather than when each
  request's connection was next polled; the connections close right
  after.
- **A successful `on-init` ends its blob streams.** An upload it left
  open is abandoned at the end of init, its staged file deleted and its
  budget given back, as at the end of every other event, rather than at
  the actor's next event. This also covers an alarm whose `on-init`
  clears or postpones it, so that `on-alarm` does not run.
- **A process serving several apps: a new actor no longer waits out its
  admission limit while another app's actor it could evict is idle**
  (#525). When the shared resident pool was full and every actor that
  could be evicted was busy with an event, the caller waited for a slot.
  An actor going idle woke only the callers of its own app, so a caller
  of another app went on waiting until some slot came back or its limit
  passed, and was then refused. An actor going idle now wakes the
  waiting callers of every app in the pool, which then evict it as
  usual; with nobody waiting, an event's end costs one more atomic read.
- **Node links are charged to the app's ingress rules** (#485). A rule
  matching `/_wasmkeep/blobs/` (or a catch-all `/*`) never applied to a
  download or upload link: the reserved path answered before admission,
  so every request reached storage. A link is now admitted on the port
  it arrives on before it reads or uploads anything, keyed on its own
  connection, and no node header a client sends exempts it.
- **An invalid WebSocket handshake no longer runs the actor's open hook**
  (#486). The hook runs before the 101, and an HTTP/1.0 upgrade (which
  cannot be upgraded) or a malformed key ran it before failing. An
  upgrade at `/actor/`, and one the front hands off, now needs HTTP/1.1,
  `Connection` naming `upgrade`, an `Upgrade` list holding `websocket`,
  one `Sec-WebSocket-Version: 13` and one key that is the canonical
  Base64 of 16 bytes; anything else answers `400 bad websocket upgrade` before the
  actor is woken. A client that sent an upgrade without
  `Connection: upgrade` now gets that 400.
- **A deploy keeps the bytes of every name the preceding version declared
  immutable** (#487). Removing or narrowing an `immutable` prefix let a
  changed file through at a name browsers cache for a year; the check
  now reads the preceding version's prefixes as well as the new ones.
  The protection reaches back one deploy only: a deploy that drops the
  prefix and keeps the bytes, followed by one that changes them, is
  still accepted (#487 stays open for that).
- **A relayed WebSocket upgrade suspects its peer as a request does**
  (#481): an answer that proves the peer alive (its actor's error, an
  owner it saw elsewhere, or a full mailbox) no longer takes it out of
  choice. A node refusing a relayed upgrade because the actor's mailbox
  is full still answers `503` with `Retry-After: 1`, now marked
  `x-wasmkeep-actor-busy` for the relaying node, which drops the mark
  before the client sees the answer. A node of 0.13.0 does not mark it
  and is suspected for it as before; a relaying node of 0.13.0 does not
  drop the mark, so a client relayed through one may see the header.
- An actor's store is built with its class's egress hooks from the
  start, not a throwaway policy with its own node budget replaced
  afterwards (#476).
- **SDK HTTP batches start a queued request as soon as a place is
  free.** `http::fetch_all` (Rust), `http.fetchAll` (TypeScript) and
  `FetchAll` (Go) keep 16 requests open; past 16, when the open ones that
  finished left only slow ones, the batch waited for one of those before
  starting the next queued request. A request that waited for a later
  one of the same batch then timed out. A freed place is now filled
  before the batch waits; a request the host refused for having too many
  open still waits its retry.
- **Workflows: a wait takes only events received before its deadline.**
  In the Rust and TypeScript runners, an event that arrived after a
  `wait_for_event` (`waitForEvent`) had expired, but before a late alarm
  ran the instance, was taken as if in time. The wait now times out, and
  the event is left for a later wait; one received in time is still
  taken however late the run comes.
- **Workflows: the status reports the wake time of the current wait.**
  An elapsed sleep stayed pending, so after a second sleep or a wait the
  status gave the first sleep's wake time, already past. Elapsed sleeps
  are now marked done, and the status also passes over a sleep a runner
  of 0.13.0 left pending behind a later position.
- **Workflows: event names the status cannot list are refused.** The
  status lists the events a wait is for one per line, so a name with a
  newline read as two waits and an empty one disappeared. A
  `send_event` with such a name is now refused with `400` in every SDK's
  client, and a `wait_for_event` (`waitForEvent`) for one fails the
  workflow, including one an instance of 0.13.0 is already waiting on
  (no event could reach it now). A wait that already took its event
  replays as before.
- **D SDK: an unsigned SQL parameter past `long.max` is refused.**
  `exec`, `execDurable` and `query` turned a `ulong` such as `ulong.max`
  into a negative INTEGER (`-1`) and ran the statement. They now return
  a `bind` error (`parameter N: out of range for an SQLite integer`)
  without running it, as the Go SDK does.

### Fixed

- **A patch of an older line could not be published to npm.** The
  release workflow published `@wasmkeep/sdk` without a distribution tag,
  and npm refuses a version lower than its newest stable one without
  one, after crates.io and PyPI may already have taken it. The workflow
  now picks the tag before anything is published, and its log says which:
  `latest` for a version at least as high as every stable one on npm,
  `release-X.Y` for an older line's patch (0.12.2 after 0.13.0), so
  `latest` never moves back, and `next` for a pre-release. It asks again
  just before publishing, and stops if the answer changed.
- A release whose image was tagged but not signed (the signing failed, or
  the job was cancelled) can be finished with "Re-run failed jobs": when
  the version's tag holds exactly the images that run built, the job
  signs and verifies it instead of stopping at the existing tag. A tag
  that holds other images is still refused. The same holds for the
  toolchain image.
- The C SDK's native unit tests (`sdks/c/test/run.sh`, with the address
  and undefined-behaviour sanitizers) run on every pull request that
  changes code, in a job of their own, not only in the nightly full run;
  the run fails if the sanitizers are missing.
- The docs site linked files of the repository (examples, deployment
  files, scripts) at `main`, not at the release it was built from, so a
  released page could point at an example that had changed or moved since.
  The links now name the release's tag, the files the build checked.
- `wasmkeep deploy --rollback --writes CLASS=MODE` is refused before
  the bucket is read, like `--access`, `--config` and the other flags
  that say what a version is. It was accepted and ignored: the rollback
  restored the previous version's write modes without a word.

### Fixed

- **A snapshot upload given up on could land after a delete's erase**
  (#472). A hibernation's idle snapshot, or a batched hold's periodic
  one, has one attempt, given up at its bound while the bucket may still
  complete the request. A delete right after waited for that attempt,
  erased the history, and the request could then land: the deleted
  database was back in the bucket, read by no restore but readable,
  until the address was used again (for ever for one never used again,
  and always for a class with an idle limit). Every delete now erases
  once more, 30 s after its release (the bucket client's request
  timeout, plus the clock skew bound), through the idle pass it already
  owed an unfinished erase, now also for a class with an idle limit. A
  strict hold handed over or moved while its snapshot is still uploading
  cancels that upload first. Not covered: nodes with idle compaction off,
  and an actor woken again within those 30 s. No format changes.
- **Idle expiry deleted already-deleted actors again every limit
  period** (#471). A deleted actor keeps its ownership record, which
  looks idle again one limit later: each period the collecting node
  acquired it, restored the empty database and deleted it again (a new
  reset, snapshot and erase), counted it in
  `wasmkeep_actor_deletes_total{how="expired"}`, and spent the pass's
  budget of 100 on dead actors before live ones. The job now recognises
  a delete's own empty database with its history down to the reset and
  the snapshot at it, deletes nothing and counts the new reason `deleted`
  of `wasmkeep_expiry_kept_total`, and the collecting node skips the
  record while it is unchanged (remembered in memory: a restart costs
  each such record one more acquisition). A history with more left (an
  erase that failed) is deleted again, which erases it. No data was
  lost: only empty actors were deleted again.
- **The idle sweep judged the wrong actor when a name has an escaped
  byte** (#477). For an actor whose name has an uppercase letter, `@`,
  `:`, a space or a non-ASCII byte (`Room`, `user@example.com`), the
  sweep that recovers lost idle passes (ADR 0042) read the listing's
  spelling of the record's key as the name, judged the history of
  another actor (`%52oom` for `Room`), found it compact and never queued
  the real one, whose history stayed at up to 64 segments until its next
  write. It now reads each listed key back as it was written, the key a
  release queues its own pass under. No data was lost.

## 0.13.0 (2026-12-08)

**A PostgreSQL connector: an app declares a database in `[connections]`,
and its actors and front query it through a pool the node keeps, the URL
never in the guest, with SDK functions in Rust and TypeScript that say
whether a failed call is safe to retry.** Also: a witness store that
cleans up after itself, a node that 0.12.0 left unable to open its
witness store starts again, outbound HTTP bounded per event and per app,
the queued bytes of one client address as a setting for nodes behind a
load balancer, and the fixes of a review of the whole project. The fifth
rolling upgrade, from 0.12.x: run `wasmkeep cluster upgrade finalize`
while every node still runs 0.12.x, then move one node at a time. The
steps are in [upgrading to 0.13.0](docs/deploy/upgrading-to-0.13.md).
Still a **pre-alpha pre-release**.

### Added

- **A PostgreSQL connector** ([ADR 0032](docs/adr/0032-external-databases-and-brokers.md)).
  A new WIT package, `wasmkeep:connect@0.1.0`, gives actors and the front
  `postgres.query`, `postgres.exec` and `postgres.batch` (several
  statements in one transaction) on a binding the app declares in
  `[connections]`. The node keeps the URL (a `_connection` secret, or
  `--connection NAME=FILE`) and a pool per app and binding, at most `pool`
  connections, reset with `DISCARD ALL` after every call; a connection
  whose state is unknown is closed, never reused. Answers are read under
  their row and byte caps; a failure is `unavailable` only when nothing
  was sent, else `timeout` or `unknown-outcome`. A connection reaches
  public addresses over verified TLS, and private ones only inside an
  `--allow-connection RANGE[:PORT]` range (per app in a node file),
  checked on the address connected to; `--allow-outbound` does not open
  a range to connections. `wasmkeep dev` opens the loopback. The URL is in
  no log line, metric, trace or error. Metrics:
  `wasmkeep_connect_calls_total`, `wasmkeep_connect_call_seconds`,
  `wasmkeep_connect_pool_connections`,
  `wasmkeep_connect_pool_wait_seconds`, `wasmkeep_connect_connects_total`.
- **The connector in the Rust and TypeScript SDKs**: `wasmkeep_sdk::pg`
  and `@wasmkeep/sdk/pg` (a module of its own, so a TypeScript component
  that does not import it still builds for a world without
  `wasmkeep:connect`), with `query`, `exec`, `batch`, typed parameters
  and rows, and errors that say whether the call is safe to retry
  (`unavailable`) or its outcome is unknown (`timeout`, `unknown-outcome`,
  `too-large` after a single statement). Both pass the same vectors.
  Examples: `examples/pg` and `examples/ts-pg`, an order placed once per
  `Idempotency-Key`, safe to retry. The guide,
  [PostgreSQL through a connection](docs/connect-postgres.md), states the
  failure model (at least once, unknown outcomes, how to key a write,
  what a kill inside a batch leaves), `--allow-connection`, URL rotation,
  the database role (no extension that keeps state per session, since
  `DISCARD ALL` does not reset it) and pool sizing.
- **Narrower worlds for TypeScript and Python builds.** The engines import
  every interface of the world they build for, so `actor-without-files`
  and `front-without-files` now leave out connectors too, and
  `actor-without-connect`, `actor-connect-without-files` and their front
  twins carry one of the two: an actor that uses neither still imports
  exactly what it did and links on a node of an earlier release. A
  component generating bindings for `actor-core` or `front-core` with
  wit-bindgen's `with` map names the two `wasmkeep:connect` interfaces
  (`generate`, or a path).
- **The `[dev] env` and `[dev] connections` files are never published
  or served.** In project mode, a deploy refuses either file (local
  values, URLs) under any name (a hard link at any depth included, judged
  on each file the asset scan opens), and refuses a scan during which one
  is replaced; `wasmkeep dev` leaves them out with a warning and checks
  every asset read, so an asset replaced by a link to one is not served.
  An `[assets]` directory holding the `[dev] env` file was published
  before.
  `wasmkeep deploy --assets DIR` with flags only (no project file) is not
  filtered. Asset scans now need Unix (Linux or macOS) for deploy, as
  they already did for `wasmkeep dev`.

### Changed

- The names of an actor's local files (the sidecar, the copy a restore
  sets aside, a restore's temporary file) are built in one place, the
  storage crate's `ActorFiles`, which now writes the sidecar and clears a
  database's place for a restore.
- The witness store syncs only the directory a call changed (and the
  parent of each directory it created) instead of every directory up to
  the data directory, about eight per segment, and finds the replay of an
  append by its key. The drain's passes, the gauges and a runtime's start no longer wait
  behind a witness call's syncs.

### Fixed

- On a single node (no bucket), an actor that called
  `delete-self-durable` from `on-alarm` was created again about a second
  later: the alarm's bookkeeping after the handler found the database
  closed, took it for unusable and retried the alarm, which opened a new
  database and ran `on-init`. A delete in the alarm's event now ends it
  with no retry, and the pending alarm stays cleared, as `actor.wit`
  states.
- **A node whose witness store held a landing at a tenure's base did not
  start.** A witness told that a segment landed at the very position its
  tenure started from (possible around a takeover, when the takeover
  sealed at a late segment and the previous owner then told a landing it
  owed) stored it, and the node then refused to open its store, so none
  of its apps started. Such a landing is now answered without being
  stored. A store already written that way by 0.12.0 opens, and the node
  logs each tenure concerned: upgrade the node to 0.13.0 and start it.
  The landing is removed from the store when nothing it holds depends on
  it, so the warning shows once; it is kept while segments held on the
  witness still follow it, until the next landing replaces it.
- **WebSocket queued bytes behind a load balancer.** The ceiling on the
  bytes one client address's sockets may hold queued (an eighth of the
  app's) is now a setting: `serve --max-queued-bytes-per-client N`, or
  `max-queued-bytes-per-client` under `[limits]` in a node file, with 0
  turning it off. Behind a load balancer every socket has the balancer's
  address, so all clients shared that eighth (128 MiB at the defaults)
  and sends were refused with `backpressure` (`scope="client"`) past it;
  start such nodes with `--max-queued-bytes-per-client 0`. The default is
  unchanged. See [socket limits](docs/reference/socket-limits.md#queued-bytes).
- **Shard changes (preview): a retried `done` or `drop` waits for the
  target's flush.** A target that had already ended a change answered a
  retry at once, even while the commit that ended it was still uploading;
  if that node was then lost, the restored target held the change again
  and refused every later split or merge of the shard as busy. It now
  answers `503 not durable: still uploading` until that end is in the
  bucket, as the first call does, in the Rust and TypeScript SDKs.
- **TypeScript channels client: queued subscriptions start when a slot
  frees.** With more channels subscribed at once than the socket's
  `pending` (4 by default), the ones beyond it were sent only when
  another channel was subscribed or refused. They are now sent as soon as
  an `open`, a `refused` or a `closed` frees a slot.
- **TypeScript channels client: cancelling a pending subscription no
  longer leaks its slot.** Each pending slot is released exactly once, on
  the host's first answer, whatever the channel's state by then.
- **TypeScript channels client: a leading byte order mark in a text
  message is kept**, as the plain-socket fallback already did.
- A SIGTERM (or Ctrl-C) received by `serve --app` while it started,
  after waiting for the app's first deploy, was ignored: the node went
  on to serve and was later killed by its service manager, an unclean
  stop whose leases peers had to fence. The stop is now kept from the
  wait on, ends the start (the version read, the secrets read, the start
  check, which waits a lease ttl after an unclean stop, and the front's
  test instantiation), and shuts the node down cleanly, its node lease
  released or never written. A clean stop that reaches a cluster node
  while its first lease write is in flight now lets that write finish
  and releases it, where it left the lease live for peers to fence. The
  release of a node's own lease can take about 8 s (6 s before), so a
  clean stop can take about 31 s: give a cluster node a stop timeout of
  35 s (`TimeoutStopSec=35`, `--stop-timeout 35`,
  `terminationGracePeriodSeconds: 35`); the compose file now sets it.
- **A wake-up that would be placed on another node gives up a body that
  does not come.** Such a request (and one kept beside the actor's
  companion) is read into memory, up to 64 KiB, before anything runs, and
  that read had no deadline: a client that declared a body and never sent
  it held its connection, and a connection slot, until it closed the
  connection itself. The body must now arrive within 30 s; otherwise the
  request is answered `400` and its connection closed.
- The C SDK's workflow client (and the Zig SDK over it) cut an instance id
  at a NUL byte, so `order-42\0suffix` started, signalled or cancelled the
  instance `order-42`; such an id now fails as an invalid address before
  any call.
- **The public port of a process serving several apps closes a
  connection it answered before admitting it.** The process's health
  check, a refused authority and an unknown host are answered before the
  connection belongs to any app; the answer now carries
  `Connection: close`, so such a connection no longer holds a place on
  the port outside every app's share of connections. A connection an app
  has admitted stays open as before.
- **The authority is read whole or refused.** Characters after an IPv6
  literal's closing bracket (`[::1]junk`), a second colon, a port that is
  not digits, an empty label and characters a hostname does not have are
  refused with 400 instead of being dropped. An empty port (`host:`)
  stays accepted, as HTTP allows. `blob-link-base` (`--blob-link-base`)
  is checked the same way and needs a host, and a port of 1 to 65,535 if
  it gives one: `https://:` and `https://host:` are refused at start.
- **Key files are opened without blocking and checked on the open
  file.** The secrets key (`--secrets-key`) is no longer opened blocking
  before its type is checked: a FIFO in its place is refused at once
  instead of holding the start. The node-link key file of a node without
  a bucket is read the same way, bounded to its 32 bytes, and refused if
  it is not a regular file or if its group or others can open it. A
  start creates it readable by its owner only; if it was copied or
  changed since (or the data directory is on a filesystem that keeps no
  file modes), the node makes no node links and logs why until
  `chmod 600` on the file.
- **Resident pool of several apps.** When a process's pool was full and
  no app above its resident floor had an idle resident (every app at its
  floor, say), a wake-up waited for an idle timeout (503 until then); it
  now evicts its own app's least recently active idle resident. The
  default floor now shares what the apps' explicit `min-resident` floors
  leave, so the floors can no longer add up to more than the process's
  limit.
- **Component cache.** A failure to store a compiled component in the
  cache directory (a full disk, say) no longer fails the compile: it is
  logged, and the component is compiled again at the next start.
- **Cluster.** A node suspected after an event it did not take, before
  any heartbeat named its process, was chosen again at the next refresh;
  the suspicion now takes the first process seen. The process's instance
  id comes from the operating system's randomness, and the start fails
  without it rather than fall back to the process id and the clock. The
  blob-link start proof names its probe folder from the same randomness.
- **`wasmkeep actor accept-loss`** prints each actor's change as it is
  made: an error at a later actor no longer hides the losses already
  accepted, which cannot be undone.
- **`wasmkeep actor where`** fails, naming the key, on an ownership
  record it cannot decode, instead of reporting the actor as not placed;
  and it reads a placed actor's time from the record's own read, instead
  of listing its whole class folder.
- **`wasmkeep dev`** takes the watchers' first fingerprints before the
  first build: an edit saved while it runs is rebuilt.
- **Request bodies whose completion failed are no longer read as
  complete.** When a request body's stream ended, the Rust, Go, Python,
  C (and so Zig), D and MoonBit SDKs released its trailers unchecked, so
  a body the host reported as failed at its end reached the handler as
  if whole. They now wait for the trailers and treat an error there as
  a body that broke off, the same failure a broken stream already gave
  (TypeScript already did this).
- **Go: `Request.Body()` and `Text()` fail closed.** They returned what
  had arrived of a body that broke off. They now panic on failure, like
  the D, C and Zig helpers, and `ReadBody()` returns `nil` with its error
  instead of the partial bytes. The `go-chat-room` example stored a
  partial body as a message; it and `go-jobs` now use `ReadBody()` and
  answer 400 when the body broke off.
- **Outbound limits hold per node with several apps, and each app has a
  share.** `serve --node-file` gave each app's runtime its own "per node"
  outbound budget, so twenty apps could hold twenty times the node's 256
  open requests and 32 name lookups. The apps of one process now share
  one budget, and with more than one app each may hold at most half of
  it, so one app cannot refuse outbound HTTP to the others. Name lookups
  are also bounded per actor (4 in flight), and a lookup counts against
  its actor's and its app's share until it returns.
- **An outbound request ends with its event.** A response (or its body)
  an actor kept in a global past the event kept its connection open and
  its slots held for as long as the actor stayed resident: an actor
  could hold its 16 slots, and a few such actors the node's, with
  responses whose bodies a server stalled. At the end of each event the
  requests it left open are now cut: their connections close and give
  their slots back, and a kept body the server had not finished sending
  fails when read (what had already arrived can still be read).
- **A name with an address that never answers.** Outbound HTTP tried a
  name's addresses one after the other, each with the whole connect
  deadline, so an address that dropped packets used all of it and the
  next was never tried. Each address now gets an equal share of the time
  left.
- **A channel socket accepted while a deploy lands.** A channel handshake
  recorded the front deploy serving when the socket was set up, not the
  one whose front accepted it. A deploy landing while the old front was
  still answering left that socket on the old front's paths and kept
  headers until it reconnected, never told `going`. The socket now
  records the deploy that accepted it, and is told `going` like any
  other socket of the old deploy.
- **Watch example: an alert is kept until the hub takes it.** The
  monitor recorded its new state before telling the hub, so when the call
  failed the retried alarm saw no change and the alert was lost. It now
  keeps the alert with the state change, in one durable transaction, and
  sends it again on each alarm until the hub acknowledges it. Each alert
  carries the monitor's next number, under a random epoch drawn once per
  monitor, and the hub takes each number once,
  so alerts sent again after a move to a node that missed their drop are
  not alerted twice. Kept alerts go in bounded batches, the alarm pulled
  forward (without a check) until none are left, so a backlog larger than
  one query's result still drains.
- **A restore no longer keeps a stale copy it can prove is in the
  bucket.** A node that held an actor earlier kept its local file, and
  its next restore of that actor set the file aside as
  `<name>.db.replaced`. A restore now removes a local file that is
  exactly a copy of a point of the history it replays (same position,
  same checksum, nothing in its WAL), and still sets aside any other.
- **A copy a restore set aside is never lost to a later one.** A second
  replacement used to overwrite `<name>.db.replaced` and remove its WAL;
  later copies are now kept as `<name>.db.replaced.1`, `.replaced.2` and
  on, until the actor is deleted. A restore cut short (a crash after the
  copy was made) no longer touches the copy either. Each step of setting
  a file aside and putting the new one in place is fsynced, and the new
  file's sidecar is written, fsynced, before the file is renamed in.
- **New directories survive a power loss.** The class and state
  directories created for an actor's first database, and those a
  restore creates, are now fsynced into their parents before any caller
  uses them, so a durable write's file cannot be lost with its
  directory, even when an earlier fsync failed part of the way or an
  earlier process stopped before it: the first time a process meets a
  directory, it syncs it and every one above it up to the data
  directory. At every start, the data directory and each directory
  above it are synced into their parents; a start fails when it cannot
  open one that holds a directory of its own. A slow fsync holds up only the
  callers that need that directory.
- **KV read cache: every write drops the key's cached entry.** The read
  cache is shared by an instance's clients of a class, but a write
  through a client without a cache left the cached value in place, and so
  did a write whose acknowledgement was malformed: the cached client then
  served the old value for up to its max age. Every write now drops the
  key's entry before it is sent, in the Rust, TypeScript, Go, Python and
  C (and so Zig) SDKs.
- **KV read cache: bounded by bytes, not only entries.** The cache held up
  to 4,096 entries of any size, so large values could keep tens of
  megabytes in an instance. It now also holds at most 4 MiB of keys and
  values; a value larger than that is not cached, and an insert that
  would pass either bound drops expired entries first, then everything.
  The same bounds and rule in every SDK.
- **KV shards: a malformed TTL is refused.** A TTL header that was not a
  whole number of milliseconds fitting in 64 bits (`abc`, `-1`, a number
  past 2^64 - 1) was read as no TTL, so a write meant to expire was kept
  forever. The fixed-count shard, the mapped shard and the TypeScript
  mapped shard now answer `400 bad ttl header`. An expiry past SQLite's
  integer range is stored as the largest one, as the mapped shard already
  did, instead of as none (the TypeScript mapped shard answered `500`).
- **A delete whose files stay on a single node is not reported done.**
  Without a bucket, a `delete-self` whose local files could not be
  removed was counted as a delete done, and the actor's next event opened
  the old files. It is now logged as an error and counted in
  `wasmkeep_actor_delete_failures_total{how="self"}`. The removals at the
  end of a `delete-self-durable` event are logged when they fail, instead
  of being ignored.
- **The erase after a delete is bounded, and finished soon when it
  fails.** The erase of an actor's history that runs in its mailbox (an
  operator delete, an idle expiry, `delete-self-durable` in a cluster, a
  delete whose local files stayed) is cut at one upload budget instead of
  holding the mailbox as long as the bucket hangs. An erase that does not
  finish is now completed by the idle pass that the delete's release
  queues, due at once and at a zero window, instead of a retention window
  later (not for classes with an idle limit, which the idle pass never
  compacts). See [ADR 0028](docs/adr/0028-actors-that-end.md), step 6 of the
  operator delete.
- **A request whose event panicked is no longer run twice.** An event
  that panicked in the host may have partly run, a durable write
  included, but its answer was marked as not run: a request placed on
  another node was then run a second time by the node that placed it.
  It is now answered 500 with the outcome unknown, like an event cut by
  its time limit.
- **Alarm deliveries are bounded.** After a restart or an outage, every
  overdue alarm started its own delivery at once, each reading its
  actor's record. At most 256 deliveries are now in flight; the others
  wait in due order.
- **An alarm is no longer late after a machine suspends.** The timer
  slept on the monotonic clock until a wall-clock due time; it now looks
  at the clock again at least every 30 s.
- **Idle expiry arms an alarm its listing missed.** An expiry job that
  found an alarm in the actor's database but not in the alarm index kept
  the actor and armed nothing, so the alarm might never fire. It now
  arms it on the node that holds the actor.
- **An operator restore is retried on a passing bucket error.** A
  restore over a deleted actor reads when the delete came from the
  bucket's listing; a listing that failed or stalled ended the restore
  as refused. It is now retried; evidence that is missing for good still
  refuses it.
- **TypeScript SDK: `wasmkeep-ts build` keeps its bundle in a temporary
  directory of its own.** It wrote `.wasmkeep-actor.js` next to the output
  file, so two builds into one directory overwrote each other's bundle, and
  a failed build left the file behind. Each build now uses its own
  directory, removed however the build ends (an interrupt included), and
  never touches other files in the output directory.
- **TypeScript SDK: a column named `__proto__` is kept in object rows.**
  `storage.query` and `db.objects` assigned it through the prototype's
  setter, so the column was lost. It is now an own field of the row, like
  any other column; rows keep their ordinary prototype.
- **TypeScript SDK: `storage` binds numbers as `db.Client` does.** The
  actor's own `storage` bound any whole number as an integer, the database
  client only a safe integer (at most 2^53 - 1 either way), so `2 ** 53`
  was an INTEGER locally and a REAL through `db.Client`, and a number such
  as `1e20` failed to bind locally. Both now share one converter: a safe
  integer is an integer, any other number a real. Pass a `bigint` to bind
  a larger integer exactly. Code that bound a whole number of 2^53 or more
  as a `number` to `storage` now binds a real.
- **TypeScript SDK: the workflow status is decoded strictly.** `Client`
  decoding a status replaced malformed UTF-8 and dropped a leading BOM, so
  an event name could change. As in the Rust, Go and Python SDKs, a BOM is
  now kept and malformed text makes the status malformed
  (`WorkflowError("refused")`).
- **A witness store no longer keeps every tenure for good**
  (`writes = "peer-held"`). A node's witness store kept a directory and
  up to three files for each acquisition of each actor it witnessed, and
  read and synced them all at every start. A tenure that holds nothing is
  now removed, with its directory, once a later tenure of the same actor
  is on the store; an actor's newest tenure there is kept. A store
  written by 0.12 is cleaned at the node's first start. A tenure that is
  over takes no late append. What a store holds of an app is removed when
  its node reads the app's tombstone, and at a node's first start after
  the app was deleted and created again (its generations start over); a
  restore removes nothing. **Upgrading from 0.12.0:** if a `peer-held`
  app was deleted and created again (`deploy --recreate`) while a node
  ran 0.12.0, that node's store may still hold the earlier app's
  tenures: actors of the same names are then acknowledged at the bucket
  until their generation passes the old one, and one whose takeover
  waits for that node (503, `wasmkeep_witness_takeover_waits_total`)
  needs `wasmkeep actor accept-loss`.
- **A witness is told the landings it was owed.** A segment the witness
  held but answered for too late (the level then ends for that tenure),
  or a landing whose message was lost, stayed on the witness for good and
  counted against its 256 MiB, after which `peer-held` classes fell back
  to the bucket's latency with no error. The owner now tells such a
  landing once the level has ended, and the tenure's last landing once
  more when its hold ends, to a witness that announces the new
  `witness-landings` capability word (every node from this version). A
  witness of 0.12.0 is told what 0.12.0 told it.
- **A draining witness ends the level instead of answering "no room".**
  Tenures that named a draining node asked it again at every write. It
  now refuses the append, and their writes wait for the bucket until the
  tenure ends, leaving nothing more on the node. A process that only
  stops is unchanged.
- **A drained node says whether records still name it as their
  witness.** `drained` meant no actor, socket or alarm was left, but
  tenures held on other nodes could still name the node as their witness,
  and removing it left those actors waiting (503) after an unclean stop of
  their owner, until `wasmkeep actor accept-loss`. Once it has nothing
  else left, a draining node now counts the ownership records that name
  it, logs the count (again every minute, when it changes), and logs when
  none does. Restarting a drained node with its data directory was and is
  safe; remove one only when that count is zero. See
  [cluster operations](docs/cluster-operations.md#an-actor-that-waits-for-its-witness).
- **A node started with `--no-alarms` refuses alarm hand-offs.** A
  draining node could hand an alarm to a peer that fires none: the alarm
  then waited for another node's sweep, and the draining node reported
  `drained`. The peer now answers 409, and the sender offers the alarm to
  another node, keeping it until one that fires alarms takes it; the peer
  is left out of alarm hand-offs only, and still takes actors.
- **Cluster: the rebalance pass no longer moves an actor while a stopped
  node comes back.** A node becoming live again was published to the
  live peers and taken off the nodes away in two steps, and the pass read
  the two lists apart, so a pass in between could find the node in
  neither, not pause, and move an actor to its home over the other nodes
  (ADR 0040, section 14: nothing moves while a stopped node may come
  back). Both lists are now published and read together.
- **The PostgreSQL examples' `/setup` survives two actors creating the
  tables at once.** `examples/pg` and `examples/ts-pg` ignored a lost
  `CREATE TABLE IF NOT EXISTS` race when PostgreSQL reported the table
  (42P07) or its catalog row (23505), but failed when it reported the
  table's row type (42710). All three are now taken as "already there".
- **Tests and simulations.**
  - The simulations read their seed count through one parser
    (`wasmkeep_sim::seeds`): `WASMKEEP_SIM_SEEDS=0` ran no seed and passed,
    and a value that is not a number silently ran the default count. Both
    now end the run with the reason.
  - The backup simulation takes in the replication model alone, from a
    support file, instead of the whole replication simulation: its binary
    no longer registers and reruns the 28 replication tests.
  - The cancellation of a restore is tested on the server's own restore:
    cancelled while a read waits for a slot, while a read hangs, while a
    refused read pauses before its resend, and while the discovery of a
    recorded head pauses before listing again, it gives back every place
    under the node's limits on reads, and asks the bucket nothing more. The
    simulation it replaces aborted a task of its own and never ran the
    discovery code.
  - The test that a channel's message reaches only its own channel sends a
    distinct payload on each channel, the same channel number on two
    sockets, and counts every echo within a quiet window: it stopped at
    each socket's first frame, so a message delivered twice or to another
    channel as well still passed.
  - The tests of a hibernation whose drop step an event cancels wait for
    the step to say it started, instead of sleeping 100 ms and assuming it.
  - Two batched-upload tests no longer race sleeps against the scheduler:
    the hand-off test holds its step at a gate until the wait for it is
    dropped, and the budget's order test polls the first reservation until
    it waits.
  - The cluster tests keep each node's server task: a node started again
    on a data directory first waits for the server of the node stopped
    there to end (its connections, the actors it stops and releases).
    Dropping the node only signalled the stop, so the two could run side
    by side on one directory. The language contract's restart waits the
    same way.
  - One exchange with a node in the cluster tests is bounded (60 s), and
    `eventually` bounds a check that never ends, not only the loop around
    it.
  - `settle` in the cluster tests waits until each node it started sees
    the others in its view (at least the 400 ms it slept before, at most
    3 s), instead of a fixed sleep.
  - The test bucket's count of segment reads in flight is kept by a guard:
    a read cancelled half-way stayed counted and inflated the peak.
  - The read-ahead test proves that a restore's reads overlap (the first
    four segment reads each wait until all four are in flight) instead of
    judging a seven-second wall time that also counted the takeover.

### Security

- serde_json 1.0.156 for
  [RUSTSEC-2026-0659](https://rustsec.org/advisories/RUSTSEC-2026-0659.html)
  (serde_json before 1.0.156), in the workspace and every lockfile.

### Known issues

These are fixed in 0.13.1 unless a line says otherwise.

- **A class whose writes are strict pays one bucket write per event,
  and an object store has a write ceiling**, as in 0.12.0: for actors
  that write on every message, deploy the class `batched`. Fixed in a
  later release by fewer bucket writes per event.
- **`peer-held` classes: a tenure that lost its witness stays strict
  until its actor is released.** A witness that restarted, a takeover
  after an unclean stop, or an acquisition made while no witness could
  be named leaves the tenure acknowledging at the bucket (its latency,
  no error) until the actor next hibernates or moves. 0.13.1 gives the
  tenure its level back without a release.
- **Outbound HTTP: an event that starts right after one that kept
  requests open can be refused `connection limit reached`** while the
  previous event's request slots are still being released. Retry the
  request.
- **A successful `on-init` keeps its blob streams until the actor's next
  event**: an upload it left open stays staged, charged to the app's
  and node's budgets, until then. Nothing is published or lost: the next
  event abandons it first.

## 0.12.0 (2026-12-07)

**Writes held by a peer, channels, and sharding: a class can opt in to
acknowledging a durable write once a second node holds it, a client can
reach several actors over one WebSocket, and apps can shard a key-value
store and split or merge it while it serves, in Rust and TypeScript.**
The bytes a node's WebSockets hold queued are now bounded per client
address, per app and per process. Sharding is a **preview**. The fourth
rolling upgrade, from 0.11.x: run `wasmkeep cluster upgrade finalize`
while every node still runs 0.11.x, then move one node at a time. The
steps are in [upgrading to 0.12.0](docs/deploy/upgrading-to-0.12.md).
Still a **pre-alpha pre-release**.

### Added

- **Writes held by a peer (`writes = "peer-held"`).** A class may opt in
  to acknowledging a durable write once a second node of the cluster, the
  actor's witness, holds it fsynced, the bucket's upload right behind:
  `writes = "peer-held"` in `wasmkeep.toml`, `deploy --writes
  CLASS=peer-held`, or `serve --writes CLASS=peer-held` with `--actor`.
  One node lost loses no acknowledged write; the owner and its witness
  lost together lose at most 4 MiB and 2 s of each actor's writes, and
  the actor then waits until the witness returns or `wasmkeep actor
  accept-loss` gives them up. `storage.flush` still waits for the bucket.
  The version is manifest format 9: its deploy is refused, naming what
  to do, while a live node lacks the `witness` word, until the upgrade to
  0.12 is finalized, and while the app writes ownership records of
  version 1 (`wasmkeep app format --enable`, with the app's nodes
  stopped; a new app runs it before its first node). Every node of 0.12
  with a cluster listener announces `witness`; `serve --no-witness`
  (`[process] witness = false`) withholds it. See
  [what saved means](docs/what-saved-means.md#opt-in-to-writes-held-by-a-peer)
  and [ADR 0046](docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md).
- **Watching writes held by a peer.** `wasmkeep_witness_tenures{class,
  level, reason}` counts the resident tenures of `peer-held` classes that
  acknowledge on a witness (`level="peer"`) or at the bucket
  (`level="strict"`, with why); `wasmkeep_witness_calls_total{call,
  answer}` counts what a witness store answered;
  `wasmkeep_witness_call_seconds{call}` and
  `wasmkeep_witness_fsync_seconds` time each call's round trip and the
  store's fsyncs. A takeover that sealed a tail logs a line before its
  uploads and counts `wasmkeep_witness_tails_started_total`. Inside a
  sampled trace, each witness call has a `witness` span. See
  [monitoring](docs/monitoring.md).
- **Channels: several actors over one WebSocket
  ([ADR 0050](docs/adr/0050-channels-several-actors-over-one-websocket.md)).**
  A client offers the `wasmkeep.channels.v1` subprotocol on a path the
  app's front accepts (`accept_channels` / `acceptChannels`, on a
  handshake marked `x-wasmkeep-upgrade: channels`); the socket then
  carries up to 32 channels, each a subscription to one actor. Each
  channel is authorised on its own: its path must be one the front listed
  and never under `/actor/`, it is charged to the app's rate limits, and
  the front decides it on a request the host builds from the path,
  `Host`, `Origin` and the headers the front named to keep, marked
  `x-wasmkeep-upgrade: channel` (`is_channel` / `isChannel`). To the actor
  a channel is an ordinary socket: no WIT change. Each channel has its own
  windows in bytes and messages, closes alone when its client stops
  reading (1008, `stalled`) or its actor closes it, and a channel to an
  actor on another node is the relayed hand-off that exists. A drain of
  the socket's node or a new deploy of the front tells the client `going`.
  New flags (and node-file keys) `--max-channels-per-socket` (0 turns
  channels off) and `--max-channel-bytes-per-socket`; six new metrics
  (`wasmkeep_channel_*`). The browser client is
  `@wasmkeep/sdk/channels-client`; it falls back to one plain socket per
  actor for five minutes when a node does not select the protocol, so a
  0.11 node is served as before. No capability word, manifest line or
  format between nodes: nothing to finalize.

- **Sharding on the directory, first stage, in the Rust SDK (preview).**
  `shard` and `kv::Client::on_map(class, map)` with `kv::MappedShard`: a
  shard serves a key only from a range its own database says it serves,
  and otherwise refuses with `moved` (and its map version) or `closed`;
  the client routes by `Route::Shape(n)`, `Route::Snapshot(map)` or
  `Route::Directory`, reads the map again on a refusal and retries, and
  reports `kv::Error::Closed` when the range stays refused. Shared test
  vectors in `crates/wasmkeep-sdk/src/shard/`
  ([ADR 0049](docs/adr/0049-sharding-on-the-directory.md), K1).

- **Splits and merges of a map while it serves (preview, Rust SDK).**
  `Admin::split`, `Admin::merge`, `Admin::status`, `Admin::cancel`, and
  `Admin::setup(n)` splitting until the map has `n` entries. A change is a
  state machine in the source shard, driven by its alarm, every step
  repeatable: the keeper's grant (one change per map at a time), a paged
  copy applied exactly once by the target, every write of the moving range
  and its `delta` entry in one transaction, the fence flushed before the
  last page, the directory's change as the commit point, and the target
  opened only after the seal and the commit. A change cancels before its
  seal, reopens when its closed window outlasts its budget, and gives up
  after an hour without converging. A deterministic model test kills each
  shard and the keeper at every storage call and call. Restoring an app
  with a sharded store is **not supported yet**: `check`, `repair` and
  holding the map after a restore come later
  ([Back up and restore](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check);
  [ADR 0049](docs/adr/0049-sharding-on-the-directory.md), K2 and K3).

- **Sharding in the TypeScript SDK (preview).** `kv.Client.onMap(class,
  map)`, `kv.defineMapped()` and `shard.Admin` speak the same wire and
  keep the same state as the Rust module, with versions and hash points
  as `bigint`, and pass the same shared test vectors
  ([ADR 0049](docs/adr/0049-sharding-on-the-directory.md)).

- **`examples/sharded-kv`**: a sharded key-value store with an HTTP API
  and operator calls (setup, split, merge, status), run on one node or
  three. Its cluster tests kill the source shard's node inside each step
  of a change and check that no acknowledged write is lost and that no
  key is served by two shards
  ([the example](examples/sharded-kv/README.md),
  [the guide](docs/kv-and-queues.md#a-store-on-a-map-preview)).

### Changed

- **TypeScript SDK: jco 1.43.0 and esbuild 0.28.2**, and the SDK is
  type-checked with TypeScript 7.0.2. The React example and guide move to
  TypeScript 7.0.2 and Vite 8.4.1; the page's `tsconfig.json` lists
  `vite/client` in `types`, which TypeScript 7 needs for the stylesheet
  import.
- **Toolchain versions**: the toolchain image
  ([`deploy/toolchain`](docs/deploy/toolchain.md)), CI and the release
  build the examples with Node.js 26.14.0 (was 22.23.5), Go 1.27.4 (was
  1.24.7), TinyGo 0.45.0 (was 0.39.0, which needs Go 1.26 or newer),
  wasm-tools 1.264.0 (was 1.263.0) and wit-bindgen 0.64.0 (was 0.63.0).
  The standard Go example builds with componentize-go 0.5.4 (was 0.5.1)
  and `go.bytecodealliance.org/pkg` 0.4.1, on the same Go as TinyGo.
  wit-bindgen-go 0.7.0 (with `go.bytecodealliance.org/cm` 0.3.0),
  componentize-py 0.25.1 and Zig 0.17.1 were already the latest.

### Fixed

- **A process serving several apps, or apps by hostname, from a node
  file refuses connections while it starts.** It bound its ports before
  its apps' first starts and read nothing until they had all returned
  (up to about one lease ttl after a crash), so a connection sent to it
  then waited for its client's timeout instead of being refused and
  tried on another node. Its ports are now bound at once (a port in use
  still fails the start immediately) and listen once every app has
  started, as a single-app `serve` already did. On Linux a connection
  sent while it starts is refused at once; on macOS it waits until the
  ports listen.

- A move or a drain's hand-over could close an actor's WebSocket clients
  twice with 1012: it gave up after 5 s while the sockets it had closed
  were still finishing (their close events run one at a time), its
  clients reopened their sockets on the same node, and the next attempt
  closed them again. It now keeps waiting while the closes progress,
  giving up only once none finished for the close wait plus 5 s, or once
  the move is no longer wanted or the node undrained; the actor is pinned
  resident (neither idled out nor evicted, its events still running)
  while one of its socket slots is closing or not yet accepted, however
  the attempt ends, so a late close event still runs under its hold,
  and a drain hands each actor over in its own task, so one slow actor
  does not hold up the others
  ([ADR 0040](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md), section 14).
- An operator's move of a spread actor off its home could be undone at
  once instead of after the rebalance's stay: the target held the actor
  from its take's acquisition, but recorded the take only once the take
  ended (after the restore), and a rebalance pass in between, on a target
  that had not listed the move request yet, moved the actor straight
  home. The actor is now busy for the rebalance while a take of it is
  under way, and the take job itself records the take before it ends, so
  a take call cancelled while its job runs on (its caller gone) still
  arms the stay, as does a take refused after acquiring the actor (its
  alarm unreadable), which the node keeps
  ([ADR 0040](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md), section 14, rule 7).
- A move whose target was no target for a moment after the move had
  closed the actor's sockets (a late heartbeat, a suspicion, a drain asked
  and withdrawn) was called off: its clients reopened their sockets on
  the same node and the next attempt closed them again, so a node
  rejoining under a crowd could close a client three times (the drain,
  then twice for the move home). The move now keeps its closing mark and
  goes on each time the target is back, within one window (the heartbeat
  horizon, at least 5 s) from the first time it was not
  ([ADR 0040](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md), section 14).
- A server stopping while sockets closed could hang: an actor started during shutdown deadlocked on the actor registry. A new actor's task is now spawned after the registry lock is released.
- Every clean stop of a node with a witness store waited the full 10 s grace and logged "witness drain timed out" once the store held any bytes whose `landed` had never arrived (best effort: after a kill, for example), even for apps with no `peer-held` class; the stop of an app's runtime could wait on them without end. A stop now waits only for tenures an owner is still landing (a call on them within the last 3 s); the others stay on disk (a takeover that needs them still seals them there), and the stop logs them.
- On a node without a bucket, an `exec-durable` statement that changed nothing (an `UPDATE` matching no row, an `INSERT ... ON CONFLICT DO NOTHING`) returned without an fsync, so the plain `exec` commits before it were not made durable as [what saved means](docs/what-saved-means.md) promises. SQLite syncs only at a commit that writes to the WAL; the host now fsyncs the WAL after every `exec-durable` statement, as it already did after a durable `COMMIT`. A cluster node's path is unchanged.
- A node of a cluster now judges a request to `/_wasmkeep/hello` by its head before reading its body: one on a port it is not taken on, without a valid node signature, or declaring a body is refused at once, unread. A hello's body is empty; one whose length is not declared is read for at most 1 s. Before, the body was read first and without a deadline, so a request whose body never came held its connection, and its connection slot, until the client closed it.

### Security

- **Wasmtime 50.0.4**, the patch release of the pinned version, which
  fixes RUSTSEC-2026-0633 (memory corruption when a component's
  non-exported module is instantiated), RUSTSEC-2026-0634 and
  RUSTSEC-2026-0637 (Cranelift offsets that wrap or overflow at extreme
  frame sizes and jump ranges), RUSTSEC-2026-0635 (a host-side panic after
  a partial write and cancellation) and RUSTSEC-2026-0636 (a segfault when
  a call hook fails during `table.grow`).
- **TypeScript SDK build tools: minimatch 11.0.10 and tar 7.5.24** in
  the SDK's lockfile, which fix GHSA-3924-r96c-gp9w (minimatch) and
  GHSA-ph3c-p786-j4rp (tar: a non-finite PAX size that drops entries on
  extraction). tar arrives through weval, which jco's StarlingMonkey
  backend calls only for ahead-of-time compilation; `wasmkeep-ts` never
  enables it, so tar does not run during an SDK build. The remaining tar
  advisories are fixed only in tar 8, whose new API weval 0.5.1 cannot
  use yet.
- **WebSocket queued bytes are bounded per app and per node.** Each
  socket's queue was capped (4 MiB) but nothing bounded their sum: slow
  readers could make a node hold 4 GiB for one actor, 195 GiB for an app
  at its default socket ceiling. Queued bytes are now charged to the
  socket, its client address (an eighth of the app's), its app and the
  process (`--max-queued-bytes-per-node`, 1 GiB by default; an app gets
  the share of its socket sessions, an equal part each when a process
  serves several apps); past any of them an actor's `send` reports
  `backpressure`, as for one slow client. A socket holding nothing may
  always queue one message of up to 16 KiB, so one client pinning the
  shared ceilings cannot stop another's sends.
  New metrics `wasmkeep_socket_queued_bytes`,
  `wasmkeep_socket_queued_bytes_limit` and
  `wasmkeep_socket_queue_refused_total{scope}`
  ([queued bytes](docs/reference/socket-limits.md#queued-bytes)).

### Removed

- **Whole-app restore's per-actor marker writer below upgrade floor
  0.10** (last carried by 0.11.x). A target below 0.10 with registered
  nodes is refused before writes, naming the finalize and `wasmkeep
  cluster markers clean`. New or node-less targets still get the app's
  generation floor. Restore and verify keep reading old markers to
  preserve their generations; the cleanup command stays.
- **Heartbeat formats `wasmkeep-node 1` and `2` and their separate start
  guard** (last carried by 0.11.x). A 0.11 node writes format 3. Leftovers
  are unreadable objects handled by the skew check; `cluster forget`
  can remove them by key, and `cluster fence` refuses them with that
  remedy. See [upgrading to 0.12](docs/deploy/upgrading-to-0.12.md).
- The mixed-version script's 0.10-side generation-floor legs and release
  hashes below v0.10.1. Its previous release is v0.11.0; v0.10.1 stays as
  the older release checked for refusal on the floor.

### Known issues

These are fixed in 0.13.0 unless a line says otherwise.

- **A class whose writes are strict pays one bucket write per event,
  and an object store has a write ceiling.** Each event's write is
  uploaded before the next event runs, so its latency is the bucket's
  write latency: about 75 ms to 0.3 s on a typical object store, and
  much more once the cluster's writes exceed what the bucket takes
  (measured at about 400 to 480 writes and deletes per second for one
  bucket, beyond which every write slowed to 0.5 s or more). For actors
  that write on every message, such as chat rooms, deploy the class
  `batched`. Fixed in a later release by fewer bucket writes per event.
- **Behind a load balancer, WebSocket sends can be refused with
  `backpressure` well below the app's ceiling.** The new queued-byte
  ceiling gives each client address an eighth of the app's, and behind a
  balancer every socket has the balancer's address, so all clients share
  that eighth: sends are refused with `backpressure`
  (`wasmkeep_socket_queue_refused_total{scope="client"}`) at 128 MiB
  queued at the defaults. Nothing is lost. Until 0.13.0 makes the share a
  setting, raise `--max-queued-bytes-per-node` eightfold
  ([queued bytes](docs/reference/socket-limits.md#queued-bytes)).
- **`delete-self-durable` called from `on-alarm` on a single node (no
  bucket) brings the actor back.** The alarm's retry stays registered:
  the actor is created again, empty, about a second later, and `on-init`
  runs. Until 0.13.0, call `delete-self` from `on-alarm` on a single
  node. Clusters are not affected. Present since 0.4.
- **`peer-held` classes: a witness can store a landing that its store
  then refuses to open.** In a rare ordering around a takeover, the node
  then does not start ("cannot open witness store"). 0.13.0 prevents it
  and opens a store already in that state: upgrade that node. Until then
  leave it stopped and keep its data directory. Do not start it with
  `--no-witness`: while a node without `witness` is live, no node of the
  app can take over an actor whose record names a witness or a tail, so
  an owner that fails meanwhile leaves its actors unserved.
- **`peer-held` classes: a witness's store grows, and a drained node can
  still be named as witness.** A witness never removes the directory of
  a finished tenure, nor the bytes of a tenure whose last landing it
  missed, so its store grows until its 256 MiB budget fills; classes
  then acknowledge at the bucket, with no error. A node that was drained
  may still be named as witness by tenures acquired before the drain:
  keep its data directory until those actors have hibernated once.
  Fixed in 0.13.0
  ([writes held by a peer](docs/what-saved-means.md#opt-in-to-writes-held-by-a-peer)).
- **TypeScript channels client: subscriptions beyond `pending` wait.**
  When more channels are subscribed at once than the socket's `pending`
  (4 by default), those beyond it are sent only when another channel is
  subscribed, refused or closed. A channel cancelled before it opened
  also keeps its pending slot. Until 0.13.0, subscribe at most four
  channels at a time and the next ones from `onOpen`.
- **Sharding (preview): a shard can refuse later splits and merges as
  busy.** If a target shard's node is lost just after a split or merge
  completed, while its last write was still uploading, the shard refuses
  later changes as busy. No key is lost.

## 0.11.0 (2026-12-01)

**Nothing left behind by a restart, and aggregation trees: an idle
actor's history is compacted even when the node that released it
restarted, a node reads no per-actor lease marker, and apps can count and
sum across many actors with a growing tree.** The third rolling upgrade,
from 0.10.x, with one required step before any node moves: run `wasmkeep
cluster upgrade status` with the 0.11.0 CLI, then `wasmkeep cluster
markers clean` for every app it lists as not cleaned, while every node
still runs 0.10.x. A 0.11
node refuses to start for an app whose markers are not cleaned. 0.11.0
writes no format that waits for a finalize, so nodes may go back to 0.10
until one is run; run `wasmkeep cluster upgrade finalize` before the
upgrade to 0.12. Aggregation trees (Rust and TypeScript SDKs) and the
PostgreSQL target of `wasmkeep feed` are new; trees are a **preview**.
The steps are in [upgrading to 0.11.0](docs/deploy/upgrading-to-0.11.md).
Still a **pre-alpha pre-release**.

### Added

- **`cluster upgrade status` checks each app's per-actor markers before
  the upgrade** ([ADR 0045, section 6](docs/adr/0045-the-generation-floor-of-a-restored-app.md#as-built-in-011-2026-11-30)).
  It lists every app's markers, dormant apps included (every app with
  state or a deploy under the prefix): `cleaned`, `empty`, `deleted`,
  `not cleaned` (with the `cluster markers clean` command to run) or
  `unreadable`, and exits with 1 while an app a node of this version
  would refuse is left. Run it against the 0.10 cluster before upgrading
  any node ([before the upgrade to 0.11](docs/cluster-operations.md#before-the-upgrade-to-011)).
  `--json` gains `markers`.

- **Aggregation trees in the TypeScript SDK (preview).** `aggregate.define()`
  and `new aggregate.Client(tree, { route })` speak the same wire and keep the
  same state as the Rust module, with amounts as `bigint`, and pass the same
  shared test vectors. Example: `examples/ts-page-views`
  ([ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md)).

- **Aggregation trees in the Rust SDK (preview).** `aggregate::Node` and
  `aggregate::Client` provide growing directory-backed trees of counts and
  signed sums, durable sealed batches, replay suppression, and three routing
  choices. Reads are eventual; plain adds retain batched-write loss semantics.
  The workload on three VPS is not measured yet ([ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md)).

- **Idle compaction recovers after a restart on nodes of 0.11 or later.**
  One node per app sweeps
  released ownership records every 30 minutes (with jitter), recovering
  lost first passes without waking actors or changing the bucket format.
  Unchanged records already judged held or compact need no further GET
  or actor LIST. Disable discovery with `--no-idle-sweep` or
  `[process] idle-sweep = false`; `--no-idle-compaction` disables it too.
  These switches are app-wide: set each on every node serving the app,
  or on none. Peers still defer to the elected node when it is disabled.
  Read-only wakes, dead holders and interrupted continuation chains still
  need a later write and rest ([ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md)).

- **PostgreSQL target for `wasmkeep feed`**: `--to postgres --dsn-env SHOP_PG`
  replaces each actor's rows and records progress in the same target transaction,
  resumes after interruption without duplicate rows, and supports additive columns
  while stopping on other schema drift. See [the feed guide](docs/change-feed.md).
  Dependency: CLI-only `tokio-postgres` provides transactional writes using the driver already selected by ADR 0032 for connectors.

### Changed

- **A node no longer reads per-actor lease markers, and refuses an app
  whose markers are not cleaned**
  ([ADR 0045, section 6](docs/adr/0045-the-generation-floor-of-a-restored-app.md#as-built-in-011-2026-11-30)).
  An actor's first ownership record is seeded from its history and the
  app's generation floor alone: a node sends no request under `leases/`,
  and no longer reads a per-actor lease from before 0.4. Whatever version
  it reports, a node refuses to start for an app whose generation floor
  does not say `markers none` (or that holds state and has none), naming
  `wasmkeep cluster markers clean`, and never cleans at start; its first
  acquisitions also fail closed. An app that holds nothing (a front's
  files aside) is given `markers none` at its first acquisition, once its
  upgrade floor is 0.10. **Run `wasmkeep cluster markers clean` for every
  app before upgrading a node.** The `control/changed` hint of 0.10.1
  that let a node learn `markers none` early is gone with the read;
  `cluster markers clean` still sends it, for 0.10 nodes.
- **A whole-app restore into a new app from a backup below 0.10** (no
  upgrade floor record in the target, no registered node) gives the
  target the floor a first deploy would, and writes the app's generation
  floor instead of markers. A restore that still writes markers raises a
  generation floor it finds in the target to cover them.

### Security

- **The TypeScript SDK's build tools pin `minimatch` 11.0.7.** 11.0.1, reached
  through `@bytecodealliance/jco-std`, compiles a long wildcard pattern in
  quadratic time. Only the SDK's build step uses it; nothing a node or a
  component runs is affected.

### Fixed

- **Idle passes continue after bucket errors under their hold.** Unread
  app markers or three failed collection attempts now arm the existing
  bounded continuation when the lease remains valid and no event or
  drain is waiting. They no longer retry an already-replaced version and
  count `changed`. Three fruitless passes still stop the chain; retries
  before acquisition now wait 5, 30 and 180 seconds.
- **Actor move follow-ups** ([#342](https://github.com/WasmKeep/wasmkeep/issues/342)).
  A node accepts a same-second rewrite to the same target once a listing
  begun after its delete shows the key again; older in-flight listings
  remain suppressed. Tie warnings follow successful deletes only and
  acknowledge requests from older CLIs. The CLI verifies its own key is
  still present after writing, handles escaped tenant/app/class names
  consistently with nodes, and refuses a higher or unreadable app upgrade
  floor, or a live node more than one minor version away, before deleting
  or writing requests, including with `--force`. A move a node carries out
  between the write and the second listing now exits with code 3.
  Move keys and bucket formats are unchanged; unique request ids remain
  deferred.
- **A stale read is less likely to unpin a deleted created fence onto an
  older one** ([ADR 0020, amendment of 2026-11-30 (4)](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-30-4-the-reader-narrowed-a-suspend-an-operators-clock-behind)).
  When no read has confirmed the newest body a process holds for a node's
  lease through a continuous run of behind reads spanning ttl plus grace,
  it is now replaced by the newest older body any read returned since (a
  judging read, a heartbeat round, a listing), not by whichever body the
  read at that moment returned; and after such an unpin, a created fence
  dated before the node's live body held is refused. A body of a process
  the reader saw succeeded, or of a node's process dated beyond the
  reader's clock plus twice the skew, is never kept for that. This
  narrows, for processes of this version, the limit 0.10.0 documents for
  a created fence deleted before its date under stale reads (outside the
  supported bucket contract): a stale created fence read when the window
  opens that is already past its date plus ttl plus grace no longer frees
  the node's records while the node's live bodies were read meanwhile.
  Still open, as in 0.10.1: a stale read of an earlier deleted fence still
  dated ahead can become the body held, and once its date plus ttl plus
  grace has passed it frees the node's records unless a current body of
  the node dated at least twice the skew after that fence was read first
  (about 13 s at the defaults); and a reader that reads only stale bodies
  of the node for a whole continuous run. On simulation seed 62397, with
  the window counted across gaps, the rule before gives two owners and
  this one holds (with 0.10.1's continuous run that seed already holds).
  Process-local, no format change; nodes of 0.10.1 and before keep the
  limit.
- **`cluster fence` and `app delete` give a fence's create up by the wall
  clock too**: the bound also ends once this machine's clock passes it, so
  a process resumed from a suspend past the fence's date gives the create
  up within 100 ms of the resume. A retry the client sends in those
  100 ms still goes out, and a request already sent before the suspend is
  not recalled.
- **`cluster fence`'s warning about a clock behind the bucket's says what
  happened.** It fires as before, after a create it confirmed, when the
  fence's last-modified time is more than the skew after the clock that
  dated it. The figure is now given as an upper bound ("up to X s behind,
  or the create took that long"), the text says whether the fence was
  moved to the bucket's time, already had a later date, or may be dated
  up to X s less ahead than intended (a clock behind by X dates it X less
  ahead of its landing; it is moved only past 38 s at the defaults), and
  if moving it fails the command fails with the warning kept in its
  error. Before, it said the fence was dated no earlier than the bucket's
  time even when it was not moved. A create given up on, and `app
  delete`, are not checked; ADR 0020 documents both.

## 0.10.1 (2026-11-30)

**Node leases hold under more stale reads, and a few fixes from running
0.10.0.** No format change: nodes of 0.10.0 and 0.10.1 run side by side,
and a node moves between them by a restart, with no finalize. Room apps
built with the TypeScript SDK get the shorter pusher round when rebuilt
with 0.10.1. Still a **pre-alpha pre-release**.

### Fixed

- **A starting node no longer writes its lease `live` over a fence of its
  own process** (#354,
  [ADR 0020, amendment of 2026-11-29](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-29-an-instance-is-never-live-after-its-own-end)).
  When a node's first lease write landed with its reply lost and a peer
  (or `wasmkeep cluster fence`) fenced it before a retry got through, the
  start check took that fence for a stopped predecessor's and the same
  process wrote `live` over it. Peers that had read the fence then kept
  the node as fenced for as long as its process lived: they routed
  nothing to it and would not fence it if it died. Under stale reads of
  `nodes/` (outside the supported bucket contract) a peer could free a
  record the node held, and the actor had two owners. A first write whose
  condition fails after a try that got no answer now stops the start, and
  so does a start check that reads a fence of its own process; `wasmkeep
  serve` exits (for example with "this node was fenced: ..."), and the
  next process starts under a new instance. The systemd unit of the
  deployment guides (`Restart=on-failure`) restarts it; `serve
  --node-file` starts the app's runtime again in place; a node run with no
  supervisor stays down until started again. Still open, outside
  supported operation: a fenced lease deleted out of band before the
  unanswered create lands. Present in 0.9.x and 0.10.0; nodes of 0.10.0 and
  before beside 0.10.1 ones keep the old start until upgraded.
- **Stale lease reads free fewer held records**
  ([ADR 0020, amendment of 2026-11-30 (3)](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-30-3-superseded-bodies-the-same-instances-end-a-monotonic-run)).
  These are follow-ups to 0.10.0's known limits on stale reads of
  `nodes/`, which are outside the supported bucket contract. Each case
  below could give an actor two owners:
  - A node's earlier process, once its successor was read and then read
    writing again, is behind whatever its date, including a body dated
    after the successor's (a clock that ran ahead, then was corrected).
    Its stale reads also no longer count toward the time after which a
    reader stops trusting the newest body it read.
  - A fence that `wasmkeep cluster fence` created over a missing lease is
    treated the same once the node's next process replaced it and was
    read writing again.
  - A stale `fenced` or `released` body of the process a node runs no
    longer frees its records at once, on a reader that read a later
    `live` body of that process (a 0.10.0 node can write one).
  - That time is counted on a monotonic clock, so a step of the reader's
    wall clock no longer shortens it.

  A running process that one stale body replaced (one dated ahead, or
  one a store kept serving) takes its place back as in 0.10.0: once its
  own dates pass that body's, or at its first current read after the
  reader stopped trusting it. The cost: after a node's clock stepped
  back, its fence counts as stale on a reader until that reader has asked
  for its actors continuously, each ask within the lease ttl of the one
  before, for ttl plus grace (15 s at the defaults). A reader that asks
  less often does not free them. Still open: the cases above before the
  successor is read writing again; a store that serves one other stale
  body continuously for ttl plus grace; behind reads straddling a restart;
  a first read that is stale; and a step back longer than ttl plus grace,
  as in 0.10.0.
- **Tests: the away-bound rebalance test counts from the stopped node's
  last lease write** (#361), the date the rebalance judges it by, instead
  of from when the test saw the stop: on a slow runner the stop and the
  undrain took about a second, and the test failed with the move on time.
- **A socket on a node moving a big room's edge no longer has the edge's
  home take it in the move's gap** (#361, ADR 0040, section 14). After
  the first upgrade that followed the move, later ones on the moving node
  read a record naming nobody between the release and the target's take,
  and asked the home to take the edge: one holder at a time, but on the
  wrong node. A move under way from the node now routes them to the
  move's target.
- **CI: the macOS jobs of CI and the nightly may run 90 minutes**, up
  from 60, which they hit on 0.10.0's commit (the suite takes about 76).
- **A node refused beside a live node of its own version is told to run
  `wasmkeep cluster upgrade finalize`** (#362, ADR 0043, section 3). An
  app with state but no upgrade-floor record lets its first 0.10 node
  start; every later one was refused with the way down through 0.9,
  although `finalize` with 0.10 records the floor with that node live.
  The refusal now names it, and the nodes of this version that serve.
- **Nodes stop reading per-actor markers as soon as `wasmkeep cluster
  markers clean` ends** (#359, ADR 0045, section 4). The command now
  rewrites `control/changed` after writing `markers none`, and a node of
  a finalized app reads the generation floor at that change instead of
  at its next creations, which each still read a marker (not found)
  until one of them had read the floor. No safety change: only a read of
  the generation floor makes a node skip the marker.
- **TypeScript SDK: a big room's pusher keeps its scale windows in one
  statement per round, not one per child** (#357). The first alarm of a
  cold pusher keeps every child's window; with 200 children that took
  about 309 M fuel and 25 ms of CPU on StarlingMonkey, against 163 M and
  14 ms without the windows (0.10.0's #349 added them), close enough to
  the 50 ms budget to trap once on a slow runner. Batched: 251 M and
  20 ms. Room apps get it when rebuilt with this SDK.

## 0.10.0 (2026-11-30)

**A cluster that looks after itself between upgrades: released node
leases go without an operator, a finalized app writes no per-actor lease
marker, and a big room's edges return to their home node after a node
rejoins.** The second rolling upgrade: a cluster moves from 0.9.x to
0.10.0 one node at a time, or with every node stopped, and `wasmkeep
cluster upgrade finalize` ends the upgrade. Until then any node may go
back to 0.9; after it there is no way back. Room apps get the fix for
merges during a reconnect only when they are **rebuilt with the 0.10.0
Rust or TypeScript SDK** and deployed. The steps are in
[upgrading to 0.10.0](docs/deploy/upgrading-to-0.10.md). Still a
**pre-alpha pre-release**.

### Released node leases removed by the live nodes (ADR 0020)

- **Released node leases are removed without an operator**
  ([ADR 0020, amendment of 2026-11-27](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-27-released-leases-removed-by-the-live-nodes)).
  The lowest-id live node of each app removes its app's `released` node
  leases a day after their release, with the steps `wasmkeep cluster
  forget` takes once the app's upgrade to 0.9 is finalized: the mark,
  written only over the lease it read, then its delete, and never a lease
  an ownership record still names. Nothing is removed before the finalize
  or beside a live node older than 0.9. A mark a removal left behind is
  deleted once it is 16 s old, so a node waiting on it starts; no delete
  leaves a remover past its deadline, and a node starting after a removal
  under its id waits 45 s over the absent key before creating its lease.
  At most 16 removals and ends of marks per round, a round every 15 s (a
  listing of the keys of `nodes/`), one scan of the ownership records for
  every due lease; a lease a record names waits ten minutes, and failed
  rounds back off (a minute at most). On by default; `serve
  --no-lease-removal` or `[process] lease-removal = false` turns it off.
  New metric `wasmkeep_node_lease_removals_total{outcome}`. Each
  process's table of newest lease reads is unchanged: one entry per node
  id ever read, a removed lease's too
  ([ADR 0020, amendment of 2026-11-30](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-30-gone-leases-kept-in-the-newest-reads)).

### The generation floor and `cluster markers clean` (ADR 0045)

- **Creating an actor no longer writes a per-actor lease marker once the
  app's upgrade floor is 0.10**
  ([ADR 0045](docs/adr/0045-the-generation-floor-of-a-restored-app.md)):
  its first ownership record is seeded from its history keys, a marker
  left from before, and the app's generation floor
  (`state/<tenant>/<app>/generation-floor`), with no write. Before the
  finalize a 0.10 node writes exactly what 0.9 does, and reads the
  upgrade floor once more per created actor, so a node that serves
  through the finalize changes path without a restart.
- **A whole-app restore writes one generation floor per app** in place of
  one marker per actor once the target's upgrade floor is 0.10, and reads
  the target's existing one when it restores in place. Below 0.10 it
  writes markers, byte for byte as 0.9.
- **`wasmkeep cluster markers clean --app TENANT/APP [--yes]`** removes
  an app's per-actor lease markers once its upgrade floor is 0.10
  ([removing the markers](docs/cluster-operations.md#removing-the-per-actor-lease-markers)).
  A marker that is the only carrier of a restore's generation is folded
  into the app's generation floor before it is deleted; once none is
  left, nodes stop reading them. Without `--yes` it prints the counts and
  exits with 2. `cluster verify` reads the generation floor, and counts
  markers left under `markers none` as redundant.
- Nodes announce the heartbeat word `genfloor`, which older nodes skip.
  `markers clean` is refused while a live node of the app does not
  announce it.

### Edges return home (ADR 0040, section 14; ADR 0041)

- **A big room's edges return home after a node rejoins**
  ([ADR 0040, section 14](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)).
  Each spread actor (the built-in `edge`, or a class with `spread =
  true`) has a home, the node its rendezvous choice names over the nodes
  that serve. A node holding one away from its home moves it there, with
  the move of ADR 0017 and without a move request, once no node drains,
  every live node serves and runs one minor version, and the home has
  served for three heartbeat periods and has room. At most two moves in
  flight and 500 sockets closed per heartbeat period, per app on each
  node; an actor moved off its home by a take (an operator's move) stays
  a minute. While a move closes an edge's sockets, an upgrade for it on
  that node is answered `503` with `Retry-After: 1`, so clients that
  reconnect at once do not hold the move up. A rolling restart therefore
  ends with the edges where a cold start puts them, at the cost of one
  more reconnect for the clients of the restarted node's edges.
- **A socket for an edge nobody holds wakes it at its home**: the home
  takes the edge first and the socket is relayed there; if that take is
  refused or fails, the edge wakes where the socket landed, as before.
- Placement's load rule no longer applies to spread classes while the
  rebalance is on: their wake-ups follow the spread rule alone
  ([ADR 0041, amendment of 2026-11-26](docs/adr/0041-placement-at-wake-up.md#amendment-2026-11-26-spread-actors-go-home-and-the-load-rule-leaves-them)).
- `wasmkeep actor move` of an edge off its home is undone a minute after
  its take. To place edges by hand, turn the rebalance off:
  `serve --no-rebalance` or `rebalance = false` under `[process]` in a
  node file (it is off with placement). A 0.9 `serve` refuses the node
  file key: remove it before going back.
- `cluster status` shows each node's `AWAY` count (`misplaced` in
  `--json`) and each app's `REBALANCE`: `balanced`, `rebalancing` or
  `paused` with why. The heartbeat's load line gains `misplaced=<n>`,
  which older nodes and CLIs skip.
- The documented rolling restart now waits for `REBALANCE` `balanced`
  (or `paused (mixed versions)` during an upgrade) before draining the
  next node, at most two minutes
  ([draining a node](docs/cluster-operations.md#draining-a-node)).
- Metrics: `wasmkeep_rebalance_misplaced`,
  `wasmkeep_rebalance_moves_total{outcome}`,
  `wasmkeep_rebalance_sockets_closed_total`,
  `wasmkeep_rebalance_paused{reason}`, and the outcomes `home` and
  `home_failed` of `wasmkeep_placement_spread_total`.

### The rebalance waits for a node that may come back (#347)

- **No edge moves while a node of the app may be restarting**
  ([ADR 0040, amendment of 2026-11-28](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-28-no-move-while-a-node-may-come-back)).
  The rebalance is also paused while a node of the app stopped or went
  quiet less than ten minutes ago, drain request or not (a node being
  upgraded is stopped with its drain withdrawn); `cluster forget` ends
  the wait at once. `cluster status` then shows `paused (<id> stopped)`.
- **A take answered `503`** (a node alive that cannot take the actor at
  that moment) is signed and sent again for 2 s; one still answered
  `503` backs the node off for the rebalance and cold sockets, but no
  longer makes it suspected.
- **No edge woken on a third node in a move's gap.** A mailbox of the
  edge on the node the socket lands on that holds no lease (left by
  another socket's check) no longer makes that node wake it: its record
  is read.

### A big room's edges no longer merge in a cascade (SDKs, #349)

- **Stale lease reads around a gap in reads longer than ttl no longer free a restarted node's records** ([ADR 0020, amendment of 2026-11-30 (2)](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-30-2-the-unpin-window-opens-only-on-a-continuous-run)): a reader stops trusting the newest lease body it read only after continuous behind reads for ttl plus grace, and never for an instance it saw succeeded.
- **A drain no longer merges a big room's edges in a cascade**
  ([ADR 0040, amendment of 2026-11-28](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#7-joining-and-how-edges-are-created-found-and-drained)).
  While the clients of a drained or moved edge reconnect, its edges
  answer low socket counts for a few seconds. The room's scale pass
  merged on one such round, a merge could follow a merge at once, and
  each merge held off splits for a minute: the clients that came back
  were refused with `full` and backed off until it ended: unready for up
  to the minute after the last merge, plus their backoff (up to 30 s).
  Both SDKs now merge an edge only when its count, and its neighbour's,
  stayed low over the whole minute, at most one merge a minute, and
  split an edge at its capacity at once even within the minute after a
  merge. The pusher keeps those counts in a new table of its own storage
  (`wasmkeep_room_windows`), so they survive its hibernation between
  idle rounds; an earlier build ignores the table. An edge emptied for
  good merges about a minute after its count fell in a busy room, and
  one to two minutes after in a quiet one (its rounds a minute apart); a
  group shrinks by one edge a minute at most (60 edges to 10 in about 50
  minutes), while splits are not limited. **In the SDKs only: rebuild and
  deploy the app with the 0.10.0 Rust or TypeScript SDK to get it**; the
  node binary does not change.

### Moves, late fences and slow renewals

- **The later of two `actor move` requests within one second counts**
  ([ADR 0017, amendment of 2026-11-28](docs/adr/0017-moving-one-actor.md#amendment-of-2026-11-28-the-later-of-two-requests-in-one-second)).
  Nodes keep one request per actor by the bucket's last-modified time,
  whole seconds on S3, and on a tie the one whose target sorts first, so
  the later of two requests for one actor written within a second could
  be deleted unread. `actor move` now deletes the actor's requests to
  other targets before writing its own. Of two run at the same time for
  one actor, the one that finds the other's request beside its own waits
  up to 15 s for the nodes to keep one and says which target stands; it
  exits with code 3 ("written, the outcome decided by the nodes"), as
  does a request written whose check failed. After it, wait and check
  where the actor is held rather than running the command again at
  once. The key and the nodes' rule are unchanged: nodes of 0.9 read the
  requests as before; a CLI of 0.9 keeps the old behaviour (#339).
- **`wasmkeep actor move` no longer waits for a 30 s timeout.** It made
  its last check on a second runtime while the first still held the
  bucket's pooled connection, and that request waited for object_store's
  30 s timeout: a move took 30 s or more against a bucket that keeps its
  connections open. `actor move` and `actor delete` now make every
  request on one runtime.
- **Parallel moves no longer warn "telling the nodes failed
  (precondition failed)".** The rewrite of `control/changed` has no
  condition, but a bucket may answer 409 to one of two writes of the same
  key at once. The CLI now writes it again after a short pause, up to
  three times, before it warns; the request itself was always written.
- **A drain and `wasmkeep actor move` are no longer held up by clients
  that reconnect at once.** While a drain's hand-over or an operator's
  move closes an actor's sockets, an upgrade for it on that node is now
  answered `503` with `Retry-After: 1`, as for a rebalance move. Before,
  a client reconnecting within a few milliseconds, relayed back by a node
  that still named the owner, reopened a socket behind the hand-over or
  the move, which then waited a heartbeat period and found another one,
  so the drain stayed `draining` and the move did not land. A socket's
  registration checks the mark again, so an upgrade already past its
  first check is refused too, or registered in time for the move to
  wait for it and close it once it is accepted. The mark ends at the
  release; upgrades after it go to the new owner. The refusals are
  counted as `moving` in `wasmkeep_admission_refused_total`
  ([ADR 0040, section 14](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)).
  The node-lease simulation now covers operator moves.
- **A fence created by `wasmkeep cluster fence` that lands late no
  longer frees a running node's actors**
  ([#303](https://github.com/WasmKeep/wasmkeep/issues/303)). Over a
  missing `nodes/<id>`, the fence was dated by the operator's clock before
  its create was sent, and a create the bucket client retried could land
  over a later absence (after a process of that id started over no object,
  took actors, and had its lease deleted out of band); its old date then
  freed that process's actors while its lease was valid. The command now
  gives the create up after 10 s and dates the fence it creates 40 s ahead
  (that bound plus the 30 s a write given up on may still take to land),
  so a create lands before its date; the date is moved forward to the
  bucket's time if that is later, never back. Nodes of 0.9 read these
  fences by the same rule. A node's actors are free 40 s later after a
  fence over a missing object (55 s instead of 15 s at the defaults), and
  a process restarting under that id waits about 42 s
  ([ADR 0020, amendment of 2026-11-28](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-28-a-created-fence-dated-ahead)).
- **A single slow lease renewal no longer runs a node's lease out.**
  Renewals went a heartbeat period after the previous send, each allowed
  2.67 s, so after one that timed out the next could be answered after
  the lease's 8 s of validity, one way to the "this node's lease ran
  out" warning. A renewal is now due 2 s after the last
  acknowledged write, each allowed 2 s, a failed one is tried again at
  once, and one that adopted this process's own write that landed late
  (an older date) is followed at once, while one that adopted nothing
  newer counts as a failure. The first write is bounded the same way, the
  read of the upgrade floor no longer holds a due renewal back, and the
  last renewal that fits may take the rest of the validity: after a
  timeout another whole attempt still lands 2 s before the lease runs out
  ([ADR 0020, amendment of 2026-11-27](docs/adr/0020-one-lease-per-node.md#second-part-same-amendment-the-renewals-budget)).
  A node writes its lease every 2 s instead of every 3 s: half as many
  writes to `nodes/` again.

### Other changes

- `cluster status` and `cluster upgrade status` overlap up to 32 reads per
  batch without waiting for slow earlier objects, keeping their output sorted.
  CLI app discovery lists tenants and apps without walking deployment history.
- **`wasmkeep cluster drain --process ID` works for a process that names
  none.** A node started without a node file, or from one without
  `[process] id`, names no process in its heartbeat, so the drain was
  refused. When no heartbeat, live or stale, names the process,
  `--process` now takes the live node whose id is `ID` and that names no
  process; each such node is drained on its own. The same holds for
  `undrain`, which needs the node live; a stopped node is undrained by
  its id.
- **A conflict on announcing an `actor restore` is retried too**, rather
  than withdrawing the request.
- **The mixed-version check's apart refusal by the old node no longer
  depends on luck.** Placement sent the wake-up to the lighter new peer
  every time; that peer is now asked to drain for the attempts, so the
  old node is the only target. The check covers 0.9.x to 0.10, with a
  deterministic case for an old node that receives an apart wake-up.
- The toolchain image installs `componentize-py` and `ziglang` from the
  hashed lockfile (`scripts/requirements/languages.txt`, with
  `--require-hashes --only-binary=:all:`) and checks the installed
  versions against its pins, instead of an unhashed `pip install`.
- Releases: `publish.yml` requires a signed annotated tag that GitHub
  verifies, and `docs.yml` builds only from such a tag
  ([releasing](docs/releasing.md)).

### Known limits

- **Stale lease reads can still free a held record** in these cases, under stale reads only, each a follow-up for 0.10.1 ([ADR 0020, amendment of 2026-11-30 (2)](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-30-2-the-unpin-window-opens-only-on-a-continuous-run)): a store serving one stale body continuously for ttl plus grace; behind reads dense enough to open the window (at the defaults, at 0, 10 and 15 s) that straddle a restart and its acquire; a predecessor's body dated after its successor's (a clock that ran ahead and was corrected), judged not older at once; and one stale `fenced` or `released` body of the instance a reader holds `live`, judged at once.
- **A fence created over a missing lease and deleted before its date**
  (out of band) can, under stale reads, give a node's actors two owners:
  a reader keeps the deleted fence as the newest it read, the node's next
  process starts over the absence with bodies dated before it, and once
  the reader stops trusting that fence, a stale older body frees the
  record. This is narrower than the #303 case it replaces: it needs the
  fence deleted, a reader that read it, and stale reads
  ([ADR 0020, amendment of 2026-11-28](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-28-a-created-fence-dated-ahead)).
- **An operator's move can end on a third node.** Between the owner's
  release and the target's take, an event landing on another node wakes
  the actor there (for a spread actor with rebalancing on, at its home;
  ADR 0017's "another node took it first"). That node moves it on to the
  target only if it still sees the request.
- **An idle actor's history is not compacted after its node restarted.**
  An actor released by a node that then restarted keeps its uncompacted
  history until it next writes and rests for a window
  ([history in the bucket](docs/cluster.md#history-in-the-bucket)).
  Planned for 0.11.0.

## 0.9.2

**0.9 settled: `cluster upgrade finalize` with every node stopped, and
no format change.** After an upgrade done the recommended way, by
stopping every node, 0.9.0 refused the finalize until a node was live
again. Only the `wasmkeep` that runs `finalize` needs 0.9.2.

### Fixed

- **`wasmkeep cluster upgrade finalize` works with every node of the app
  stopped** ([ADR 0043, section 4](docs/adr/0043-rolling-upgrades.md#4-wasmkeep-cluster-upgrade-statusfinalize)).
  With no node of an app live it is now accepted when every lease the
  app's nodes left is `released` or `fenced` and names the target
  version or a later one, and no object under `nodes/` fails to decode;
  the write itself is unchanged. A lease of an older
  version refuses it, and the message names the way out for its state
  (a released lease can be forgotten, a fenced one cannot). A fence
  counts as a stop after the default lease timings. The listing after
  the write now also reports an object under `nodes/` that does not
  decode, as an error (exit code 1; the floor stays). Without
  `--app`, every app that can be is raised, each refused app is named
  with its reason and what to do, and the command exits with 1. The dry
  run (no `--yes`) now gives the same answers.

## 0.9.1

Tagged, not released: no binaries, image or registry packages. The
release workflow accepted CI on `main` only and this patch was cut on a
release branch. 0.9.2 carries its changes. The Go module tag
`sdks/go/v0.9.1` exists and has the same SDK code as 0.9.2.

## 0.9.0

**0.9 can be upgraded one node at a time: a cluster moves from 0.8.1 to
0.9.0 without stopping as a whole, and one command ends the upgrade.
Stopping every node is still the recommended way for 0.9.0 (see Known
limits).** A node
refuses to start beside a version it cannot run with, each app has an
upgrade floor, and `wasmkeep cluster upgrade finalize` raises it once
every node runs the new version. Until then any node may go back to 0.8.1
and nothing 0.8.1 cannot read is written; after it there is no way back.
What 0.9.0 adds to the bucket waits for the finalize: a deploy with
`apart-from` or `spread` for your own class names, and the mark that
keeps `cluster forget` from deleting the lease of a node that just
started. Also new are `wasmkeep
cluster verify`, which checks that a bucket is whole and never writes,
and optional traces over OTLP. `wasmkeep cluster migrate` is removed, with
three forms only nodes older than 0.6.0 sent: 0.8.1 is the last version
that carries them. A backup of a finalized app needs 0.9 to be read, so
upgrade backup jobs with the cluster. The steps, and what is not built
yet, are in [upgrading to 0.9.0](docs/deploy/upgrading-to-0.9.md). Still
a **pre-alpha pre-release**.

### Added

- **`wasmkeep cluster upgrade status` and `finalize`** (ADR 0043).
  `status` shows each node's version, each app's upgrade floor and the
  state of its upgrade. `finalize --yes` ends an upgrade: it raises the
  app's floor to the new version once every live node runs it, and is
  refused, naming them, while a live node is older, or while an older
  node's lease is stale without a release or a fence (run `wasmkeep
  cluster fence` first). After it, no node of an older version starts.
  `cluster status` shows the floor and `finalize pending` in one line
  per app
  ([upgrading WasmKeep](docs/cluster-upgrades.md#versions-the-upgrade-floor-and-finalize)).
- **A node refuses to start beside a version it cannot run with.** A
  node of minor version N starts only while every live node of its app
  runs N-1, N or N+1, and names the node that stops it. It also refuses
  an app whose previous upgrade was never finalized, and, with every
  node stopped, an app whose node leases say it last ran a version
  below N-1 (a cluster stopped on 0.7 does not start on 0.9: install
  the last 0.8 release first).
- **A new app is born finalized.** The first deploy of an app that
  never ran, or the first node of an app served without a deploy,
  creates its upgrade floor at its own version. An app that already has
  a deploy, state or a registered node keeps the floor it has until
  `finalize`. A deploy never sets the floor above the lowest version
  live under the bucket prefix, and a node restarted in place on a
  newer version creates none.
- **`apart-from` and `spread` for your own class names.** Placement
  keeps a room and its pusher on different nodes and spreads a room's
  edges, for classes named `room`, `pusher` and `edge`. A class in
  `wasmkeep.toml` can now ask for the same: `apart-from = "<class>"`
  keeps its actor and that class's actor of the same name apart, and
  `spread = true` spreads its actors over the nodes. `false` turns the
  default off. A version with either key is manifest format 8: a deploy
  is refused until the app's upgrade to 0.9 is finalized, and while a
  live node is older or does not announce `apart`. Without the keys a
  version keeps the format nodes of 0.8.1 read
  ([project file](docs/project-file.md#front-and-classes),
  [ADR 0041, amendment](docs/adr/0041-placement-at-wake-up.md#amendment-2026-11-25-apart-from-and-spread-for-an-apps-own-class-names)).
- **A backup carries the app's upgrade floor, and a restore keeps it.**
  `backup create` stores the floor of an app that has one. A whole-app
  restore leaves the higher of the target's floor and the backup's,
  written before any state or deploy, so a node of an older version
  started on the restored app stops at the floor
  ([backup and restore](docs/deploy/backup-and-restore.md#the-upgrade-floor-and-the-deploys-format)).
- **`wasmkeep cluster verify`** checks that a bucket is whole. It only
  reads: no write is ever sent. Per app it checks `current`, the
  manifest and each component's digest. Per actor it checks that a
  restore plan exists from a snapshot through every segment to the
  head, that the ownership record decodes, and, in an app that records
  heads, that the recorded head is reached. It also checks alarm index
  entries, file records, node leases and the upgrade floor, and counts
  the per-actor lease markers left. `--deep` reads every history object
  and checks its checksums. `--app`, `--actor` and `--sample N` narrow
  it; `--json` is for scripts. It prints objects read, requests and
  time, and exits with 1 naming the key of each problem. What the
  bucket refused to give is listed apart and exits with 2: no verdict.
  It is not `backup verify` (a backup's own contents) nor `cluster
  diagnose` (what the bucket's API does)
  ([verifying a bucket](docs/cluster-operations.md#verifying-a-bucket)).
- **Traces** (ADR 0044): optional OTLP/HTTP export (`--otlp-endpoint`)
  of spans for requests, fronts, actor events, `actors.call`, hops
  between nodes and bucket requests. A request that crosses nodes is one
  trace: the first node decides whether it is sampled and the others
  follow it, when they have tracing on too. Run every node with the same
  tracing settings. Off by default; with it off nothing changes on the
  wire. Hops are signed as in 0.8.1
  ([monitoring](docs/monitoring.md#traces)).

### Changed

- **Commands that write are refused from a `wasmkeep` older than the
  app's upgrade floor**, and while a live node of the app is more than
  one minor version away: `deploy`, `secrets`, `app delete` (without
  `--force`) and `app format --enable`. A deploy is also refused while
  the app's floor record is unreadable. Each refusal says which
  `wasmkeep` may write: one within one minor version of every live
  node, and not older than the floor. One check now answers "does every
  live node announce this word" for every writer, the CLI included; the
  messages are unchanged.
- **Read-only commands warn about a live node outside their range and
  go on**: `cluster status` and `actor where` now print the line that
  `cluster upgrade status` prints (`actor where` on standard error).
- **A whole-app restore is checked like a deploy** (ADR 0043). Every
  version it installs goes through the deploy's gate, on the floor the
  restore leaves, before anything is written. It is refused from a
  `wasmkeep` older than the floor, and, when it has to raise the floor,
  while an older node of the app is registered and not stopped for
  sure (fence it, or forget a heartbeat from before node leases). It
  warns, naming them, when live nodes of other apps under the prefix
  are older than the floor: they cannot serve the restored app.
- **A backup run that carries a floor is backup format 2. Upgrade
  backup jobs to 0.9 before the first 0.9 backup of a finalized app.**
  A `wasmkeep` of 0.8 refuses such a run (`unknown or inconsistent
  backup format`) instead of restoring the app without its floor: for
  `backup verify` and `restore`, and for `create` and `prune` on an
  archive whose latest or kept run is one. A refused 0.8 `create`
  leaves a `runs/<id>/started` object that blocks `prune` for 24 hours;
  [backup and restore](docs/deploy/backup-and-restore.md#online-archives)
  says how to clear it. `create` says when an archive starts to need
  0.9. A run in which no app has a floor stays format 1.
- **`wasmkeep cluster forget` no longer deletes the lease of a node
  that just started under the same id**, once the app's upgrade to 0.9
  is finalized. It replaces the released lease with a mark, by a write
  that fails if the lease changed, then deletes the mark. A node that
  reads the mark writes nothing over it and waits for it to be gone. If
  the command stopped between its two steps, the node does not start
  after 60 s and says to run the command again; `cluster status` names
  such a mark, and so does `cluster verify`, as a `note:` line (`notes`
  in `--json`) that changes neither its verdict nor its exit code. A
  node whose start check was watching a released lease that is removed
  now checks its node id again and starts, where it stopped with `this
  node's lease object was deleted`. Before the finalize the command
  deletes as it did, and says so
  ([cluster](docs/cluster.md#how-it-works),
  [ADR 0043](docs/adr/0043-rolling-upgrades.md#built-the-removals-and-the-mark-of-cluster-forget)).
- **`wasmkeep_front_requests_total` no longer has `outcome="guest_error"`:
  it is `trap` or `no_response`.** `trap` is a front that trapped, or
  that did not handle a host call's error. `no_response` is one that
  ended without an answer the node could send: it returned with none,
  or answered an error, a `1xx` status or a broken hand-off. Change
  dashboards and alerts that select `guest_error`; the `reason` of the
  node's `front request failed` log lines changes the same way
  ([monitoring](docs/monitoring.md)).
- **A front that keeps failing no longer fills the node's log.** The
  WARN line of a failed front request (`front request failed`, and `no
  instance free`) is logged for the first 10 requests per reason in 60
  s; one line then says how many more were suppressed. The error on a
  line is cut at 2 KiB. `wasmkeep_front_requests_total` still counts
  every request.

### Removed

- **`wasmkeep cluster migrate` is removed** (ADR 0022), with
  `--rollback` and `--remove-old`. A cluster older than 0.4.0 upgrades
  through 0.8.x first: pin the 0.8.1 binary, migrate with it, then
  upgrade ([upgrading to 0.4.0](docs/deploy/upgrading-to-0.4.md)). A
  bucket migrated earlier keeps working: nodes and commands still read
  its commits and tombstones. If its old keys were never removed, run
  `cluster migrate --remove-old --apply` with the 0.8.1 binary while the
  cluster is still on 0.8.1, before upgrading: 0.9.0 cannot remove them.
  Nodes and commands still refuse a tenant left in the old layout, or a
  prefix a 0.8.x migration holds, and now say to use 0.8.1.
- **Nodes no longer accept what only versions before 0.6.0 sent.** A
  signed call, or a forward's proof, that names no sender is refused
  with 503. The forward proof's older form of the client address is not
  read. A hello answered 404 counts as failed and is sent again. Nodes
  of 0.8.1 send none of these, so an upgrade from 0.8.1 is not affected
  ([ADR 0038, amendment](docs/adr/0038-several-apps-per-process.md#amendment-2026-11-25-the-older-forms-are-no-longer-accepted)).

### Fixed

- **An idle compaction chain survives a slow release.** A pass stopped
  at its deadline whose release did not land within a second ended the
  chain: the release was retried in the background, but nothing queued
  the next pass, and a large actor kept part of its history until it
  next wrote and rested. The continuation now stays armed while the
  release is retried, and the retry queues it when it lands, on the
  record that release wrote. A retry that finds the record taken since, a
  lapse of the node's lease, or any acquisition of the actor on the node
  clears it. Such a pass is counted once its release ends, `continued`
  or `stopped`; the outcomes of `wasmkeep_idle_compactions_total` are
  unchanged. A release that landed with its answer lost (a try cut off
  at its one-second bound after its write went through) comes back
  superseded; the record is then read back once, and if it names nobody
  at the pass's generation, which only that release writes, the chain
  continues from it
  ([ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md), "As
  built: a release retried in the background").
- **A restore's read of a history object, and an upload's read-back,
  are bounded.** They keep no more of a body than the size its answer
  declared, and read again one that goes past it or ends short of it (a
  read-back takes a longer one for other bytes at once). A long body
  was read without a bound, and a short one was taken as the object.

### Known limits

- **Edges are not rebalanced after a rolling upgrade.** After an upgrade
  one node at a time under load, a big room's edges stay on the nodes
  upgraded first, and the latency goal after the upgrade was not met.
  Stopping every node is recommended for 0.9.0; rebalancing is planned
  for 0.10.0
  ([measured](docs/deploy/upgrading-to-0.9.md#measured)).

## 0.8.1

**0.8 settled: a security fix, the follow-ups 0.8.0 left open, and no
format change.** A `LIKE` or `GLOB` pattern full of wildcards could stop a
node of 0.7.0 or 0.8.0; that is fixed, and every cluster on those versions
should upgrade. Lease reads no longer trust an older copy of a node's
lease, a slow or failing bucket read keeps fewer requests waiting, a backup
with `--history all` completes when it races a collection, and SQLite's
memory cap is a setting. Nothing in the bucket, the `wasmkeep:actor@0.2.0`
package or the signatures between nodes changes, and actors built with
the 0.8.0 SDKs keep running (one SDK fix needs a rebuild, below). A node
also reads, at start, the upgrade floor that 0.9.0 will write. Upgrade as
for any release, every node stopped: the steps are in
[upgrading from 0.8.0 to 0.8.1](docs/deploy/upgrading-to-0.8.md#from-080-to-081).
Still a **pre-alpha pre-release**.

### Security

- **A `LIKE` or `GLOB` pattern could stop a node (0.7.0 and 0.8.0).**
  SQLite matches these patterns by recursion, one level per wildcard. A
  wildcard pattern of tens of kilobytes (`%a%a...`; the test uses 50,000
  bytes), in a statement an actor runs, overflowed the thread's stack, and
  the node's process aborted, with every app it serves. Any actor's code
  could do it, and so could a client of an app that passes client input as
  a `LIKE` or `GLOB` pattern. The other nodes take the actors over as
  after any crash. 0.8.1
  matches both without recursion, in the host, as it already did `instr`,
  `replace` and `trim`: SQLite's answers, stopped at the statement's time
  and CPU budgets. The offline connections that verify backups, exports and
  restores do the same, where a guest's index on such a pattern aborted the
  run. As a second barrier, `serve` and `dev` run on 8 MiB thread stacks.
  Upgrade to 0.8.1 ([security](docs/security.md#layers)).

### Changes

- **`LIKE` and `GLOB` no longer narrow an indexed search to a prefix.**
  This is the cost of the fix above, as for any replaced `like()`. It
  changes two cases, which now scan the table: `GLOB` on a `BINARY` column
  (write `path >= 'a/' AND path < 'a0'` for `path GLOB 'a/*'`) and `LIKE`
  on a `COLLATE NOCASE` column (write `name >= 'a' AND name < 'b'` for
  `name LIKE 'a%'`). `LIKE` on any other column never used an index.
  Check the queries of actors with large tables.
- **SQLite's memory cap is a setting.** `serve --sqlite-heap-bytes BYTES`,
  or `sqlite-heap-bytes` in a node file's `[limits]`, sets SQLite's
  process-wide heap cap: 4 GiB by default, as in 0.8.0, and at least
  64 MiB. Like the other flags a node file describes, the flag is refused
  beside `--node-file`
  ([node file](docs/reference/node-file.md)).
- **Guest objects named `_wasmkeep_` from before 0.8 are kept.** 0.8.0
  refuses a guest schema change that names the reserved prefix, but a
  database could already hold such objects. At open they are now logged
  once and left as they are, closed to the guest's schema changes; the
  actor opens and nothing is dropped or renamed. Offline verification no
  longer refuses them, only an object holding a host table's own name, so
  backups and exports of such actors verify.
- **Streamed file reads are capped and closed.** An instance holds at most
  16 streamed file reads with bytes left at once (past it, `not-allowed`;
  a stream dropped or read to its end no longer counts), and each closes
  its file or response when its event ends, where a resident actor kept
  the descriptor open. A wait for a read that the guest gives up no longer
  loses bytes. The WIT documents these caps, and `actors.call`'s header,
  size and chain limits; only its comments changed
  ([files](docs/files.md#limits)).
- **SDKs: a batch of more than 16 fetches no longer traps.** `fetch_all`
  (Rust), `FetchAll` (Go) and `fetchAll` (TypeScript) start what fits in
  the host's 16 open requests and queue the rest. When every open request
  finished while others were still queued, the helper polled an empty
  list and the actor trapped (`empty poll list`; the caller got a 500).
  It now starts the queued requests instead. The fix is in the SDKs:
  rebuild with the 0.8.1 SDK, and deploy, any actor that passes more than
  16 requests to the batch helper.
- **Lease reads never trust an older copy.** A node lease read to judge an
  actor's ownership record free is never older than a body of that lease
  the process has already read. An older one (a stale replica or a cache)
  is read again, up to three reads in all, and never frees the record;
  if all three are older, the request is answered as unavailable, to be
  retried. Counted by
  `wasmkeep_lease_reads_behind_total`, `wasmkeep_lease_reads_stale_total`
  and `wasmkeep_lease_reads_unpinned_total`. A fence `cluster fence`
  created over a deleted node lease counts as newer than every body of
  that lease dated less than twice the allowed clock skew (2 s) after it,
  and a node starting over one writes its first body no earlier than
  that, saying so in its log. `cluster fence` dates by the bucket's time
  any created fence it leaves behind, also one it found already there,
  and warns when this machine's clock is ahead of the bucket's. A read
  that finds a node lease absent restarts the window after which an older
  body replaces the newest held. Under stale reads, a node of 0.8.0 that
  starts right as such a fence lands may still have the actor it holds
  taken by a node of 0.8.1
  ([what remains](docs/adr/0020-one-lease-per-node.md#nodes-of-080-beside-this-version)).
  No format changes
  ([ADR 0020](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-24-lease-reads-and-the-upgrade-floor)).
- **A node reads the app's upgrade floor at start.** The record,
  `formats/<tenant>/<app>/floor`, will be written from 0.9.0 by `cluster
  upgrade finalize`; nothing writes it yet, and a node starts as before
  without it. A node reads it before its first lease write and again after
  it: a floor above its minor version, or an unreadable one, stops the
  start with a message that says so, and a read with no answer is retried.
  So a 0.8.1 binary started into an app finalized at 0.9 stops instead of
  serving
  ([ADR 0020](docs/adr/0020-one-lease-per-node.md#the-upgrade-floor-record),
  [troubleshooting](docs/troubleshooting.md)).
- **Cluster availability after a slow bucket.** A request kept for a dead
  node's actors is no longer kept for a peer that only could not be read,
  or for a body older than one already read. A round has at most 32
  heartbeat reads in flight, so a hung read delays no other node's. A
  node whose object is gone leaves the live senders at once and is
  forgotten a minute later. An app joining a process reads the known nodes
  by key instead of waiting for a slow listing; over TLS, a joining node
  is read by the name on its certificate, so it no longer waits for a
  listing either; and the start hellos are not spent before a live peer of
  the app is found. No lease rule or format changes
  ([ADR 0020](docs/adr/0020-one-lease-per-node.md#amendment-of-2026-11-24-availability)).
- **Calls between nodes: one signature check per request.** A node call's
  signature (`x-wasmkeep-internal`) is checked once on arrival, by the
  runtime that serves the request, and every later check of that request
  reads the result (a hop refused there stays refused). One code path
  signs every hop. What is signed and sent is unchanged byte for byte
  (pinned by tests), so 0.8.0 and 0.8.1 nodes verify each other.
  `wasmkeep_signatures_bad_total` counts a bad signature once per request:
  on the cluster port now too, and, when plain HTTP between nodes is
  accepted, junk in that header on the public port; expect it to count
  differently on a dashboard. A request to a front path carrying the
  header is now judged on arrival like any other: in refuse mode a valid
  signature there is spent on the public port (never honoured on the
  cluster port), and in accept mode a bad one is counted and logged
  ([monitoring](docs/monitoring.md)).
- **Backups: `backup create --history all` completes when it races a
  collection.** A continuous run that raced a history collection or an
  idle pass failed as partial, and the next run completed. Now an actor is
  listed again after a read misses. A key gone from below a retained
  snapshot and its segment, and older than the retention window, is
  recorded under the actor's new `collected` list and is no longer a gap;
  a key still listed whose read missed is read again, up to 8 attempts;
  any other key gone is a gap, as before. Give the window the cluster
  runs with as `--history-retention-secs` (default 3600, as on `serve`).
  Nothing else in the archive changes, and 0.8.0 reads an archive with the
  new list. New simulations cover a backup reader racing idle passes and
  an acquirer proving the recorded head after a pass
  ([backup and restore](docs/deploy/backup-and-restore.md),
  [ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md#as-built-the-backup-retry-and-the-last-simulations-081)).
- **Idle compaction finishes large histories.** An idle pass stopped at
  its 5 s deadline is now continued by further passes, 5 s apart, until
  the actor's history is compact (an actor with thousands of objects
  used to lose one batch of 100 and keep the rest until it next wrote,
  and the pass counted `done`). `wasmkeep_idle_compactions_total{outcome}`
  gains `continued` and `stopped`, and `done` now means nothing old
  enough was left. Each pass raises the record's generation, so on a
  version 2 app an actor compacted over several passes is refused by
  `--require-owner-match` until it next writes, as after two wakes that
  only read. A chain also ends (`stopped`) when a pass's release does not
  land within a second: the release is retried in the background, but the
  continuation is not queued again, and what is left stays until the
  actor next writes and rests for a window
  ([ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md), "As
  built: continuing a stopped pass").
- **`lost_lease` is counted.** A batched write dropped because another
  writer replaced the node's lease (a fence, a twin), or by the stop that
  follows, now counts as `lost_lease` in
  `wasmkeep_plain_events_dropped_total`, where it counted as `lapse` or
  `stop`; the label set is unchanged. An actor that traps on its full
  resource table logs a line of its own, as the front does
  ([ADR 0034](docs/adr/0034-batched-plain-writes.md)).
- **Hardening of the documented deployments.** The single-node guide's
  systemd unit drops every capability, filters system calls to
  `@system-service`, limits address families and writes only the data and
  cache directories: add the new lines to an existing unit
  ([single node](docs/deploy/single-node.md)). The compose demo's bucket
  key and Grafana password come from `WASMKEEP_DEMO_*` variables (a `.env`
  file), and their public defaults are marked insecure.
- **Releases** (for whoever cuts them). A release tag must be a signed tag
  GitHub verifies. The mixed-version check, three nodes moved one at a
  time from the previous release to this one and back, is a gate before a
  patch tag: it takes the old version as a parameter (0.8.0 by default),
  and its checks and the move back count in its exit status
  ([releasing](docs/releasing.md#the-mixed-version-check)).

## 0.8.0

**A big room that needs no hand placement, idle histories compacted, and
a hardened node.** A room and its pusher wake on different nodes by
default, and a big room's edges wake spread over the nodes, so the
operator no longer moves the pusher by hand. An actor that stops writing
has its history compacted to a snapshot and the write at its head, a
retention window after it rests, so the change feed's listing stops
growing with it. A quiet room's first publish after a full hibernation is
pushed instead of fetched by every client. An internal audit of the guest
boundary, the cluster's signatures, uploads and local files led to
tighter limits and stricter checks, several of which you must act on when
you upgrade (below). Still a **pre-alpha pre-release**.

**Big rooms with default placement.** On three 4-vCPU nodes and a real
bucket, with default placement and no `actor move`, 4,500 clients at 10
messages/s got delivery p99 under 1 s (894-978 ms across the generators),
every message acknowledged and none lost or repeated, and the layout
(the room and its pusher apart, edges on all three nodes) was kept
through a rolling restart of the nodes. 6,000 clients missed narrowly
(p99 0.99-1.04 s)
([measured](docs/benchmarks.md#a-big-room-on-three-nodes-080),
[results](bench/results/2026-11-23-28f83b9-room-group-ovh-bhs-3vps-r08-default-placement.json)).
The margin at 4,500 is smaller than with 0.7.0's hand layout (see the
known limitations).

### Act on these when you upgrade

These change what a node accepts or does at start, or what an actor or a
client sees. The steps are in
[upgrading to 0.8.0](docs/deploy/upgrading-to-0.8.md).

- **`--env` files must be private.** On Unix, `--env` and `--front-env`
  files, and `wasmkeep dev`'s `.env.local`, are refused at start if other
  users can open them, if their group can write them, or if their group can
  read them while the server's user owns them (before, a world-readable file
  only logged a warning). Use `chmod 600 FILE` for a file the service owns,
  or `chown root:wasmkeep FILE && chmod 640 FILE`. `--config` files are not
  affected.
- **Guest output is logged in a new format.** What guests print is the last
  field of its line, `line="..."`, quoted, after a fixed `guest output`
  message (before, it was the event message). Update log filters that match
  it. Escapes follow logfmt and now cover format characters and line
  separators; actor names, event errors and traps are quoted the same way.
  The 4 KB limit applies after escaping, and output is limited to 1,000
  lines a second per app and 5,000 per process, beyond each instance's
  `--guest-log-rate`.
- **`actors.call` carries less.** At most 96 headers and 62 KiB of path and
  headers (was 256 headers and 64 KiB), and a call chain of at most 16
  actors; past them a call fails (`too-large`, `failed`). Check actors that
  forward many headers or call deeply.
- **A request head over 64 KiB or 100 header fields gets `431`.** Node
  headers are not counted; both ports leave 24 KiB and 32 fields for them.
  Check a proxy that adds large cookies or many headers.
- **The metrics listener checks `Host`.** It answers `421` unless the host is
  an IP address, `localhost` or a name under it, a name given with the new
  `--metrics-host` (`[listen] metrics-hosts`), or, when not bound to
  loopback, a single-label name. A scraper that names a node by a dotted
  host name needs `--metrics-host`. A stalled scraper is let go after 10 s.
- **A stalled client's socket is closed.** A response write that waits 60 s
  with no byte taken by the client closes the connection; a WebSocket closed
  this way ends with `1006`. Kept-alive connections and idle WebSockets are
  not affected. Clients that stop reading must reconnect.
- **The component cache directory is checked.** `--cache-dir` loads an
  artefact only if the directory and the file belong to the server's user,
  are not group- or world-writable, and are not reached through a symlink;
  otherwise the component is compiled again and the command that fixes the
  directory is logged at start. New cache directories are created 0700 and
  artefacts 0600; existing artefacts others can read are made 0600 when
  loaded. Run `chmod 700` on the cache and data directories of an existing
  install.
- **Data directories are owner-only.** `serve` and `dev` create a missing
  data directory 0700 and warn when an existing one is readable by others;
  CLI scratch directories that hold actor data (backup, restore, actor read
  and sql, inspect, the feed) are created 0700. The single-node guide sets
  `UMask=0077`.
- **Changing the secrets key has a second step.** After a key change,
  `wasmkeep secrets rotate-key --finish` deletes the sealed objects another
  key sealed (keeping the one before `current` for 30 s after it moved, and
  objects above `current` for the one-hour retention window), and fails
  while any are left. Changing the key does not change the values: rotate
  values the old key could open at their source.
- **File uploads are budgeted.** Files being written by streamed writes and
  upload links are spooled within 1 GiB per app (at least one file of
  `--max-blob-bytes`, at most half the process's) and 4 GiB per process (at
  least two such files). An upload link holds its whole size before it reads
  its body and answers `503` past a budget; a streamed write fails with
  `unavailable`. An upload body that sends nothing for 60 s, or averages
  under 16 KiB/s after its first 30 s, is aborted with `408`; the same link
  sent again while its first body is arriving answers `409`. An instance has
  at most 16 streamed writes open, and one left open goes when its event
  ends. Clients must retry `503`, and uploaders must keep a steady rate.
- **Tighter SQLite limits.** A statement may compile to at most 2,000,000
  instructions (`quota-exceeded` past it), SQLite's heap is capped at 4 GiB
  per process (temporary data included, as it now stays in memory), and
  `instr`, `replace` and `trim` stop at the statement's budgets. Guest schema
  changes may not name the reserved `_wasmkeep_` prefix. Check actors with
  very large sorts or temporary data.
- **Rebuild StarlingMonkey actors.** A guest now holds at most 4,096 host
  resources (handles) at once; past that its event fails and the actor's
  instance is replaced. The TypeScript SDK now releases each request's handles
  once it is answered, and the TypeScript, Go, C, Zig and MoonBit SDKs release
  a broken stream's error. A StarlingMonkey actor built with an earlier SDK
  leaks handles and fails one request about every 2,000: rebuild it with
  this version's SDK and deploy it.
- **Manual releases are restricted.** The release workflow run by hand starts
  only on a `vX.Y.Z` tag or on `main`; any other ref is refused. Tag pushes
  and pull requests are unchanged. This concerns whoever cuts releases, not
  operators of a node.

### What is new

**A snapshot at the head when an actor hibernates.** In a cluster, an
actor that leaves memory because it was idle or evicted first uploads a
snapshot at its last write, if its node wrote that write and at least 8
writes were made since the last snapshot (one is enough for a database
of 256 KiB or less, and never above 64 MiB). Its next restore reads one
object, and the node then collects the history below it, as after a
periodic snapshot, within the retention window. It is one short attempt
that never fails anything, counted in
`wasmkeep_idle_snapshots_total{outcome}`: the first step of compacting an
idle actor's history (ADR 0042). `serve --no-idle-compaction`, or
`[process] idle-compaction = false` in a node file, turns it off.

**An idle actor's history is compacted a retention window after it
rests.** The node that released an actor after a write takes its record
again one retention window later, only if nothing changed it since, and
deletes what the window kept below the snapshot at the head, without
running or restoring the actor. An actor at rest then holds two objects,
and the change feed still sees it unchanged. A wake, a move, an expiry, a
drain, a deleted, restoring or recreated app, or a class with
`expire-after-idle` makes the pass compact nothing. Counted in
`wasmkeep_idle_compactions_total{outcome}`; the same switch turns it off.

**A room and its pusher wake on different nodes, by default.** In a
version with classes named `room` and `pusher` (the broadcast SDKs'
default names), a wake-up of `pusher/<name>`, which nobody holds, on the
node that holds `room/<name>` goes to another node, and the other way
round. This applies to a request, a call, an alarm and a drain's
hand-over. Nothing to configure, and nothing changes in the bucket.
`--no-placement` turns it off with the load rule.

With one node alive, or every other node draining, both wake where they
land: a wake-up is never refused. A wake-up sent apart that the peer did
not run (a `503` before the actor) runs here.

It moves nothing running, so a pair that lands together stays together
until one hibernates or is moved. With two nodes, a rolling restart
always leaves them together. Moving the pusher by hand is now the
fallback
([designing for hot actors](docs/designing-for-hot-actors.md#place-a-large-rooms-pusher-on-another-node),
[ADR 0041, amendment](docs/adr/0041-placement-at-wake-up.md#amendment-2026-11-22-keeping-a-room-and-its-pusher-apart)).

New metric `wasmkeep_placement_apart_total{outcome}`. A placed wake-up
refused by a node holding the actor's companion counts as
`outcome="apart"` in `wasmkeep_placements_received_total`, and does not
back that node off. An event sent on by a drain that the actor itself
answers with a `5xx`, or that traps, no longer marks the peer suspect.

Upgrading: nothing to deploy. Nodes of 0.7.0 keep what they wake and
acquire what is sent to them.

**A big room's edges wake spread over the nodes, by default.** In a
version with classes named `room`, `pusher` and `edge`, an edge nobody
holds, woken by a call or an alarm, wakes on the rendezvous choice for
its address over the live nodes (the waking node included) instead of
beside the pusher that calls it: one hop at most, never refused, and
with one node alive it wakes where it is called. A running edge never
moves for it, so clients reconnect no more than before. A drain releases
its node's edges, and each wakes where its first event takes it: a
reconnecting client's socket where that client landed, the pusher's next
push on its spread choice. A node that receives an event from another
node and finds another owner by a hint under a second old reads the
record again before answering "ownership is changing", and that answer
now names the owner it read (`x-wasmkeep-owner-seen`) so its sender does
not suspect it. `--no-placement` turns the spread off
([ADR 0040, section 14](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#14-edges-spread-over-the-nodes-amended-2026-11-22)).
New metric `wasmkeep_placement_spread_total{outcome}`. Nothing to
deploy or configure.

**A quiet room's first publish after a full hibernation is pushed, not
fetched by every client.** A pusher that woke with no positions pushed a
header alone, every woken edge told its sockets the new head with a
`ready`, and every client of the room fetched that one message over HTTP
at once. The pusher now keeps where every child stood when it last went
idle with all of them at the head (a plain write to its own SQLite, at
most one per burst, deleted while busy), and a cold start pulls from
there: the edges' sockets get the message in an `m` frame and no client
fetches. A position the room refuses, or none kept, gives the header
alone, as before
([ADR 0040, section 13](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#13-the-pusher-amended-2026-11-20)).
In both SDKs' edges
([section 5](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#5-the-edge)),
a client that joined a woken edge before its first push no longer gets a
`behind` after its `ready` with `n: null`, so it fetches history once,
not twice; and a head stored by `init`, `range` or `drain` before the
first push no longer places the sockets the edge kept at that head
without telling them: the first push places and announces them as it
does on a headless edge. Shared vectors (`wake-vectors.txt`) cover these
cases, `recover` as the first push and a socket gone when told. A wake of
an edge holding 500 sockets stays under the 50 ms CPU budget in Rust and
QuickJS (`wake_500_*`, StarlingMonkey in `--full`).

Upgrading: nothing changes on the wire, for clients, edges or the
room's `pull`; deploy the classes together as usual. A 0.7 pusher keeps
no position, so its first round stays header-only.

### Security and hardening

- **Wasm and wasi-http field limits.** A `wasi:http` `fields` a guest builds
  is at most 64 KiB. An outbound response fails past 64 KiB of head or of
  trailers (trailers were held to 16 KiB before). Writes to an outgoing body
  are at most 32 KiB at a time, so an unsent body holds at most 64 KiB in
  the host.
- **A tighter SQL sandbox for actor databases.** Host statements no longer
  run guest triggers or foreign key cascades, and have the statement
  deadline. The authorizer refuses actions it does not name, and the
  write-ahead log cap is also checked while a statement runs
  ([security](docs/security.md)).
- **Cluster signatures.** Signed calls arriving on the public port (refuse
  mode) are recorded apart from the cluster port's records, so they can no
  longer get the cluster port's calls, takes or alarm hand-offs refused; once
  that record is full, new ones are dropped and counted
  (`wasmkeep_signatures_public_dropped_total`). A node refuses signed calls
  dated before it started plus the allowed clock skew, so a call accepted
  before a restart cannot be accepted again; such calls, and calls past a full
  signature record, are answered `503` so the sender signs them again
  (`wasmkeep_signatures_before_start_total`). Call nonces no longer derive
  from the instance published in heartbeats.
- **Local files and links.** The history export creates its database 0600 at
  open, and presigned-link probe errors no longer include the signed URL.
  Without a bucket, the node-link key file is written
  whole and linked into place, so two starts on one data directory agree on
  one key, and a key file that is not 32 bytes is always refused.
- **Config `Debug` output** shows names only, never values.
- **Build and release supply chain.** Build scripts and workflows check the
  SHA-256 of what they download (rustup-init, the WASI adapter, TinyGo, LDC),
  install Python tools from hash-locked requirements, and pin Dockerfile
  syntax by digest. `cargo deny` also runs on every example's lockfile. The
  release's `sign` job attests build provenance for everything `SHA256SUMS`
  lists ([releasing](docs/releasing.md)).

### Fixed

- **A node no longer drops an app when it cannot read its local markers.** A
  local read error (too many open files under socket load, an I/O or
  permission error) was taken as a deleted app: the node stopped it, closed
  its sockets, stopped its actors without flushing and removed its local
  files; at start the same error removed the app's local files. Now only a
  missing file or other bytes count as a mismatch: any other error is retried
  while serving, and fails the start without removing anything. A node that
  keeps failing to read them is not ready until a check reads them again.
- **A rollback racing `wasmkeep app delete` is refused**, as a deploy already
  was, instead of reporting success for a deleted app. A rollback that cannot
  check for a delete made meanwhile says it switched `current` (to which
  version) and not to roll back again, and an assets deploy whose marker
  renewal fails says whether `current` was switched.
- **A blocked checkpoint no longer drops captured changes.** When the
  checkpoint after a capture could not run (a reader still on the write-ahead
  log), the changes already captured were lost and the event failed. They are
  now returned, later checkpoints do not wait for the reader at every event,
  and capture carries on across the log's restart.
- **A runtime restarted in place no longer stops itself** as a twin of its own
  predecessor.
- **A node restarted as a new process no longer stops itself** when its view,
  after its first write, shows the node lease that write replaced (its
  stopped predecessor's): kept by a sibling app's listing in a process serving
  several apps, or read from a bucket replica behind. That copy, or an earlier
  body of the same instance, is not a twin; any other instance, or a later body
  of that one, still stops the node.
- **A restart no longer leaves "bad, expired or misaddressed signature"
  warnings on its peers** when processes serve several apps: a node says hello
  to the peers of its own app only. Such refusals are now counted,
  `wasmkeep_signatures_bad_total`.
- CI: CodeQL also runs on push to `main`, and a speed-sensitive StarlingMonkey
  test moves to the full suite.

### Known limitations

- **Two nodes always co-locate the room and the pusher after a rolling
  restart.** Moving the pusher by hand is still the fallback
  ([designing for hot actors](docs/designing-for-hot-actors.md#place-a-large-rooms-pusher-on-another-node)).
- **The idle pass's queue is lost on restart.** Actors that rested within
  the last retention window before a restart keep their leftover history
  until they next write and rest.
- **A `--history all` backup that races an idle pass is refused once.**
  Run it again.
- **The margin at 4,500 clients is smaller than 0.7.0's hand layout.**
  Delivery p99 was 894-978 ms, against 644-763 ms with the pusher placed by
  hand, because the room's node now also runs about a third of the edges.
  6,000 clients is still the edge, just over the 1 s target.
- **Delivery is disturbed while nodes restart.** In the 4,500-client
  rolling-restart run, delivery p99 rose to 18.8-33.5 s during the
  restarts and 271 publishes failed; no client saw a gap or a repeat, and
  all 4,500 were back before the leave.
- **Not measured:** a killed node, and the apart and spread rules on two
  nodes.

## 0.7.0

**Big rooms, a cluster that keeps its peers on a slow bucket, and the
metrics to see why.** A room's delivery moves to a fifth class, the
pusher, so publishes and history no longer wait on delivery rounds; a
woken edge delivers to the sockets it kept, a pusher round is bounded in
work, and the room renders the browser's history page itself. A slow
bucket no longer makes nodes distrust healthy peers. New metrics show
where an actor's time goes, what an event and a front request cost, and
how long segment uploads and bucket requests take; the CLI gains
`wasmkeep actor where`, and `cluster forget` removes released node
leases. Change-feed listing runs in parallel, a restore waits on the
bucket's clock instead of two fixed periods, and a node returns unused
allocator pages once activity drops. Still a **pre-alpha pre-release**.

**Big rooms are no longer a preview.** In 0.6.0 they were, with no
supported client count: the room's publish path held delivery back. 0.7.0
takes delivery off that path, to the pusher. On three 4-vCPU nodes, 4,500
clients at 10 messages/s got delivery p99 under 1 s, with no message lost
or repeated, the room and its pusher on different nodes; 6,000 is the
measured edge, where p99 passed 1 s
([measured](bench/results/2026-11-22-43119bd-room-group-ovh-bhs-3vps-r07-room-apart.json)). Keeping them apart is the operator's for now (below).

What changes in behaviour: inside `on-alarm`, `get-alarm` returns none
until the handler sets or clears the alarm, and whatever it sets stands,
even the delivered time; `wasmkeep_event_duration_seconds` gains a `kind`
label; `serve` trims idle allocator memory by default and caps glibc's
arenas. The package stays `wasmkeep:actor@0.2.0`.

Upgrade the binary on every node together. A room deployed with 0.6.0
needs its five classes deployed together with the front, the pusher
batched; see [upgrading to 0.7.0](docs/deploy/upgrading-to-0.7.md).

Known limitations:

- **A large room's delivery tail depends on segment-upload latency from
  the room's node.** Uploads slower than `--max-unsent-age` hold the room
  and its pusher at the event-start rule, and delivery waits with them.
  `wasmkeep_segment_upload_seconds` shows it.
- **Placement does not keep a room and its pusher apart.** For a large
  room, keep them on different nodes with `wasmkeep actor move`, and
  check with `wasmkeep actor where`
  ([how](docs/designing-for-hot-actors.md#place-a-large-rooms-pusher-on-another-node)).
  A move does not pin: once idle, the pusher's next event may place it
  anywhere, so check again after a restart or a deploy.
- **With the default placement the tail is longer.** Where the room and
  its pusher share a node, delivery waits on that node's uploads for
  both; the figures above are with them apart.
- **At high client counts the pusher becomes the busiest actor**: it
  runs every delivery round of the room's group.
- **Released node leases accumulate on a reused prefix** until removed
  with `wasmkeep cluster forget <node>`.
- **`cluster forget` has no conditional delete.** A store's DELETE takes
  no condition, so the command reads the lease twice and deletes it only
  if it did not change; a process starting under that id whose first
  write lands between the second read and the delete loses its lease,
  exits and is restarted by its service manager: availability only,
  nothing is taken from another node ([cluster](docs/cluster.md)).

- **Segment upload metrics** tell a slow bucket from a slow node:
  `wasmkeep_segment_upload_seconds` (first PUT to acknowledgement),
  `wasmkeep_segment_upload_retries_total` and
  `wasmkeep_segment_upload_failures_total`, next to the existing
  `wasmkeep_segment_bytes` and the event-start rule's wait. No actor
  labels. Two more tell the two apart across a node:
  `wasmkeep_bucket_request_seconds{operation,status}` times every bucket
  request, and `wasmkeep_runtime_schedule_lag_seconds` records how late the
  async runtime wakes a task that sleeps 100 ms.
- **`wasmkeep actor where`: which node an actor runs on.** It reads the
  ownership record of each actor it names and the heartbeats, and prints
  the owning node, whether that node is live and since when it has owned
  the actor (`not placed` for an idle actor with no owner), in columns or
  with `--json`. Read-only: nothing is written, claimed or woken.
- **Docs: where to place a big room's pusher.** For a large room, keep
  the room actor and its pusher on different nodes: together they delivered
  worse under heavy load, with a long tail of segment uploads on their node.
  [Designing for hot actors](docs/designing-for-hot-actors.md#place-a-large-rooms-pusher-on-another-node)
  gives the `actor move` command, says a move does not pin, and lists what
  to watch; placement does not yet keep them apart.

- **A slow bucket no longer makes nodes distrust healthy peers** (ADR 0020
  and ADR 0011, amendments of 2026-11-20). A node read its peers'
  heartbeats one after the other, with no time limit, and read
  `control/changed` after them in the same loop: on a slow bucket the
  newer heartbeats came too late, the trust in a peer ran out although it
  kept writing, and forwarding, calls and sockets to it failed with "the
  heartbeat naming it expired". Now the reads go out at once, each within
  a read attempt (2.67 s at the defaults); a read that fails or times out
  keeps that peer as last read, trusted until its own horizon and no
  longer, without dropping any pooled connection; a peer whose trust would
  end before the next round lands is read again early; and the intents
  are read on a task of their own. A heartbeat is judged by when it was
  written, as before; one dated ahead of the node's clock now counts from
  when the node first read it, so a dead peer whose clock ran fast is no
  longer trusted for that much longer. The 10 s horizon is unchanged. New
  metrics: `wasmkeep_heartbeat_read_milliseconds`,
  `wasmkeep_node_lease_write_milliseconds`,
  `wasmkeep_heartbeat_age_milliseconds`,
  `wasmkeep_heartbeat_read_failures_total` and
  `wasmkeep_heartbeat_early_reads_total`.
- **Listing `nodes/` no longer holds up the heartbeat reads** (ADR 0020,
  amendment of 2026-11-20). A node listed `nodes/` inline every ten
  periods, and after a failed listing every period, so a slow LIST
  stalled its reads. Listing now runs on a task of its own, for
  discovery only, with a longer limit and a backoff; every period reads
  the known nodes by key. Nodes whose lease is `released` or `fenced` are
  read only when listing, not every period: a prefix holding many leases
  left by earlier clusters costs nothing per period any more. A node that
  says hello, or sends a signed hop, before it was listed is read by key
  at once, so a join does not wait for a slow LIST (over TLS it still
  waits for the listing its refused handshake asks for).
- **`wasmkeep cluster forget` removes a released node lease** that no
  ownership record names and that is older than 25 s. It still refuses
  a live or fenced node lease, and a released one a record still names.
- **An edge woken from hibernation delivers its first push to the sockets
  it kept, and answers every ping** (ADR 0040, sections 5 and 6). The edge
  used to place those sockets at the push's `head` before applying it, so
  the messages of that push never reached them and nothing told them so:
  in a quiet room a client stayed stale until the next publish, and a
  ping got no `pong` until a push came. Both SDKs' edges now place them at
  `first - 1`, so the push's messages go out in frames that carry their
  own position, one frame per socket. A header-only first push, which has
  nothing to send, instead sends each a `ready` with the push's base,
  `{"t":"ready","e":E,"b":B,"n":first - 1}`; a `ping` before any push gets
  `{"t":"pong","e":0,"n":null}`. `RoomClient` fetches history after such a
  `ready` only when its position is past the client's own, applying `b`
  as for a frame of the next epoch, and takes a `pong` with no head as a
  keepalive; neither changes its state from `ready`. An older client
  fetches whenever the announced `e` or `n` differs from its own, which
  after a header-only wake (the room bumps the epoch when it wakes) is one
  request each. It also rejects a headless `pong` (`onError`) and
  reconnects: in a quiet room, whose edge hibernates between pings, about
  every 45 s, where it reconnected about every 55 s before (no `pong`).
  Shared Rust/TypeScript vectors (`wake-vectors.txt`) cover the wake.

- The QuickJS distinct-positions room budget test runs in `check.sh --full`
  again rather than in CI: its fuel is bounded, but its real 50 ms CPU budget
  still trapped once on a slow CI runner. The big-room fuel tests get the
  big-room group's four-minute limit.

- **`describeError` is exported from `@wasmkeep/sdk/front`**, and the big-room
  example's front logs with it: a WIT error now logs its payload instead of
  `Error: [object Object] (see error.payload)`.

- **A pusher round is bounded in work, not only in bytes.** A round over
  many children lagging at distinct positions read and pushed about 1,000
  rows (the 1 MiB budget at 1 KiB a row), which took about 455 M fuel on
  QuickJS and StarlingMonkey, close to the 500 M the 50 ms budget is
  calibrated for, and could trap at the CPU budget. A round now also
  counts its work, in counts a guest can keep where it cannot read its
  fuel: 8 a pull, 3 a request to a child, 1 a row read and 1 a row encoded
  into a push, at most 640 (`ROUND_WORK`, in both SDKs). Through relays a
  row counts once per slice, since the relays' packs are the only
  encoding: the round no longer encodes each child's push there. A pull
  is sized for the children at its position, so one child reads at most
  314 rows and 127 relayed edges at one position each get 125 rows a
  round (before, one or two of them got 314). The children the rest would
  need keep their positions for the next round 20 ms later, which starts
  at the first of them, so delivery stays in order and every child takes
  its turn. Children already at the head the round read are left for the
  next round without setting an alarm, so a group at its head still goes
  idle, unless one's last answer asked for a retry (lagging sockets),
  which it keeps; they keep their last socket count. On QuickJS the
  pusher's alarms now take at most about 215 M fuel: the
  distinct-positions test asserts them at 250 M and runs in every run and
  CI again, with two new tests of one position fanned out to 127 and 256
  edges. Its StarlingMonkey variant stays ignored: its rounds take about
  160 M, but the first alarm after the restart still takes about 430 M.
  At 256 edges the requests alone fill a round: a slice moves one row a
  round, to 210 of them. See ADR 0040, section 13.
- **Wasmtime 50.0.3**, which fixes RUSTSEC-2026-0587: a WASI filesystem
  sandbox escape on Windows through a drive-prefixed path. WasmKeep ships
  no Windows build; the patch release of the pinned version is taken anyway.
- **The CPU budget no longer charges a guest for other threads' time.**
  A short stretch of guest code between two host calls was timed with the
  wall clock, capped at two epoch ticks (2 ms). An event that makes many
  host calls, such as a batch of fetches, runs as many such stretches, and
  on an oversubscribed core each one the OS preempted was charged up to
  2 ms of other threads' time: an event that used a few milliseconds of
  CPU could be charged past its budget and answer 500 as a CPU-budget
  trap. Once one of an event's wall-clock stretches runs longer than a
  quarter of a tick, the rest of the event is now measured with the
  thread CPU clock. Later stretches of at most 50 µs use their wall
  time instead, saving the ending CPU-clock syscall while conservatively
  charging the guest. Every later stretch still reads CPU time at its
  start, so a long, preempted stretch is charged its actual CPU time;
  the meter stays switched until the event resets. An unloaded event
  with short stretches still reads only the wall clock. A guest that burns
  CPU still traps at its budget, and a
  tight loop is still interrupted at the next epoch tick.

- **The room renders the browser's history page.** A front answering
  `GET /history` decoded the room's binary page into objects and encoded
  it again in the guest, so a full page cost the front most of its CPU
  budget, or more: on a full window, a page of 256 messages of 200 B took
  245 M fuel on QuickJS and one of 61 messages of 4 KiB 937 M (500 M is
  what the 50 ms budget is calibrated for), and the request answered 500.
  The room has a new operation, `history-json`: the same page, rendered
  as the browser's JSON by one SQLite statement, byte for byte what
  `JSON.stringify(broadcast.historyJSON(history))` made (shared vectors
  and the unicode tests check every escape). Its pages hold at most 256
  messages and 64 KiB of bodies, at least one message, `more` when cut.
  A TypeScript front returns `room.historyJSON(after, limit)` unread
  (Rust: `Client::history_json`); its fuel per page no longer grows with
  the page: 1.1 M on QuickJS and 4.9 M on StarlingMonkey
  ([raw measurements](bench/results/2026-11-20-2e614d8-front-history-fuel.csv)).
  Against a room
  of an earlier release the TypeScript client converts the binary page
  as before. The binary `history` is unchanged. The example front
  accepts `limit` (clamped to 1..256). See ADR 0040, section 3.
- **The browser client keeps its socket on a 5xx history answer.**
  `RoomClient` threw on any history answer but a 429 or 503, which closed
  the socket; the client rejoined behind, asked for the same page, met
  the same 500, and since `ready` reset its reconnect attempts after
  10 s it did so at the fastest rate, forever. Now any 5xx is retried
  like a 503, the socket kept, after `Retry-After` plus full jitter; a
  5xx other than 503 also halves the page (`limit`, doubled back after
  each answer). Only a 4xx is an error. The 30 s deadline covers each request, not the
  waits between them. The attempt counter returns to 0 only once the
  connection has stayed ready for 10 s after its history caught up. See
  ADR 0040, section 6.
- **Deploy the pusher with batched writes.** Its per-round write is its
  alarm, and a strict pusher replicated every alarm move, and its alarm
  index entry, before its next round: a busy pusher spent most of its
  time there. Everything it must keep across a crash (its scale state,
  operation row and migration step) is committed with `exec-durable`,
  which waits for the upload in a batched class too, and child positions
  are never stored. The ts-big-room example and the room benchmark smoke
  now serve it batched; `room_cluster` crashes a batched pusher with its
  alarm moves unacknowledged and a scale operation under way. See
  ADR 0040, section 13.

  **Upgrading:** deploy the pusher class batched:
  `wasmkeep deploy --writes pusher=batched` (part of the version), or
  `writes = "batched"` under `[classes.pusher]` in `wasmkeep.toml`, or
  `serve --writes pusher=batched`. Deploy the front and the room
  together for `history-json`. A new TypeScript front against an older
  room still works, at the old cost; a Rust front's
  `Client::history_json` has no such fallback (an older room answers
  400), so a Rust front that uses it must be deployed with its room.

- **`on-alarm` keeps the alarm it sets, even for the delivered time.**
  After a successful `on-alarm` the host cleared an alarm still at the
  time it had delivered, so a handler that re-armed for exactly that time
  (a punctual "continue now") lost its alarm and stalled. Now whatever the
  handler sets or clears is its new alarm; only an alarm it left alone is
  cleared. Inside `on-alarm`, `get-alarm` now returns none until the
  handler sets or clears the alarm, then what it set; it used to return
  the alarm being delivered. A guest that saved `get-alarm` there and put
  it back now restores "no alarm" instead of the delivered time. A
  `set-alarm` rolled back with its transaction still counts for nothing.
  The broadcast SDKs keep their 1 ms re-arm and do not read `get-alarm`
  in `on-alarm`, since a component may still run on an older host. See
  ADR 0009, amendment of 2026-11-20, and the `alarms` and `on-alarm` docs
  in the WIT.
- **StarlingMonkey big-room OOM on one core fixed by the room/pusher
  split.** Both full-window variants now run in ordinary CI, retaining
  their fuel ceilings and the serialized `big-room` group, after five
  passes each on one core beside a CPU burner at the default 50 ms event
  budget and 128 MiB memory limit. Both distinct-positions variants remain
  `--full`-only: QuickJS passed the contention runs but hit a CPU-budget
  trap in the four-thread affected suite; StarlingMonkey timed out in its
  first contention run. The two TypeScript `room_edge` fanout tests also
  remain `--full`-only because their in-test Node build is load-sensitive.
- **Periodic snapshots of batched classes leave the mailbox.** A batched
  hold took its periodic snapshot inside the mailbox gap after an event:
  a flush to the barrier, the copy, then the upload, with every event
  queued behind two bucket round trips (and the upload's whole attempt,
  up to 10 s, on a slow bucket). Now the database is copied at the first
  gap with nothing in flight, at the acknowledged head, leaving later
  commits in the WAL (no flush), and the encoding, upload and collection
  run on a task of their own. A restore still sees either the previous
  snapshot and every segment after it, or the new one; collection waits
  for the new one to be acknowledged; barriers, resets and deletes wait
  for an upload under way, including one a hold given up on the same
  node left behind. Strict classes are unchanged. The mailbox's
  host work for it is `wasmkeep_mailbox_host_work_seconds{work="snapshot_copy"}`,
  the copy alone (it was `snapshot_in_gap`, the whole snapshot, earlier
  in this release). See ADR 0034, section 7, and
  [monitoring](docs/monitoring.md).
- **Front request work.** `wasmkeep_front_cpu_seconds{tenant,app}` and
  `wasmkeep_front_fuel{tenant,app}` report the guest CPU time each front
  request was charged against `--front-cpu-budget-ms`, and its Wasmtime
  fuel, from instantiation to the instance's end, trapped requests
  included. Equal fuel with more CPU time on one node points at the machine;
  more fuel, at bigger requests. Runtime embedders get the meter of a front
  store from `Runtime::new_metered_async_store_with_budget`.
- **The room's delivery moves to a pusher** (stage 1,
  [ADR 0040](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#13-the-pusher-amended-2026-11-20),
  section 13). A busy room spent most of its mailbox time waiting on its
  own delivery rounds, and publishes queued behind them. A fifth class,
  the **pusher** (`pusher/<room name>`), now runs the rounds, the
  children's positions and suspects, the relay layer, scaling and its
  durable state; it pulls from the room with a new read-only `pull`
  (the push header and up to 513 messages, bounded as a round was).
  The room keeps numbers, epochs, the window and history, sets no alarm
  and never calls the pusher. The pusher clocks itself every 20 ms while
  a child is behind; when it goes idle it tells the room in its last
  pull, and the publish answer then asks the front to poke it
  (`Client.publish` does, trying a failed poke up to three times). While
  its group holds sockets, an idle pusher always keeps one durable alarm
  at most 60 s out, so an acknowledged publish whose poke was lost (its
  node died, the call failed) is still delivered; an empty group keeps
  none. A round pulls at most 16 distinct positions and defers the rest.
  A join pokes the pusher, not the room. A round still waits for its slowest child, but only the
  pusher waits: publishes and history are answered meanwhile. Edges gain
  `handover`, directories `transfer`; the wire `Writer` of the
  TypeScript SDK writes into one buffer. TypeScript: `broadcast.define()`
  takes only `confirm` (and `pusher`, its class), and
  `broadcast.definePusher({ scaling | edges, room })` is the new class.
  Rust: `broadcast::pusher::handler::{round, scaling, handle}` replace
  `handler::{round, scaling, poke}` of the room. Both SDKs: `Core` takes
  no alarm (TypeScript `new Core(store, confirm)`; Rust's `Store` loses
  `alarm`), `beforePush`/`before_push` give way to `pull`, `Round.run`
  takes a `Source` (the pusher's `Pulled`, or a `Core`), and TypeScript
  exports `broadcast.serve` (the room's operations, for tests). A scale step continues
  1 ms after its event rather than at its own time, which a punctual
  alarm delivery could clear and stall.

  **Upgrading a room deployed with 0.6.0.** Deploy the five classes
  together (the `pusher` class `internal`, from the same SDK version as
  the room and the front: a 0.6.0 front refuses the publish answer's new
  field: the publish is numbered but the 0.6.0 front answers an error, and
  a retry without an `id` publishes it twice). The room keeps its history and numbers. On its first alarm the
  pusher reads the room's scale rows (`adopt`), saves them as its own,
  then has the room hand the directory map and every edge over to it
  (16 edges per alarm) and retire its rows; a pending split or merge
  resumes in the pusher. Clients stay connected and receive the backlog
  once the move is done, a few alarms later; nothing is renumbered. A
  room's leftover 0.6.0 alarm fires once and does nothing. Fixed-edge
  rooms (`edges`, a test configuration) are not moved: recreate their
  edges.

- **Guest event work.** `wasmkeep_event_fuel{tenant,app,class,kind}` reports
  Wasmtime work units per actor event, independently of CPU speed, alongside
  event duration. Fuel is a meter with an effectively unlimited allowance,
  reset per event; CPU-budget enforcement is unchanged. Runtime embedders
  can control instrumentation with `RuntimeConfig::measure_fuel` and read
  event work through `CpuMeter::fuel_used`. Counts exclude host work and can
  undercount trapped events; see [monitoring](docs/monitoring.md#event-work-fuel).
  Room tests now assert calibrated per-event fuel ceilings too; their
  speed-sensitive ignores remain while they retain the 50 ms CPU limit.
- **Allocator retention controls (Linux/glibc).** `serve --idle-memory-trim-secs`
  defaults to 60 seconds (0 disables it). It samples resident actors plus
  sockets in use and returns unused allocator pages when activity drops to
  at most half the peak since the last trim, or reaches zero. Trims run off
  the executor, are serialized across apps, and retain a minimum 60-second
  cooldown; steady busy activity does not trigger them. The global CLI flag
  `--malloc-arena-max N` caps arenas before worker threads start, defaulting
  to available parallelism clamped to 2..8 (fallback 2); 0 preserves glibc's
  default/environment policy. Both controls are no-ops elsewhere.
  `wasmkeep_allocator_trim_seconds` and
  `wasmkeep_allocator_trims_total{released="true|false"}` expose actual calls.
  Memory after a big room is not yet measured with them on several nodes.

- **One delivery per alarm round.** An event that ended while its actor's
  alarm delivery waited in the mailbox queued another delivery of the same
  round; every one after the first found the alarm moved and cleared it as
  a stale hint, in a cluster with a flush, a fence, a LIST and DELETEs
  inside the mailbox. A busy room spent most of its mailbox time there and
  its publishes waited behind it. Now an event's end leaves a delivery for
  the same time alone, a delivery the mailbox dropped (the actor failed to
  start, or the event stopped) is delivered again with backoff, up to six
  times in a row, instead of waiting for the next event or a sweep, a local redelivery of a time the
  actor's hold already ran skips the stale-hint clear, and that clear's
  DELETEs of tagged keys run off the mailbox.
  `wasmkeep_alarm_deliveries_total{tenant,app,class,outcome}` (`ran`,
  `stale`, `duplicate`, `deferred`) and
  `wasmkeep_alarm_dropped_deliveries_total` show it: stale over ran should
  be near zero ([monitoring](docs/monitoring.md#alarm-deliveries),
  [ADR 0009](docs/adr/0009-alarms-in-a-cluster.md), amendment of
  2026-11-19).

- **Where an actor's time goes.** Three histograms per app and class:
  `wasmkeep_mailbox_wait_seconds` (queued to started),
  `wasmkeep_event_start_rule_wait_seconds` (a batched actor's event
  waiting on the previous event's upload, ADR 0034) and
  `wasmkeep_event_duration_seconds`, which gains a `kind` label (`fetch`,
  `alarm`, `websocket`, `other`): a query on it without `kind` sums them
  as before. [Monitoring](docs/monitoring.md) says how to read a slow
  answer from them.
  `wasmkeep_mailbox_host_work_seconds{tenant,app,class,work}` now accounts
  for host work and jobs without guest events; `wasmkeep_alarm_stale_hints_total`
  counts stale alarm hint clear attempts per app and class.

- **Parallel change-feed listing.** `wasmkeep feed --list-concurrency N`
  (default 16) lists ordered ranges concurrently after the first poll,
  using saved heads to balance the ranges and temporary disk to bound
  memory. Actor/object order and the per-actor listing budget are unchanged.
  LIST costs remain approximately the same; the first poll stays sequential.
  See [the feed guide](docs/change-feed.md).
- **Shorter restores.** `backup restore` no longer waits two fixed 40 s
  periods. The quiet wait before it writes state is measured on the
  bucket's clock (`Last-Modified`), never a node's or the operator's. It
  waits 41 s after the bucket stored the newest write of the app's node
  lease objects (a renewal, release or fence), lists them again, and waits
  again if one changed, refusing after three rounds. It does not wait at all
  when the app has no node lease under the prefix. When the nodes listing
  proves nothing (an unreadable heartbeat, one naming no app, an old node,
  `--force`), it also waits 41 s after the fence was stored. The restore lock
  is released at once when every write to the target and archive got an
  answer. It is held 40 s after one that did not, counting the S3 client's
  own retries. `--abort` keeps its fixed waits.
  `docs/deploy/backup-and-restore.md` says what each wait guards against,
  and where the 40 s bound is an assumption the bucket client does not
  enforce.

## 0.6.0

**Several apps in one process, files, static assets and larger rooms.**
One process serves several apps behind its three ports (a node file);
actors and the front keep files; an app deploys static assets; an
operator streams an app's actors to Parquet with the change feed, and
inspects a bucket from a local page; a room scales past one actor with a
directory, a broadcast group and edge actors (a preview); a node places a wake-up on
a lighter node. Rust gets typed clients, and a React quickstart ties a
TypeScript actor to a Vite page. Still a **pre-alpha pre-release**.

What changes in behaviour: every command logs to stderr; a host answer
for a request that may have run carries `x-wasmkeep-outcome: unknown`;
`/_wasmkeep/ready` waits for the app's tombstone check; a hibernating
actor's state is dropped before it leaves the registry, so an event in
that window no longer builds a second live state. The package stays
`wasmkeep:actor@0.2.0`: `blobs` is an added interface, and a component
built without files imports nothing new and links as before. **Do not
downgrade a node below 0.6.0 once an app imports `blobs`.**

Upgrade node by node, with the 0.6.0 CLI: nodes announce `multi-app`,
`assets`, `blobs` and `place` in their heartbeat, and each feature waits
for every live node to have its word. Mixed versions and the order of
the two stages are in [upgrading to 0.6.0](docs/deploy/upgrading-to-0.6.md).

Measured on three OVH nodes and a real bucket
([benchmarks](docs/benchmarks.md)): no durable write lost in two 2-hour
soaks with node kills (464,219 strict, 470,272 batched); a returning node
takes its share in 9.3 s with placement on against 18.4 s off; no
benchmark moved more than 9% against 0.5.1.

Wasmtime moves to 50.0.2, which fixes eight advisories published on
2026-11-19 (RUSTSEC-2026-0566 to 0573), among them a guest able to abort
the host process through a stale GC heap pointer, and unbounded host
memory from empty writes to an output or HTTP/2 body stream.

Known limits:

- **Big rooms are a preview, with no supported client count.** On three
  nodes, 3,000 to 10,000 clients stay connected and the room no longer
  wedges, but the room's publish path holds delivery p99 at 5 to 15 s and
  acknowledges 2.4 to 4.3 of 10 messages/s
  ([measured](docs/benchmarks.md#a-big-room-on-three-nodes-preview)). The
  room's node keeps the memory it took, and its edges stay on one node.
  The preview at the default 50 ms budget assumes a reasonably fast CPU:
  on a slow shared runner the room's front went over its budget and
  answered 500.
- **On StarlingMonkey, a big room can run out of guest memory on a
  starved CPU.** With one core for the node, the room actor's heap grows
  until SpiderMonkey's garbage collector cannot allocate, and the room's
  instance is discarded; with two cores, or on QuickJS, the same test
  passes. Build big rooms for QuickJS (the default engine) for now.
- **Batched plain writes lose more than the healthy bound.** 14.3 per
  node kill in the soak, inside the stalled-bucket bound (about 31) but
  above the healthy one (about 8, ADR 0034). Use durable writes for data
  that must survive a kill.
- **The change feed lists the whole history each poll.** 51 s at rest
  for 100,000 actors with 2 objects each; minutes with long histories.
  Parallel listing and compacting idle histories come later.
- **A restore takes about 90 s**, most of it two fixed 40 s waits that
  make sure no old holder still writes.
- **Idle nodes send more GETs than modeled**: about 3.2 a second per
  node instead of 2.3.

- **`app delete` removes actors whose names are escaped.** An actor name
  with `:`, a space, `%`, `/`, an uppercase letter or `~` (big rooms'
  directory and broadcast-group actors) is stored escaped twice; the
  delete escaped each listed key once more, deleted nothing and gave up
  with "objects keep appearing". It now deletes exactly what it lists,
  so `--resume` clears what an earlier delete left. `wasmkeep feed`
  exported none of those actors and now does.

- **`app delete` writes the tombstone at once.** To refuse an app that
  does not exist, it listed every key of the app before writing the
  tombstone: on a real bucket, an app with about 950,000 history objects
  kept being served for 7 minutes after the command started, and the
  tombstone's `at` (taken before that listing) read 7 minutes earlier
  than its write. It now reads one listing page, and `at` is taken just
  before the write. The nodes themselves stopped within 3 s of the write.

- **A deleted app stops being served within seconds even while its node
  backs off.** A node checked for the app's tombstone only at its deploy
  checks, and after a failed deploy check (a version it cannot read, a
  bucket error) those back off, doubling up to 5 minutes: an `app delete`
  made then took effect only at the end of that wait. The tombstone is
  now checked every period (3 s) during the backoff too, with one app per
  process or several.

- **`actor restore` no longer reports a done restore as dropped.** The
  command read the outcomes, then the request: a node ending the request
  between the two (outcome written, then request deleted) made it exit 1
  with "restore request dropped" although the actor was restored. It now
  reads the request first. A request that is really gone with no outcome
  says so: it expired or was removed, nothing says the actor was
  restored, and a new request is needed. The backup-restore drill
  retries a 503 after an actor restore, as a client must.

- **A room never wedges at the default CPU budget.** Every per-event path
  of the room is bounded whatever the room went through: publish and
  history no longer load the whole 2,000-message window, a round reads
  each distinct child position once and builds at most 1 MiB per round
  (continuing 20 ms later), and a scale pass runs one durable step per
  event instead of up to four whole operations. In both SDKs. On QuickJS
  the room, edge and relay convert bulk UTF-8 through SQLite, and the
  SDK's `TextEncoder`/`TextDecoder` gain native fast paths. A
  response whose caller left mid-body no longer traps the actor (which
  discarded its instance), and host errors print their fields instead of
  `[object Object]` in the log. A TypeScript actor's uncaught error now
  answers a generic `500 actor error` body; its details go to the log
  only. Rust's `broadcast::Store::query` takes parameters.

- **Bounded big-room fan-out.** Rust and TypeScript edges share serialized
  frames by cursor, serving caught-up sockets first and building at most
  16 frames / 1 MiB per event. Stalled-only retry alarms back off to the
  keepalive interval without delaying new publishes. The room benchmark
  counts publish failures by status, retries the same id for up to 30 seconds,
  and separately reports unacknowledged publishes. ADR 0040 states the
  current single-node placement limit for a room's tree.

- **Busy actors fit backup/feed listings.** History grouping now accounts for
  retained metadata and string capacities with a 32 MiB per-actor budget,
  replacing the 8 MiB budget's fixed 1,024-byte surcharge per object. Tests
  cover 15,000 and 73,126 objects. Refusals name the actor, total object count,
  limit and recovery steps; the inspector's separate limit is unchanged.

- **History copied inside the bucket reads again.** Some S3-compatible
  providers report another ETag in a listing than on a read of the same
  object made by a server-side copy (such as the copy `cluster migrate`
  makes), and refuse a read conditional on the listed one. `actor
  export`, `actor history --deep`, `actor sql`, `feed` and `backup create`
  refused every such object with "history listing went stale". A refused
  read is now made once more without the condition and accepted only when
  the object is proven to be the listed one: same size, same
  last-modified second, a valid LTX file with its checksum, and the same
  listed ETag in a new listing taken after the read. A replacement
  between the listing and the read is still refused. Nodes were not
  affected: their restore does not compare ETags.

- **An answer for a request that may have run says so.** A host answer
  whose request was handed to the owner or the guest and whose own answer
  was lost or withheld now carries `x-wasmkeep-outcome: unknown` and no
  `Retry-After`, and its body ends `the request may have run`: a forward
  written to the owner whose connection then failed, an answer from a
  node no longer trusted, an answer withheld because the forwarding
  node's certificate stopped being live while the request ran (seen in a
  rolling upgrade: a 503 whose durable write had landed), a placed hop
  that failed, both `504`s, and a `500 actor error` for an event that
  ended with no response. Forwards that provably never reached the owner
  keep the plain `503` with `Retry-After: 1`.
- **`/_wasmkeep/ready` waits for the app's tombstone check.** A node
  following its app answered ready as soon as its first lease write
  landed, before its check that the app was not deleted (ADR 0028), and
  refused every actor until then: on a real bucket the first request
  after ready could get `503 this node cannot run the actor now`. The
  reasons `this node has not yet checked whether its app was deleted` and
  `the app was deleted` join `wasmkeep_not_ready`.

- Every command now writes its logs to stderr, `wasmkeep serve` included;
  stdout carries only a command's own output, so `--json` stays JSON when the
  bucket client retries. A service that collected a node's logs by
  redirecting stdout alone now needs stderr too (systemd's journal takes
  both).

- **Placement at wake-up** ([ADR 0041](docs/adr/0041-placement-at-wake-up.md)):
  a node about to wake an actor nobody holds sends that one event to a
  clearly lighter node of the app (a resident fill of at least 20%, more
  than 25% above the lighter of two rendezvous candidates, within a
  budget per heartbeat), which acquires it unless its own count, read on
  arrival, says it is not the lighter one; then the event runs where it
  woke. Outside requests with no body or one of 64 KiB or less, and
  `actors.call`, are placed; WebSocket upgrades, alarms and streamed
  bodies never are, and a running actor never moves. The heartbeat's load
  line gains `actor_room` and `socket_room` per app (older readers skip
  them), nodes announce `place`, the hop carries a signed
  `x-wasmkeep-placed` mark, and `wasmkeep cluster status` shows each
  node's fill. On by default; `serve --no-placement` or `[process]
  placement = false` turns it off. New metrics:
  `wasmkeep_placements_total`, `wasmkeep_placements_received_total`,
  `wasmkeep_placement_kept_total`, `wasmkeep_placement_fill`.

- `backup restore` warns when the selected app version imports files but the backup predates file manifests.

- **Actor SQL/export verification:** apply SQLite authorization, schema checks,
  and execution deadlines before verification queries; reject hostile host
  metadata views and run verification off the async executor.

- **Local inspector:** `wasmkeep inspect --app TENANT/APP` serves an embedded,
  authenticated loopback page for bucket status, class and actor listings,
  retained history and constrained read-only SQL. No node endpoint or bucket
  writes. See the [inspector guide](docs/inspector.md).

- **A React quickstart:** `examples/react-todos` is a TypeScript actor
  and a React + Vite page over one typed contract, with Vite proxying to
  `wasmkeep dev` and the built page deployed as static assets
  (`not-found = "spa"`); the tutorial is
  [docs/build/react.md](docs/build/react.md), run as written by
  `scripts/tutorials/react.sh`. `wasmkeep-ts build` now resolves
  `@wasmkeep/sdk/contracts` and `@wasmkeep/sdk/room-client`, as it did
  `@wasmkeep/sdk/front`: before, an actor could not import a contract file
  from the contracts entry.

- **Typed Rust clients:** the `client` feature of `wasmkeep-sdk` adds
  `contract!` (a plain `macro_rules!` macro) and `record!`: declare an actor
  class's operations with typed inputs, answers and declared errors, and get a
  client whose methods return values and the same nine-kind failure as the
  TypeScript clients, with `batch` over `call_many`. Requests, limits and the
  error envelope match TypeScript (the shared problem vectors run through the
  client). No dependency, no WIT or server change. See [typed
  clients](docs/typed-clients.md#typed-clients-in-rust).

- **Static assets (ADR 0030, section 9):** deploy project directories with
  app-scoped indexes, hostname isolation, verified per-app caches, browser
  cache rules, compressed variants and ranges. Deploy/collection markers
  protect retained versions through concurrent collection and rollback;
  unchanged deploys repair missing files. `wasmkeep dev` serves files live
  with the same routing and headers. Format 7 requires the `assets`
  capability. See [static assets](docs/static-assets.md).

- **Big rooms (ADR 0040):** the Rust and TypeScript SDKs gain a
  directory (key ranges to actors, split and merge as durable
  transactions) and a broadcast group: a room actor that numbers messages
  as (epoch, number) and keeps a history window, edge actors of at most
  500 sockets that it feeds by call-many, and a relay layer past 16 edges
  (up to 256). Edges split at 80% full and drain below 30%. Delivery is at
  least once and ordered; the browser client drops repeats, recovers gaps
  over HTTP and reconnects from its last position. Numbers lost with
  batched writes are announced void; `confirm` flushes before each round.
  Example: `examples/ts-big-room`. See the [designing for hot actors](docs/designing-for-hot-actors.md)
  page.

- **The change feed (ADR 0039):** `wasmkeep feed --to parquet --out DIR
  --state DIR` reads an app's actors from the bucket, read-only, and
  writes one append-only Parquet file per class and table for the actors
  that changed since the last poll, with `_wk_states` saying which state
  each row is (`state`, `deleted`, `rebase` after a restore or a recreated
  app). A stopped or crashed feed resumes without gaps; delivery is at
  least once, ordered per actor. Each poll regenerates
  `views.duckdb.sql`, the latest state of every actor per table, with
  columns united across schema changes. `wasmkeep feed compact` keeps
  only each actor's latest state. See [the change
  feed](docs/change-feed.md).

- Actor-requested WebSocket closes preserve their code and reason even when the
  data queue is full; queued frames are discarded and their byte budget released.

- **Files for actors and the front (ADR 0030, `blobs`):** the interface
  `wasmkeep:actor/blobs` (head, get, put, delete, list, ranged reads,
  streamed writes, download and upload links), in each caller's own
  namespace on the app's bucket or the node's disk. `wasmkeep_sdk::blobs`
  in Rust, `@wasmkeep/sdk/blobs` in TypeScript (buffered calls and links).
  Whole-file calls and bucket uploads are 16 MiB at most; streams are
  bounded by `--max-blob-bytes`. Nodes announce `blobs`; a version that
  imports it is refused while a live node lacks it. See [files](docs/files.md).

- **A hibernating actor never has two live states.** The state was
  dropped after the actor left the registry, so an event in that window
  spawned a second actor and state while the first was still dropping.
  It is now dropped with the actor still registered; an event meanwhile
  queues and runs on a fresh state, an eviction mark raised during the
  drop is kept, a panicking drop is contained, and an event waits (up to
  the event's wall budget) for the earlier state's resources.

- **Several apps per process (ADR 0038):** `wasmkeep serve --node-file
  wasmkeep-node.toml` serves several apps behind one public, one cluster
  and one metrics port. The public port routes by hostname (421 for an
  unknown host, every `x-wasmkeep-*` header removed); each app keeps its
  node id, lease, state and restarts, and a verdict on one app's node id
  restarts that app alone, in place. Residents, connections, front
  reservations, uploads and restore reads are shared between apps with a
  floor per app. Every node now names its sender in each hop it signs and
  announces `multi-app` (and `process=<id>`) in its heartbeat; a process
  of several apps refuses to start while a live node lacks it. `cluster
  status` groups node ids by process, `cluster drain --process ID` drains
  them all. `serve --app` is unchanged. See [the node
  file](docs/reference/node-file.md) and [upgrading to
  0.6.0](docs/deploy/upgrading-to-0.6.md).

## 0.5.1

**Fixes and safer operations on 0.5.0.** Activations run under the same
deadline as events; the guest SDKs keep HTTP headers lossless; destructive
commands print an operation ID and can be resumed with `--resume`; a
refused actor restore no longer disturbs the actor's sockets; the
recorded-head format gets its follow-ups; `serve --no-alarms` runs a node
that never fires alarms. No WIT or manifest format change: a 0.5.0
cluster upgrades node by node, and actors built with the 0.5.0 SDKs keep
running. During the upgrade, use the 0.5.1 CLI, and expect a superseded
actor delete to show as dropped to a 0.5.0 CLI (below). The TypeScript
SDK's `http.fetch(...).headers` changes behaviour (below). Still a
**pre-alpha pre-release**.

- Refused actor restores preserve existing WebSockets and upgrade admission.
  Snapshot validation and restore fences now precede the 1012 close; accepted
  restores retain their checked snapshot while the old sockets drain.
  Conditional restores keep `--if-head` exact through draining and retries:
  intervening writes produce a conflict and survive. Late upgrade refusals
  report "actor restore pending" with `Retry-After: 1`, not capacity exhaustion.

- Actor delete, app delete, actor restore and backup restore print operation IDs
  before waiting and accept `--resume ID`, which never files a new request.
  Actor outcomes are read without consuming them and last for the request TTL;
  after expiry the ID is unknown and nothing is filed. App delete matches the
  tombstone ID; backup restore matches the journal nonce or completed `restored`
  marker. Pending actor deletes superseded by a later restore or a delete at
  or after their bucket time leave the replacement intact. A 0.5.0 CLI reports
  a superseded delete as dropped (fails closed); a 0.5.0 node neither recognises
  nor expires `.superseded`. Bindings, capability negotiation and durable
  receipts move to 0.6.0. See [operation recovery](docs/operations.md).

- **Activation deadlines:** an actor's activation (instantiating
  its component and running its start function) runs under the same wall,
  lease and replication guard as an event; cut, it waits for its pending
  database work, gives up its hold and answers 503 with `Retry-After`. A
  front's validation runs under the front's wall budget. No new setting.

- **Lossless HTTP headers in the guest SDKs:** the TypeScript,
  Python and Rust SDKs keep headers as ordered (name, value) pairs, compare
  names without case, and never join `Set-Cookie`. `get(name)` is the first
  value, `getAll(name)` (`get_all`) every value in order, `append` adds and
  `set` replaces all: `HeaderList` (TypeScript: `req.fields`,
  `actors.call(...).fields`, `http.fetch(...).fields`), `Headers` (Python:
  `req.fields`, `CallResponse.fields`, `req.header_list`) and
  `wasmkeep_sdk::headers::Headers` (Rust). A response sets repeats with
  `headerList` (TypeScript) or `header_list=` (Python); `actors.call` and
  `http.fetch` accept a list value in a record, pairs or the new type;
  `respond_headers` and `request_headers` are new in Rust. No WIT change.
  Behaviour that changes: TypeScript's `http.fetch(...).headers` no longer
  joins `Set-Cookie` values with `, ` (it holds the first; read all through
  `fields`); a TypeScript response whose headers repeat `Content-Type` in
  another case no longer gets a second default one; a TypeScript lookup in a
  request without a header list is now case-insensitive. In Rust, `Fetched`
  gains a public `headers` field (a struct literal of it needs the field).
  The older `headers` dicts and records still hold one value per name.

- **Recorded-head follow-ups ([ADR 0035](docs/adr/0035-a-recorded-head-on-hand-over.md)),
  for apps that enabled the format:** an idle expiry refused for
  visibility keeps the actor's idle origin (`idle-since`), so it still
  expires once its history is visible; a local database that claims the
  recorded head with another checksum is set aside and the history
  downloaded, instead of a 500; a link of the history still missing after
  the bounded re-listing is reported as a corruption (500) instead of a
  503 for ever.

- `wasmkeep serve --no-alarms` starts a node that serves requests but never
  fires an actor's alarms (no delivery, no sweep of the bucket's alarm index);
  alarms stay recorded and pending for a node without the flag. The restore
  drill uses it for its throwaway restored node, so a restored copy does not
  run the app's side effects twice.
- A node at a 65,536 open-file limit with the default socket request (50,000)
  no longer warns that socket capacity was reduced: it admits about 25,800
  sockets and says so in one INFO line stating the number. A warning remains
  when an explicit `--max-sockets-per-node` is cut, or when anything else is.

## 0.5.0

**Batched writes, data access and per-node limits.** A class can batch
its plain writes into one upload (`writes = "batched"`); an operator can
export an actor as SQLite, query it read-only, back up an app while the
cluster runs, prune old backups, restore a whole app or one actor, and
check all of it with a backup and restore drill. A node enforces
declarative rate limits from `wasmkeep.toml`, configurable socket caps
and a file-descriptor budget. An app can opt in to a recorded head on
hand-over, so that the next node serves only the state the last one
acknowledged. TypeScript actor clients are typed. Still a **pre-alpha
pre-release**.

**Upgrade:** [upgrading to 0.5.0](docs/deploy/upgrading-to-0.5.md): the
new capability words, the manifest formats a batched class and a rate
limit write, the one-way recorded-head format, and what a rollback to
0.4.2 needs.

**Soak** of `57b76c2` on three OVH VPS, two hours and 39 kills in each
mode ([strict](bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv),
[batched](bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv),
[numbers](docs/benchmarks.md#two-hours-strict-and-batched)). Durable
writes: 386,488 acknowledged in strict and 404,324 in batched, none lost
or handed out twice in either; durable write p50 78.8 ms and 76.8 ms, p99
999 ms and 920 ms; writable again after a kill p50 18.2 s and 16.8 s, p99
22.5 s and 21.9 s, worst 24.9 s and 24.5 s; 312 alarms in each, none
missed. Plain writes acknowledged and lost with their node: 2 of 208,101
in strict and 785 of 1,237,008 in batched (about 20 per kill).

**Rolling upgrade** from 0.4.2 to the release candidate `a391642`, on the
fleet: node by node with writes flowing and actors moved between old and
new nodes; a batched deploy refused while a 0.4.2 node was live;
`app format --enable` refused while nodes ran the app; with strict
current and the recorded head not enabled, one node rolled back to 0.4.2
and forward again, actors written in batched mode included. Not tested:
in-place restore markers, `restores/` and format 6 in a rollback
([upgrading](docs/deploy/upgrading-to-0.5.md#rolling-back-to-042)).

Date: 2026-11-17

- **Per-node rate limits (0.5.0, [ADR 0036](docs/adr/0036-per-node-ingress-rate-limits.md)):**
  `[limits.<name>]` rules in `wasmkeep.toml` by route, method and key (the
  app, the client, or a header). A node checks them before it reads a
  body or does any actor work, and answers 429 with `Retry-After`; a
  refused direct request writes nothing to the bucket. Clients are told by
  their TCP address only (an IPv6 one by its 64-bit prefix), never by a
  forwarded header. A forwarded request is charged once, by the owner,
  from a signed identity. An app with no rule skips all of it. A version
  with a rule is manifest format 6: a deploy is refused while a live node
  lacks `rate_limits`, and a node of 0.4.x reads it as corrupt and limits
  nothing, so upgrade every node first
  ([project file](docs/project-file.md#ingress-limits)).
- **Socket caps and a descriptor budget (0.5.0, [ADR 0037](docs/adr/0037-socket-session-admission.md)):**
  an upgrade holds a permit for its whole life, on the local path and on
  relays, and over a cap it gets 503 with `Retry-After`. Sockets draw from
  a budget derived from the soft open-file limit, with room kept for
  SQLite files, the bucket client and listeners; at a limit of 1,024 that
  is 144 sockets and 96 resident actors (192 before). A very low limit
  starts degraded with a warning. A relay whose one direction ended keeps
  delivering the other until the close wait, so the last frames and the
  Close arrive.
- **Online backup** ([ADR 0033](docs/adr/0033-data-access-export-and-online-backup.md),
  [guide](docs/deploy/backup-and-restore.md)): `wasmkeep backup create`,
  `list` and `verify`, and `actor history`. A backup reads the live bucket
  with LIST and GET only: no lease, no ownership record, no write. Each
  actor is replayed and verified before its record is written; runs are
  content-addressed and end in a checksummed `complete`; `verify` works
  from the destination alone. It detects corruption, not an attacker who
  can rewrite the whole archive.
- **`backup restore`:** restores a whole app from a verified run, into an
  empty root or `--in-place` (a verified backup of the current state is
  taken first and pinned as the undo). A fence is written before any state:
  nodes refuse to serve the app while it stands, and `backup create`,
  `app delete` and `deploy --recreate` refuse. Every phase is journaled, so
  a rerun continues, and `--abort` cancels before the fence opens. Nodes
  announce the word `restore`; `--force` waives old nodes only.
- **`actor restore`:** restores one actor to a time, a transaction or a
  backup while the cluster runs, as a new write at the next position,
  never a rewrite. The owner runs it, closes the actor's sockets (1012),
  and a later delete always wins over an older request. Needs
  `actor-restore` on every node registered for the app, checked by the CLI
  and by the owner. The strict golden trace is re-recorded: every delete
  now labels its snapshot, with no change to a bucket request's key or
  order.
- **`backup prune --keep-runs N`:** keeps the newest N complete runs, the
  latest, every complete run under 24 hours old and pinned runs (an
  in-place restore's undo, a restore in progress), and deletes only what
  no kept run references. It never touches the live bucket; a create
  overlapping a prune fails rather than publishing a run with missing data,
  and an interrupted prune is finished by a rerun.
- **A backup and restore drill, and a `backup create` fix:**
  `scripts/drills/backup-restore.sh` backs up a fixture app under write
  load, verifies the run, restores it into an empty prefix, starts a
  throwaway node there and checks that every acknowledged write is
  present; `check.sh --s3` runs it against moto. It found that `backup
  create` polled an ended actor listing again, which panics on a real
  paginated S3 listing; the listing is fused now.
- **Typed TypeScript clients and a structured error envelope:**
  `defineOperation` and `defineContract` with codecs (a Zod-style
  `{parse}` validator works), a client that returns values and a nine-kind
  failure instead of throwing, `batch()` over `callMany` and `bind`
  ([guide](docs/typed-clients.md)). Application errors may use an opt-in
  envelope, `{"v":1,"code","message","details?"}` as
  `application/vnd.wasmkeep.error+json`, written and read the same way by
  the TypeScript and Rust SDKs (shared test vectors), with a hostile body
  refused rather than trusted. `CallError` gains a closed `CallErrorKind`.
  Additive; no WIT change.

- **Recorded head on hand-over (0.5.0, [ADR 0035](docs/adr/0035-a-recorded-head-on-hand-over.md)):**
  an app enabled with `wasmkeep app format --enable` writes ownership
  records as `wasmkeep-owner 2`, carrying the position each releasing
  node acknowledged. The next node activates only once its restore
  proves it (the exact position, or a later generation on the selected
  chain); a bucket listing that lags answers 503 with `Retry-After`
  after at most ten listings in 15 s, with a per-actor cooldown, instead
  of serving older state. Off by default; one way; every node of the
  app must run 0.5.0 or later (heartbeat word `recorded-head`) and the
  app must be stopped to enable it. All readers accept both record
  versions; binaries before 0.5.0 cannot read version 2. `actor export`
  shows a record's recorded head; `cluster status` warns when an app's
  nodes differ on the capability. See
  [the operator guide](docs/cluster.md#the-recorded-head-ownership-format).

- **Configurable socket admission (0.5.0):** `serve` accepts
  `--max-sockets-per-actor` (1,000 requested) and `--max-sockets-per-node`
  (50,000 requested), plus `--max-sockets-per-app` (defaults to the node cap;
  set lower for isolation). Zero refuses every WebSocket at that scope.
  The node ceiling now includes relays, tightening the previous owner-only accounting. Socket sessions join
  the descriptor admission estimate and hold reservations through transport
  cleanup. Over-capacity upgrades receive 503 with `Retry-After`. Startup
  logs and metrics report requested/effective socket ceilings. See
  [socket admission options](docs/reference/socket-limits.md).

- **Actor export and read-only SQL** ([guide](docs/actor-data-access.md),
  ADR 0033): `actor export TENANT/APP CLASS/NAME -o FILE` and `actor sql`
  replay verified bucket history without contacting nodes or acquiring a
  hold. Current-head, capture-time and transaction selection follow the
  current ancestry; output reports the unacknowledged-tip caveat. Exports
  are portable SQLite files; SQL has an authorizer, bounded results and
  table/CSV/TSV/JSON/JSONL output. Both accept `--tmpdir` with advisory disk
  checks and clean scratch copies on Ctrl-C/SIGTERM; `--require-owner-match`
  refuses unknown/mismatched owner hints (exit 3). Publication falls back to
  private no-clobber copying when links are unavailable. Time selection skips
  undated snapshot-only bases, and short object bodies are retried.

- **SQL result limits now account for retained memory.** The 16 MiB
  budget includes row and cell overhead, vector spare capacity, allocation
  allowances and column names once, as well as text/blob payloads. Queries
  with many empty values or large aliases now fail with `quota-exceeded`
  when they exceed it; names and payloads are checked before copying.
- **`storage.flush`: make the writes so far durable without a
  statement** ([ADR 0034](docs/adr/0034-batched-plain-writes.md),
  section 4). Added to `wasmkeep:actor@0.2.0` (components built before
  link as they did) and to the Rust (`storage::flush`) and TypeScript
  (`storage.flush()`) SDKs. It returns once every write the actor
  committed before the call is durable, plain `exec` included: in a
  cluster this event's writes so far go to the bucket in one upload (an
  alarm set meanwhile listed first, as `exec-durable` does), or nothing is
  sent when nothing is pending; on a single node the WAL is fsynced. It
  is refused with `not-allowed` inside a transaction. An `internal`
  starting `replication stopped` means the writes are not known to be
  durable and the actor is restored from the bucket, as after a failed
  `exec-durable`, and every later `flush` of the event answers it at once
  ([concepts](docs/concepts.md#storage)). `exec-durable` is unchanged.
  TypeScript and Python components built with this SDK import it whether
  or not they call it, so they need a node of this release.
- **`deploy` refuses a component a live node could not link**
  ([cluster](docs/cluster.md#rolling-upgrades-and-new-storage-functions)).
  Nodes now announce the heartbeat word `flush`. `deploy` (and
  `--rollback`) reads the imports of each component of the version it
  would make current and refuses, before writing anything and without
  `--force`, one that imports `storage.flush` while
  a live node of the app lacks `flush`, or one that imports
  `storage.delete-self-durable` while a live node lacks `ends` (a node of
  0.4.1). The second is new for every class: 0.4.2 accepted that deploy
  and the 0.4.1 node stayed not ready on it. The classes a deploy keeps and
  the version a rollback brings back are checked too. The check cannot
  see a node started without `--node-id`, or a node that starts after
  the deploy. Upgrade every node, then deploy.
- **A class's `writes` in `wasmkeep.toml`** (ADR 0034, section 1):
  `"strict"`, the default and every release's behaviour, or `"batched"`,
  which every build of this release deploys and runs (strict stays the
  default). `"strict"` written or not makes the same version, byte for
  byte. A version with a batched class is written as manifest format 5,
  which a deploy holds back while a live node lacks `flush`; each hold
  keeps the mode it was acquired with until its writes are flushed
  ([project file](docs/project-file.md)). `deploy --writes CLASS=MODE`
  and `serve --writes` set it from the command line, and `--max-unsent-age`
  bounds how long a committed write waits unsent. In a batched class, what a node's death can lose is the segment in flight plus the commits not yet captured: with a healthy bucket about two upload round trips plus one event (2r + e), and with a stalled bucket up to about `--max-unsent-age` (500 ms by default) plus one event after the stall began. Durable writes (`exec-durable`, `flush`) are never lost. Measured on three OVH VPS, 2 h and 39 kills per mode ([strict](bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv) and [batched](bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv)): durable writes lost 0 in both; plain writes lost 2 of 208,101 acknowledged in strict and 785 of 1,237,008 in batched (about 20 per kill, at about 172 plain writes a second across the cluster); durable write p50 and p99 78.8 ms and 999 ms in strict, 76.8 ms and 920 ms in batched; failover p99 22.5 s and 21.9 s; no alarm missed. As aggregate counts over all actors and kills, they are evidence, not a proof of the per-actor bound.
- **`cluster diagnose` requires listings that are strongly consistent
  after a write.** A node taking an actor over plans its restore from one
  listing of the actor's history, and after a voluntary hand-over it may
  list at once: a segment that listing omits would make it restore an
  older head and fork the history. 0.4.2 passed a listing that showed a
  write up to a second late, and only warned up to ten seconds. Now the
  first listing that starts after a write was acknowledged must show it
  (`list-new-key`, now five fresh keys, `large-object`, `last-modified`,
  `list-paging`), or the check fails and the bucket is reported not safe;
  a listing that fails or does not answer is still an `error` (no
  verdict). The verdict for exit 0 now reads `required behaviour observed
  by these checks (not a proof of safety)`: the checks sample a bucket,
  they do not prove it safe. The `--json` field `verdict` keeps `safe`
  for exit 0 ([buckets](docs/deploy/buckets.md)).
- **The TypeScript SDK no longer reads a broken request body as a whole
  one.** The incoming body treated any error of its stream as the body's
  end, so a body cut short (a client that went away, a close short of
  its Content-Length, a streamed body over the host's 16 MiB cap) reached
  a handler as a shorter, complete-looking body. Now only the stream's
  `closed` is its end, and only once the trailers say it ended well;
  anything else makes `bytes()`, `text()` and `json()` throw `the request
  body is incomplete: ...`, on QuickJS and StarlingMonkey alike. The
  Rust and Python SDKs already told the two apart, and Go's
  `ReadBody()` does (its `Body()` gives what arrived); the C (and Zig,
  which uses it), D and MoonBit SDKs still read a broken body as a
  shorter one.
- **A failed listing of `nodes/` no longer stops the reads of known
  nodes.** In 0.4.2 a node whose scheduled listing failed tried the
  listing again every heartbeat instead of reading the nodes it knows, so
  a bucket that refuses or throttles LIST while it answers reads would
  freeze its view, and its trust in every peer would lapse one horizon
  later. Now a heartbeat whose listing fails still reads the known nodes,
  and the listing is tried again the next one
  ([ADR 0020](docs/adr/0020-one-lease-per-node.md), amendment of 2026-11-14).

## 0.4.2

**Actors that end, and a database kept by one actor.** An operator
deletes one actor (`wasmkeep actor delete`) or a whole app (`wasmkeep
app delete`); a class can expire actors left idle for a stated time
(`expire-after-idle`); and `storage.delete-self-durable` returns only
once the delete is in the bucket. The Rust and TypeScript SDKs make one
actor the owner of an app's shared tables, which the app's other actors
and its front query with bound SQL. `wasmkeep new` writes a Rust or
TypeScript project that builds and runs the first time, and a toolchain
image, `ghcr.io/wasmkeep/toolchain`, builds any Recommended or Supported
SDK's components with only Podman or Docker installed. The release
carries the counter prebuilt in each of those languages. An idle node
lists the bucket about 13 times less (on R2 and S3 a LIST costs what a
PUT costs). Still a **pre-alpha pre-release**. The interface between a
component and the host stays `wasmkeep:actor@0.2.0`, with one function
added: components built for 0.4.1 run as they are.

**Upgrade: rolling**, from 0.4.1, one node at a time
([upgrading WasmKeep](docs/cluster.md#upgrading-wasmkeep)). 0.4.2 changes
no format 0.4.1 reads in the bucket (layout, ownership records, history,
alarm index, intents), and signs calls between nodes as 0.4.1 does. What
it adds, 0.4.1 never reads: delete requests (`state/<t>/<a>/deletes/`),
`control/changed`, an app's tombstone and its `recreated` marker, and
manifest format 4, written only for a version with an idle limit. Its
heartbeat adds the word `ends`, which 0.4.1 ignores; its hello to peers
gets a 404 from 0.4.1, which lists every period anyway. While both
versions run, `cluster status` warns of mixed versions, and:

- A deploy with `expire-after-idle` and `app delete` are refused while a
  live node of the app runs 0.4.1; `actor delete` requests wait until a
  0.4.2 node holds the actor or finds it free.
- A 0.4.1 node cannot load a component that imports
  `storage.delete-self-durable`, and the deploy does not check for it:
  that node stays not ready on the version. Every TypeScript and Python
  component built with the 0.4.2 SDK imports it, called or not (the
  release's `counter-typescript.wasm` and `counter-python.wasm` too), as
  do Rust, Go, C and Zig components that call it. Deploy them once every
  node runs 0.4.2.
- Upgrade the CLI with the nodes: a drain, an undrain or a move from the
  0.4.1 CLI is read within a minute instead of 3 s, and the 0.4.1 CLI
  knows nothing of idle limits or tombstones.
- A 0.4.1 node that starts is seen by 0.4.2 peers within 30 s (sooner
  over TLS).

Going back to 0.4.1 rolls the same way while no version with an idle
limit is current and no component that needs 0.4.2 is deployed. From
0.4.0, upgrade to 0.4.1 first.

The rolling upgrade was tried on the same three nodes: one node put back
on 0.4.1 beside two on this release, one counter written through each in
turn (1, 2, 3, one owner); the 0.4.2 owner killed (`kill -9`), writable
again through the 0.4.1 node after 17 s with the count kept (4); that
0.4.1 owner killed, writable through a 0.4.2 node after 15 s (5); the
0.4.1 node rolled forward, and 6, 7, 8 through the three nodes.

Soaked on three nodes against a real bucket, a node killed every three
minutes, for two hours on this release's code (commit `563cb94`; later
commits change documentation, these notes and versions only):

39 kills, 378,472 acknowledged durable writes, none lost or applied
twice; writable again after a kill (1,264 takeovers) at 17.4 s at the
median, 22.5 s at p99 and 29.0 s at worst; 312 alarms fired, none
missed; no stale read after a takeover; a restarted node ready within
0.2 s. Of 202,535 plain writes (acknowledged before the bucket holds
them), one was lost to a kill and its number handed out again, as plain
writes allow
([`2026-11-14-563cb94-soak-ovh-bhs-3vps-2h-0.4.2-rc.csv`](bench/results/2026-11-14-563cb94-soak-ovh-bhs-3vps-2h-0.4.2-rc.csv)).

### What changed

- **The counter in every Recommended and Supported language, prebuilt**:
  besides `counter.wasm` (Rust), the release carries
  `counter-typescript.wasm`, `counter-python.wasm`, `counter-go.wasm`
  (TinyGo), `counter-c.wasm` and `counter-zig.wasm`, built with the tool
  versions CI tests, each in `SHA256SUMS` with its own Sigstore bundle
  (36 files in the release, from 26). The license texts of the runtimes
  they embed (QuickJS-ng, CPython and the C libraries it links, the Rust
  crates of the componentize-qjs and componentize-py runtimes, TinyGo and
  the Go standard library, wasi-libc, Zig's library, the WASI adapter) are
  added to `THIRD_PARTY_NOTICES-components.txt`. The Experimental languages
  (standard Go, D, MoonBit, C#) are not released.
  [Verifying a download](docs/deploy/single-node.md#1-install-the-binary).

- **`wasmkeep new DIR --lang rust|typescript [--front] [--app TENANT/APP]`**
  writes a project that builds and runs the first time: a class `counter`,
  optionally a front over it (the class then `internal`), its
  `wasmkeep.toml`, a README with the commands (`wasmkeep dev`, then
  `wasmkeep deploy`), a `.gitignore` and an `.env.local.example`. The
  templates are in the binary (no network), the SDK is pinned to the CLI's
  own version, and a directory that is not empty is refused. Every variant
  is built and served by `wasmkeep dev` in the tests. Other languages
  later. [Starting a project](docs/tutorials/first-actor.md#starting-a-project-with-wasmkeep-new).
- **A database kept by one actor**, in the Rust and TypeScript SDKs
  ([guide](docs/database.md),
  [ADR 0029](docs/adr/0029-a-database-client-as-an-sdk-pattern.md)): a
  class mounts the SDK's handler (`db::handle`, `db.define`) and its
  ordered migrations (`db::migrate`); the app's other actors and its front
  send it SQL with `db::Client` / `db.Client` (`query`, `exec`, `batch`,
  `read`) over `actors.call`. Parameters are bound, each request is one
  transaction (a batch is all or none, a read is always rolled back, a
  write commits durably), statements that control the transaction are
  refused, requests and answers are capped, and only inside callers are
  answered. The SQL comes from the app's code, never from its clients.
  [`examples/db`](examples/db) and [`examples/ts-db`](examples/ts-db);
  every client is tested against every handler. The other SDKs come later.
- **Actors that end** ([ADR 0028](docs/adr/0028-actors-that-end.md)):
  - `wasmkeep actor delete --app TENANT/APP CLASS/NAME --bucket ...`
    deletes an actor: the node that holds it, or any node serving its
    class if nobody does (its node died, say), closes its WebSockets with
    1000, removes its data and alarm and records the delete in the bucket.
    The command waits until the delete is recorded (`--wait`, 60 s;
    `--no-wait`), refuses a name with nothing in the bucket, and a request
    read twice is carried out once. Nodes of an earlier version ignore the
    requests ([cluster](docs/cluster.md#deleting-one-actor)).
  - `storage.delete-self-durable`, added to `wasmkeep:actor@0.2.0` (a
    component built before links as it did): deletes the actor at once and
    returns only once the delete is in the bucket (fsynced on one node),
    or `internal` when it is not known to be. Later storage calls in that
    event are refused with `not-allowed`. Rust
    `storage::delete_self_durable`, TypeScript `storage.deleteSelfDurable`;
    the other SDKs later.
  - Metrics `wasmkeep_actor_deletes_total{how}` and
    `wasmkeep_actor_delete_failures_total{how}` (`self`, `self_durable`,
    `operator`).
  - **Idle expiry**: a class's `expire-after-idle` (`"7d"`, at least an
    hour) in `wasmkeep.toml`, or `deploy --expire-after-idle CLASS=7d`
    (`CLASS=` removes it), part of the version. In a cluster, the lowest
    live node of the app lists the class's ownership records every 10
    minutes and deletes actors idle that long, never one with a pending
    alarm or an open WebSocket; an event arriving meanwhile wins, or
    finds a new actor ([cluster](docs/cluster.md#idle-expiry)). A version
    with a limit is manifest format 4: deploys are refused while a live
    node of the app does not announce the new heartbeat word `ends`.
  - **`wasmkeep app delete --app TENANT/APP --bucket ...`**: writes the
    app's tombstone (`apps/<t>/<a>/deleted`), from which deploys, secrets,
    moves and deletes refuse the app and its nodes stop serving it
    (WebSockets closed with 1001, node lease released, local files
    removed, `serve` exits); once none is live, removes everything under
    `state/<t>/<a>/` and `apps/<t>/<a>/` but the tombstone. Refused while
    a live node of the app lacks `ends`. `deploy --recreate` uses the name
    again ([cluster](docs/cluster.md#deleting-an-app)).
  - Metrics: `how="expired"` on the delete counters,
    `wasmkeep_expiry_passes_total`, `wasmkeep_expiry_candidates_total`,
    `wasmkeep_expiry_kept_total{reason}`.
  - Behaviour changes: a node following an app (`serve --app`) acquires
    no actor until it has checked for the app's tombstone since its lease
    was valid (a moment after it starts); the heartbeat adds the word
    `ends`, which earlier versions ignore.

- **Fewer listings of the bucket.** An idle node lists the bucket about
  0.1 times a second instead of 1.43 (1.1 in 0.4.1; on R2 and S3 a LIST
  costs what a PUT costs): `nodes/` every 30 s, the nodes it knows read one by one every
  heartbeat in between, and a node that starts says hello so its peers list
  at once; the drain, move and delete requests when `control/changed` says
  they changed, or every minute; the alarm index when an entry is due for
  the sweep, at most a minute apart, and at once when a node joins or
  leaves. Fencing, failover timings for known nodes and pin revocation are
  unchanged ([ADR 0009, 0011, 0014, 0017 and 0020](docs/adr/0020-one-lease-per-node.md),
  amendments of 2026-11-14). New metric: `wasmkeep_node_hellos_total`.
  These listings change no format in the bucket. Upgrade the CLI with
  the nodes: `cluster drain`, `undrain` and
  `actor move` of 0.4.1 do not write `control/changed`, so nodes of 0.4.2
  read their requests within a minute instead of 3 s. While both versions
  run, 0.4.1 nodes answer the hello 404 and keep listing every period, and
  0.4.2 nodes see a 0.4.1 node that starts within 30 s (sooner over TLS).
- `wasmkeep_bucket_requests_total` counts the node's read of the app's
  secrets every heartbeat period (`serve --app`), a GET it missed
  before: an idle node's counted GETs go up by one a period, with no new
  request ([three nodes at rest](docs/benchmarks.md)).

- **The toolchain image**, `ghcr.io/wasmkeep/toolchain:<version>` for
  linux/amd64 and linux/arm64: `wasmkeep` and the build tools of the Rust,
  TypeScript, Python, Go (TinyGo), C and Zig SDKs at the versions CI uses
  (`scripts/check-toolchain.py` keeps them equal), so a project builds with
  only Podman or Docker installed. The release workflow builds it, tests the
  pushed image on both platforms (`deploy/toolchain/test.sh`), and signs it
  like the server image; the nightly workflow builds and tests it too. About
  880 MB to download. [The toolchain image](docs/deploy/toolchain.md).
- `wasmkeep_releases_after_lapse_total` counts every release that landed
  while the node's lease was not valid, not only those before its lease
  task saw the lapse: also one sent between the lease task's seeing the
  lapse and its ending the holds (the WebSockets the lapse closes), and
  one of a hold whose acquisition landed after the lapse. Its warning is
  logged once per lapse, for the first such release, with the count
  logged once the lease is valid again, instead of one line per actor.

### Known limits

The limits listed for 0.4.1 still hold. Also:

- The database pattern and `delete-self-durable` are in the Rust and
  TypeScript SDKs only, and `wasmkeep new` writes Rust and TypeScript
  projects only; the other languages come later.
- Idle expiry needs a cluster (a single node keeps no ownership
  records, so nothing expires there), and never expires an actor whose
  encoded name was shortened with a hash.
- A component that imports `delete-self-durable` (every TypeScript and
  Python component built with this SDK) needs a 0.4.2 node: during an
  upgrade from 0.4.1, deploy it once every node runs 0.4.2.
- An `actor delete` or an `app delete` cannot be undone, except from a
  bucket that keeps old versions
  ([backup and restore](docs/deploy/backup-and-restore.md)).
- The toolchain image is about 880 MB to download; the Experimental
  languages (standard Go, D, MoonBit, C#) are neither in it nor
  prebuilt in the release.

### Install and verify

[Install](README.md#install) downloads a binary or runs the image.
[Single node](docs/deploy/single-node.md#1-install-the-binary) shows the
cosign check, the same for every file of the release: 36 assets, 17
files and `SHA256SUMS`, each with its Sigstore bundle. The prebuilt
counters `counter-typescript.wasm`, `counter-python.wasm`,
`counter-go.wasm`, `counter-c.wasm` and `counter-zig.wasm` are checked
the same way, for example:

```bash
f=counter-typescript.wasm
for file in "$f" "$f.sigstore.json"; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v0.4.2/$file"
done
cosign verify-blob --bundle "$f.sigstore.json" \
  --certificate-identity https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v0.4.2 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com "$f"
wasmkeep serve --actor counter="$f"
```

[Compose](deploy/compose/README.md) checks the server image, and
[the toolchain image](docs/deploy/toolchain.md) its own.

## 0.4.1

**Sockets through the front.** The front hands a client's WebSocket to
an actor of the app, so a room class can be `internal`, with no public
`/actor/` address and its token checked once, in the front. Handlers
send several outbound HTTP requests at once in Rust, TypeScript and Go.
The host strips its reserved `x-wasmkeep-` headers from outbound HTTP
answers, so no upstream can hand a socket off through a front. A room
deleted under its sockets stays deleted: their close events no longer
bring it back. A node whose lease ran out before it noticed can release
an actor early; that was always so and safe by ordering, and is now
documented, counted (`wasmkeep_releases_after_lapse_total`) and pinned
by tests. Still a **pre-alpha pre-release**. The interface between a
component and the host stays `wasmkeep:actor@0.2.0`, unchanged:
components built for 0.4.0 run as they are.

**Upgrade: rolling**, from 0.4.0, one node at a time
([upgrading WasmKeep](docs/cluster.md#upgrading-wasmkeep)). 0.4.1 changes
no format in the bucket (layout, manifests, ownership records, alarm
index) and signs calls between nodes as 0.4.0 does; its heartbeat adds
the word `handoff`, which 0.4.0 ignores, and a 0.4.1 node relays a
hand-off only to a node that announces it. While both versions run,
`cluster status` warns of mixed versions, and a hand-off to a room on a
0.4.0 node gets a 503 with `Retry-After: 1`: deploy an app that hands
sockets off once every node runs 0.4.1. From 0.3.x, upgrade to 0.4.0
first ([upgrading to 0.4.0](docs/deploy/upgrading-to-0.4.md)).

Soaked on three nodes against a real bucket, a node killed every three
minutes, for two hours on this release's code (commit `0bf0547`; later
commits change these notes and versions only): 39 kills, 377,095
acknowledged durable writes, none lost or duplicated; failover p50
17.6 s, p99 23.1 s, max 27.1 s; no alarm missed; no stale read after a
takeover; a restarted node ready again within 0.3 s
(`bench/results/2026-11-14-0bf0547-soak-ovh-bhs-3vps-2h-0.4.1-rc.csv`).
The rolling upgrade was tried on the same three nodes: one node on 0.4.0
beside two on 0.4.1 kept one owner per actor, a node of either version
killed was taken over by a node of the other with every write kept, and
the last node was then rolled forward.

### What changed

- **Sockets through the front**
  ([ADR 0027](docs/adr/0027-sockets-through-the-front.md)). The front
  accepts a WebSocket at its own paths and hands it to an actor of the
  app, so a room class can be `internal` and needs no public `/actor/`
  address. The host marks an upgrade to the front with
  `x-wasmkeep-upgrade: websocket`; the front answers with three
  `x-wasmkeep-handoff-*` headers (class, name, path), built by
  `front::hand_off(class, name, path)` in Rust and `handOff(...)` in
  TypeScript, with `is_websocket` / `isWebSocket` to tell an upgrade. The
  host stops the front's instance, frees its slot, and opens the socket on
  that actor as an inside caller; each socket keeps that mark through
  hibernation. A refused hand-off is an HTTP error (404, 400, 403 with the
  actor's reason, 503), never a socket that opens and closes. Between
  nodes the hand-off is relayed signed, with the front's caller and the
  upgrade mark signed, and only to nodes that announce the new heartbeat
  word `handoff`. `examples/todo-front` gains `/api/live`, a socket
  handed to the signed-in user's `internal` list.
- Behaviour changes: the front sees `x-wasmkeep-upgrade: websocket` on
  WebSocket upgrades; a front's answer to an upgrade with the three
  hand-off headers opens a socket instead of reaching the client; a
  WebSocket upgrade refused because its actor is unavailable (or a value
  it requires is not set) now carries `Retry-After: 1`; outbound HTTP
  answers, to actors and fronts alike, lose the host's `x-wasmkeep-`
  range (headers and trailers), as `actors.call` answers have since
  0.4.0, so no upstream can hand a socket off through a front that passes
  its answer on. Actors and built fronts are unchanged.
- In a cluster, the close events of the sockets a `delete-self` closed
  (under an `existing` or `internal` class) no longer run on a new, empty
  instance of the deleted actor.
- **Several outbound HTTP requests at once** from the Rust, TypeScript and
  Go SDKs: `http::fetch_all`, `http.fetchAll` (QuickJS and StarlingMonkey)
  and `FetchAll` send a batch together and wait for all of it, one result
  per request in input order, at most 16 open at once (the host's limit per
  actor; the rest start as earlier ones finish). `fetch`, `http.fetch` and
  `Fetch` are now a batch of one, with the same answers.
  [Languages](docs/languages.md#several-outbound-requests-at-once) says what
  each SDK does, Python, C, Zig, D and MoonBit included (no outbound HTTP
  helper yet).
- **A node whose lease writes fail while its other writes land** hands an
  actor over as soon as an event reaches it after its lease ran out (8 s
  after the send of its last acknowledged lease write, with the
  defaults; the lapse closes its WebSockets, so every actor with sockets
  open goes then), before
  the node sees the lapse: the release of the hold its actor dropped can
  land, and another node takes the actor at once, without a fence. That
  was already so, and is safe by ordering (the node stops acting before
  it sends the release, and the next owner acquires only after the
  release landed), but ADR 0020 said otherwise and nothing showed it. It
  is now documented ([ADR 0020](docs/adr/0020-one-lease-per-node.md),
  section 1), counted on the releasing node in
  `wasmkeep_releases_after_lapse_total` (a lower bound: a release whose
  reply was lost is not counted) with a warning in its log
  ([monitoring](docs/monitoring.md#failovers)), and pinned by a cluster
  test and a simulation (`madsim_early_release`).

### Known limits

The limits listed for 0.4.0 still hold, except the first: the front now
accepts a WebSocket at its own paths. Also:

- Fronts, `call-many` and the hand-off helpers are in the Rust and
  TypeScript SDKs only; several outbound requests at once are in Rust,
  TypeScript and Go (Python, C, Zig, D and MoonBit have no outbound HTTP
  helper yet).
- A hand-off needs 0.4.1 on the front's node and on the room's: during
  an upgrade from 0.4.0 a hand-off to a room on a 0.4.0 node gets a 503.

### Install and verify

[Install](README.md#install) downloads a binary or runs the image.
[Single node](docs/deploy/single-node.md#1-install-the-binary) shows the
cosign check, the same for every file of the release;
[Compose](deploy/compose/README.md) checks the image.

## 0.4.0

**An app is one thing.** An app's classes and its front are deployed,
versioned and rolled back together, and the app owns its actors' state:
each app keys its actors under its own root in the bucket, so two apps
never share an actor, and a one-time migration moves a bucket prefix
written by 0.2 or 0.3 there. The front, a stateless component deployed
with the app, receives every request outside `/actor/` and calls the
app's actors, several at once with `call-many`. A project file,
`wasmkeep.toml`, says what the app is, for `deploy` and `dev`, with
classes `internal` unless it says otherwise. Load you can see: actors,
sockets and events per node and per app in `cluster status` and the
metrics. A WebSocket room that hibernates wakes where its sockets are,
so a call through another node keeps its clients connected. `wasmkeep
cluster diagnose` checks that a bucket does what WasmKeep relies on.
Still a **pre-alpha pre-release**: for trying WasmKeep, side projects
and staging, not production. The interface between a component and the
host stays `wasmkeep:actor@0.2.0`, with the worlds `front` and
`front-core` and the interface `calls` added: a component built for an
earlier release runs as it is. Fronts and `call-many` are in the Rust
and TypeScript SDKs first. See the [roadmap](ROADMAP.md) for what comes
next.

**Upgrade: stop-all.** Every node is stopped for a one-time migration of
the bucket layout ([upgrading to 0.4.0](docs/deploy/upgrading-to-0.4.md));
no rolling upgrade from 0.3.x.

Soaked on three nodes against a real bucket, on a bucket prefix migrated
to the new layout, a node killed every three minutes, for two hours on
this release's code (commit `e55c152`; later commits change tests and
these notes only): 39 kills, 443,092 acknowledged durable writes, none
lost or duplicated; failover p50 17.1 s, p99 21.0 s, max 22.7 s; no
alarm missed; no stale read after a takeover; a restarted node ready
again within 0.3 s
(`bench/results/2026-11-14-e55c152-soak-ovh-bhs-3vps-2h-0.4.0-rc.csv`).
An earlier two-hour soak on the code of app-owned state and the
migration (commit `7e03c05`) gave the same picture
(`bench/results/2026-11-14-7e03c05-soak-ovh-bhs-3vps-2h-0.4.csv`).

### What changed

- **`wasmkeep.toml`: the app is what the file says**
  ([ADR 0026](docs/adr/0026-the-project-file.md),
  [reference](docs/project-file.md)). A project file names the app, its
  front, its classes with their rule (`internal` unless it says
  otherwise), configuration file and required names, and a build command
  for each part. `wasmkeep deploy --bucket ...` in its directory (or with
  `--project PATH`) runs the builds, prints every change before it
  switches, and deploys exactly the file: a class or front the file no
  longer has is removed, and configuration or required names it does not
  give are removed. Every class's rule is written in the version, `open`
  included (manifest format 3, now also without a front). Unknown keys
  are refused with their line and column. `--rollback` runs no build.
  `wasmkeep dev` with no crate directory runs the file: the front and the
  classes with their rules, local values from `.env.local`, rebuilt from
  each part's `watch` paths, for any language with a build command.
  **Behaviour change:** in a directory with a `wasmkeep.toml`, `deploy`
  refuses `--actor`, `--access`, `--config`, `--requires` and the front
  flags, and `dev` refuses crate directories, `--access` and `--env`;
  pass `--no-project` to use them. Deploys with flags elsewhere are
  unchanged, their default of `open` included. A build runs without
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`:
  the deploy's bucket credentials are not the build's, and a build that
  needs credentials of its own takes them from a profile or a file.
- **A WebSocket room wakes where its sockets are**
  ([ADR 0024](docs/adr/0024-socket-home.md)). A room that hibernates with
  sockets open keeps its ownership record, so an event reaching it through
  another node (a front's `actors.call`, a request, an upgrade) is relayed
  to the node holding its sockets and wakes it there, at a new generation:
  its clients stay connected. Before, the room woke wherever the event
  landed and its sockets closed with 1012. The record is released when the
  room's last socket goes, and by a drain, a move, a lapse of the node
  lease or a clean stop. Socket classes may now be reached through the
  front on a cluster. A room parked this way is free about 15 to 20 s
  after its node dies, as a resident actor, instead of at once. New
  metrics: `wasmkeep_parked_records`, `wasmkeep_parked_wakes_total` and
  `wasmkeep_parked_releases_total{reason}`; the owner sweep no longer
  reads the record of a parked room each minute (one pass in ten, as a
  safeguard). No format changes: a node of an earlier version beside one
  of this version keeps closing its own sockets as before.
- **`wasmkeep cluster diagnose` checks a bucket.** It runs, through the
  nodes' own bucket code, what WasmKeep relies on: conditional creates
  and replaces (one winner among simultaneous creates, and among
  simultaneous replaces of one version, a stale, deleted or overwritten
  version refused, a read's version accepted), reads right after
  writes, overwrites and deletes, listings that show a new key and drop
  a deleted one (the lag is measured) and return more than one page,
  deletes of absent keys, a 16 MiB round trip, last-modified order and
  precision, and this machine's clock against the bucket's. One line per
  check, then `safe for WasmKeep` (exit 0), `not safe: ...` (1) or no
  verdict (2, also for a safe run whose cleanup failed); `--json` for
  scripts. It writes only under a scratch prefix of its own
  (`run-<time>-<pid>/` in `diagnose/`, or in `--prefix-for-test`) that
  must be empty, and deletes it afterwards even when a check fails. The
  bucket requirements, how to run it and the providers checked so far
  (moto and OVHcloud Object Storage) are in
  [Buckets](docs/deploy/buckets.md).
- **Fronts in Rust and TypeScript.** The Rust SDK has a `front` module
  (from world `front-core`): `actors` and `env` as in an actor,
  `export_front!`, and `http::respond_with`. A front crate depends on
  `wasmkeep-sdk` with `default-features = false`: the new default feature
  `actor` holds the actor world (storage, alarms, WebSockets, `Actor`,
  `export!`, `kv`, `queue`, `workflow`), which a front must not import.
  Actors keep the defaults and change nothing. The TypeScript SDK has
  `@wasmkeep/sdk/front` (`defineFront({ fetch })`) and `wasmkeep-ts build
  --world front`. Both have the helpers `caller()` (`Front`, `Actor`, or
  `Outside`; only the exact `<tenant>/_front/main` is the front), `host()`,
  `scheme()` (`https` when the first `X-Forwarded-Proto` value is) and
  `unavailable(err)` (503 with `Retry-After: 1` for `failed` and
  `timeout`, 500 otherwise, with a generic body), exported for actors too.
  TypeScript requests gain `authority`, `headerList`, and bounded body
  reads: `req.bytes(limit)` and `req.text(limit)` return `undefined` for
  a body longer than `limit` bytes, having read at most `limit + 1` of it,
  chunked or not. Example:
  [`examples/todo-front`](examples/todo-front) (Rust front and `internal`
  class) and [`examples/ts-todo-front`](examples/ts-todo-front). Python,
  Go, C, Zig, D and MoonBit fronts come later
  ([ADR 0023](docs/adr/0023-the-front.md)).
- **Calling several actors at once.** A new interface,
  `wasmkeep:actor/calls`, imported by worlds `actor-core` and
  `front-core`: `call-many(list<(address, request)>)` starts up to 16
  calls together and returns one `result<response, call-error>` per
  entry, in input order, once all have answered or the batch's one
  deadline passed (an actor's call deadline, a front's call deadline). A
  front gathering four slow actors pays about one round trip, not four.
  Each entry is an `actors.call` in every other respect: caller value,
  chain (an entry naming the caller is `reentrant`), routing and signed
  hops between nodes, and from a front, its count against the per-actor
  bound and in `wasmkeep_front_calls_total`. The calls a node's fronts
  have waiting at once are now at most their slots (`front busy: too
  many front calls waiting on this node`), so batches hold no more actor
  instances than single calls could. A batch of more than 16
  starts nothing and fails every entry with `failed("too many calls:
  ...")`; its requests together, and its responses together, are capped
  at 16 MiB (`too-large`). Two callees of one batch that call each other
  wait until the deadline (`timeout`). Rust: `calls::call_many` (also
  `wasmkeep_sdk::front::calls`); TypeScript: `actors.callMany`, which
  returns a `CallError` per failed entry instead of throwing. Other SDKs
  later. The package stays `@0.2.0`: built components do not import the
  interface and run unchanged; one that imports it needs this release.
  The todo-front examples gain `GET /api/team`, every user's count from
  one batch ([ADR 0025](docs/adr/0025-calling-several-actors-at-once.md)).
- **An actor's `actors.call` gives up before its own event is cut.** A
  call from an actor now fails with `timeout` while 5 s of the caller's
  event wall remain (a fifth of a wall shorter than 25 s), as a front's
  call does; before, it waited the whole wall from
  when it started, so the caller's event was always cut first and its
  client got the failed event's answer instead of what the guest made of
  the `timeout`. A batch's entries share that deadline, so the ones that
  answered keep their answers.
- **`wasmkeep cluster status` shows each node's load**: ACTORS, SOCKETS
  and EV/MIN (events per minute over the last minute or more) per live
  node, and ACTORS per app, summed over its live nodes; `actors`,
  `sockets` and `events_per_min` in `--json`, `null` when unknown. Nodes
  say it on a new last line of their heartbeat, which nodes of 0.3.0
  never read; a node that is not live, or of an earlier version, shows
  `-`.
- **Every hop between nodes names its app, and a node refuses another
  app's.** A forwarded request, a relayed WebSocket upgrade and a call
  between nodes carry `x-wasmkeep-app: tenant/app`, the sending node's
  app, covered by the signature on signed calls. A node answers a hop for
  an app it does not serve with 503, `Retry-After: 1`, "not this app's
  node", before reading its body, and the actor does not run. A client's
  header is never believed or passed on: it is removed from what clients
  send to actors and from what guests send, and never reaches an actor. `serve` without `--app` (classes given on
  the command line) runs as the implicit app `default/default`, and says
  so in its heartbeat (it said `default/` before); its keys are unchanged
  ([ADR 0022](docs/adr/0022-app-owned-state-and-the-one-time-migration.md)).
  Nodes of earlier versions send no app: see Upgrading below.
- **`actor move` names the actor's app**: `wasmkeep actor move --app
  acme/shop room/lobby --to node-c`. Without `--app`, the actor is written
  `default/CLASS/NAME`, of the implicit app; another tenant in front
  (`acme/room/lobby`) is refused with a message asking for `--app`. A
  target serving another app gets a warning
  ([moving one actor](docs/cluster.md#moving-one-actor)).
- **Metrics name the node's app, and `wasmkeep_info` its version.**
  Every series with a `class` label (`wasmkeep_events_total`,
  `wasmkeep_event_duration_seconds`) also carries `tenant` and `app`: the
  app the node serves, or `default/default` without `--app`. This changes
  those series' identity: selectors that match every label exactly, and
  recording rules or dashboards that list all of them, need `tenant` and
  `app` added; `sum by (class)` and selectors on some labels keep
  working. The new gauge `wasmkeep_info{version,tenant,app,node}`, always
  1, shows which version each node runs (`node` only in a cluster); other
  series are unchanged ([metrics](docs/monitoring.md#metrics)).
- **Series from zero, and rules for failover waits and refusals.**
  Counters whose labels take a fixed set of values are on the metrics
  page from the node's start, every series at 0:
  `wasmkeep_failover_waits_total`, `wasmkeep_bucket_requests_total`
  (`status="error"` included), `wasmkeep_event_cuts_total`,
  `wasmkeep_forwards_total`, `wasmkeep_signatures_refused_full_total`,
  `wasmkeep_websocket_owner_closes_total`,
  `wasmkeep_websocket_sweep_unreadable_total`,
  `wasmkeep_parked_releases_total` and the front's two counters, so
  `increase()` counts the first event. `wasmkeep_not_ready` has one series
  per reason, 1 for the reason the node is not ready and 0 for the others,
  where it had a single series only while not ready: count not-ready
  nodes with `count(wasmkeep_not_ready == 1)`, as the dashboard now does.
  `deploy/prometheus/alerts.yml` adds `WasmKeepFailoverWaitsFailed`
  (requests kept for a takeover that got a 503: `expired`, `over_cap`),
  `WasmKeepAdmissionRefused` (5 minutes of `capacity`, `overloaded` or
  `wrong_app` refusals) and `WasmKeepAdmissionUnavailable` (15 minutes of
  `unavailable`, which ticks briefly while nodes catch up with a deploy or
  a secrets change); the Grafana dashboard charts both in a new row
  ([alerts](docs/monitoring.md#alerts-worth-having)).
- **A build names its commit.** A build from a git checkout reports
  the release and its commit, `0.4.0+<commit>` (`wasmkeep --version`, its
  heartbeat, so the VERSION column of `cluster status`, and
  `wasmkeep_info{version}`); a build of a release's tag, or one without
  git (a source tarball, a container image built locally), reports the
  release alone. Before, every build reported the release alone. The usage report still sends the release version alone.
- **Clock skew, one figure.** The pages that gave the lease timings'
  tolerance as "a few seconds" now say what the code allows, as
  `cluster diagnose` does: 1 s between nodes, and between a node and the
  bucket.
- **Clearer command and start messages.**
  - The first `wasmkeep deploy` of a new app no longer prints that access
    rules now come with deploys; only an app deployed before they did is
    told, once.
  - Nodes log their access rules as one INFO line per start and per
    deploy (`access rules (deployed): classes open to outside requests:
    counter; existing actors only: hub`), instead of a WARN that every
    class is open and a line per restricted class. A node following an
    app that never deployed rules still warns.
  - `cluster status` shows `-` in STATE for a node that is not live
    (fenced, released or stale), as it already did for its load; LIVE
    says why. `state` is `null` in `--json` for such a node.
  - A node's load is read as each heartbeat is written, with its drain
    state of the same moment: ACTORS lags by at most one heartbeat (an
    actor just taken over shows at the next one), and a `drained` node no
    longer shows the actors it just handed over.
  - `cluster drain` says the node reports `draining`, then `drained` once
    its actors are handed over, and that a small drain may go straight
    to `drained`.
  - A cluster node logs `checking that no other process runs node id a;
    ready in about 15 s` when its start check begins, and `no other
    process runs node id a: ready to take actors` when it ends.
  - Log lines name an actor as its app does, with the app as a field of
    its own: `app=demo/shop actor=counter/alice`, instead of
    `actor=demo/counter/alice` (tenant, class and name), in the guest log
    and every other line about an actor. Log queries on `actor=` need the
    new form.
  - A command whose output goes to a closed pipe (`wasmkeep cluster
    status --json | head`) exits quietly with status 141 instead of
    panicking with "failed printing to stdout: Broken pipe".
  - `serve --app` started before the app's first deploy waits for it
    (`waiting for the first deploy of demo/shop (wasmkeep deploy --app
    demo/shop --bucket s3://demo ...): this node starts serving when one
    lands`), reading `current` every 3 s as for new versions, instead of
    exiting with "nothing is deployed for demo/shop yet". It neither
    listens nor writes a heartbeat until then; nodes and the first deploy
    may now start in any order.
  - A deploy that changes nothing says `demo/shop: nothing changed:
    version V is already current (deploy N)` (it wrote nothing and `N` is
    unchanged), and a rollback says `rolled back demo/shop: FROM -> TO
    (deploy N)`, instead of the line of a new deploy. From a project
    file, the no-op line replaces `nothing changed: the deployed version
    is the file's`. Scripts that read `version V is current` after a
    rollback need the new line.
  - The warning when a deploy or rollback removes the front of an app
    with secrets gives the two commands to run in full, with the bucket
    and app filled in: `wasmkeep secrets list --bucket B --app T/A --key
    KEY_FILE` and `wasmkeep secrets unset --bucket B --app T/A --key
    KEY_FILE --front NAME...`.
  - `cluster status` shows front requests per minute per node
    (FRONT/MIN; `front_per_min` in `--json`, and a new
    `front_per_min=<n|->` key on the heartbeat's load line, which
    earlier readers skip), and whether each app's deployed version has a
    front (FRONT, `yes` or `no`; `front` in `--json`). EV/MIN still
    counts actor events only.
  - `deploy --rollback` prints `rolling back demo/shop to V:` above the
    changes it lists, and its note that a project file may now describe
    another version goes to stdout with them, before the `rolled back`
    line, instead of to stderr.
  - `wasmkeep serve` and `dev` write their log without colour codes when
    stdout is not a terminal (a file, a pipe, journald), and honour
    `NO_COLOR`; on a terminal they keep their colours.
  - The log line for unset required values names both ways to stop
    requiring them: `requires` in `wasmkeep.toml`, or `--requires
    CLASS=` / `--front-requires` without a project file (deploy refuses
    those flags beside one), and gives `secrets set` with `--class CLASS
    NAME` or `--front NAME`.
- **A move of a room parked with open sockets waits for its record's
  release**: one whose release did not land was reported done, its
  request deleted, while the room stayed. Once it lands and the target
  takes the room, the sockets left on the old node close with 1012 at
  once, not at the next owner sweep. An ownership record that cannot be
  decoded no longer stops every owner sweep pass at that room: it is
  passed over, logged once and counted in the new
  `wasmkeep_websocket_sweep_unreadable_total{read}`. A lapse or a clean stop no
  longer writes a second release for each parked room whose sockets it
  closed ([ADR 0024](docs/adr/0024-socket-home.md)).
- **A drain or a move no longer waits until the node stops for an actor
  whose ownership write went unanswered and landed late**: the node now
  watches such a record for 30 s and releases it if the write lands
  ([ADR 0020](docs/adr/0020-one-lease-per-node.md#3-the-ownership-record),
  amended 2026-11-14).

### The front, host side

The stateless component given to `serve` becomes the app's front
([ADR 0023](docs/adr/0023-the-front.md)). It ships with the app's deploy:
see the next section.

- **The front calls actors.** The component is linked with `actors` and
  `env` besides WASI and `wasi:http` (the new WIT worlds `front-core` and
  `front`; the package stays `0.2.0` and world `actor` is unchanged, so
  built actors and built stateless components run as they are). Its
  `actors.call` reaches the `--actor` classes as an inside caller:
  `internal` classes included, and the callee sees `x-wasmkeep-caller:
  default/_front/main`. Without `--actor`, its calls fail with
  `invalid-address`. Calls to an actor on another node are signed hops, as
  an actor's.
- **`serve --front-env FILE`** gives the front its values (`env.get`), as
  `--env CLASS=FILE` does for a class; `--env _front=FILE` is refused.
- **Its own limits.** `--max-front-requests N` front requests at once (by
  default a tenth of `--max-instances`, rounded up, beside actors, and the
  whole pool on a node that serves only a component): past it, 503 with
  `Retry-After: 1`, without running the front; resident actors get the
  rest of the pool. A quarter of those slots may wait on one actor at
  once: past it the call fails with `failed("front busy: ...")`. A call
  from the front gives up with `timeout` while 5 s of its 30 s wall remain.
  The front's CPU budget is its own flag, `--front-cpu-budget-ms` (50 ms by
  default); `--cpu-budget-ms` is the actors' only.
- **Metrics**: `wasmkeep_front_requests_total{tenant,app,outcome}`,
  `wasmkeep_front_request_seconds`, `wasmkeep_front_slots_in_use` and
  `wasmkeep_front_calls_total{tenant,app,outcome}`
  ([metrics](docs/monitoring.md#metrics)); a client that leaves before
  the end of its answer counts as `outcome="client_gone"`.

Behaviour changes:

- With `--app`, a component on the `serve` command line is refused at
  start; such a node answers 404 outside `/actor/` until its deploy brings
  a front.
- Without `--app`, the component gets `actors` and `env`.
- A client's `x-wasmkeep-*` headers and trailers no longer reach the
  stateless component, and its own `x-wasmkeep-*` response headers and
  trailers no longer reach the client. The host removes them silently:
  the component may set them without an error.
- A client's `x-wasmkeep-*` headers no longer reach an actor at
  `/actor/...`, the SDKs' key-value and queue names included (before,
  only the names the host reads were removed); the forwarded mark still
  does.
- An answer to `actors.call` no longer carries any `x-wasmkeep-*` header
  (such as `x-wasmkeep-node` when another node answered), nor the hop's
  framing headers (`transfer-encoding`, `connection` and the like; the
  body is whole, and `content-length` stays), for actors too.
- A client that leaves before the end of its answer stops the stateless
  component's instance and frees its slot; a whole answer (its declared
  length sent, its trailers, or no body: `HEAD`, 204, 304) lets it run
  on, up to its wall.
- No free instance for the stateless component answers 503 with
  `Retry-After: 1`, no longer 500.
- `serve --app --max-instances 1` is refused at start: an `--app` node
  keeps slots for the front its deploy brings, beside an actor.
- The stateless component's CPU budget is `--front-cpu-budget-ms`, no
  longer `--cpu-budget-ms`.
- A guest's own `x-wasmkeep-*` headers on `actors.call` no longer reach
  the callee, for actors too (before, a local call passed a guest-set
  `x-wasmkeep-forwarded` or `x-wasmkeep-node` on unchanged), except the
  four the SDKs' key-value and queue clients send
  (`x-wasmkeep-kv-expect`, `x-wasmkeep-kv-ttl-ms`, `x-wasmkeep-kv-durable`,
  `x-wasmkeep-queue-delay-ms`).
- `/actor/...` no longer reaches a stateless component on a node without
  actors: it answers 404.
- A `1xx` status from the stateless component becomes a 500.
- The guest log names the stateless component `actor=_front` instead of
  `actor=stateless`.

### The front in deploys

An app's front ships in its version, with the classes
([ADR 0023](docs/adr/0023-the-front.md),
[deploying the front](docs/cluster.md#deploying-the-front)).

- **`wasmkeep deploy --front PATH`** sets the front, `--no-front` removes
  it, and without either the current one is kept (copied inside the
  bucket). `--front-config FILE` and `--front-requires NAMES` are its
  `--config` and `--requires`, kept by later deploys, removed with an empty
  value. `--rollback` conflicts with the four, and brings back the
  previous version's front with its classes. A first deploy may give a
  front and no class.
- **Checked before anything is written**: the front must link against the
  front world, export the incoming handler and instantiate once (without
  values, required names or not); one whose start function traps or that
  needs more than the limits, one that imports `storage`, `alarms` or
  `websockets`, or one that exports an actor's `on-*` functions, is
  refused. `--config _front=...`, `--requires _front=...` and `--access
  _front=...` are refused too, naming the front's own flags.
- **The front's secrets stay when it goes**: `--no-front`, or a rollback
  to a version without a front, warns while the app has secrets that its
  `_front` entries remain (`wasmkeep secrets unset --front NAME...`
  removes them): a node older than the front cannot open a set with them,
  and a later front would read them.
- **`deploy` prints** `front: added`, `changed`, `removed` or `unchanged`,
  the front's values by name (`config _front: NAME added`), and each open
  class as `reachable at /actor/<class>/<name>, past the front`.
- **Nodes following the app (`serve --app`)** load the version's
  `_front.wasm` (digest checked), link it before taking any lock, and swap
  it in with the classes; a front that does not link is a version the node
  cannot apply (it keeps the previous one and reports not ready). Without
  a front, paths outside `/actor/` answer 404.
- **Its values** come from the same three layers as a class's: the
  deployed `--front-config`, the app's secrets in the new scope `_front`
  (`wasmkeep secrets set --front NAME`, `unset --front NAME`, `_front
  <name> <length>` entries in `set --file`, shown by `secrets list`), and
  the node's `--front-env`.
- **Required values**: while a name in `--front-requires` is not set, or
  the node cannot open the app's secrets, the front is not run and the
  node answers a generic 503 with `Retry-After: 1`; the missing names go
  to the log once and to the `unconfigured` outcome of
  `wasmkeep_front_requests_total`, never to the client.
- **Bucket**: a version with a front is written as manifest format 3
  (`front main <sha256>`, `config _front`, `requires _front`; it also
  accepts an explicit `access <class> open`), with `_front.wasm` and
  `_front.config` beside the classes, collected with their version.
  Versions without a front keep format 1 or 2, the same bytes and ids.
- **Heartbeats** announce the capability word `front` beside `take`. A
  deploy or rollback making a format 3 version current, and a secrets
  `set` or `reset` that gives the set its first `_front` entry, are
  refused while a live node of the app lacks it (for secrets, one that
  reads them), with no `--force`: such a node could not read the version,
  or any of the app's secrets.

### App-owned state

These change the layout in the bucket and on disk; they supersede the
second-app refusal and the migration guard listed under 0.3.0. See
"Upgrading to 0.4.0" before starting a node of this version
on a bucket that holds actor state.

- **Each app's actor state lives under its own root,
  `state/<tenant>/<app>/`**, beside `apps/<tenant>/<app>/`: history,
  ownership records, old-lease markers, the alarm index and move requests
  (`state/<t>/<a>/{actors,owners,leases,alarms,moves}/`). Each key keeps
  its tail, byte for byte; only its front changes. On disk the databases
  move to `<data_dir>/state/<t>/<a>/actors/`. Nodes given classes on the
  command line (`serve --actor`, `dev`) keep theirs under the implicit app
  `default/default`
  ([ADR 0022](docs/adr/0022-app-owned-state-and-the-one-time-migration.md)).
- **Two apps of one tenant share a bucket prefix safely.** The same class
  and actor name in two apps are two actors. `deploy` no longer refuses a
  second app of a tenant, `deploy` and `serve` no longer warn about apps
  sharing a prefix, and a node no longer refuses to start next to a node
  of another app. A node still refuses to start next to a live node of
  the version before (its heartbeat names `tenant/`).
- **`wasmkeep cluster migrate`** moves a bucket prefix written by 0.2 or
  0.3 into the new layout, once, while every node is stopped. Without
  `--apply` it is a dry run that writes nothing: it prints the app each
  class goes to, the nodes it sees and whether they may still run, object
  counts and an estimate. A class goes to the one app whose current
  version deploys it; a class in no manifest goes to the tenant's only
  app, or to `default/default` for the tenant `default` with no app (or
  only an app named `default`); a class two apps deploy, a tenant with
  several apps, or the tenant `default` with another app needs `--heir
  TENANT/APP`, which must name an app of the tenant (or
  `default/default`); the other apps start a shared class empty.
  `--apply` waits one node-lease window (16 s with the default timings,
  so that a node whose clock disagrees with the migrator's shows itself),
  copies server-side, verifies, then puts barriers in front of older
  binaries (token `3` in every app's `current`, a tombstone over every old
  ownership record, and one where an actor has history but no record),
  proves that no node ran, and commits each tenant
  (`cluster/migrated/<tenant>`). Move requests are not copied: a copy
  would renew them. It refuses while a node may still run and fences
  nothing; after a crash, run it again. Two runs at once stop each other
  before either commits a state the other undid. `--rollback` undoes it
  while no node of any version has started and no app was deployed
  since; after that, it is one-way. Nothing of the old layout is deleted
  by it. Exit codes: 0 done, 1 refused or aborted, 2
  partly committed ([upgrading to 0.4.0](docs/deploy/upgrading-to-0.4.md)).
- **`wasmkeep cluster migrate --remove-old`** deletes what a migration left
  in the layout before 0.4.0, for every migrated tenant: a dry run that
  lists it, then `--remove-old --apply`. It keeps the tombstones over the
  old ownership records for good, history younger than
  `--history-retention-secs` (3600 by default) and move requests not yet
  expired (5 minutes) for a later run, and never touches `state/`,
  `apps/`, `nodes/` or a tenant with no commit. It refuses while a run of
  migrate is unfinished, while the rollback would still work (no node
  started since; `--forgo-rollback` gives it up), and on any old-layout
  key written after the commit, an old record that is not a tombstone or
  history with no tombstone (a binary before 0.4.0 ran on the prefix),
  naming each key. Before its first delete it writes
  `cluster/removed/<tenant>`, after which `--rollback` refuses for good;
  a tenant with nothing to delete gets none. It stops, deleting nothing,
  if a `--rollback` or `--apply` ran meanwhile. It can be run again after
  a crash.
- **`actor move` runs the start check `serve` runs**: it refuses a tenant
  whose state is still in the layout before 0.4.0, printing the migrate
  command, instead of writing a request no node reads.
- **`wasmkeep_admission_refused_total` counts wrong-app hops** under their
  own reason, `wrong_app`: a hop from another node or a forwarded request
  naming another app (503 "not this app's node"), or no app (a node of an
  older version). The page now has five series.
- **`serve` and `deploy` of this version check the bucket before they
  write there**: they refuse while `cluster/migration` exists, and refuse
  a tenant whose state is still in the layout before 0.4.0, printing the
  command to run. Other commands that write to the bucket (`secrets`,
  `actor move`, `cluster drain`, `fence`, `forget`) refuse while
  `cluster/migration` exists, or when they cannot tell. `cluster status`
  reads on.
- **Token `3` in `current`.** Every deploy and rollback of this version
  writes it, as does `cluster migrate`; it means the app is marked (ADR
  0013: rules come with deploys, nodes refuse `--access` with `--app`)
  and its state is rooted. `serve --app` refuses a `current` without it:
  run `cluster migrate --apply`, or deploy once with this version.
  Versions before 0.4.0 cannot read it: their `serve --app` and `deploy`
  stop.
- **A node moves its local databases once, at start.** In a cluster the
  bucket is the truth: `<data_dir>/actors/<tenant>` goes aside to
  `<data_dir>/actors.pre-0.4/<tenant>`, and each actor restores from its
  new root on its first wake. Alone (`dev`, `serve` without a cluster) the
  local copy is the only one: it becomes the app's, if no app of the
  tenant has local state yet; otherwise the start is refused. One rename,
  never a copy; a file is left at the old path so an older binary fails
  instead of starting empty. Both folders present is refused, never
  merged.
- **Moves** are listed under the node's own root; a move written by an
  older `actor move` (`control/move/...`) is not read, and not migrated:
  request it again after the upgrade.

### Upgrading to 0.4.0

From 0.3.0, on a bucket prefix that holds actor state (a prefix last run
by 0.2.0 has the same layout and takes the same steps; read the notes
under 0.3.0 for the rest of that upgrade):

1. Freeze deploys, secret changes, `actor move` and drains (CI
   included).
2. Stop every node: the service units, not just the processes. Then back
   up the bucket.
3. Install 0.4.0 on every node, without starting it.
4. `wasmkeep cluster migrate --bucket s3://BUCKET/PREFIX`: read the plan;
   give `--heir` where it asks.
5. Run it again with `--apply` (and the same `--heir`).
6. Start every node, and check the app.
7. The same day: `cluster migrate --remove-old`, then `--remove-old
   --apply`.

The whole procedure is in [upgrading to
0.4.0](docs/deploy/upgrading-to-0.4.md). **One-way after the first
start.** Until a node of any version starts, `cluster migrate
--rollback` puts the old layout back for the older binaries. Once one
has started, the migration is one-way; the old keys stay in the bucket
until `--remove-old --apply`. Keep a backup from before the migration
until then. Lifecycle rules, access policies and backup
scripts written for `actors/<tenant>/` must move to `state/<t>/<a>/`.
Nodes that followed an app with `--access` and no deployed rules must
deploy those rules (`deploy --access`) and start without `--access`.

With or without actor state:

- Stop every node of a cluster, upgrade them all, start them all
  ([upgrading](docs/cluster.md#upgrading-wasmkeep)): nodes of this
  version refuse every hop from a node of an earlier one (a forwarded
  request, a relayed upgrade or a call, which carries no app) with a 503
  saying it came from a node of an older version. The other way, a node
  of an earlier version fails the signature of this version's calls:
  calls to `internal` classes, moves and alarm hand-offs fail, and other
  calls run there as requests from outside, with no calling actor.
- A node of this version started while a 0.3 node given classes on the
  command line is still live on the bucket prefix (its heartbeat names
  `default/`) refuses to start, and asks to stop every node and upgrade
  them together; so does a 0.3 node started next to a live node of this
  version, though its message speaks of another app of the tenant.
- `wasmkeep actor move TENANT/CLASS/NAME` becomes `wasmkeep actor move
  --app TENANT/APP CLASS/NAME` for an actor of a deployed app; scripts
  that move actors of `default/default` keep working.
- Components built for 0.1.0 to 0.3.0 need no rebuild. The SDKs are at
  `0.4.0` on their registries, with the server. Actors built with the
  Rust SDK keep its default features; a Rust front depends on
  `wasmkeep-sdk` with `default-features = false`.
- Dashboards, recording rules and exact selectors on the series with a
  `class` label add `tenant` and `app`; log queries on `actor=` use
  `app=TENANT/APP actor=CLASS/NAME` (both under What changed).

### Known limits

The limits listed for 0.3.0 still hold. Also:

- The front cannot yet accept a WebSocket at its own path and hand it to
  an actor: a room is still reached at `/actor/<class>/<name>` (planned
  for 0.4.1, [roadmap](ROADMAP.md#now)).
- Fronts and `call-many` are in the Rust and TypeScript SDKs only; the
  other SDKs build actors as before.

### Install and verify

[Install](README.md#install) downloads a binary or runs the image.
[Single node](docs/deploy/single-node.md#1-install-the-binary) shows the
cosign check, the same for every file of the release;
[Compose](deploy/compose/README.md) checks the image.

## 0.3.0

**Reliable enough to leave running.** This release fixes the known ways
a cluster stalled or lost an answer when a node or the bucket misbehaved,
keeps a request for a dead node's actor until the takeover instead of
refusing it, and adds the guides that running an application on a cluster
showed missing. Still a **pre-alpha pre-release**: for trying WasmKeep,
side projects and staging, not production. The interface between an actor
and the host is unchanged (`wasmkeep:actor@0.2.0`), and so are the SDKs'
APIs: a component built for 0.1.0 or 0.2.0 runs as it is. See the
[roadmap](ROADMAP.md) for what comes next.

Soaked on three nodes against a real bucket, a node killed every three
minutes: twelve hours on a release candidate (239 kills, failover p99
22.43 s, no acknowledged write lost or duplicated, no alarm missed;
`bench/results/2026-11-12-b849bfe-soak-ovh-bhs-3vps-12h.csv`), then three
hours on this release's code (59 kills, failover p99 20.9 s, the same
result; `bench/results/2026-11-13-648c2d1-soak-ovh-bhs-3vps-3h.csv`).

### What changed

- **A request waits for a takeover.** When an actor's node dies, a GET or
  HEAD without a body, or a WebSocket upgrade, for one of its actors is
  kept by the node that received it until the actor can be taken over (15
  to about 21 s after the dead node's last write, unchanged), then served,
  instead of being answered 503 meanwhile. A request with a body, an
  actor-to-actor call and a forwarded request still get the 503 at once,
  which still means it did not run. A client that leaves while its
  request is kept is dropped, and its request never runs. At most a
  quarter of the node's connection limit, and 64 per actor, are kept;
  beyond that, the 503 at once. `--failover-wait-secs` sets the wait
  (about 25 s by default, from the lease timing); 0 turns it off. Set the
  load balancer's server timeout above it.
  `wasmkeep_failover_waits_total` counts how each wait ended
  ([what a caller sees](docs/cluster.md#when-a-node-dies-what-a-caller-sees),
  [front door](docs/deploy/front-door.md)).
- **A snapshot upload is bounded, tried again after a failure, and
  counted.** The snapshot an actor's owner adds every 64 writes holds the
  actor while it uploads. The upload had no bound of its own, so a bucket
  that left it unanswered held the actor until the bucket client ended the
  request (30 s by default). It now gets one attempt, given up after 5 s
  plus a second per megabyte, 10 s at most. A snapshot that fails costs no
  write and fails no event, and is tried again once the actor has made one
  more write and 30 s have passed, then 8 writes later, then every 64; a
  failure used to put the next snapshot 64 more writes away. The node
  keeps these waits while an idle actor is out of its memory.
  `wasmkeep_snapshot_upload_failures_total` counts the snapshot uploads
  that were not acknowledged
  ([replication](docs/cluster.md#replication),
  [monitoring](docs/monitoring.md)).
- **A restore's reads have one deadline, a refused read is sent again,
  and failed restores are counted.** Restoring an actor from the bucket
  bounded each read but not the reads together, so reads that each stayed
  under their limit added up with the length of the history while every
  caller of the actor waited. The reads of one restore now end within
  30 s, plus a second per megabyte of what it reads and a second per
  eight objects. The clock runs only while the restore waits for the
  bucket to give it the object it applies next: the listing, work on the
  local disk and the wait for a turn among the node's other restores are
  not counted. Neither are the seconds that other restores' reads on the
  node add to the limit of a read (a second per megabyte in flight, 256 at
  most), so restores that read side by side after a takeover are not
  ended for each other's bytes; a restore alone on the node has no more
  than its own time. Running out of time is answered like a bucket that
  does not answer, a 503 with `Retry-After`, and leaves the local file as
  it was. A read the bucket refuses with an error a resend can get past
  (a 5xx or a broken connection, after the bucket client's own retries)
  used to fail the whole restore; it is now sent again after 0.5 s, then
  1 s, three tries per object. `wasmkeep_restore_failures_total` counts
  the restores that did not complete
  ([replication](docs/cluster.md#replication),
  [monitoring](docs/monitoring.md)).
- **A request body the handler left unread no longer costs the upload or
  the answer.** A handler may answer without reading the body. The server
  now reads and discards what is left, up to the body cap and for at most
  30 s, so a large upload is no longer cut off and, when the request came
  through another node, its answer is no longer lost. A body held back
  with `Expect: 100-continue` is not asked for, and a node that forwards a
  request does not pass `Expect` on ([concepts](docs/concepts.md)).
- **Between nodes, a WebSocket upgrade the owner never read is sent once
  more, and a forwarded request that was written is never sent twice.**
  An upgrade relayed to the actor's node that the node provably never read
  (it refused the TLS handshake, or the upgrade came back unsent on a new
  TLS connection) is sent once more while the client waits; it used to
  get a 503 asking the client to retry. Between nodes, the only other
  thing sent a second time is an `actors.call` the peer provably never
  read in the same way, once, as 0.2.0 already did after a refused
  handshake. A forwarded request is never sent again, whether its
  connection could not be opened or it was written into a connection that
  then failed: one that was written may have run on the owner, so the
  client gets a 503, which does not say whether it ran
  ([running a cluster](docs/cluster.md)).
- **A client that only listens no longer misses a room's messages
  without a close.** A room that hibernates keeps its WebSockets open on
  its node and releases its ownership record. When a request then woke it
  on another node, its sockets on the first node closed only one by one,
  each when its client next sent a message: a client that only listens
  stayed connected and silently missed everything the room said from then
  on. Now every socket of the room on that node closes with 1012 as soon
  as one of them sends, and an owner sweep, once a minute, closes the
  sockets of rooms another node took even if none of them sends. The
  sweep reads at most 5,000 records a pass, counted in
  `wasmkeep_websocket_sweep_reads_total`. A node's sockets also close with
  1012 when its lease runs out (8 s without a write reaching the bucket,
  with the defaults), before any other node can take its actors; nothing
  closed them before. A drain closes the sockets of hibernated rooms, and
  reports `drained` only once the node holds no socket. Each such close is
  counted in `wasmkeep_websocket_owner_closes_total`
  ([running a cluster](docs/cluster.md), [monitoring](docs/monitoring.md)).
- **A WebSocket the server closed stops at the close.** Its client used to
  keep it open by not answering the close, and its messages still ran
  events; a node draining waited on it forever. Now nothing it sends after
  the close is delivered, and it is dropped if its client has not answered
  within 5 s.
- **An idle WebSocket is pinged after 25 s** of silence from its client,
  instead of 60 s, so a load balancer's usual idle timeout of 60 s no
  longer cuts it first. The front door needs an idle timeout above 30 s
  ([front door](docs/deploy/front-door.md)).
- **A relayed WebSocket upgrade carries no `x-wasmkeep-*` header from the
  client.** The relay to the actor's node removed a fixed list of node
  headers; it now removes every header in that range, so a client cannot
  pass a marker only nodes may set.
- **Take and alarm hand-off calls between nodes keep their own record of
  used signatures**, so a flood of other node calls that fills the shared
  record (500,000 signatures at once) can no longer refuse the calls a
  drain and a move depend on. The take and hand-off record holds 50,000.
  Refusals because a record is full are counted in
  `wasmkeep_signatures_refused_full_total` and logged as a full record
  rather than as a replay.
- **A database set aside as `<name>.db.replaced` no longer has an older
  WAL beside it.** When a node replaces a local database with the bucket's
  copy and keeps the old file, a replacement without a WAL left the
  previous replacement's WAL next to the newer copy, where SQLite would
  apply it if the copy were opened for recovery. The previous copy's WAL
  and shared memory are now removed first.
- **`wasmkeep_admission_refused_total{reason}`** counts the requests,
  WebSocket upgrades and actor calls a node refused before their event
  ran: `access`, `capacity`, `overloaded` or `unavailable`
  ([monitoring](docs/monitoring.md#metrics)).
- **`deploy` refuses a second app of a tenant on a bucket prefix.**
  Actors are keyed by tenant, class and name, so a second app would share
  the first app's actors without a word; until now only a node refused to
  start, and only while a node of the other app was live. The first deploy
  of an app now lists `apps/<tenant>/` and refuses when another app there
  has a `current`, naming it and saying what to do: another prefix,
  another tenant when another owner runs the app, or, for an abandoned
  app, the keys to delete. Two apps of one tenant already deployed on one
  prefix are left as they were (a node of one still refuses to start while
  a node of the other is live), and `deploy` and `serve --app` warn about
  them by name; a third is refused. This lasts until apps own their state
  (planned for 0.4.0, [deploying](docs/cluster.md#deploying)).
- **A new app's tenant and app names follow the class grammar**,
  `[a-z][a-z0-9-]{0,63}`: the first `wasmkeep deploy` of an app refuses
  others and writes nothing. Actor addresses already required it of the
  tenant; the app name had no rule. An app deployed before keeps its name,
  and every later deploy and rollback of it works as before.
- **A bucket a later version migrated is refused.** Every command that
  opens a bucket first checks for the markers a later version writes while
  it moves actor state to a new layout (`cluster/migration`,
  `cluster/migrated/`), and stops with a message naming the marker. One
  read and one listing per command, bounded to 10 s.
- **The app model, in two decisions.**
  [ADR 0021](docs/adr/0021-the-app-model.md): an app is `tenant/app`, the
  unit of deploy, rollback, secrets and (from 0.4.0) state; the tenant is
  the owner of apps; 0.4.0 plans a front deployed with the app, app-owned
  state and classes `internal` by default with a project file, and later
  shared nodes for trusted tenants.
  [ADR 0022](docs/adr/0022-app-owned-state-and-the-one-time-migration.md):
  the layout of app-owned state and the one-time migration to it, planned
  for 0.4.0.
- **Guides for running a cluster**: what happens when a node dies and how
  a cluster scales ([failover and scaling](docs/failover-and-scaling.md));
  backing up and restoring a cluster's bucket
  ([backup and restore](docs/deploy/backup-and-restore.md)); the alerts
  [monitoring](docs/monitoring.md) recommends as a Prometheus rules file,
  [`deploy/prometheus/alerts.yml`](deploy/prometheus/alerts.yml); and an
  outbound tunnel in front of the nodes
  ([front door](docs/deploy/front-door.md#an-outbound-tunnel)).
- **Releases**: the npm job of the release workflow passed the tarball as
  a bare path, which npm read as a GitHub repository; it now publishes the
  file. See the correction under 0.2.0.

### Upgrading from 0.2.0

- Upgrade every node of a cluster together, as before
  ([upgrading](docs/cluster.md#upgrading-wasmkeep)). The formats in the
  bucket are unchanged.
- Components built for 0.1.0 or 0.2.0 need no rebuild. The SDKs are at
  `0.3.0` on their registries, with the server; their APIs are those of
  0.2.0.
- The front door: a server timeout above the failover wait (about 25 s by
  default) and an idle timeout above 30 s
  ([front door](docs/deploy/front-door.md)). `--failover-wait-secs 0`
  answers 503 at once, as 0.2.0 did.
- The first deploy of a new app refuses a tenant or app name outside
  `[a-z][a-z0-9-]{0,63}`, and a second app of the same tenant on the same
  bucket prefix. Apps already deployed keep deploying and rolling back.

### Known limits

The limits listed for 0.2.0 still hold:

- Not production-ready: soaked against Cloudflare R2 and OVHcloud Object
  Storage with nodes killed under load, nothing lost, but not yet carrying
  real users' traffic, and not run against AWS S3
  ([measured](docs/benchmarks.md#three-nodes-against-a-real-bucket)).
- Nodes of different versions are not supported in one cluster; one
  tenant per process ([security](docs/security.md#known-gaps)); no
  independent third-party security audit yet
  ([security](docs/security.md#audits)).
- Binaries are for Linux; on macOS and Windows, use the image or build
  from source. The Zig SDK is an archive, not yet a package `zig fetch`
  resolves; D and MoonBit are used from the source.

### Install and verify

[Install](README.md#install) downloads a binary or runs the image.
[Single node](docs/deploy/single-node.md#1-install-the-binary) shows the
cosign check, the same for every file of the release;
[Compose](deploy/compose/README.md) checks the image.

## 0.2.0

**The installable release.** With 0.1.0 the SDKs were used from a clone of
the repository; from this release each comes from where its language
expects it, and trying WasmKeep needs no toolchain. Still a **pre-alpha
pre-release**: for trying WasmKeep, side projects and staging, not
production. The interface between an actor and the host is unchanged
(`wasmkeep:actor@0.2.0`, a version of its own), so a component built for
0.1.0 runs as it is. See the [roadmap](ROADMAP.md) for what comes next.

### What is new

- **The SDKs install from their registries**, each at the server's
  version, `0.2.0`:

  | Language | Install | Then |
  | --- | --- | --- |
  | Rust | `cargo add wasmkeep-sdk` | [crate](crates/wasmkeep-sdk/README.md), [tutorial](docs/tutorials/first-actor.md) |
  | TypeScript | `npm install @wasmkeep/sdk` | `npx wasmkeep-ts build` ([package](sdks/typescript/README.md)) |
  | Python | `pip install wasmkeep` | `python -m wasmkeep build`, new in this release ([package](sdks/python/README.md)) |
  | Go (TinyGo) | `go get github.com/wasmkeep/wasmkeep/sdks/go@v0.2.0` | [module](sdks/go/README.md) |
  | C, Zig | `wasmkeep-c-sdk-0.2.0.tar.gz` and `wasmkeep-zig-sdk-0.2.0.tar.gz`, attached to this release | [C](sdks/c/README.md), [Zig](sdks/zig/README.md) |

  The crate, the npm package and the wheel are published from this
  release's tag once a maintainer approves each, so a registry can be a
  little behind this page. The server and every SDK carry one version;
  use an SDK with the server of the same version
  ([versions](docs/languages.md#versions)).
- **Prebuilt components**: the release carries `counter.wasm`, `kv.wasm`,
  `queue.wasm`, `workflows-orders.wasm` and `workflows-ledger.wasm`, built
  from the examples and signed like its other files. The
  [quickstart](README.md#quickstart) is now a download and one command,
  and the callers of the [key-value, queue](docs/kv-and-queues.md) and
  [workflow](docs/workflows.md#the-workflow-class) classes in other
  languages need no Rust toolchain. The notices of the libraries compiled
  into them are in `THIRD_PARTY_NOTICES-components.txt`. The binary's
  tarball has a short README of its own.
- **The C and Zig SDKs as archives**, signed like the other files: each
  SDK with the C bindings already generated, the WIT and the componentize
  script, and a README whose build command works in the extracted
  directory, without a clone or wit-bindgen. `WASMKEEP_SDK_VERSION` (C)
  and `wk.version` (Zig) carry the version.
- **A durable write on a cluster node is no longer synced to the local
  disk as well as uploaded.** `exec-durable` answers once the bucket holds
  the write, as it was documented to: one disk sync less on every durable
  write. The bucket is the only durable copy of such a write, and a node
  trusts a local file again only after checking it against the bucket. For
  whoever runs a cluster: start a node again on the same bucket and
  prefix, since after a crash or a power loss its local files may lack
  writes the bucket has ([replication](docs/cluster.md#replication)). A
  node without a bucket still syncs to its disk.
- **Languages**: Go through TinyGo moves from experimental to supported,
  with a full [Go SDK](sdks/go) and its counter, chat room and jobs app. D
  and MoonBit are experimental, each with an SDK, a counter and a chat
  room; a C# counter (componentize-dotnet) and a standard-Go counter
  (componentize-go) pass the shared tests.
  [Tiers and numbers](docs/languages.md).
- **Compared with celld**: the same counter on one node and on three, a
  node killed under writes, with a check for lost writes that gives every
  write a token of its own, repeats the takeovers with the killed node's
  disk removed, and includes a run that must lose writes
  ([WasmKeep and celld](docs/compared-with-celld.md),
  [benchmarks](docs/benchmarks.md#three-nodes-wasmkeep-against-celld)).
- **How releases are made**: a tag's release waits for CI to pass on the
  tagged commit (0.1.0 was tagged before its run had finished), and a
  version's image tag is written once. Publishing the release publishes
  the SDKs to crates.io, npm and PyPI from its tag, without stored tokens,
  each after a maintainer's approval ([releasing](docs/releasing.md)).

### Upgrading from 0.1.0

- Upgrade every node of a cluster together, as before
  ([upgrading](docs/cluster.md#upgrading-wasmkeep)). The formats in the
  bucket and the command line are unchanged.
- Components built for 0.1.0 need no rebuild. To move an actor's source
  to a published SDK, replace the path into a clone with the registry's
  package at `0.2.0`.
- The Go module's `v0.1.0` has only the key-value, queue and workflow
  clients; the `wasmkeep` package (hooks, storage, alarms) starts at
  `v0.2.0`.

### Known limits

The limits listed for 0.1.0 still hold:

- Not production-ready: soaked against Cloudflare R2 and OVHcloud Object
  Storage with nodes killed under load, nothing lost, but not yet carrying
  real users' traffic, and not run against AWS S3
  ([measured](docs/benchmarks.md#three-nodes-against-a-real-bucket)).
- Nodes of different versions are not supported in one cluster; one
  tenant per process ([security](docs/security.md#known-gaps)); no
  independent third-party security audit yet
  ([security](docs/security.md#audits)).
- Binaries are for Linux; on macOS and Windows, use the image or build
  from source. The Zig SDK is an archive, not yet a package `zig fetch`
  resolves; D and MoonBit are used from the source.

### Correction

Added after the release; the text above is as it was published.

- The npm package `@wasmkeep/sdk@0.2.0` was published without a
  provenance statement. The text above says the SDKs are published from
  the release's tag by the release workflow; for npm that did not happen:
  the workflow's npm job failed before it reached the registry, and the
  package was published from a maintainer's account instead. Later
  versions will be published by the workflow, with a provenance
  statement.

### Install and verify

[Install](README.md#install) downloads a binary or runs the image.
[Single node](docs/deploy/single-node.md#1-install-the-binary) shows the
cosign check, the same for every file of the release;
[Compose](deploy/compose/README.md) checks the image.

## 0.1.0

The first release, published as a **pre-alpha pre-release**: for trying
WasmKeep, side projects and staging, not production. See the
[roadmap](ROADMAP.md) for what comes next.

### What is in it

- **Actors**: WebAssembly components (`wasmkeep:actor@0.2.0` WIT world),
  one instance per name, events one at a time, a SQLite database each,
  hibernation, alarms that fire at least once, calls between actors,
  WebSockets that stay open while an actor sleeps, outbound HTTP limited to
  public addresses, and hot reload with `wasmkeep dev`.
- **Clusters**: several nodes on one S3-compatible bucket with conditional
  writes, each actor on one node at a time, its database replicated to the
  bucket and restored on another node when its node dies (free 15 to about
  21 s after the node's last write, then the restore). One lease per node,
  checked in deterministic simulation. Mutual TLS between nodes, required
  by default.
- **Operating a cluster**: `wasmkeep deploy` (rolling, with rollbacks,
  access rules and configuration), `wasmkeep cluster status`, `drain`,
  `fence` and `forget`, `wasmkeep actor move`, `wasmkeep secrets` (sealed
  in the bucket), garbage collection of old history in the bucket,
  Prometheus metrics, health and readiness endpoints, and a Grafana
  dashboard.
- **Languages**: Rust (recommended); Zig and C/C++; TypeScript (QuickJS
  by default, StarlingMonkey as an option) and Python; Go through TinyGo
  (experimental). [Tiers and numbers](docs/languages.md).
- **SDK patterns on actors**: sharded key-value store, queues and durable
  workflows ([KV and queues](docs/kv-and-queues.md),
  [workflows](docs/workflows.md)).
- **Packaging**: binaries for x86_64 and aarch64 Linux (glibc 2.28 or
  newer), each with a CycloneDX SBOM and third-party notices; a
  distroless image for linux/amd64 and linux/arm64 at
  `ghcr.io/wasmkeep/wasmkeep:0.1.0`; all signed with keyless cosign. A
  three-node Compose example against MinIO in
  [`deploy/compose/`](deploy/compose/README.md).

### Known limits

- Not production-ready: soaked against Cloudflare R2 and OVHcloud Object
  Storage with nodes killed under load, nothing lost, but not yet carrying
  real users' traffic, and not run against AWS S3
  ([measured](docs/benchmarks.md#three-nodes-against-a-real-bucket)).
- Upgrade every node of a cluster together: nodes of different versions
  are not supported in one cluster
  ([upgrading](docs/cluster.md#upgrading-wasmkeep)).
- One tenant per process ([security](docs/security.md#known-gaps)).
- No independent third-party security audit yet
  ([security](docs/security.md#audits)).
- The performance targets on dedicated hardware are not measured yet;
  millions of actors per cluster are a goal, not a measurement.

### Install and verify

[Single node](docs/deploy/single-node.md#1-install-the-binary) checks the
binaries with cosign; [Compose](deploy/compose/README.md) checks the image.
