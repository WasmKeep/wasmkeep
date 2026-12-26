# Resuming destructive operations

`actor delete`, `app delete`, `actor restore` and `backup restore` print
`Operation ID: <id>` before waiting. Save that ID. If the terminal disconnects
or a wait ends, repeat the command with `--resume <id>` and the same bucket,
app and actor. A resume reads the original operation; it never submits another
actor request or selects a new app operation.

```sh
wasmkeep actor delete cart/alice --app acme/shop --bucket s3://live/prod --resume ID
wasmkeep app delete --app acme/shop --bucket s3://live/prod --resume ID
wasmkeep actor restore cart/alice --app acme/shop --bucket s3://live/prod --resume ID
wasmkeep backup restore --app acme/shop --bucket s3://live/prod --from s3://archive --resume ID
```

For actor restore, omit the original source selection (`--txid`, `--at`,
`--from`, `--from-env`) when resuming. For an unfinished backup restore, retain the original
source (and its `--from-env` file, if one was given), run, deployment choice
and in-place option. Its existing journal and
exclusive-lock recovery rules still apply: stop the previous CLI and allow
its outstanding bucket requests to expire before clearing an abandoned lock.

The head that a finished actor restore names can be a later one when you ask
again: if the node that restored the actor was lost before it had cleaned up, the
next one writes the outcome once more, with the head as of then. It is the same
restore, carried out once.

Actor outcomes remain beside their request keys for as long as a request may
wait (one hour for a delete, 50 minutes for a restore), then the node expires them. Reading an outcome does not consume it. After
expiry, an ID is unknown and nothing is filed. Unknown IDs never imply success
and never authorize a new delete or restore.

A pending actor delete ends `superseded` if a later operator restore or a
self-delete, expiry or other delete at or after the request's bucket time has
replaced the actor. The node checks the restored markers and the delete reset's
bucket time before changing data. Requests still have empty bodies.

App delete resumes must match the existing tombstone ID before continuing
cleanup. After recreation removes that tombstone, the old ID is unknown.
Backup restore resumes must match the active journal nonce. Once the journal
is gone, `apps/TENANT/APP/restored` answers done only if it holds that nonce;
a missing or different marker makes the ID unknown. These app markers follow
their existing lifecycle, rather than the actor request TTL.

## Allocator policy

On Linux/glibc, the CLI applies `--malloc-arena-max N` before starting worker
threads. It defaults to available parallelism clamped to 2..8 (2 if detection
fails). `0` skips `mallopt`, preserving glibc's default or environment policy.
Explicit positive values override `MALLOC_ARENA_MAX`; other platforms ignore
this setting. To manage the cap through a systemd service unit instead:

```ini
[Service]
Environment=MALLOC_ARENA_MAX=8
```

Add `--malloc-arena-max 0` to the unit's existing `wasmkeep` command. The
environment must be present when the process starts. A smaller cap can
reduce allocator retention at the cost of contention.

`serve --idle-memory-trim-secs 60` samples resident actors plus socket
sessions and trims at half the peak since the previous trim, or at zero.
Calls are serialized, run on a blocking worker, and are separated by at
least 60 seconds after completion. `0` disables trimming. Steady busy
activity does not trigger trimming on a timer. After it has compiled a component, at a start
without its cache or at a deploy, a node trims at once, whatever this says. See [socket limits](reference/socket-limits.md#room-memory-after-clients-leave)
and [allocator metrics](monitoring.md). These controls have no RSS target;
patched workstation runs paged and fleet measurement remains pending.
