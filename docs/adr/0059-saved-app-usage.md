# 0059. Saved app usage

Accepted, 2026-12-27.

## Context

A live counter starts over with the process. An operator needs to add the
work of several nodes, including a node that no longer serves the app.
Deleting an app must leave that work visible. Restoring a backup must
neither roll it back nor charge it a second time.

## Decision

Keep one object at
`usage/<tenant>/<app>/<YYYY-MM-DD>/<node>-<start>` under the cluster
prefix. Without a bucket, use the same path inside the data directory.
The date is UTC. The last hyphen separates the node id from a random
128-bit start id in 32 hex digits. A standalone server uses `standalone`.
A process that serves several apps uses each app's logical node id.

This is an operator record. Only the usage reader and its collector walk
this root. It sits outside `apps/`, `state/` and `formats/`. No restore,
recreation or change of owner transfers a counter. A restart never reads
an old total. The local layout marker stays at 1. Older servers ignore
the directory. The format extends the bucket with no upgrade floor or
capability word ([ADR 0043](0043-rolling-upgrades.md)).

### Text form

UTF-8, one line per number, with a final newline. The first line is
`wasmkeep-usage 1`. Each other line is a name, a space and a decimal
integer. For instance, the start of a record can read

```text
wasmkeep-usage 1
start 1798329600
closed 0
sample 1798329900
sample 1798330200
requests 72
```

- `start` is the start of the interval, in Unix seconds. Each `sample`
  is a checkpoint time in the same units. A replacement keeps previous
  successful checkpoints so a later write cannot hide a pause.
  `closed` is 1 at midnight or a clean stop and 0 otherwise.
- `requests` counts outside requests. `actor_ns`, `front_ns`, `sql_ns`
  and `resident_ns` count nanoseconds. Residence sums time across actors.
- `client`, `service`, `connector` and `bucket` each have two byte counts
  with suffixes `_sent` and `_received`.
- The call counts are `bucket_get`, `bucket_head`, `bucket_put`,
  `bucket_delete`, `bucket_list`, `bucket_copy`, `bucket_rename`
  and `bucket_multipart`.

All counters are unsigned 64-bit totals since the start of this interval.
There is at least one sample. Each other known field occurs once. A later
version may add lines. A reader skips unknown names and refuses missing
or malformed known fields. It adds each current object once.

### Writes and removal

Every five minutes the process takes a sample of its live counters.
At midnight it ends the old day and keeps that sample as the baseline
for the next day. It writes nothing for an all-zero day. A failed write
leaves the counters running. The next turn sends the latest total and
retries any failed final record from an earlier day still in retention.
The last write at shutdown has a two second budget for the whole process.

The lowest live node id among writers collects once a UTC day. With no
membership a server collects on its own. A pass removes at most 1,000
recognised keys dated before today minus 13 calendar months. Two passes
can race safely. An old day cannot be a new process's day.

## Consequences

A single shared counter would need coordination at every update. Separate
objects require more reads for a report. A local file is replaced by
rename. A bucket PUT replaces the whole object. Neither needs a journal
or a request on the serving path. A crash can lose the last five minutes
with successful writes. A write outage can lose more. A process that
never wrote may leave no evidence. See [coverage](../monitoring.md#saved-app-usage).
