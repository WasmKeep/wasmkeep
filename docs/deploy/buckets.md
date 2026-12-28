# Buckets

Everything a WasmKeep cluster shares lives in one S3-compatible bucket:
the actors' databases, who owns which actor, the nodes' leases, deploys
and secrets. The cluster is only as safe as the bucket's guarantees, and
a store that accepts a request but quietly ignores one of its conditions
loses data with no error anywhere. `wasmkeep cluster diagnose` checks
those guarantees on a bucket before you trust a cluster to it.

## What WasmKeep needs from a bucket

| Guarantee | What relies on it |
| --- | --- |
| **Create if absent** (`PUT` with `If-None-Match: *`) is refused when the key exists, and exactly one of several simultaneous creates wins | The first ownership record of an actor, the alarm index, deploys: two nodes must never both believe they created the same record |
| **Replace if the version matches** (`PUT` with `If-Match: <etag>`) is refused on a stale version, a deleted object or a version from before a plain overwrite, accepted with the current version, whether it came from the write or from a read, and exactly one of several simultaneous replaces of one version wins | Node leases and ownership records ([ADR 0020](../adr/0020-one-lease-per-node.md)): a renewal, a hand-over or a fence lands only if nothing was written in between, and two nodes taking over one lease at once cannot both win |
| **Read after write**: a read right after a create, replace, overwrite or delete sees it, a `HEAD` too, and also when a read just before found the object absent: no cache in front of the bucket may keep a 404 | A node reads its own lease, records and snapshots back. And, for an app whose state is encrypted ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)), two changes of secrets key at once in opposite directions: each looks for the other's mark, and a mark that is not seen would let both delete, and lose the data keys. The commands that write or delete data keys try this first, and refuse a bucket that fails it |
| **Listings are strongly consistent after a write**: a listing that starts after a write was acknowledged shows it, every time. They stop showing a deleted key within seconds, and return every key past the first page (S3: 1,000 keys) | Restores: a node taking an actor over plans its restore from one listing of the actor's history, and after a voluntary hand-over it may list at once. A segment missing from that listing would make it restore an older head and fork the actor's history. Also heartbeats and peer discovery, the alarm index, garbage collection. And, for an app whose state is encrypted ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)), the end of a change of secrets key: a data key missing from a listing could be left under the old key alone |
| **Deleting an absent key** succeeds and removes nothing else | Garbage collection and the alarm index delete keys that may already be gone |
| **Large objects** (one `PUT` of a database snapshot) come back whole | Restores |
| **Last-modified times**, whole seconds at least, later for a write a second after another, the same in a head and a listing | Garbage collection, idle expiry and the waits of a restore measure ages by them; `cluster fence` checks this machine's clock against the bucket's |
| **The clock**: the bucket's time and each node's within the lease's allowed skew of 1 s | Leases are measured on each node's clock ([how](../cluster.md#how-it-works)) |

An app's [files](../files.md) live in the same bucket, under
`state/<tenant>/<app>/blobs/`, and need nothing more than the above.
Presigned downloads also need the bucket's endpoint reachable from
browsers (`--blob-link-endpoint` when the nodes reach it on a private
address, never a host under the app's own site); each node proves the
cases a download link relies on at start, and uses node links when that
proof fails. Two lifecycle rules are worth setting on a bucket that
holds files: abort incomplete multipart uploads after a day, and, if no
file must live that long, expire old objects under `state/*/*/blobs/`
([the bucket's own rules](../files.md#the-buckets-own-rules)). A streamed
write or an upload link reaches the bucket only once it is complete:
until then it is spooled on the node's data disk, within 1 GiB per app
and 4 GiB per process by default ([limits](../files.md#limits)), so leave
that much free beside the databases.

### Rules of the bucket

- **No expiry rule may match `formats/`**, and so no rule for the whole bucket. That
  is where an app's upgrade floor is, and the keys that open its state once it is
  encrypted ([before you encrypt](encrypted-state.md)). Nothing brings an app's state
  back without them. A rule under `state/*/*/blobs/`, as above, is another matter.
- Keep current objects under `usage/` for 13 months. Choose either
  WasmKeep cleanup or a bucket lifecycle rule. For WasmKeep, grant
  `s3:ListBucket` and `s3:DeleteObject` for that prefix. It removes up to
  1,000 old records per pass. For bucket cleanup, expire current objects
  under that prefix after 400 days. Include the cluster prefix, for
  example `prod/usage/`. You can withhold delete access there. A warning
  about that missing right is then expected. On a versioned bucket,
  set a separate rule for noncurrent versions under the same prefix.
- **Versioning is worth turning on**, where your provider has it: it brings back what
  was deleted or written over by mistake. The bucket then grows until a rule removes
  old versions; let that rule wait for as long as you need to notice
  ([bucket versioning](backup-and-restore.md#bucket-versioning)).

Every node also proves the first two at start, on a throwaway object
under `probe/`, and refuses to run on a store that ignores them. It asks for [the two
conditions of files](#the-conditions-of-files) there too, and runs without them. `cluster
diagnose` goes further, and measures what the start check cannot.

### Change history

From 0.25, grant the following rights under the configured bucket prefix
for [operator changes](changes.md). Scope them to `changes/TENANT/APP/`
where possible. Grant `changes/_cluster/` for node and prefix-wide work.
A node needs none of them to serve an app.

`backup create` and `backup prune` need no rights under `changes/`.
Create needs only LIST and GET on the source. Prune opens only the
archive. Grant the history write right for `backup restore`, including
`--resume` and `--abort`, in the target bucket.

| Role | Rights on history |
| --- | --- |
| Run a recorded command | Create objects with `s3:PutObject` and `If-None-Match: *`. The first create is required. The second saves the result. |
| Read one app | `s3:ListBucket` for that prefix and `s3:GetObject` on its objects |
| Read all apps | The same under `changes/`. For cluster changes alone use `changes/_cluster/`. |
| Remove expired records | Optional `s3:ListBucket` for the scope and `s3:DeleteObject` on its objects |

Before upgrading the CLI, add this statement to the operator's IAM policy
for `acme/shop` in `s3://example/prod`. Adjust the bucket, prefix and app.

```json
{
  "Effect": "Allow",
  "Action": "s3:PutObject",
  "Resource": "arn:aws:s3:::example/prod/changes/acme/shop/*",
  "Condition": {
    "StringEquals": { "s3:if-none-match": "*" }
  }
}
```

Use the same escapes as the app's object keys. For a tenant named
`_cluster`, use `%5Fcluster` under `changes/`.

Only a write can confirm this right. A deploy may finish its build first.
If the bucket refuses the first record, the CLI stops before uploading the app.

A 0.24 role may lack this grant. If an incident cannot wait, use
[`--allow-unrecorded`](changes.md#emergency-rollback-or-change).
The command still tries to save the intent. If the create fails, it
warns and proceeds without a confirmed record.

A writer without list or delete rights leaves expired objects in place.
Pruning uses the bucket stamps in the listing. It needs no read of the bodies.
Plain write permission can allow replacement. Enforce the create condition
in the bucket policy if supported. See [operator history](../security.md#operator-history).

## Connection choice

Nodes and commands prefer quick connections for small requests to the
cluster bucket. By default a node measures up to 32 HTTP/1 connections and a command up to eight
called lanes. If all are busy, the request goes straight to the shared
client. This overflow has no limit on simultaneous requests. No request
waits for a lane. The usual request timeout applies.

Uploads and byte ranges over 64 KiB, multipart parts and actor snapshots
use the shared client from the start. A download of unknown size can
hold a lane until the body ends or the caller drops it.

After several slow answers compared with a fast peer, the client
closes an idle connection. It waits at least 30 s before closing
another for speed. There are no extra requests. When all connections
are slow it keeps them. An explicit idle limit leaves at least one
place for overflow. With fewer than three idle places or with HTTP/2
enabled, all requests use the usual pool.

If this hurts your workload, set `WASMKEEP_BUCKET_PREFER_FAST=0` in the
environment of the command or restart the node with it set. Unset it
to turn the preference back on. This leaves an app's own S3 connection
alone. See [bucket metrics](../monitoring.md#bucket-requests) and
[how a connection is chosen](../adr/0061-bucket-connections.md).

## Running `cluster diagnose`

Run it from a node, or any machine with the nodes' `AWS_*` settings
([by provider](three-nodes.md#connection-settings-by-provider)) and
credentials that can read, write, list and delete:

```bash
wasmkeep cluster diagnose --bucket s3://wasmkeep-demo
wasmkeep cluster diagnose --bucket s3://wasmkeep-demo/prod --json      # for scripts
wasmkeep cluster diagnose --bucket s3://wasmkeep-demo --prefix-for-test diagnose/today
wasmkeep cluster diagnose --bucket s3://wasmkeep-demo --skip-paging   # no 1,001-key listing
```

It writes only under a scratch prefix of its own, `run-<time>-<pid>/`
in `diagnose/` below the URL's prefix (or in `--prefix-for-test`, also
below it), never at the prefix itself, so it can run beside a live
cluster without touching its keys, and two runs at once, even given one
`--prefix-for-test`, never share a folder. It refuses a scratch prefix
that already holds an object, and deletes everything it wrote when it
ends, whether the checks passed or not, and nothing else (an object
someone else writes there meanwhile is reported as left, not deleted).
A check cut short by its two-minute limit may have a write in flight
that lands later: the cleanup then waits a few seconds and lists once
more. If the cleanup fails, or takes more than two minutes, it says how
many objects are left and where.
A run takes a few seconds next to the bucket (the paging check writes
and deletes 1,001 empty objects; `--skip-paging` leaves it out).

```text
Bucket s3://wasmkeep-demo, writing only under s3://wasmkeep-demo/diagnose/run-1794637469714-478230/

pass   start-check           the check every node runs at start passes
pass   create-if-absent      create over an existing object refused; create after a delete accepted
pass   concurrent-creates    5 races of 8 simultaneous creates: one won each
pass   replace-if-match      current version (written or read) accepted; stale and deleted refused
pass   concurrent-replaces   5 races of 8 simultaneous replaces of one version: one won each
pass   read-after-write      5 of 5 reads right after a create were current (2 ms per write and read)
pass   read-after-overwrite  10 of 10 reads right after a replace or overwrite were current; an overwrite made the version before it stale
pass   list-new-key          5 of 5 new keys in the first listing after their write (slowest listing 1 ms)
pass   list-deleted-key      gone from the listing after 1 ms
pass   delete-absent         absent keys delete without error; a deleted key reads absent at once
pass   large-object          16 MiB round trip intact (write 0.0 s, read 0.0 s)
pass   last-modified         whole-second precision, writes a second apart in order; head and listing agree within 0 ms
pass   clock-skew            bucket minus this machine between -0.0 s and +1.0 s (nodes tolerate 1.0 s)
pass   list-paging           1001 of 1001 keys listed

cleanup: s3://wasmkeep-demo/diagnose/run-1794637469714-478230/ is empty again
required behaviour observed by these checks (not a proof of safety)
```

Each line is one check: `pass`, `warn` (it holds, with a value worth
knowing, such as a deleted key listed for more than a second), `FAIL` (a
guarantee is broken), `error` (the check could not finish: no answer, an
unexpected error) or `skip`. The last line is the verdict:

| Exit code | Verdict | Meaning |
| --- | --- | --- |
| 0 | `required behaviour observed by these checks (not a proof of safety)` | Every check passed (warnings included), and the scratch prefix is empty again. The checks sample the bucket's behaviour on a few keys; they cannot prove that it always behaves so |
| 1 | `not safe: <checks> failed` | The bucket broke a guarantee: do not run a cluster on it |
| 2 | `could not finish: ...`, or an error before any check | No verdict: the bucket did not answer, refused the credentials, or the scratch prefix was not empty. Try again |
| 2 | `required behaviour observed ...` after `cleanup FAILED` | As for exit 0, but objects are left under the scratch prefix: delete them by hand |

A bucket that does not answer is never reported as unsafe. The races
(`concurrent-creates`, `concurrent-replaces`) first open eight
connections, so that the eight writes of each race leave together, and
run five times on fresh keys. The bucket client retries a write that
gets a 5xx, 429 or 408; if the first attempt had landed, the retry of a
conditional write gets a 412. Each check that expects a write to succeed
reads the object back after a 412: holding the body just sent, the
write landed (a pass, with a note); holding the old body, it was
refused (`FAIL`); anything else is an `error`. Every check that lists after writing (`list-new-key`, five fresh keys
one at a time, `large-object`, `last-modified` and `list-paging`) needs
the first listing that starts after the writes were acknowledged to show
them: one that answers without them is a `FAIL` (not compatible), with
how much later a listing showed them. A listing that is slow but shows
them passes, and one that fails or does not answer within the check's
time is an `error` (no verdict), never a `FAIL`. A deleted key still
listed after a second is a warning, and a failure past ten seconds. Two writes back to back may list out of order by
less than the allowed clock skew (a warning: a store's servers stamp
them); the order that counts is that of writes more than a second
apart. The clock
check brackets four writes, spread over about a second, between
readings of this machine's clock, and compares the bucket's
last-modified times with them (the clock `cluster fence` checks against;
the HTTP `Date` header is not read). It fails only when the whole
interval is beyond the allowed skew, warns when part of it is, and then the clock
to fix may be this machine's: run it again from another. `--json`
prints the same as one object: `checks` (`name`, `status`, `value`),
`cleanup`, `verdict` (`safe` for exit 0, kept for scripts, `unsafe`,
`incomplete`), `summary` and
`exit_code`.

### One app: `--app`

`wasmkeep cluster diagnose --bucket URL --app TENANT/APP --secrets-key FILE` runs none
of the checks above, and writes nothing. It says whether this machine's credentials
and key file will do once the app's state is encrypted in the bucket. Run it on each
node: [what it checks, and what each line means](encrypted-state.md#check-it-cluster-diagnose---app).

### The conditions of files

Two more lines say whether the bucket honours `If-Match` where only an app's
[files](../files.md#writing-over-a-file) use it. If it does not, that is a warning, never `FAIL`:
the nodes send these requests without the condition, and the verdict and exit code are
unchanged.

| Check | What it shows |
| --- | --- |
| `delete-if-match` | A `DELETE` that names another version of the object is refused |
| `complete-if-match` | So is the completion of a multipart upload |

With `warn`, a delete of a file, or a write of more than 16 MiB, that the network delivers
late can undo a later write of the same file after its actor moved to another node. AWS S3 and
OVHcloud Object Storage document both conditions. Cloudflare R2 documents the second, and says
nothing of the first.

### Presigned-link checks

After the checks above, `cluster diagnose` runs a `blob-links` group that
asks whether the bucket can serve [files](../files.md) through presigned
links. Their failures are warnings, never `FAIL`: a node then uses node
links (`--blob-links node`), and the verdict and exit code are unchanged.

| Check | What it shows |
| --- | --- |
| `presigned-download` | A presigned download link serves the signed content type and file name, opens one key only, and is refused when a signed parameter is changed |
| `presigned-expiry` | A link signed for 2 s is refused after 4 s (the check waits for it) |
| `presigned-upload` | Always `skip`: uploads go through node links, because a presigned PUT cannot bind the size of what is uploaded |

`--skip-links` leaves the group out (all three then show `skip`).
`--link-endpoint URL` names the bucket's endpoint as browsers reach it,
for a bucket the nodes reach on a private address; without it,
`cluster diagnose` uses the endpoint `serve` would
(`--blob-link-endpoint`).

Checking that each live node answers on its health and cluster ports is
not part of it yet; `cluster status` shows the nodes the bucket knows.

## Providers checked

Each row is a run of `cluster diagnose` (all checks, paging included)
from the WasmKeep version shown. Other providers may well work; they
have not been checked this way yet. These runs predate the rule that
the first listing after a write must show it (0.4.0 accepted a listing
up to ten seconds late), so they are to be run again.

| Provider | Date | WasmKeep | Verdict |
| --- | --- | --- | --- |
| moto 5.2.5 (the S3 server of the test suites, in memory) | 2026-11-14 | 0.4.0 (a build of `main` before the tag), with `concurrent-replaces` | safe for WasmKeep |
| OVHcloud Object Storage (S3 API), from a VPS in the same region | 2026-11-14 | 0.4.0 (a build of `main` before the tag), with `concurrent-replaces` | safe for WasmKeep (three runs, the last with the races over warm connections: one winner in each race of eight creates and of eight replaces), listings within 14 to 210 ms, 16 MiB written in 0.7 to 1.7 s and read in 0.2 to 0.6 s, whole-second last-modified times |
| Cloudflare R2 | | | not checked yet |
| AWS S3 | | | not checked yet |
| MinIO | | | not checked yet |

R2 and OVHcloud also passed the storage, failover and cluster suites and
a soak ([three nodes](three-nodes.md#connection-settings-by-provider));
that is a separate test from this one.
