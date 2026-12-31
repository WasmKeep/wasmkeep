# Local inspector

Run `wasmkeep inspect --app TENANT/APP --bucket s3://BUCKET/PREFIX`.
The bucket can instead come from `WASMKEEP_BUCKET`; credentials, endpoint
and region use the same `AWS_*` settings as `actor sql`. The command prints
its local address and the path of a private text file containing the launch
URL. Open that file in a local text editor and paste its URL into your
browser's address bar. The printed address alone does not authenticate.
`--port 8765` selects a port; the default is a free port.
`--bind ::1` selects IPv6 loopback. Every other address except `127.0.0.1`
is refused. Stop the command with Ctrl-C.

## Read the first page

For a read-only session, use credentials with LIST and GET only. The page
reads the bucket every five seconds while visible. It skips a turn if a
read is still running.
A failed read leaves the last values on screen with their age. A warning
names a partial read and gives the age of any values kept from before.

Read the warnings first. They include the checks from
[`cluster status`](cluster-operations.md). A card groups the nodes that
name the same process. A node with no process name gets its own card.
The age is the time since the last heartbeat. A silent node's old load
and drain state are unknown. The clock offset is relative to the bucket.
The certificate date is for HTTPS. TLS describes the cluster listener.

A live heartbeat alone cannot prove readiness. Check
`GET /_wasmkeep/ready` on each node before maintenance.
The page never contacts a node. It cannot tell which version of the app
each node loaded.

The selected app comes first. The deploy time comes from the bucket's
listing of `current`. The operator and previous version need a recorded
switch with the same version and sequence. Operators declare their names.
The page shows up to ten [changes](deploy/changes.md) per app and ten
for the cluster. It looks back 13 months and reads up to 30 app records
to find the switch. Each intent and outcome is limited to 64 KiB.
An unanswered intent has an unknown outcome. The record can have gaps.

[Usage](monitoring.md#saved-app-usage) is saved in samples. The page
reads up to 256 records per app for the current UTC day. A missing
sample can hide work. The page shows the same coverage warnings as
`app usage`. Give the reader access to `usage/`, `changes/` and
`formats/` for these details and the encryption settings.

Job times and results come from the saved scheduler history under
`state/`. The reader uses the same private local copy as SQL below,
with a replay limit of 16 MiB per job. It checks the app, deploy
sequence and job definition. A missing or different copy leaves the
result unknown. For encrypted jobs, supply the key for the selected
app with `--secrets-key FILE`. Refreshes can incur bucket read charges.

## Make changes from the page

Start the inspector in a terminal.

```bash
wasmkeep inspect --manage --app acme/shop --bucket s3://BUCKET/PREFIX --operator Lee
```

Open the launch link within one minute. The session ends after ten idle
minutes. Automatic refreshes do not extend it. Actor browsing and SQL
are off. Start a separate read-only session to use them.

Choose **Drain** or **Undrain** on a node, or **Roll back** on the
selected app. Read the preview. Press **Confirm** within a minute.
Check the same words in the terminal. Type the node ID or the full app
name, such as `acme/shop`, and press Enter within a minute. Any other
answer cancels the change. Only one change runs at a time.

A [drain](cluster-operations.md#draining-a-node) affects one node ID.
Each ID serves one app, even when a process runs several nodes.
The preview lists the other live nodes taking actors for that app.
At least two must remain. A pending drain excludes a peer even before
its heartbeat changes. Undrain needs no peers. Both actions require the
same node instance to be live at confirmation. The preview uses the
local clock. The final check uses the bucket clock. Heartbeats and drain
requests are separate objects. A peer can still stop after the check,
and somebody else can drain another node at the same moment. So the page
looks once more after its request, and says when fewer than two other
nodes serve the app, or when the node has started again. It does not take
the request back. It cannot see a node that stops later: check
`wasmkeep cluster status` before you stop the machine.

**Requested** means the marker is in the bucket. Watch the heartbeat for
`draining`, then `drained`. If nothing moves, check the node log.
Check for [witness copies](cluster-operations.md#an-actor-that-waits-for-its-witness)
before stopping the node.

A [rollback](cluster-deploying.md) copies the previous version into a
new deploy. Check the deploy number, classes, access rules and front, and
what changes of the site: files, redirects and headers.
A concurrent deploy stops the switch. If the outcome is unknown, check
`wasmkeep cluster status` and the recorded changes. **Do not repeat a
rollback.** It could take the app back another version.

Each change needs a saved [intent](deploy/changes.md). The operator
defaults to `WASMKEEP_OPERATOR`, then the login name. Use the command
line for an override such as `--force`, `--allow-reopen` or
`--allow-unrecorded`.

### Bucket permissions

Keep LIST and GET for the overview and the objects below. Paths are
relative to the bucket prefix. Grant only the writes you need.

| Action | Additional rights |
| --- | --- |
| Any change | PUT and GET under `probe/clock/` for the bucket clock. Allow conditional PUT under the history path for that action. |
| Drain | PUT on `control/drain/NODE` and `control/changed`. History uses `changes/_cluster/`. |
| Undrain | DELETE on `control/drain/NODE` and PUT on `control/changed`. History uses `changes/_cluster/`. |
| Roll back | GET on the previous version for the copy. PUT on new version objects, `current` with If-Match and `changed` under `apps/TENANT/APP/`. History uses `changes/TENANT/APP/`. |

History writes use `If-None-Match: *`. DELETE under `probe/clock/` lets
the inspector remove its probes. DELETE on the history path allows
cleanup of old records. A failed cleanup does not undo the change.
The inspector leaves old version cleanup to the next deploy.

## Classes and actors

Open **Classes and actors** for the selected app. It lists deployed
classes and classes with retained history. Choose an actor to read its
head, retained ancestry and recent history objects. Names use their
encoded bucket form. Pages hold 50 names in lexical order. Concurrent
changes can affect later pages. Discovery stops above 10,000 objects
per listing. The reader caps current, manifest and heartbeat bodies
at 4 MiB. The page loads no outside resources.

## Read-only SQL

The SQL box uses the same verified, lease-free bucket export and constrained
SQLite reader as [`actor sql`](actor-data-access.md). It neither wakes an
actor nor writes to the bucket. It shows the actor as the bucket has it: a
write that a node has committed and not uploaded yet is not yet in the
bucket, and not on the page. That is the usual case for a moment in a class
with batched or [gated](what-saved-means.md#opt-in-to-gated-writes) writes. Use bucket credentials restricted to LIST
and GET. SQL runs on a temporary local plaintext copy, removed when the
query completes (a `0600` file in a `0700` directory). Interruption while a SQL worker owns the copy, or forcibly
killing the process, can leave scratch files. Only one bucket operation runs
at a time.

One statement may return at most 10,000 rows and 16 MiB of results, with
1 MiB per value. Execution stops after five seconds. Writes, PRAGMAs, extension loading, host tables and schema
tables are denied. Export is capped at 2 GiB and uses the existing replay
checks and retry deadlines. Integers are JSON decimal strings to preserve
64-bit precision; blobs are base64 objects. Hashed long actor names cannot
be reversed: use `actor sql` with the original name for those actors.

For an app whose state is [encrypted in the bucket](deploy/encrypting-an-app.md), give
the app's secrets key with `--secrets-key FILE`. Without it, or with another, the lists and the history
are still shown, since names and sizes are not encrypted, and a query is
refused, naming the key it needs
([more](actor-data-access.md#an-app-that-is-encrypted-in-the-bucket)). Query
results are shown in your browser in the clear.

These are independent bucket reads, not a consistent cluster-wide snapshot.
A head may contain unacknowledged uploads. Ownership generation is only a
hint, not proof that the head is settled. Collection can remove history
while it is being read; the exporter retries or reports failure. See
[ADR 0033, section 1](adr/0033-data-access-export-and-online-backup.md#1-reading-an-actor-without-its-owner).

## Local access

The launch URL contains a fresh 256-bit random, one-time bootstrap token.
The page immediately removes it from the current browser history entry with
`history.replaceState`, then exchanges it once for an independent session
bearer. The bearer stays in the page script's memory and is sent only in the
Authorization header, never a cookie or URL. Reloading requires restarting
the inspector for a new bootstrap URL. A server on another loopback port
receives no inspector credential from the browser.

The command never prints the launch token to stdout or stderr. It writes
the URL to a temporary file (0600 inside a 0700 directory on Unix), kept
until the inspector exits. Ctrl-C, SIGTERM and ordinary errors remove it;
a forced kill or crash can leave the private file behind, but stopping the
inspector invalidates both credentials. Restarting creates new credentials.

Treat the launch URL as a secret. Avoid copying it into logs, terminal
recordings or browser-launch command arguments (argv). Your clipboard,
editor, browser tooling or history synchronization may observe it; history
replacement is not guaranteed erasure from those systems. Another process
running as your account can read the launch file. An unused token grants
the first session exchange.

The page requires a valid bootstrap or session bearer; API requests require
the session bearer. Scripts are authorized by a CSP SHA-256 hash.
The exact loopback address and bound port must appear in Host; `localhost` and DNS
names are rejected. Cross-origin requests are rejected, no CORS headers
are emitted, and responses use `Cache-Control: no-store` and
`Referrer-Policy: no-referrer`. This is a local operator tool, not a public
service; do not expose it through a proxy or tunnel.
