# Local inspector

A page on your own machine that shows a cluster and its apps: nodes, deploys,
jobs, usage and the data of one actor. It reads the bucket and contacts no node.

```bash
wasmkeep inspect --app acme/shop --bucket s3://BUCKET/PREFIX
```

The command prints the path of a private file. Open the file in a text editor,
and paste the URL it holds into your browser. The address printed in the terminal
does not let you in. Stop with Ctrl-C.

| Option | Use |
| --- | --- |
| `--bucket` | Or set `WASMKEEP_BUCKET`. Credentials come from the usual `AWS_*` variables |
| `--port 8765` | A fixed port. A free one by default |
| `--bind ::1` | IPv6. Only `127.0.0.1` and `::1` are accepted |
| `--secrets-key FILE` | For an app that is [encrypted in the bucket](../deploy/encrypting-an-app.md) |
| `--manage` | [Drain a node or roll back](#make-changes-from-the-page) from the page |

**Use credentials that can only LIST and GET**, unless you need `--manage`.
Each refresh, every five seconds while you look, makes bucket requests that your
provider may bill.

## What the page shows

- **Warnings**, first: the same checks as
  [`cluster status`](cluster-operations.md). Read them first.
- **Nodes:** the age of the last heartbeat, load, drain state, clock and
  certificate. A live heartbeat does not prove that a node is ready. Before
  maintenance, ask `GET /_wasmkeep/ready` on each node.
- **The app:** its deploy, who made it, and up to ten recent
  [changes](changes.md). Operators give their own names, so a name is no proof.
- **[Usage](monitoring.md#saved-app-usage)** of the current UTC day, with the
  same warnings about missing periods.
- **Scheduled jobs:** last times and results. `unknown` means that the page
  could not check them. For the jobs of an encrypted app, give that app with
  `--app`, and its `--secrets-key`.

If a read fails, the page keeps the last values and shows their age. For all of
this, the credentials need `usage/`, `changes/`, `formats/` and `state/`.

The page cannot tell which version of the app each node has loaded.

## Look at one actor

Open **Classes and actors** and choose an actor. You see its history in the
bucket. A listing stops above 10,000 objects.

The **SQL** box runs one read-only statement on a copy of the actor's database.
It does not wake the actor and changes nothing. It is the same as
[`actor sql`](actor-data-access.md), which you need for actors with very long
names.

- **You see what the bucket has.** The last writes of an actor can be missing
  for a moment, above all with batched or
  [gated](../build/what-saved-means.md) writes. A write you see may
  also not be confirmed yet.
- Limits: 5 s, 10,000 rows, 16 MiB of results, 1 MiB for a value, and a database
  of up to 2 GiB. Writes, PRAGMAs and schema tables are refused.
- Integers come as text, so that no digit is lost. Blobs come as base64.
- For an encrypted app, give `--secrets-key`. Without it, you still see names
  and sizes, and queries are refused.

**While a query runs, a plain copy of the data is on your disk**, in a private
folder. It is removed afterwards. If you kill the process, it can stay behind.

## Make changes from the page

You can drain a node, undrain it, or roll an app back.

1. Start the inspector with `--manage`:

   ```bash
   wasmkeep inspect --manage --app acme/shop --bucket s3://BUCKET/PREFIX --operator Lee
   ```

2. Open the link within one minute. The session ends after ten minutes without
   use. Looking at actors and SQL are off in it.
3. Choose **Drain** or **Undrain** on a node, or **Roll back** on the app. Read
   the preview.
4. Press **Confirm** within a minute.
5. In the terminal, check the same words, type the node id or the full app name,
   such as `acme/shop`, and press Enter within a minute. Anything else cancels.

Each change is [recorded](changes.md) before it is made. Without `--operator`,
the name is `WASMKEEP_OPERATOR`, then your login. For `--force`,
`--allow-reopen` or `--allow-unrecorded`, use the command line.

### Drain and undrain

A [drain](cluster-operations.md#draining-a-node) moves one node's actors away. At
least two other live nodes must remain for the app.

**Requested** means that the request is in the bucket. Watch the node go to
`draining`, then `drained`. If nothing moves, read the node's log.

**Before you stop the machine**, run `wasmkeep cluster status`. Another node can
stop, or be drained by somebody else, just after the page has checked. The page
says so if it sees fewer than two other nodes after its request, but it does not
take the request back. Check for
[writes that only this node holds](cluster-operations.md#an-actor-that-waits-for-its-witness)
too.

### Roll back

A [rollback](../deploy/deploying.md) deploys the previous version again. Check in
the preview the deploy number, classes, access rules, front, and what changes in
the site's files, redirects and headers. If somebody deploys meanwhile, the
rollback stops, or their version replaces it. The page says which.

**If the result is unknown, do not repeat the rollback.** A second one could go
back one version more. Look at `wasmkeep cluster status` and at the recorded
changes first.

### Bucket permissions

On top of LIST and GET, grant only what you need. Paths are inside the bucket
prefix.

| Action | Rights |
| --- | --- |
| Any change | PUT and GET under `probe/clock/`, and conditional PUT (`If-None-Match: *`) on the history path below |
| Drain | PUT on `control/drain/NODE` and `control/changed`. History: `changes/_cluster/` |
| Undrain | DELETE on `control/drain/NODE`, PUT on `control/changed`. History: `changes/_cluster/` |
| Roll back | Under `apps/TENANT/APP/`: GET on the previous version, PUT on the new version, on `current` with If-Match, and on `changed`. History: `changes/TENANT/APP/` |

DELETE under `probe/clock/` and on the history path lets the inspector clean up.
Without it, changes still work.

## Keep the link private

**The link gives access to everything your credentials can read.** It works
once. The browser session then lives in the page's memory, so a reload needs a
new start of the inspector.

- Do not paste the link into logs, recordings or a command line. Your clipboard,
  your editor or a synchronized browser history may keep it.
- The file that holds it is readable by your account only, and is removed when
  the inspector stops. After a crash or a forced kill it can stay, but it no
  longer opens anything.
- Another program that runs under your account can read it.
- **Do not put the inspector behind a proxy or a tunnel.** It is a tool for one
  person on one machine. It refuses other host names, `localhost` included, and
  requests from other sites.
