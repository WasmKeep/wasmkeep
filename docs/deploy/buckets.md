# Choosing a bucket

A cluster keeps everything in one S3-compatible bucket: the actors' data, who
runs each actor, your deploys and your secrets. Choose one that keeps WasmKeep's
rules, and check it before you use it. **A bucket that breaks a rule can lose
data without an error.**

## Check your bucket

Run this on a node, or on any machine with the same `AWS_*` settings:

```bash
wasmkeep cluster diagnose --bucket s3://my-bucket/prod
```

It takes a few seconds, and is safe beside a running cluster. It writes only in
a folder of its own under `diagnose/`, and deletes that folder at the end. The
last line is the verdict:

| Exit code | Last line | What to do |
| --- | --- | --- |
| 0 | `required behaviour observed by these checks (not a proof of safety)` | You can use the bucket. The checks try a few keys. They cannot prove that the bucket always behaves |
| 1 | `not safe: <checks> failed` | **Do not run a cluster on it** |
| 2 | `could not finish: ...`, or an error before any check | No verdict: no answer, wrong credentials, or a test folder that was not empty. Try again |
| 2 | `required behaviour observed ...` after `cleanup FAILED` | You can use the bucket. Delete the objects left in the test folder by hand |

[What each line means](#what-the-checks-mean) is below.

## Connection settings by provider

Put the settings in the environment of the nodes and of your commands. Put the
bucket's name and an optional prefix in `--bucket s3://BUCKET/PREFIX`.

| Provider | Settings | Credentials |
| --- | --- | --- |
| **Cloudflare R2** (tested) | `AWS_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com`, `AWS_REGION=auto` | An R2 API token with *Object Read & Write* on this bucket only. Use its S3 access key id and secret, not the token |
| **OVHcloud Object Storage** (tested) | `AWS_ENDPOINT=https://s3.<region>.io.cloud.ovh.net`, `AWS_REGION=<region>`, for example `bhs` | An S3 user of the Public Cloud project with read and write on this bucket |
| **AWS S3** | `AWS_REGION=<the bucket's region>`, no endpoint | A user or role with `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:ListBucket` on this bucket |
| **MinIO** ([example](../../deploy/compose/README.md)) | `AWS_ENDPOINT=http://<host>:9000`, `AWS_REGION=us-east-1`. Add `AWS_ALLOW_HTTP=true` for plain HTTP on a private network | A MinIO user with read and write on this bucket |

"Tested" means that our storage, failover and cluster tests passed on it, and a
30-minute run under load. Check your own bucket in every case.

- **Choose the same region as the nodes.** Each durable write waits for the
  bucket.
- **Requests cost money on R2 and S3**, none on OVHcloud. See
  [what it costs](cost.md).
- **Protect the credentials.** Who can write to the bucket can run code on the
  cluster and pretend to be a node.

## Lifecycle rules and versioning

- **No expiry rule may touch `formats/`. So never set one for the whole
  bucket.** That folder holds the keys of [encrypted apps](encrypted-state.md)
  and each app's upgrade version. Without them, nothing brings an app's data
  back.
- **Turn on versioning** if your provider has it. It brings back what was
  deleted by mistake. The bucket then grows until a rule removes old versions.
  Let that rule wait as long as you need to notice a mistake
  ([more](../operate/backup-and-restore.md#bucket-versioning)).
- **If your app stores files,** remove incomplete multipart uploads after a day.
  You can also expire old objects under `state/*/*/blobs/`, but only if no file
  must live longer ([files](../build/files.md#rules-to-set-on-the-bucket)).
- **Keep `usage/` for 13 months.** Either WasmKeep deletes older records, which
  needs LIST and DELETE there, or a rule expires them after 400 days. With a
  rule, you can refuse DELETE, and a warning about it is normal. Use the full
  prefix, such as `prod/usage/`. With versioning, add a rule for old versions
  there.

## What WasmKeep needs from a bucket

| Rule | Why |
| --- | --- |
| `PUT` with `If-None-Match: *` fails if the key exists. If several run at once, exactly one wins | Two nodes must never both create the same record |
| `PUT` with `If-Match: <etag>` fails on an old version or a deleted object. If several run at once, exactly one wins | Two nodes must never both take the same actor |
| A read after a write, a replace or a delete sees it, `HEAD` too. No cache in front may keep an old answer or a 404 | A node reads its own records back. Changing a key of an encrypted app needs it too |
| A list that starts after a write shows it, every time. It returns every key, past the first 1,000 too. A deleted key goes away within seconds | A node restores an actor from one list. A missing object would bring back old data |
| Deleting a key that is not there succeeds | Cleanup |
| Large objects come back whole | Restores |
| Modified times are right to the second, and the same in `HEAD` and in a list | Cleanup measures ages with them |
| The bucket's clock and each node's clock differ by 1 s at most | Nodes agree on time to share actors |

Each node checks the first two when it starts, and does not run on a bucket that
ignores them.

[Files](../build/files.md) need nothing more. A file on its way to the bucket
waits on the node's disk, up to 1 GiB for each app and 4 GiB for each process by
default. Keep that much free.

## Rights for a limited role

If your credentials can use the whole bucket, skip this. A node needs read,
write, list and delete under the cluster's prefix. These prefixes have their own
rules:

| Prefix | Who needs what |
| --- | --- |
| `formats/<tenant>/<app>/` | See [rights for encryption](encrypted-state.md#1-rights-on-the-bucket) |
| `usage/<tenant>/<app>/` | Each node of the app: PUT. Any node can do the cleanup, which needs DELETE on `usage/*` and LIST with that prefix. A person who reads the usage: LIST and GET there and on `nodes/` |
| `changes/<tenant>/<app>/` | People and jobs that run commands, not the nodes. See below |

A node that cannot write its usage still serves the app and keeps its live
counters.

### Rights for the record of changes

Commands that change an app write what they did under `changes/`
([who changed an app](../operate/changes.md)). Use `changes/_cluster/` for work
on nodes or on the whole prefix.

| Role | Rights |
| --- | --- |
| Run a command | `s3:PutObject` with `If-None-Match: *` |
| Read one app's history | `s3:ListBucket` on that prefix, and `s3:GetObject` |
| Read everything | The same on `changes/` |
| Remove old records | `s3:ListBucket` and `s3:DeleteObject` there. Optional: without it, they stay |

For `acme/shop` in `s3://example/prod`:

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

- Keep the condition if your provider supports it. Without it, the role can
  replace a record.
- Without this right, a deploy stops before it uploads anything. In an
  emergency, use
  [`--allow-unrecorded`](../operate/changes.md#emergency-rollback-or-change).
- `backup create` and `backup prune` need no right here. `backup restore` needs
  it in the target bucket, also with `--resume` and `--abort`.
- For a tenant named `_cluster`, write `%5Fcluster`. Use the same escapes as in
  the app's other keys.

## What the checks mean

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

| Word | Meaning |
| --- | --- |
| `pass` | The rule holds |
| `warn` | It holds, with something to know, such as a deleted key that stays in the list for more than a second |
| `FAIL` | The bucket breaks the rule |
| `error` | No answer, or an unexpected one. The bucket is not called unsafe for that |
| `skip` | The check did not run |

If `clock-skew` warns or fails, the wrong clock may be this machine's. Run it
again from another one.

| Flag | What it does |
| --- | --- |
| `--json` | One object for scripts: `checks`, `cleanup`, `verdict` (`safe`, `unsafe` or `incomplete`), `summary`, `exit_code` |
| `--prefix-for-test PREFIX` | Another place for the test folder, below the URL's prefix |
| `--skip-paging` | Leave out the check that writes 1,001 empty objects |
| `--skip-links` | Leave out the checks of links |
| `--link-endpoint URL` | The bucket's address as browsers reach it, if the nodes use a private one |
| `--app TENANT/APP --secrets-key FILE` | A different check, which only reads: is this machine ready for [an encrypted app](encrypted-state.md#check-it-cluster-diagnose---app)? |

It does not look at the nodes. Use `wasmkeep cluster status` for that.

### Checks for files

These concern only apps that store [files](../build/files.md). They never fail,
and a warning does not change the exit code.

| Check | What a warning means |
| --- | --- |
| `delete-if-match`, `complete-if-match` | A delete, or a write of more than 16 MiB, that the network delivers late can undo a later write of the same file, after its actor moved to another node |
| `presigned-download`, `presigned-expiry` | Downloads go through your nodes, not straight to the bucket |
| `presigned-upload` | Always `skip`: uploads always go through the nodes |

AWS S3 and OVHcloud document both conditions. Cloudflare R2 documents
`complete-if-match`, and says nothing of `delete-if-match`.

For direct downloads, browsers must reach the bucket. If the nodes use a private
address, give the public one with `--blob-link-endpoint`. Never use a host under
your app's own site.

## Slow connections to the bucket

WasmKeep measures its connections to the bucket and prefers the fast ones for
small requests: up to 32 connections for a node, 8 for a command. If this causes
trouble, set `WASMKEEP_BUCKET_PREFER_FAST=0` and restart the node. It does not
change your app's own S3 connections. See
[the metrics](../operate/monitoring.md#numbers-to-watch) and
[how it chooses](../adr/0061-bucket-connections.md).
