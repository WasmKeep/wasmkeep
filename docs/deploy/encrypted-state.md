# Before you encrypt an app's state

**From 0.22 you can have the state of an app's actors encrypted in the bucket**
([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)). It is off until you turn it
on, app by app, with `wasmkeep state seal`, and there is no way back. [Files](../files.md) and
static assets stay readable.

This page is what must be true before: rights, keys and jobs, with a check that changes
nothing. How it goes from there, and what to do when something is wrong, is in
[Encrypting an app's state, from start to end](encrypting-an-app.md).

**An upgrade alone changes nothing and stops nothing.** An app that you do not encrypt
needs none of this: a node whose credentials do not reach the data keys serves it as
before. Once `state seal` has begun on an app, such a node
refuses it (503) until it has the rights, also if the command stopped half way.
`backup restore` and `actor restore` go on in the same way, with a warning. Once
`state seal` has marked the app in its upgrade floor, just before it encrypts, they
refuse, name the right that is missing, and change nothing.

## Check it: `cluster diagnose --app`

On **each node**, with the settings the node is started with:

```bash
wasmkeep cluster diagnose --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key
```

```text
App acme/shop in s3://live/prod, reading only

pass   data-keys-rights  GET and LIST on s3://live/prod/formats/acme/shop/state-keys/
pass   secrets-key       /etc/wasmkeep/secrets.key (key id 9f86d081884c7d65)
pass   secrets           the key opens them
pass   data-keys         none: the app is not encrypted
pass   nodes             3 live, all ready
skip   bucket-rules      not visible from here: see for yourself that no expiry rule matches formats/, and that versioning keeps what is deleted there

nothing is missing on this machine, as far as these checks see. Run them on each node, and wherever a job reads the app's history
```

It writes nothing, and shows a key's id, never the key. `--json` prints the same for
scripts.

| Exit code | Meaning |
|---|---|
| 0 | Nothing is missing here. Read the `warn` lines: an older node, or one without a key |
| 1 | Something is: the `FAIL` lines say what, and where |
| 2 | The bucket did not answer: no verdict |

A node looks for these rights by itself too: it logs a warning while they are missing and
sets `wasmkeep_state_keys_denied`, and `state seal` refuses and names the nodes. Nodes of
0.19 do not look, so that neither is there says nothing of them.

## 1. Rights on the bucket

If your credentials may use the whole bucket, as the
[three-node guide](three-nodes.md#connection-settings-by-provider) sets them up,
nothing is to do. If a policy names prefixes, it needs these, under your prefix, for
each app `T/A` that you want to encrypt:

| Who | Under `formats/T/A/` | Why |
|---|---|---|
| **A node** | GET and LIST. PUT of `floor` for a new app | It reads `state-keys/`, and never writes there |
| **Backup, `cluster verify`, the feed, `actor export`, `sql` and `history`, `inspect`** | GET and LIST on `state-keys/` | They read what opens the history |
| **`backup restore`** into the bucket | GET, LIST and PUT | It brings the app's data keys |
| **`actor restore`** | GET and LIST on `state-keys/` | It encrypts what it writes if the app is |
| **Whoever encrypts an app, changes a key, or tries a copy of one** (`state seal`, `state rotate-key`, `state try-copy`, `secrets rotate-key`) | GET, LIST and PUT; DELETE for `secrets rotate-key --finish` | They write the data keys |
| **Whoever gives encrypting it up** (`state give-up-sealing`) | GET and LIST, and PUT of `floor` | It takes a line off the floor. It reads all of the history (first bytes), `control/` and `nodes/` |
| **Whoever says that the app was restored** (`state was-restored`) | GET and LIST | It writes beside the app's state: PUT of `state/T/A/was-restored` and of `apps/T/A/changed` |

- The [saved usage permissions](three-nodes.md) are separate. Nodes can
  write `usage/` without write access to `formats/`. A usage reader needs
  no data keys.
- **LIST is not optional.** On S3 it is `s3:ListBucket` on the *bucket*, with a
  condition on the prefix if you use one. Without it S3 answers "denied" and not "not
  there" for an object that does not exist, so nobody can tell an app that is not
  encrypted.
- **Give LIST on `formats/T/A/`, not on `state-keys/` alone.** The app's upgrade floor
  is beside it. If LIST is limited by prefix and leaves the floor out, S3 answers
  "denied" for a floor that is not there: a restore into an empty place is then
  refused, since nobody can tell.
- **PUT and DELETE under `formats/` are best kept from the nodes** once your apps have
  a floor: who can write there can put an older state of the keys back. Nodes need
  them under the other prefixes.

## 2. The secrets key, on every machine that reads

It is the file of `wasmkeep secrets new-key`, the one that opens the app's
[secrets](../cluster-deploying.md#secrets-in-the-bucket) today. An app without secrets
may have none yet: make one, and give it to every node before you encrypt.

**Every node** is started with `--secrets-key FILE` (`secrets-key` in a node file).
A node with `--no-secrets`, or without the file, cannot serve an encrypted app:
`cluster status` warns of one that runs beside others.

**Every job that reads history** needs it too, as `--secrets-key FILE`. They fail the
day the app is encrypted, not before, so look for them first, in your timers, CI and
runbooks:

| Job | Without the key |
|---|---|
| `backup create`, with `--all` too | Refused before it writes. With `--all`, one such app stops the run |
| `backup verify`, `cluster verify --deep` | No verdict, exit code 2 |
| `backup restore`, `actor restore` | Refused |
| `feed` | Refused |
| `actor export`, `actor sql`, `actor history`, `inspect` | Refused |

The file holds the key to all that the app stores. Give it to the account that runs
the job, `0600`, and to no other. The nodes refuse a file that others can read
([a container's secret files](where-to-run.md#secret-files-in-a-container)).

## 3. A copy of the key, and a try of it

**Whoever loses the secrets key loses the state of every app encrypted under it, and
every backup of it, for good.** Nothing in the bucket, in WasmKeep or with your
provider opens it.

1. Keep a copy away from the nodes, from the bucket and from the archive of your
   backups: a password manager or a safe, not the same disk.
2. **Try the copy, not the original.** Bring it back from where it is kept to a
   machine with the bucket's settings, and run:

   ```bash
   wasmkeep cluster diagnose --bucket s3://live/prod --app acme/shop --secrets-key COPY
   ```

   `secrets: the key opens them` says that this copy is good now. For an app without
   secrets, compare the key id with the one that your nodes' file shows. `state seal`
   will ask for the path of the copy, and encrypt nothing unless it opens the app's data
   key. Once the app is encrypted, `wasmkeep state try-copy COPY` tries it again, and
   `state status` shows when that was last done.
3. Do it again after each change of the key, and keep the old key for as long as you
   keep a backup made under it.

## 4. The bucket's own rules

- **No expiry rule may match `formats/`.** A rule for the whole bucket does. What it
  deletes there is what opens the state
  ([buckets](buckets.md#rules-of-the-bucket)).
- **Turn versioning on**, if your provider has it: it is what brings a deleted key
  back. **It also keeps what was in the clear:** each plain object that the nodes delete stays as an
  old version. So give old versions two rules: under `state/TENANT/APP/` (after the bucket's
  prefix) one that removes them after as many days as you want to be able to go back, and under
  `formats/` none.
- **A copy of the bucket made with another tool** holds encrypted objects before it
  holds what says so. Start no node on it before the copy is complete
  ([copying a bucket](backup-and-restore.md#what-a-restorable-copy-needs)).

## 5. Versions

- **Every node of the app at 0.22 or later, and the upgrade
  [finalized](../cluster-upgrades.md#versions-the-upgrade-floor-and-finalize).** The
  command refuses until then. From the moment that the upgrade is finalized no older node
  runs the app, encrypted or not.
- **The app has the
  [recorded-head format](../cluster-upgrades.md#the-recorded-head-ownership-format).**
  `state seal` refuses without it. It is a one-way switch, made with the app's nodes
  stopped, so do it at a time of your choice: `wasmkeep app format --app acme/shop
  --enable`.
- **0.19 to 0.21 do not serve an encrypted app**, whatever key they have: their nodes do not
  start on one, and their commands write nothing into one. They read one, and its backups,
  with the secrets key.
- **Every machine with a `wasmkeep` of its own**: backup servers, CI, laptops. Before
  0.19, `backup verify` and `restore` refuse a backup of an encrypted app (`unknown or
  inconsistent backup format`), and `backup create` refuses an archive whose last run
  is one. Once `state seal` has begun on an app, an older `backup create` completes no
  backup of any app that it covers. It writes nothing wrong; it stops. Upgrade
  these first: `state seal` refuses without `--backups-are-upgraded`, by which you say
  that every machine that runs `wasmkeep backup` for this bucket is at 0.19 or later
  and has the app's secrets key. Nothing can check that for you.
- **A key change is finished by the version that began it**: `secrets rotate-key
  --finish` of 0.17.5 or before knows nothing of data keys
  ([why](../cluster-deploying.md#secrets-in-the-bucket)).

## What encryption does not hide

- **Names** of apps, classes and actors, sizes, times, ownership records, your components, static
  assets and [files](../files.md) stay as they are. The ADR has
  [the whole list](../adr/0051-actor-state-encrypted-in-the-bucket.md#10-what-stays-visible).
- **What was copied before**: backups from before, and the old versions of a bucket that keeps
  them, until a rule removes these ([above](#4-the-buckets-own-rules)).
- **A node's own disk.** The databases in a data directory, and the writes that a node holds for
  another one, are in the clear there. Encrypt the disk if that matters to you.
