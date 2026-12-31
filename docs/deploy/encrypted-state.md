# Before you encrypt

Get your nodes, keys and jobs ready, then check them. Nothing on this page
encrypts anything. The next page,
[Encrypting an app's data](encrypting-an-app.md), does it.

1. [Rights on the bucket](#1-rights-on-the-bucket)
2. [The secrets key, on every machine that reads](#2-the-secrets-key-on-every-machine-that-reads)
3. [A copy of the key](#3-a-copy-of-the-key)
4. [Rules of the bucket](#4-rules-of-the-bucket)
5. [Versions](#5-versions)

An app that you do not encrypt needs none of this.

## Check it: `cluster diagnose --app`

Run this on **each node**, and on each machine with a job that reads the app's
data. It only reads.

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

| Exit code | Meaning |
| --- | --- |
| 0 | Nothing is missing here. Read the `warn` lines |
| 1 | The `FAIL` lines say what is missing |
| 2 | The bucket did not answer: no verdict |

A node that lacks these rights logs a warning and sets
`wasmkeep_state_keys_denied`. `state seal` refuses while one does, and names it.
**Once `state seal` has begun, such a node answers 503 for the app** until it
has the rights, even if the command stopped half way.

## 1. Rights on the bucket

If your credentials can use the whole bucket, skip this step. If a policy limits
them to prefixes, each app `T/A` needs these rights under `formats/T/A/`, below
your prefix:

| Who | Rights |
| --- | --- |
| **A node** | GET and LIST. PUT of `floor` for a new app |
| **Commands that read**: `backup create` and `verify`, `cluster verify`, `feed`, `actor export`, `sql` and `history`, `inspect` | GET and LIST on `state-keys/` |
| **`actor restore`** | GET and LIST on `state-keys/` |
| **`backup restore`** | GET, LIST and PUT |
| **Commands that encrypt or change keys**: `state seal`, `state rotate-key`, `state try-copy`, `secrets rotate-key` | GET, LIST and PUT. DELETE for `secrets rotate-key --finish` |
| **`state give-up-sealing`** | GET and LIST, PUT of `floor`. It also reads all the app's history, `control/` and `nodes/` |
| **`state was-restored`** | GET and LIST. PUT of `state/T/A/was-restored` and `apps/T/A/changed` |

- **LIST is required.** On S3 it is `s3:ListBucket` on the bucket, with a
  condition on the prefix if you use one. Without it, S3 answers "denied" for an
  object that does not exist, and WasmKeep cannot tell if the app is encrypted.
- **Give LIST on `formats/T/A/`, not only on `state-keys/`.** Otherwise a
  restore into an empty place is refused.
- **Do not give nodes PUT and DELETE under `formats/`** once your apps are
  deployed. Someone with these rights can put old keys back.

## 2. The secrets key, on every machine that reads

Use the key of the app's [secrets](deploying.md#secrets-in-the-bucket). If the
app has none, make one with `wasmkeep secrets new-key`.

**Every node** needs `--secrets-key FILE`, or `secrets-key` in a node file. A
node without it, or with `--no-secrets`, cannot serve an encrypted app.

**Every job that reads the app's data** needs `--secrets-key FILE` too. **These
jobs fail on the day you encrypt, not before.** Look for them now in your
timers, CI and scripts:

| Job | Without the key |
| --- | --- |
| `backup create` | Refused. With `--all`, one encrypted app stops the whole run |
| `backup verify`, `cluster verify --deep` | No verdict, exit code 2 |
| `backup restore`, `actor restore` | Refused |
| `feed`, `actor export`, `actor sql`, `actor history`, `inspect` | Refused |

**This file opens everything that the app stores.** Give it only to the account
that runs the job, with mode `0600`. A node refuses a file that others can read
([in a container](where-to-run.md#secret-files-in-a-container)).

## 3. A copy of the key

**If you lose the secrets key, you lose the data of every app encrypted with it,
and all their backups, for good.** Nobody can open them.

1. Keep a copy away from the nodes, the bucket and your backups: in a password
   manager or a safe, not on the same disk.
2. **Test the copy, not the original.** Bring it back from where you keep it,
   and run:

   ```bash
   wasmkeep cluster diagnose --bucket s3://live/prod --app acme/shop --secrets-key COPY
   ```

   `secrets: the key opens them` means that the copy is good. If the app has no
   secrets, compare its key id with the one that a node shows.
3. Test it again after each change of key. Once the app is encrypted, use
   `wasmkeep state try-copy`. `state status` shows the date of the last test.
4. **Keep an old key as long as you keep a backup made with it.**

## 4. Rules of the bucket

- **No expiry rule may touch `formats/`. A rule for the whole bucket does.** It
  would delete the keys that open your data.
- **Turn on versioning,** if your provider has it. It can bring back a deleted
  key.
- **Versioning also keeps your old readable data.** Under `state/TENANT/APP/`,
  set a rule that removes old versions after as many days as you want to be able
  to go back. Under `formats/`, set none.
- If you copy the bucket with another tool, do not start a node on the copy
  before it is complete
  ([why](../operate/backup-and-restore.md#a-copy-made-with-another-tool)).

## 5. Versions

- **Finish the [upgrade](../operate/upgrading.md) on every node.**
- **Upgrade every machine that runs commands:** backup servers, CI, laptops. A
  backup job that is too old, or has no key, completes no backup of any app that
  it covers.
- **The app needs the
  [recorded-head format](../operate/upgrading.md#the-recorded-head-ownership-format).**
  `state seal` refuses without it. A new app has it. For an older one, pause
  backups, wait until none runs, then run:

  ```bash
  wasmkeep app format --app acme/shop --bucket s3://BUCKET/PREFIX --enable
  ```

  Open WebSockets close once. On exit code 3, run it again until it exits with
  0.
- If you are [changing the secrets key](deploying.md#change-the-secrets-key),
  finish it with the version of `wasmkeep` that began it.

## What encryption does not hide

- **Names** of apps, classes and actors, sizes, times, ownership records, your
  components, static assets, and files that you did not encrypt
  ([the whole list](../adr/0051-actor-state-encrypted-in-the-bucket.md#10-what-stays-visible)).
- **Old copies:** backups from before, and old versions in the bucket.
- **A node's own disk.** The databases there are readable. Encrypt the disk if
  that matters to you.
