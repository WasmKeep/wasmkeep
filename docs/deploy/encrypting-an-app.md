# Encrypting an app's data

Encrypt what your app stores in the bucket, so that someone who can read the
bucket or a backup cannot read your data. It is off by default, and you turn it
on for each app.

> **Before you start, know this:**
>
> - **If you lose the secrets key, you lose the app's data and all its backups,
>   for good.** Nobody can open them: not you, not WasmKeep, not your provider.
> - **There is no way back.** An encrypted app stays encrypted.

| Your case | Go to |
| --- | --- |
| The app is not deployed yet | [Encrypt a new app](#encrypt-a-new-app): one command, with its files |
| The app runs already | [Encrypt an app that runs](#encrypt-an-app-that-runs): four steps, without a stop |
| Its data is encrypted, its files are not | [Encrypt the files of an app that runs](#encrypt-the-files-of-an-app-that-runs) |

Static assets are never encrypted. Names, sizes and times stay visible
([the list](encrypted-state.md#what-encryption-does-not-hide)).

## If you lose the key

| What is gone | What happens | What to do |
| --- | --- | --- |
| The key file on one node | Nothing until it restarts. Then it does not start or refuses the app, and the others take its actors | Put the file back and restart the node |
| The key file on every node | The same. Once all have restarted, the app is down | Put your copy back on every node and restart them |
| **Every copy** | **The data, the files and the backups are lost** | **Nothing helps** |

Keep a copy of the key:

- away from the nodes, from the bucket and from your backups;
- in a password manager or a safe, not on the same disk.

Once the app is encrypted, try the copy after each change of key, and each time
you try a backup. Bring it back from where you keep it, and run:

```bash
wasmkeep state try-copy --bucket s3://live/prod --app acme/shop /media/safe/copy.key
```

```text
acme/shop: this copy holds secrets key 1f722d6aa2ec5100, and opens data key 0 with nothing else. `wasmkeep state status` shows the date.
```

**Practise once** on a cluster that is not in production. Start one node without
`--secrets-key`, read its log and `cluster status`, and put the key back. Then
restore a backup into an empty bucket, with only your copy of the key.

## Encrypt a new app

```bash
# 1. Make a key. Every node needs this file.
wasmkeep secrets new-key --out /etc/wasmkeep/secrets.key
# 2. Keep a copy somewhere else.
cp /etc/wasmkeep/secrets.key /media/safe/copy.key
# 3. Deploy, encrypted from the first write.
wasmkeep deploy --app acme/shop --bucket s3://live/prod --encrypt \
  --secrets-key /etc/wasmkeep/secrets.key --key-is-backed-up /media/safe/copy.key ...
# 4. Start each node with the key.
wasmkeep serve --app acme/shop --bucket s3://live/prod --secrets-key /etc/wasmkeep/secrets.key ...
# 5. Check.
wasmkeep state status --app acme/shop --bucket s3://live/prod
```

The actors' data and the app's [files](../build/files.md) are both encrypted.
Later deploys do not need the key. `encrypt = true` under `[app]` in
[`wasmkeep.toml`](../reference/project-file.md) does the same as `--encrypt`.

- **Before your first backup,** give the key and the current `wasmkeep` to every
  machine that runs `wasmkeep backup` for this bucket.
- An app that was deployed without encryption cannot use this. A deploy that
  asks for it is refused and changes nothing. Use
  [the four steps](#encrypt-an-app-that-runs), or delete the app and start again
  with `--recreate --encrypt`.
- A backup of an app that was not encrypted cannot be restored into this one.

## What changes for an encrypted app

| | |
| --- | --- |
| Every node, and every job that reads the data | [Needs the key](encrypted-state.md#2-the-secrets-key-on-every-machine-that-reads) |
| Between nodes | Keep the default `--cluster-plaintext refuse`. With `accept`, someone who can read the bucket and reach a node can call your actors as a node does, and read their answers |

If its files are encrypted too:

| | |
| --- | --- |
| Downloads | All go through your nodes, never straight to the bucket. Check the traffic of your nodes if you serve large files |
| Part of a file | The node reads whole blocks of 64 KiB |
| Large files | Read twice from the node's disk when written. `--max-blob-bytes` can allow 1.25 MiB less than 5 GiB |
| `etag` | A file that you write again gets a new one, even with the same content |
| Limits and usage | Count 0.03 % more than the size of the files |
| Still visible | Each file's key, size and time, and how many there are. If a name says too much, use random keys |

## Encrypt an app that runs

First do everything in [Before you encrypt](encrypted-state.md): rights, keys,
jobs and versions. The app runs during all four steps.

| Step | Who | How long |
| --- | --- | --- |
| [1. Try the copy of your key](encrypted-state.md#3-a-copy-of-the-key) | You | Minutes |
| [2. Start with `state seal`](#2-encrypt-from-now-on) | You | A minute |
| [3. The old data is encrypted](#3-wait-for-the-old-data) | The nodes | The history retention at least, an hour by default |
| [4. End with `state seal --finish`](#4-finish) | You | 2 minutes, longer for a large app |

### 2. Encrypt from now on

```bash
wasmkeep state seal --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --key-is-backed-up /media/safe/copy.key \
  --backups-are-upgraded --files-stay-plain
```

- `--key-is-backed-up` takes your copy. Nothing is encrypted if that copy does
  not open the app's data key.
- `--backups-are-upgraded` says that every machine that runs `wasmkeep backup`
  for this bucket has the current version and the key. WasmKeep cannot check
  this.
- `--files-stay-plain` says that you know that files are not encrypted yet. It
  is asked only if the app can use files.

Without `--yes`, it only says what will happen:

```text
The nodes will write each actor once more, in the background, and remove its old objects later:
  41 actors, 101 objects, 77 KiB
  about 1022 requests to the bucket
  about 31 KiB more in the bucket until the old objects go, and one entry for each actor in the next backup
It is over at the earliest after 1 h (the nodes' --history-retention-secs) from the last of those writes; then --finish ends it.
A node that should do none of it: `resealing = false` under [process] in its node file (or `serve --no-resealing`), and a restart. Other nodes do it then, but not that of the actors it holds.
Nothing is written. Run it again with --yes to go on.
```

Add `--yes`. **From here on, there is no way back.** It ends with:

```text
acme/shop: sealed, for good. New state is encrypted under data key 0. What was there before stays plain until it is converted: `wasmkeep state status --history` counts it. Files (`wasmkeep:actor/blobs`) and static assets are not encrypted.
Every live node encrypts under data key 0.
```

If a node is not ready for it, the command names the node and what it lacks, and
encrypts nothing.

**If the command stops half way, run it again before you restart any node.** A
node that starts in between can refuse the app (503) until the command has
ended. If you must restart nodes, do it one at a time, and wait until
`cluster status` no longer shows `half-way` before the next one.

**If it cannot succeed,** and only while nothing is encrypted, you can give up:

```bash
wasmkeep state give-up-sealing --bucket s3://live/prod --app acme/shop --yes
```

It checks all the history first, and refuses if anything is encrypted. It also
refuses during a restore. Do not run it while a `state seal` runs.

### 3. Wait for the old data

The nodes write each actor again, encrypted, then delete the old objects.
**Until then, someone who can read the bucket can read the old data.** Follow it
in `cluster status`:

```text
ENCRYPTED APP  NOW         DATA KEY  AGE  OLD HISTORY
acme/shop      converting  0         4m   12 actor(s) known to be left
```

| `OLD HISTORY` | What it means |
| --- | --- |
| `not begun: waits for what nodes may still send` | The first two minutes, or longer if a node does not answer |
| `12 actor(s) known to be left` | The nodes are working, or wait for the history retention |
| `... 3 stuck` | Three actors need you. `--finish` says what to do for each |
| `none known to be left; the nodes look once more` | You can try `--finish` |
| ``none found: `--finish` can run`` | Go to step 4 |
| `nobody works on it (--no-resealing)` | Every node was told not to do it |

With many actors, plan for it: about two idle actors per second in
[our test](../../bench/results/2026-12-27-encrypted-app-kill-test/README.md#wide).
100,000 take about 14 hours, plus the history retention. The metric is
[`wasmkeep_reseal_actors`](../reference/metrics.md).

### 4. Finish

```bash
wasmkeep state seal --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --finish
```

It waits two minutes, then checks every object. You can stop it at any time:
nothing changes before the end. If it is too early, it says why, and writes
nothing:

```text
Error: 80 object(s) of the history are still in the clear, or under an older data key, and could never be read again:
  - 40 actor(s) that the nodes have not written again yet, or cannot (counter/c1, counter/c10, counter/c11, ...). [...]
  [...]
Nothing written
```

Run it again later. At the end:

```text
acme/shop: the conversion is over, for good. The app takes encrypted objects only: one in the clear is refused.
What was there in the clear before is still in every copy: in backups made before, and, if the bucket keeps old versions, in those of the app's state. Let a rule of the bucket remove old versions under state/acme/shop/, never under formats/.
289 objects were looked at.
```

**Your old data can still be readable in two places:**

- **Old versions, if the bucket has
  [versioning](../operate/backup-and-restore.md#bucket-versioning).** Set a rule
  that removes old versions under `state/acme/shop/`, after your bucket's
  prefix. **Never set one for `formats/`: the keys are there.**
- **[Backups](../operate/backup-and-restore.md#an-encrypted-app) made before.**
  Delete them when you no longer need them.

If the command names a node that stopped without a clean end, run
`wasmkeep cluster verify` a day later.

### If `--finish` names actors without an ownership record

The nodes cannot know if these actors were restored or deleted, so they leave
them alone.

**They were probably deleted, and something was left.** Move their folders away,
and keep them until you are sure. If you want one back, send it a request
instead.

**Only if an old version of WasmKeep restored the whole app from a backup** and
left no mark, they can be restored actors. The list says which versions. Look at
it, then confirm:

```bash
wasmkeep state was-restored --bucket s3://live/prod --app acme/shop        # only shows the list
wasmkeep state was-restored --bucket s3://live/prod --app acme/shop --yes
```

The nodes then encrypt them, and you can run `--finish` again. **In any other
case, do not use `--yes`: it brings deleted actors back.**

### If a restore runs at the same time

Only one of `wasmkeep backup restore` and `--finish` can work at a time. During
a restore, or after one that was cut off, `--finish` refuses and writes nothing:
let the restore end, then run it again.

## Encrypt the files of an app that runs

Do this after step 2 above. The app's code does not change, and it runs all the
time.

**Do you want it?** Yes, if someone who can read the bucket must not read the
files. No, if the app serves large public files: every download then goes
through your nodes. See [what changes](#what-changes-for-an-encrypted-app). Two
effects happen once:

- Each file gets a new `etag` and time. A condition with an old `etag` that your
  app saved fails with `conflict`.
- Every file is read from the bucket and sent back. The next backup copies every
  file again.

| Step | Who | Can you go back? |
| --- | --- | --- |
| 1. Look | You | It changes no file |
| 2. Links first | You | **Yes** |
| 3. Encrypt from now on | You, an hour later | **No, never again** |
| 4. The old files | The nodes | No |
| 5. Finish | You | No |

### 1. Look

Upgrade every node and backup machine, and [finalize](../operate/upgrading.md).
Then run:

```bash
wasmkeep app files --app acme/shop --bucket s3://live/prod --probe
```

It counts the files and names those that are a problem: too large, or starting
with WasmKeep's own mark. Change these with your app first. `--probe` also
tests the bucket, with a small object that it writes and deletes. **If the
bucket does not accept a condition on a large write, the nodes leave files over
16 MiB as they are.** Your app must then write them again itself before step 5.

### 2. Links first

```bash
wasmkeep state seal --files --links-only --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --backups-are-upgraded
```

New download links now go to your nodes. Nothing is encrypted yet. Check that
your nodes can carry the traffic (`wasmkeep_blob_downloads_open`). To go back,
run `wasmkeep state seal --files --give-up` with the same `--bucket`, `--app`
and `--secrets-key`.

### 3. Encrypt from now on

Wait an hour, because old links live that long. If it is too early, the command
says how long to wait.

```bash
wasmkeep state seal --files --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --key-is-backed-up /media/safe/copy.key
```

Without `--yes`, it only says what will happen. **With `--yes`, there is no way
back, and the files are lost with the key.** New files are encrypted. Old files
stay readable for now.

### 4. Wait for the old files

After an hour, a node starts to write each old file again, encrypted.
`wasmkeep app files` counts what is left. If `wasmkeep_blob_sealed_again_total`
has `outcome="stuck"`, the node's log says which file and why. Large files wait
on the node's disk.

**Do not stop here.** Until step 5, someone who can write to the bucket can
replace a file with one of their own.

### 5. Finish

**First, end every node that hangs, and delete every suspended machine that ran
a node or one of these commands.** Do not wake one up. What it still had to send
can replace an encrypted file, and that file is then lost.

```bash
wasmkeep state seal --files --finish --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key
```

- It refuses while a file is not encrypted, and names it.
- It refuses while a node disappeared without a clean end. When you are sure
  that this node is gone, add `--node-has-ended NODE` for each. **It cannot see
  a node that has been gone for more than about a day, or whose id is used
  again. Check those yourself.**

From here on, the nodes refuse a file that is not encrypted.

**Afterwards:** a backup from before step 5 that holds readable files cannot be
restored. Delete old backups when you no longer need them, and set the rule for
old versions under `state/acme/shop/`, as in [step 4 above](#4-finish).

If you restore the app between two steps, go on with the next step: the nodes
encrypt the files that came back. A restore cannot run at the same time as steps
3 and 5.

## Change the data key

The data key encrypts the app's data. The secrets key protects the data key.
Change the data key if it leaked, or because it is old:

```bash
wasmkeep state rotate-key --bucket s3://live/prod --app acme/shop --secrets-key ... --yes
wasmkeep state rotate-key --bucket s3://live/prod --app acme/shop --secrets-key ... --finish
```

Between the two, wait as in [step 3](#3-wait-for-the-old-data). Until
`--finish`, someone who has the old key and can write to the bucket can still
put data there.

**Old backups stay readable with the old data key, and so do the files that are
there now**, until your app writes them again. To change the secrets key,
see [Change the secrets key](deploying.md#change-the-secrets-key).

## Delete the app and use its name again

`wasmkeep app delete` keeps the app's data keys, because its backups need them.
An app that you deploy again under the same name is encrypted from its first
write. Give the key:

```bash
wasmkeep deploy --app acme/shop --bucket s3://live/prod --recreate --secrets-key /etc/wasmkeep/secrets.key ...
```

It gets a new data key and refuses data of the old app. Without the key, the
command refuses and changes nothing.

**If you deleted the app before `--finish`,** some of its old data was not
encrypted, and someone could put it back. Run `state seal --finish` in the new
app too. If you want to restore a backup from before the encryption, do it
first: after `--finish` it is refused.

Changing keys does not find data that someone put back before the change. If you
suspect that, look for actors that the new app never had.

## If an actor stays closed

After `--finish`, an actor can answer 500, with this in the node's log:

```text
the app takes these objects no more, in the clear or under a retired data key, and one may hold an acknowledged write, so the actor stays closed: [...]
```

The bucket has an object that the app no longer accepts. It comes from a machine
that was paused, or from someone who can write to your bucket and should not.

1. **Copy the object to a safe place.** It can be the only one with that write.
2. **Find where it comes from.**
   `wasmkeep cluster verify --bucket s3://live/prod --app acme/shop --secrets-key FILE`
   counts such objects and names one. If there is more than one, or no machine
   was paused at that time, someone else writes to your bucket: **change those
   credentials first.**
3. **Bring the actor back:**
   - If the log says that the object is the last of the actor's history, move it
     away. The actor opens without the writes in that object. You still have
     them in your copy.
   - If the log says that the history has a gap or does not reach its recorded
     end, moving it does not help. Restore the actor from a backup.

If the object cannot hold a confirmed write, the actor opens without it. The
node logs a warning, and `wasmkeep_restore_left_out_objects_total` counts it.

A 503 is another problem: the node cannot read the data keys now, or the
bucket's list is not complete yet. The log says which. It goes away by itself,
or when you give the key.

## If a backup is partial because of an object

`backup create` reports such an object even if the actor opens without it. The
backup has every other actor, and the command ends with an error that names the
actor and the object. **`backup verify` and `backup restore` refuse that
backup.** Do steps 1 and 2 above, move the object away, and make a new backup.
