# Encrypting an app's state, from start to end

From 0.22, WasmKeep can encrypt the state of an app's actors in the bucket, and so in the
backups that you make once that has ended ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)).
**This page is about an app that is there already.** Its [files](../files.md) come after its state, from 0.27:
[the files of an app that is there already](#the-files-of-an-app-that-is-there-already). For an app that
you are about to deploy it is one command for both:
[a new app, with its files](#a-new-app-with-its-files). Static assets are never encrypted. What must be ready before is in [Before you encrypt an app's state](encrypted-state.md): rights, keys, jobs and
versions.

It is off until you turn it on. It is a decision for each app, and there is no way back. The
app is served all the while.

| Step | Who does it | How long |
|---|---|---|
| [1. Try the copy of your key](#1-first-the-key) | you | minutes |
| [2. `state seal`](#2-encrypt-from-now-on) | you | a minute |
| [3. What was there before](#3-what-was-there-before) | the nodes, by themselves | the retention window at least, an hour by default |
| [4. `state seal --finish`](#4-the-end) | you | 2 minutes, and longer for a large app |

## A new app, with its files

From 0.26, an app can begin encrypted: what its actors store and what it writes as
[files](../files.md). From nothing to there in five commands:

```bash
wasmkeep secrets new-key --out /etc/wasmkeep/secrets.key           # 1. a key, for every node
cp /etc/wasmkeep/secrets.key /media/safe/copy.key                  # 2. a copy, kept elsewhere
wasmkeep deploy --app acme/shop --bucket s3://live/prod --encrypt \
  --secrets-key /etc/wasmkeep/secrets.key --key-is-backed-up /media/safe/copy.key ...   # 3.
wasmkeep serve --app acme/shop --bucket s3://live/prod --secrets-key /etc/wasmkeep/secrets.key ...   # 4. each node
wasmkeep state status --app acme/shop --bucket s3://live/prod      # 5. look
```

`encrypt = true` under `[app]` in the [project file](../project-file.md) is the same as `--encrypt`.

That is all. There is nothing to convert and no `--finish`: nothing of the app is ever in the clear
in the bucket, and it takes nothing that is. Later deploys need no key.

**Without the key, on every node, the app answers `503`, and with every copy gone it is lost, with its
files and its backups.** [What is gone when](#1-first-the-key).

| Good to know | |
|---|---|
| For good | There is no way back. An app that you deployed without it begins again only after `app delete`, with `--recreate --encrypt` |
| Downloads | Every one goes through a node, over your own address. None goes straight to the bucket, so look at the traffic of your nodes if you serve large files |
| A part of a file | The node reads whole blocks of 64 KiB from the bucket |
| Large files | One is read twice from the node's disk as it is written, and may have 1.25 MiB less than 5 GiB |
| `etag` | A file that is written again gets another one, also with the same content |
| What is counted | Limits and usage count what lies in the bucket: 0.03 % more than the files |
| Still visible | Each file's key as the app chose it, its size and time, and how many there are. If a name says too much, let the app choose random keys |
| Links | A [link](../files.md) to a file is signed under the secrets key, by a node that has it. During a change of that key, links from every node stay good on every other |
| Between nodes | Keep the default, `--cluster-plaintext refuse`. With `accept`, whoever can read the bucket and reach a node can call the app's actors as a node does, and read what they answer |
| Before your first backup | Every machine that runs `wasmkeep backup` for this bucket needs 0.26 and the key |

An app that is there already gets there [step by step](#1-first-the-key); a deploy that asks for it is
refused, and changes nothing. A backup of an app that was not encrypted is not restored into
this one. Its [static assets](../static-assets.md) are not encrypted.

## 1. First the key

**Whoever loses the secrets key loses the state of every app encrypted under it, and every
backup of it, for good.** Nothing in the bucket, in WasmKeep or with your provider opens it,
and no command helps.

| What is gone | What happens | What to do |
|---|---|---|
| The key file on one node | That node refuses the app and hands its actors over. The others go on | Put the file back. `cluster status` names the key it lacks |
| The key file on every node | The app answers `503` | Bring your copy back, put it on every node |
| Every copy | The state is lost | Nothing |

So keep a copy away from the nodes, from the bucket and from the archive of your backups, and
bring it back now, from where it is kept:

- `state seal` takes its path, and encrypts nothing unless that copy opens the app's data
  key.
- `state try-copy` tries it again. Do that after each change of the key, and each time you
  try a backup. `state status` shows when it was last done, and says so if it never was.

```bash
wasmkeep state try-copy --bucket s3://live/prod --app acme/shop /media/safe/copy.key
```

```text
acme/shop: this copy holds secrets key 1f722d6aa2ec5100, and opens data key 0 with nothing else. `wasmkeep state status` shows the date.
```

**Practise it once,** on a cluster that is not in production: start one node without
`--secrets-key`, look at `cluster status`, put the file back. Then restore a backup into an
empty bucket with your copy of the key and nothing else.

## 2. Encrypt from now on

```bash
wasmkeep state seal --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --key-is-backed-up /media/safe/copy.key \
  --backups-are-upgraded --files-stay-plain
```

- `--backups-are-upgraded`: every machine that runs `wasmkeep backup` for this bucket has a
  version that backs up an encrypted app, and the key.
- `--files-stay-plain`: [files](../files.md) are not encrypted by this. Asked for only if the app can
  use them. They have [a way of their own](#the-files-of-an-app-that-is-there-already), after this one.

Without `--yes` it says what will follow, and changes nothing:

```text
The nodes will write each actor once more, in the background, and remove its old objects later:
  41 actors, 101 objects, 77 KiB
  about 1022 requests to the bucket
  about 31 KiB more in the bucket until the old objects go, and one entry for each actor in the next backup
It is over at the earliest after 1 h (the nodes' --history-retention-secs) from the last of those writes; then --finish ends it.
A node that should do none of it: `resealing = false` under [process] in its node file (or `serve --no-resealing`), and a restart. Other nodes do it then, but not that of the actors it holds.
Nothing is written. Run it again with --yes to go on.
```

With `--yes`:

```text
Waiting until these nodes opened the first data key: a, b
Waiting until these nodes encrypt under data key 0: a, b
acme/shop: sealed, for good. New state is encrypted under data key 0. What was there before stays plain until it is converted: `wasmkeep state status --history` counts it. Files (`wasmkeep:actor/blobs`) and static assets are not encrypted.
Every live node encrypts under data key 0.
```

It refuses, before anything is encrypted, beside a node that could not serve the app then,
and names the node and what it lacks. If it stops half way, run it again: it goes on from
there.

**Do that before you restart the nodes.** The error says if it was so far that the app may be
encrypted by now. A node that starts then, and finds no other that runs the app, does not
serve it (`503`, and its log says why): a bucket in which somebody put an older state back
looks the same, and the node would write in the clear into an encrypted app. Once the command
has ended the node goes on by itself.

If you have to restart them all the same, do it one after the other: a node that starts takes the
word of one that serves the app. Wait until `cluster status` shows no `half-way` before you go on
to the next. Once none serves it, none does until the command has ended.

**If it cannot succeed, or you do not want it any more,** leave the app as it was:

```bash
wasmkeep state give-up-sealing --bucket s3://live/prod --app acme/shop --yes
```

It looks at all of the history first, and refuses as soon as anything is encrypted: from
then on there is no way back. It refuses beside a restore too. Your backups are not looked at:
none is encrypted unless the app was. Do not run it while a `state seal` runs.

## 3. What was there before

The nodes write each actor once more, encrypted, and delete its old objects once those are
older than their `--history-retention-secs`. Until then, whoever can read the bucket reads
them. `cluster status` has a line for the app:

```text
ENCRYPTED APP  NOW         DATA KEY  AGE  OLD HISTORY
acme/shop      converting  0         4m   12 actor(s) known to be left
```

| `OLD HISTORY` | What it means |
|---|---|
| `not begun: waits for what nodes may still send` | For two minutes, or as long as a node does not say what it encrypts under |
| `12 actor(s) known to be left` | The nodes are at it, or wait for the retention window |
| `... 3 stuck` | Three that they cannot do. `--finish` names each with what to do; a node's log says why |
| `none known to be left; the nodes look once more` | You can try `--finish` |
| ``none found: `--finish` can run`` | The nodes looked at the whole history and found nothing |
| `nobody works on it (--no-resealing)` | Every node was told not to |

`wasmkeep_reseal_actors` is the same as a [metric](../reference/metrics.md).

**Plan for it with many actors.** One node does the actors that nobody uses, about two each
second ([measured](../../bench/results/2026-12-27-encrypted-app-kill-test/README.md#wide) on
three servers): 100,000 of them take some 14 hours, and then the retention window. The app is
served meanwhile. An actor in use is done by the node that holds it. It is the same after a rotation
of the data key.

## 4. The end

```bash
wasmkeep state seal --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --finish
```

It waits two minutes, for what a node may still be sending. Then it reads the first bytes of
every object of the app's history: two for each actor, more or less, 32 at once. The app is
served meanwhile, and nothing changes before the last moment. Stop it whenever you like.

Too early, it says what is in the way:

```text
Error: 80 object(s) of the history are still in the clear, or under an older data key, and could never be read again:
  - 40 actor(s) that the nodes have not written again yet, or cannot (counter/c1, counter/c10, counter/c11, ...). [...]
Nothing written
```

Run it again later. Each line names actors, why, and what to do. Once nothing is left:

```text
Waiting until nothing older can come from a, b, about 118 s
Looking at every object of the app's history
acme/shop: the conversion is over, for good. The app takes encrypted objects only: one in the clear is refused.
What was there in the clear before is still in every copy: in backups made before, and, if the bucket keeps old versions, in those of the app's state. Let a rule of the bucket remove old versions under state/acme/shop/, never under formats/.
289 objects were looked at.
```

**What was in the clear before is not gone from every place.** If the bucket has
[versioning](backup-and-restore.md#bucket-versioning) on, each plain object that the nodes
deleted is still there as an old version, and whoever may read old versions reads it. Set a rule
that removes old versions under `state/acme/shop/` (after the bucket's prefix) after as many days
as you want to be able to go back. **Never one for `formats/`:** the keys are there. And delete the
[backups](backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket) made before, once you
need them no more.

### "Actors without an ownership record"

```text
  - 40 actor(s) without an ownership record, whose history opens (counter/c1, ...): a wasmkeep before 0.20 restored the whole app and they have not run since, or they were removed. [...]
```

**Was the whole app ever brought back with `wasmkeep backup restore` before 0.20?** Such a
restore left nothing that tells its actors from those that were removed. The nodes bring no
removed actor back by themselves, so they leave these alone until you say what they are:

```bash
wasmkeep state was-restored --bucket s3://live/prod --app acme/shop
wasmkeep state was-restored --bucket s3://live/prod --app acme/shop --yes
```

The first names them, and changes nothing. After the second the nodes encrypt them as all
others, and run none of them. Then run `--finish` again. A removed actor among them comes
back too, as it was when it was deleted: rare, since a removal deletes the history.

**If the app never was restored,** they were removed, and something of them was left. Do not
run it. Move their folders away, and keep them until you are sure. One that you want back
after all needs only a request.

### A restore at the same time

What a `wasmkeep backup restore` brings may be in the clear, and after `--finish` the app would
refuse it. So only one of the two is at work at a time. While a restore is, or if one was cut off,
`--finish` refuses and writes nothing: let the restore end, then run `--finish` again. A restore
waits for a `--finish`, for a minute at most if that one was cut off.

A `--finish` from before 0.26.1 does not shut a restore out: do not run one beside it. If they meet
all the same, the restore fails and says what to do.

### Afterwards

If a node had ended without a word, it is named, with one more thing to do: run
`wasmkeep cluster verify` a day later.

## The files of an app that is there already

From 0.27, once the app's state is encrypted (step 2 above is enough), its [files](../files.md) can
be too. It is a decision of its own. The app's code does not change, and it is served all the while.

**Should you?** Yes, if whoever can read the bucket or a backup must not read the files. No, if the app serves
large public files: every download then goes through your nodes. What it is like afterwards is
[the same as for a new app](#a-new-app-with-its-files). Two things come on top, once:

- **Each file gets another `etag` and time.** A condition with an `etag` that your app kept in a row from
  before fails with `conflict`.
- **Every byte is read from the bucket and sent back,** and the next backup copies every file once more.

| Step | Who does it | Can you go back? |
|---|---|---|
| 1. Look | you: `wasmkeep app files --probe` | it changes nothing |
| 2. Links first | you: `state seal --files --links-only` | **yes**, with `--files --give-up` |
| 3. Encrypt from now on | you, an hour later: `state seal --files` | **no, from here on there is no way back** |
| 4. The files from before | the nodes, by themselves, from an hour later on | no |
| 5. The end | you: `state seal --files --finish` | no |

**1. Look.** Every node and every machine that makes backups needs 0.27, and the app is
[finalized](../cluster-upgrades.md) at it.

```bash
wasmkeep app files --app acme/shop --bucket s3://live/prod --probe
```

It counts the files, and names those that are in the way: too large, or beginning with WasmKeep's own mark.
Have the app change these first. `--probe` says whether the bucket takes a condition on the last request of
a large write. **If it does not, the nodes leave each file over 16 MiB as it is,** and the app has to write
these again itself before step 5.

**2. Links first.**

```bash
wasmkeep state seal --files --links-only --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --backups-are-upgraded
```

Download links lead to your nodes from now on, also with `--blob-links presigned`. One to the bucket that is out
lives for an hour, so the next step waits for that. This is the moment to look at the traffic of
your nodes, and `wasmkeep_blob_downloads_open`: nothing is encrypted yet. To go back:
`wasmkeep state seal --files --give-up`, with the same `--bucket`, `--app` and `--secrets-key`.

**3. Encrypt from now on,** an hour later or whenever you like. Too early, the command says how long to wait.

```bash
wasmkeep state seal --files --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key --key-is-backed-up /media/safe/copy.key
```

Without `--yes` it says what will follow and changes nothing. With it, each file that the app writes is
encrypted, for good. Those from before are still in the clear, and are read as before. **From here on the
files are lost with the key,** as the state is.

**4. The files from before.** An hour later one node begins to read each and write it back, only if the app
has not written or deleted it meanwhile. It does that one by one for files over 16 MiB, and these
wait on the node's disk. If the node stops, another goes on. `wasmkeep app files` counts what is left in
the clear, and `wasmkeep_blob_sealed_again_total` what was done. With
`outcome="stuck"` the node's log names files and why.

**5. The end.**

```bash
wasmkeep state seal --files --finish --bucket s3://live/prod --app acme/shop \
  --secrets-key /etc/wasmkeep/secrets.key
```

It reads the first bytes of every file, and refuses while one is in the clear, with its name. **Only from here
on do nodes refuse a file in the clear** that somebody puts into the bucket. Before that, whoever may
write to it can still put one in the place of yours. So do not stop at step 4.

Before it, end the process of any node that hangs, and delete a suspended machine that ran one instead of
waking it: what such a node still had to send could replace an encrypted file, and that file is lost. The
command refuses while the bucket shows a node that went away without a clean end, and names it. Once you
have made sure, say so for each: `--node-has-ended NODE`. It cannot name a node that has been gone for more
than about a day, or whose id another one has now, so think of these yourself. The same goes for a machine
that was suspended while it ran one of these commands.

Afterwards a backup from before step 5 that has files in the clear is refused by `restore`, before
anything changes. Backups from before hold the files as they were: delete them once you need them no more,
and old versions under `state/acme/shop/` too, as [for the state](#4-the-end).

**A restore of the app between two steps** changes nothing about them: the next one looks at the files
that it brought as at any other, and after step 3 the nodes encrypt those in the clear. Beside steps 3
and 5 it is as [for the state](#a-restore-at-the-same-time): only one of the two is at work at a time.

## A new data key

If a data key may have leaked, or because it is old:

```bash
wasmkeep state rotate-key --bucket s3://live/prod --app acme/shop --secrets-key ... --yes
wasmkeep state rotate-key --bucket s3://live/prod --app acme/shop --secrets-key ... --finish
```

It goes as above, from step 2. Until `--finish`, what is under the old key is still taken, so
whoever has that key and may write to the bucket can put something there. The old data keys
are kept, since your backups need them: **a backup from before is as readable to whoever has
the old key as it was.** To change the *secrets* key, which wraps the data keys, see
[secrets in the bucket](../cluster-deploying.md#secrets-in-the-bucket).

## Deleting the app and using its name again

`wasmkeep app delete` leaves the app's data keys, since they open its backups. An app that you
deploy again under the name is encrypted from its first write. Give the command the
secrets key:

```bash
wasmkeep deploy --app acme/shop --bucket s3://live/prod --recreate --secrets-key /etc/wasmkeep/secrets.key ...
```

The app gets a new data key, and takes nothing under an older one. So whoever kept a copy of the
old app's state, and may write to your bucket, cannot put it into the new app. Without the key the
command refuses, and nothing changes. If you deleted the app before `--finish`, some of its state
was still in the clear, and that part can be put back until you run `state seal --finish` in the new
app too. The command says so. Restore a backup from before the encryption first, if you want one:
after `--finish` it is refused.

**Did you create an encrypted app again with 0.22 to 0.25?** Those did not do this. The
two commands of [a new data key](#a-new-data-key), `rotate-key` and its `--finish`, close it **from
then on**, on each node as soon as it has read the change, some seconds later. What somebody had put back before looks like the app's own, and is encrypted again
with the rest: if you do not trust it, look for actors that the new app never had.
`--rewrite-current --oldest` does not: it refuses while the app's line is in order.

## When an actor stays closed

After `--finish`, an object in the clear, or under a retired data key, is one that the app
takes no more. None should be there. One comes from a machine whose clock had stood still (a
virtual machine that its host paused), or from somebody who may write to your bucket and
should not.

- **No acknowledged write can be in it:** the actor opens without it. A node logs a warning
  with the actor and the object, and `wasmkeep_restore_left_out_objects_total` counts it.
- **One may be:** the actor stays closed (`500`), and the log of its node says:

  ```text
  the app takes these objects no more, in the clear or under a retired data key, and one may hold an acknowledged write, so the actor stays closed: [...]
  ```

What to do, in this order:

1. **Copy the object to a safe place.** It may be the only one with that write.
2. **Find out where it comes from.** `wasmkeep cluster verify --app acme/shop --secrets-key
   FILE` names every such object. More than one, or one with a time at which no machine was
   paused, means that somebody else writes to your bucket: change those credentials first.
3. **Bring the actor back:**
   - the log says that the object is the last of the actor's history: move it away, and the
     actor opens with what came before. The writes in that object are gone for the actor; you
     have them in your copy;
   - the log says that the history has a gap, or does not reach its recorded end: moving it
     away does not help. A backup has the actor as it was.

`503` is something else: the node cannot read the data keys now, or the bucket does not list
everything yet. The log says which, and it passes by itself or with the key.

## When a backup is partial for an object

`backup create` does not leave such an object out, even where the actor opens without it: it
is a sign that somebody should look. The run is then a partial one: it has every other actor,
the command ends with an error that names the actor, the object and what to do, and `backup
verify` and `backup restore` refuse that run. Do steps 1 and 2 above, then move the object
away, and the next backup is whole.
