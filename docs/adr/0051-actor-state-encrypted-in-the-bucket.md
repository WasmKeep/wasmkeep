# 0051. Actor state encrypted in the bucket

- Status: accepted, built in 0.22 (proposed 2026-12-10, amended before its build on
  2026-12-22; see [Amendment of 2026-12-22](#amendment-of-2026-12-22); the mark of the
  floor carries a count from 0.27, see
  [Amendment of 2026-12-29](#amendment-of-2026-12-29-a-mark-that-never-returns)). An operator turns it
  on, app by app ([how](../deploy/encrypting-an-app.md)). Files have a record of
  their own: [ADR 0063](0063-files-encrypted-in-the-bucket.md).
- Milestone: `0.14.0` for this record, `0.22` for the build, which this record calls "the
  release that builds it".
- Follows: [ADR 0005](0005-replication-format-ltx-v3.md) (segments are
  LTX v3), [ADR 0007](0007-replication-protocol.md) (history keys),
  [ADR 0012](0012-bucket-garbage-collection.md) (collection),
  [ADR 0016](0016-secrets-in-the-bucket.md) (sealing and the secrets
  key; "encrypting actor state later can derive its own keys from it"),
  [ADR 0033](0033-data-access-export-and-online-backup.md) (offline
  readers, backup and restore),
  [ADR 0035](0035-a-recorded-head-on-hand-over.md) (a one-way per-app
  setting), [ADR 0039](0039-the-change-feed.md) (the feed),
  [ADR 0042](0042-compacting-an-idle-actors-history.md) (the idle
  snapshot), [ADR 0043](0043-rolling-upgrades.md) (section 2, the gate
  table) and [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (the witness's copy).
- Amends: ADR 0005 ("operators can inspect the bucket with
  the `ltx` tool": only an app that is not sealed); ADR 0016 (the secrets
  key also wraps the app's state keys, and `secrets rotate-key` re-wraps
  them); ADR 0033 (a backup carries the state keys; a restore into another
  prefix re-wraps them; the staged object of `actor restore` is sealed);
  ADR 0039 (the feed needs the key); ADR 0043, section 2 (three rows,
  [section 9](#9-the-gate-and-mixed-versions)).

## Context

An actor's state reaches the bucket as LTX segments and snapshots under
`state/<tenant>/<app>/actors/<class>/<name>/` ([ADR 0007](0007-replication-protocol.md)),
in plain bytes: page images of its SQLite database, LZ4-compressed. Who
can read the bucket, or a backup of it, reads every actor's data. Secrets
are already sealed ([ADR 0016](0016-secrets-in-the-bucket.md)); state is
not. Operators who keep personal or regulated data in actors ask for the
bucket, its backups and its replicas to hold nothing readable without a
key the bucket does not hold.

What the code did, read on `main` at the time of writing:

- Every node-side read of history goes through one GET
  (`replica/bucket.rs`, shared by `replica/history.rs` and a restore in
  `replica/restore.rs`), but two: the staged object of `actor restore`
  (`cluster.rs`) and the witness's sweep (`cluster/witness.rs`), which
  looks at no content. The decoders are in `wasmkeep-storage`:
  `ltx::visit`, `ltx::Header::decode`, `ltx::decode` and `wal::Restorer`.
  The CLI's readers use the same `history::get`.
- No reader asks the bucket for a byte range of a history object; every
  reader GETs the whole object.
- Every history write is a conditional create, and an upload that is
  retried, or that the witness sends again, must carry the same bytes:
  "the same bytes under the same key are this upload's" (ADR 0046).
- A history object's content is gated in the table of ADR 0043:
  a node of the previous minor version that meets a form it does not
  read answers 500 for the actor and deletes nothing.

### Every reader of history

From `git grep` on the callers of the four decoders, `history::get` and
the replica's reader. Each one
opens a sealed object in the build, or the build is not done:

| Reader | Where | Needs the key |
|---|---|---|
| Restore at acquisition, takeover, move | `replica/restore.rs`, `replica/takeover.rs`, `actor/state.rs` | Yes |
| The idle snapshot and periodic snapshots (read back for checks) | `replica/snapshots.rs`, `actor/compaction.rs` | Yes, when they read content |
| `actor restore`, the node's side (the staged object, under `restores/`, read by its own GET in `cluster.rs`, not the replica's reader) | `actor/restores.rs`, `cluster.rs` | Yes |
| `actor export`, `actor sql`, `actor history --deep` | CLI `actor_read.rs` | Yes |
| `actor restore`, the command (builds and stages the database) | CLI `actor_restore.rs` | Yes, and it seals the staged object |
| `backup` (manifest of heads), `backup verify`, `backup restore` (step 5 replays every head) | CLI `backup.rs`, `backup/` | `backup` and `backup restore`: yes. `backup verify`: digests without it, content with it |
| `cluster verify` | CLI `verify.rs`, `verify/` | Yes for content; listing checks without |
| The change feed | CLI `feed/mod.rs`, `feed/postgres.rs` | Yes |
| `inspect` | CLI `inspect/` | Yes for content |
| The proof that a read object is the listed one, for a bucket whose LIST and GET report different ETags | `replica/history.rs` (`prove_listed`) | Yes: it decodes the file (section 4) |
| Collection, compaction's deletes, `actor history` | `replica/collect.rs`, `actor/collection.rs`, CLI | No: keys and listings only |
| The witness store | cluster `witness.rs`, server `cluster/witness.rs` | No: it holds the bytes it is sent (section 6) |

A reader added later must not skip the key: section 5 makes the bytes of
a history object a type that only the opener and the sealer give.

## Decision

### 1. Scope: per app, opt-in, state first

- **Per app**, by an operator command, one way (section 8). An app that
  does not opt in is unchanged, byte for byte.
- **Sealed:** every LTX object under the app's `actors/` keys: segments,
  snapshots, reset segments, the replacement segment of `actor restore`,
  and the staged object of `actor restore`.
- **Not sealed in this record:** files (ADR 0030's blobs), static assets,
  deploy versions and their components, ownership records, the alarm
  index, the generation floor, control intents, backup run manifests,
  the feed's local output. Files are the next step and get their own
  record, because a file can be read by a link (ADR 0030) whose reader
  holds no key. Assets are public by design. The first release ships
  without it: files stay readable, and the command that seals an app and
  its docs say so.
- **Not changed:** the node's data directory (section 6).

### 2. Keys: a data key per app, wrapped by the secrets key

Two levels, as an envelope:

- **The secrets key** of ADR 0016 is the key-encrypting key. It is kept
  as ADR 0016 keeps it (`--secrets-key FILE`, mode 0600, never logged,
  given twice during a change). No second key file.
- **A data key per app**: 32 random bytes from `ring::rand::SystemRandom`,
  drawn by the command that opts the app in or rotates it. It is stored
  wrapped:

```text
formats/<tenant>/<app>/state-keys/<n:016x>.id                 # the reservation: "<data key id>\n"
formats/<tenant>/<app>/state-keys/<n:016x>.<secrets key id>   # wrapped, immutable, conditional create
formats/<tenant>/<app>/state-keys/current                      # how the app stands, or "none\n"
formats/<tenant>/<app>/state-keys-retired/<secrets key id>     # that secrets key was given up (section 7)
```

  They are beside the app's other one-way records and not under
  `apps/<tenant>/<app>/`, because `app delete` and the undo of an interrupted
  in-place restore both remove what is there: a sealed app would lose its
  keys, and with them its state. No command lists or deletes anything under
  `formats/`. An app's data keys therefore outlive `app delete`, on purpose: a
  backup of the app can still be restored. `app delete` says where they are.

  One data key `n` may have one wrapped copy per secrets key, so that
  rotating the secrets key never renumbers a data key (section 7). A
  node opens the copy whose suffix names a secrets key it holds.

  Each wrapped object has four lines: the header `wasmkeep-state-key 1`, the
  secrets key id, the nonce in hex, and the ciphertext and its tag in hex; 208
  bytes. It is sealed in the way of ADR 0016's secrets set, with AES-256-GCM,
  as the objects are (section 3), and under a key that nothing else uses:
  HKDF-SHA256 of the secrets key with the salt `"wasmkeep-state-key"` and, as
  info, `wasmkeep-state-key 1`, the bucket prefix (without slashes around it),
  tenant and app. Secrets have their own header there, and that is what keeps
  the two apart; the salt is a constant and adds nothing to it. Associated
  data: `wasmkeep-state-key 1`, the bucket prefix, tenant, app, `n` as in the
  object's name, the secrets key id. Every field is prefixed by its length as
  4 big-endian bytes. The plaintext is the data key, its **data key id**, 16
  random bytes drawn with it, and the time it was drawn at, in milliseconds
  since the epoch as 8 big-endian bytes. The nonce is 96 bits, as good as
  random: an app has a handful of these objects, and a thousand wrapped under
  one key would repeat a nonce with a probability of about 2^-77. Known
  objects (`crates/wasmkeep-server/src/state_key_known_objects.txt`) pin the
  form, and `scripts/test_state_key.py` makes them again on its own.

  A writer makes the nonce as it makes an object's salt (section 3): from 32
  random bytes, the associated data, and the key's id and time, through
  HMAC-SHA256 under a key derived from the data key (info
  `"wasmkeep-state nonce 1"`), cut to 96 bits. Random bytes that repeat then
  repeat a nonce only for the same copy. The opener reads the nonce, so this
  is no part of the format.

  **A key's age** counts from that time and from no date of an object:
  wrapping the key again, a restore and a copy keep the time and change the
  dates. It is the clock of the machine that drew the key, which can be
  wrong. An age that would be negative, or a time before this form existed,
  reads as **unknown**, and is never a reason to rotate. A clock that is ahead
  can make one rotation come too early; the new key then has that clock's
  time, so it is not old to the node that drew it, and its age is unknown to
  the others until their clocks reach it. So wrong clocks cost at most one
  rotation each, not a loop, and can put an automatic rotation off: `state
  status` shows an unknown age as such.

  `current` alone says how the app stands. It holds the number of the key
  new objects are sealed under; the **oldest number accepted**, an object
  sealed under a lower one being refused (section 8), which starts at 0 and
  never goes down; and the **use** made of them, which only moves forward:

  | `state-keys/current` | The app |
  |---|---|
  | Absent, and nothing else under `state-keys/` | Not sealed |
  | `none` | Not sealed. Its first key is being drawn, or the command that drew it died |
  | `<n> <oldest> unused <mac>` | Not sealed. Key `n` is there and can be tried; nothing is sealed under it |
  | `<n> <oldest> sealed <mac>` | Sealed. Plain history is still read (section 8) |
  | `<n> <oldest> sealed-only <mac>` | Sealed. Plain history is refused |
  | Absent, with anything else under `state-keys/` | An error: the app is refused, never taken for one that is not sealed |
  | Anything else, another use or a wrong MAC included | An error, the same |

  It is one object so that a reader never sees a part of a change, and so
  that a command that dies leaves one of these lines and nothing in between.

  **The line is authenticated.** `n` and `<oldest>` are 16 hex digits, and
  the MAC is 64: HMAC-SHA256 of `wasmkeep-state current 1`, the bucket
  prefix, the tenant, the app and the line up to the space before the MAC,
  each after its length as 4 big-endian bytes. Its key is derived from data
  key `n`: HKDF-SHA256 with the salt `"wasmkeep-state"` and the info
  `"wasmkeep-state current 1"`. Whoever may serve the app holds that key, and
  a rotation of the secrets key does not touch it. The prefix is bound,
  because the line is written anew in every prefix, as the wrapped keys
  are. `none` has no key to be authenticated with, and says nothing that
  absence does not.

  A reader without the data key cannot check the line. For a node this
  changes little: from `sealed` on it refuses the app anyway, for want of
  the key. It goes on with an app that is `unused`, because an app that is
  not sealed must not stop where no key is configured. `state status` works
  without a key and then says that the line was not checked.

  `current` moves with If-Match, as secrets' `current` does. Nodes seal new
  objects under the key it names; they open an object under whichever data key
  its header names. They read it at start; **at each lease epoch, before
  anything is sealed in it** (section 8); and when the app's change marker
  (`apps/<tenant>/<app>/changed`) changed. Of a sealed app they also read it,
  and the key it names, together with the app's six other keys, once a minute
  whatever the marker says. Of an app that is not sealed they do not, so that
  it pays nothing at rest: a marker that was lost then only delays the command
  that seals the app, which waits for the nodes and writes the marker again
  while it does. Every writer of `current` rewrites the marker after it, as the
  writers of the six do. No command counts on a delay: one that needs every
  node to have seen a change waits until each live node says so in its
  heartbeat (section 9).

A data key is only ever input to HKDF, each use with a label of its own: no
cipher and no other hash is given it.

Why wrapped and not derived from the secrets key: rotating the secrets
key (routine, ADR 0016's four steps) then re-wraps a few small objects
per app instead of rewriting every actor's history. Rotating the data
key itself (after a compromise) is the expensive one, and it is
separate (section 7).

#### How a data key is drawn

A key that is lost loses every object sealed under it, so the order is
fixed, for the first key and for each rotation:

1. Prove on a throwaway object that the bucket refuses a create over an
   object and a replace with a stale version, as a node does at its start.
2. If the folder is empty, create `current` as `none`: nothing is ever
   there without it. Take the number after every number the folder holds
   anything of, and after `current`. Draw the key and its id. Create the
   reservation with If-None-Match. If another command holds that number, or
   holds one above `current` already, wait for it to make its number
   current, for 10 s; if it does, there is nothing left to draw. If it does
   not, it died: take the number after its own.
3. Create one wrapped copy per secrets key given, then read each back from
   the bucket and open it. **The secrets keys given must be all those that
   the current number is wrapped under**, or the command refuses, naming the
   ones it lacks. It looks before it takes a number, and again now: a `secrets
   rotate-key` under way at the same time lists the numbers again once it has
   wrapped them all, so one of the two sees the other.
4. Move `current` to the number, on the version read in step 2, whose MAC
   was checked. The oldest number accepted and the use go with it unchanged;
   a first key is `unused`. The new line's MAC is made with the new key.
5. Rewrite the app's change marker.

Nothing here asks who runs it. Several commands, or nodes, that start from
one number at the same moment make one new number: the others find that
`current` moved. Only one that is slower than those 10 s leaves a second
number behind, with a key that nothing uses.

A write that is refused or not answered proves nothing: the object is read
back, and it is this command's if it holds what was sent. One that is not
there is sent again with the same bytes, on the same condition. A command
that dies leaves at most a number that nothing uses and nothing takes
again. A write of it that lands late changes nothing: the reservation is of
such a number, the copy is of its key, and `current` moves only if it had
not moved, to a number whose copies were proven.

#### What could lose a data key

| How | What covers it |
|---|---|
| A command deletes it: `app delete`, `--recreate`, a restore into a fresh root or in place, `--abort`, the undo, `backup prune`, collection | They list and delete under `apps/`, `state/`, `nodes/` and the archive's own folders, never `formats/`. Tests run every one but collection beside data keys; collection starts from the folders of versions, assets and actors |
| A command writes over it | Every object but `current` is only ever created. The code that writes them has no delete, and a test bucket refuses one |
| The bucket ignores the conditions of a write | Step 1 refuses it |
| Two commands draw for one number, or one is run again | The reservation: one id per number, and only its command wraps a key of its own |
| A write's answer is lost, or it lands late | Read back, as above. A test fails every request of every command in each way |
| `current` names a key that is not durable | Step 4 comes after every copy was read back and opened |
| `current` is gone or altered, or its key is gone | An error, never the number below, and no command draws another in its place. The keys that are there still open, and are still wrapped again. The app is refused until its line is back: from a version the bucket kept, from a backup, or written again by `state seal --rewrite-current` (section 8) |
| The oldest number accepted is raised while something still needs a lower one | `rotate-key --finish` looks at every object first (section 7). The keys below it are kept, so a backup sealed under one can be opened, and sealed again as it is restored (section 7) |
| One copy is damaged | It is never written over. Another copy opens the number, with a warning; `rotate-key` names it |
| Two copies of a number differ | Refused: neither is used |
| The secrets key is rotated, and a data key is not wrapped again | The command names every number it could not wrap, and `--finish` refuses while there is one (section 7) |
| A data key is drawn under the old secrets key while that one is being rotated | A number that is reserved and not wrapped counts as not wrapped: `--finish` refuses. A data key is only drawn while every live node holds the secrets key it is wrapped under (section 7), and `--finish` lists the numbers again right before it deletes a copy |
| A data key is drawn by a command that holds fewer secrets keys than the number before it is wrapped under, and the key it used is then retired | Refused, before a number is taken and again before `current` moves. `rotate-key` lists again after it wrapped, so neither can miss the other; tests |
| Two `--finish` run at once in opposite directions, each deleting the copy that the other keeps | Each writes, for good and before its first delete, that the key it gives up is retired, and then reads whether the one it keeps is. At least one sees the other's mark and stops (section 7). Tests run the two past each other at every request |
| A read does not see what was just written: a cache in front of the bucket keeps the answer that an object was absent, so neither of the two sees the other's mark | Refused: before it draws, wraps or deletes, a command asks for an object, finds it absent, writes it and asks again. The deploy docs require it. **A cache that fails only at times is not covered** |
| The bucket's listings are behind its writes | **Not covered.** `--finish` and `rotate-key` list the numbers to find one drawn meanwhile. The deploy docs require listings that are consistent after a write, for this as for restores; `cluster diagnose` checks it |
| A backup lists the keys before the history, and an object is sealed under a number drawn in between | It lists them after, and `backup` and `backup verify` fail a run that holds an object whose number has no copy in it (section 7) |
| The secrets key file is lost or destroyed | **Not covered: the state is lost.** `state seal` requires a copy, and tries it (section 7). `app delete` told the operator to destroy the app's secrets key; that line is corrected in 0.17.6, since a backup may still need the key |
| The bucket is lost, and its backup has no keys | A run of a sealed app carries every wrapped key (section 7, run format 3) |
| The bucket is copied with another tool while a key is rotated | An object sealed under `n` was written after key `n` was: copy `formats/` last, or stop the cluster, as the backup page says already |
| The prefix changes | The copies do not open under it. They do as those of the prefix they come from, which a restore is given (section 7) |
| Somebody, or a rule of the bucket, deletes under `formats/` | **Not covered**, but noticed if all of `state-keys/` went and the app's floor is left: its line `state-sealed` (section 9) has a node that starts refuse the app, not serve it in the clear. The deploy docs must say that no expiry rule may match `formats/`, and that versioning is what brings such an object back |

### 3. The sealed object

```text
offset  size  field
0       8     magic "WKSEAL\x00\x01"       (never "LTX1")
8       8     data key number n, big-endian
16      16    data key id
32      32    salt, one per sealing
64      ...   ciphertext of the LTX bytes, then the 16-byte tag
```

- **AEAD:** AES-256-GCM from `ring::aead`, with its 16-byte tag. No new
  cryptography: `ring` already seals secrets. Secrets keep
  ChaCha20-Poly1305 (ADR 0016). Both ciphers are sound here; AES-256 is
  the one that operators under a compliance regime are asked for, and
  changing later would take a second form. This does not make WasmKeep a
  validated module: `ring` is not one. The magic names the whole suite, so
  nothing is negotiated.
- **A key per object, so that no key and nonce pair repeats.** The object
  key is HKDF-SHA256 (`ring::hkdf`) of the data key, with the object's
  32-byte salt as salt and `"wasmkeep-state object 1"` as info, 32 bytes
  long. Each sealing has a salt of its own, so its own key, used once, and
  the nonce is twelve zero bytes.
  [Below](#why-no-key-and-nonce-pair-repeats) is the argument.
- **The salt** is HMAC-SHA256, under a key derived from the data key for
  this alone (HKDF-SHA256 with the salt `"wasmkeep-state"` and the info
  `"wasmkeep-state salt 1"`), of three fields, each after its length as 8
  big-endian bytes: 32 bytes from the system's generator, the associated
  data, and the LTX file. The opener reads the salt and never makes it, so
  this is a rule for writers and no part of the format. A known object pins
  it all the same.
- **When a name is written twice.** History names are written once
  (conditional creates), but the same name can be sealed twice: a
  snapshot key names the position's generation, not its uploader, so two
  holders can race for one snapshot name (ADR 0042, constraint 2), and a
  failed upload is tried again. Each sealing has its own salt, so two
  ciphertexts under one name never share a key. One of them lands; the
  other gets 412.
- **Seal once per upload, never per attempt.** The uploader seals when
  the object is built and keeps the sealed bytes for every retry, for
  the witness, and for the check that "the same bytes under the same key
  are this upload's" (ADR 0046). Sealing again on a retry would make a
  landed first attempt look like another writer's object.
- **Associated data**, each field length-prefixed as 4 big-endian bytes:
  `wasmkeep-sealed 1`, tenant, app, the object's key relative to the app's
  state root (`actors/<class>/<name>/wal/...` or `.../snapshot/...`, with the
  name encoded as in the key, or `restores/...` for the staged object), `n` as
  8 big-endian bytes, the data key id's 16 bytes. An object opens only at its
  own name, in its own app, under its own key: a segment copied to another
  actor, another position or another app fails. The bucket prefix is **not**
  bound, so that a backup restores into another bucket or prefix without
  rewriting history (section 7). It costs this: a restored copy of an app has
  the same tenant, app, names, numbers and data keys, and after the two part
  the same object names come again with other content. Someone who can write
  to both can put one's object in the other's place, and it opens. A copy
  draws a data key of its own, which closes this for the copy's new objects in
  the live app. The live app's objects still open in the copy, until `state
  rotate-key --finish` there has sealed its history again and raised its
  oldest number (section 8). **The name is given by the caller, never taken
  from where the bytes were read:** a backup replays from a scratch store, and
  an archive holds objects under their digests.
- **Size:** 80 bytes more than the LTX object. The decoder refuses an
  object whose length is below the header and tag, or above the reader's
  existing limit plus 80. Where a request states the size of an object (the
  staged object of `actor restore`), it is the sealed size.
- **Memory:** an object is one message, opened whole before a byte of it is
  used; every reader holds the whole object already. Both ways work in the
  buffer they are given: sealing moves the file 64 bytes up in it and
  encrypts it there, opening writes the file over its own header. No second
  copy of the largest snapshot is made. Sealing needs 80 spare bytes at the
  end of the buffer; without them it is grown once, which the allocator may
  do by copying, as at each step of the encoder that filled it. An encoder
  that reserves them rules that out.
- **The keys in memory:** the bytes a node holds a data key in are wiped
  when it drops the key. That is all: the buffer the key was read into is
  its reader's to wipe, and what `ring` copies while it uses the key, and
  derives from it, is not wiped. Memory, swap and core dumps of a node must
  be taken to hold keys.
- **Without the key**, a reader learns that it has no key for number `n`,
  and which data key id that is. It is told neither "plain" nor any byte.
- **Pinned:** known objects in the sources
  (`crates/wasmkeep-server/src/sealed_known_objects.txt`), which
  `scripts/test_sealed_object.py` makes again, byte for byte, with an
  implementation of its own in Python.

#### Why no key and nonce pair repeats

AES-GCM used twice with one key and one nonce gives away the difference of
the two files, so that whoever knows one reads the other without a key, and
then the means to forge objects under that key. It must not happen once.

The nonce is constant, so a pair repeats only if an object key does: if two
sealings under one data key have the same salt, or if HKDF gives one
32-byte key for two salts. With 32 fresh random bytes in each salt, over
`q` sealings each has a probability of at most q²/2^257, so q²/2^256
together:

| Sealings under one data key | Probability that any two share a key |
|---|---|
| 2^40 (a thousand a second for 35 years) | 2^-176 |
| 2^64 | 2^-128 |
| 2^112 | 2^-32 |

A random 96-bit nonce under one key per app gets to about 2^-32 at 2^32
sealings, the most NIST SP 800-38D allows, and an app of a million actors with a
few thousand objects each gets there. That is why it was refused.

Two other bounds, both also out of reach:

- **How much is encrypted.** What tells AES from an ideal cipher is at most
  about b²/2^129 for an object of `b` 16-byte blocks, and objects add up
  without multiplying, since each has its own key. An object of 2 GiB (2^27
  blocks) counts for 2^-75. The sum stays below 2^-32 up to 2^43 objects of
  2 GiB, or 2^81 of 4 KiB.
- **Guessing a key.** With a fixed nonce, one guess can be tried against
  every object at once: finding the key of any one of `q` objects takes
  about 2^256/q guesses, 2^192 for 2^64 objects. The data key takes 2^256.

So no count of objects makes an app change its data key. Rotating it
(section 7) answers a leak.

**One object's length:** at most 2^36 - 32 bytes of LTX (64 GiB less 32
bytes), AES-GCM's limit for one message; the sealer and the opener refuse
more. A reader's own limit is far below: about 2.1 GiB for a node with the
default 1 GiB cap on a database. One attempt at forging an object of `b`
blocks succeeds with a probability of about b/2^128, 2^-101 at 2 GiB.

**When the random bytes repeat.** They can. `ring` asks the kernel at each
call and keeps nothing, but the kernel's generator is itself in a machine's
memory: a virtual machine resumed twice from one snapshot, or rolled back
to it, can give the same bytes again until the kernel mixes in new ones.
With a salt of random bytes alone, two such sealings would share a key and
a nonce, at the cost above. So the salt also takes the name and the
content. If the random bytes repeat, two sealings have the same salt only
if name, data key and content are all the same (or if HMAC-SHA256 gives one
value for two inputs). They are then the same object, byte for byte, and
nothing is given away but that it is.

The salt tells nothing of the content to whoever has no key: it is a keyed
hash, under a key derived from the data key, and that is not a function
anyone else can compute, so no guess at the content can be checked against
it. When the random bytes repeat, equal salts say that name and content are
equal, no more.

**What it rests on:** HMAC-SHA256 and HKDF-SHA256 being what they are taken
for, and either random bytes that do not repeat or, when they do, names or
contents that differ. When the generator fails, nothing is sealed. No
caller chooses the salt or the random bytes.

**What it costs:** one pass of SHA-256 over the file. Measured once on one
machine with SHA and AES instructions (a Ryzen 9 7950X, `ring` alone), it
takes about 2 µs for 4 KiB, 0.4 ms for 1 MiB and 0.8 s for 2 GiB, where the
encryption takes 1 µs, 0.09 ms and 0.2 s. That is little beside the PUT of
the same object, so the content stays in the salt. A processor without SHA
instructions takes longer; that was not measured. Opening pays none of it.
Large files are sealed off the threads that serve requests.

Compression comes before sealing (LZ4 inside the LTX file). The sealed
size therefore follows the compressed size, which follows the data's
compressibility; see [section 10](#10-what-stays-visible).

### 4. Reading: by magic, and sealed-only once finished

A reader looks at the first bytes:

- `WKSEAL\x00\x01`: open it under the data key its header names, then
  decode the LTX bytes as today.
- `LTX1`: plain. Accepted for an app that is not sealed, and for a
  sealed app until its conversion is finished (section 8). Refused, as a
  corrupt object, once the app is **sealed-only**. The opener takes this as
  an argument: no caller is handed a plain file it did not ask for.
- Anything else: refused as today.

A failure to open (unknown data key number, a tag that does not verify,
an associated-data mismatch) is a corrupt object. It is handled as an LTX
checksum mismatch is today: the restore stops, the actor is not
activated and answers 500 or 503, nothing is deleted, and `cluster
verify --deep`, which reads content, names the object. It is never read
as "no object".

One reader would take it for one. Some buckets report another ETag in LIST
than in GET (OVHcloud, for objects made by a server-side copy, so a moved
archive); `history::get` then proves that it read the listed object by
decoding it as LTX, and a sealed object fails that as "missing", after
eight attempts. With the key, opening it is the proof, and a failure to
open is a corrupt object. Without the key (`backup verify` on digests
alone) its size, its time and a second listing are all there is, and the
output says so.

**Commands that read without a lease** (`actor export`, `actor sql`, `actor
history --deep`, `inspect`, the feed) read `current` once, before they write
any file:

- Without a secrets key it is one GET and no listing, so that an app that is
  not sealed costs no more. From `sealed` on they refuse the app, naming the
  secrets key it takes. `current` absent passes for an app that is not
  sealed, whatever is beside it, until a sealed object is met: they then
  list, and refuse the app (rule 2 of section 8).
- Without a secrets key, credentials that may not read `current` (403) pass
  for `current` absent, with one warning: they may date from before there was
  anything there to read, and S3 answers 403 for an absent object to whoever
  may not list. A sealed object then refuses the app, naming the missing key
  and the missing permission. With a secrets key it is an error, and so is
  every other failure to read `current`.

  **What this lets through:** whether the app is `sealed-only` is not known to
  such a reader, so an actor whose history is all plain is read, and planted
  plain objects pass for genuine. That is no more than whoever deletes
  `current` gets from a reader without a key (section 10), but it takes
  nobody to delete anything. The warning is what is left to tell.
- With one, the line is checked, and `current` absent with anything beside it
  refuses the app at once. For an app without data keys that is one empty
  listing. A line that the key given does not open refuses the app, `unused`
  too, since nothing checked it. An app that reads as not sealed is read, and
  the command says that a key was given all the same.
- A sealed object that names a number above `current` makes them read
  `current` again, since a key may have been drawn meanwhile. If the number is
  still above it and the object opens, an older line was put back, and the app
  is refused. If there is no such key, or it does not open, the object is
  corrupt. A number up to `current` that is reserved and has no wrapped copy
  left is a lost key, and refuses the app.
- The feed keeps the furthest `current` it saw in its own state, as a node does
  (rule 2 of section 8), and refuses an app that went back. A line that was
  written again on purpose is accepted with a secrets key and
  `--accept-current LINE`, LINE being the one that the operator was shown: any
  other is refused, and so is a poll where nothing went back. An app that no
  longer says it is sealed is not accepted.

**`cluster verify`** follows the same rules, and never takes a refused or
unanswered request for a finding: those give no verdict (exit code 2). A key
that is missing gives none either, with `--deep`; what the bucket holds that is
wrong is a problem (exit code 1). It counts sealed and plain objects by their
first bytes, for an app that says it is sealed or that a key was given for. Of
any other, it looks at one object, the newest of one actor: a sealed one shows
that the app's data keys are gone, with no key given and without `--deep`. A
plain one shows nothing of an app that was only partly sealed. That costs such an app two small GETs and a listing more,
and no pass over its objects.

**`backup create`** looks at every app before it writes anything, and reads the
bucket by the same rules. Where the others warn, it fails: an error of the
whole app ends the run, and no run is completed. An object that an earlier run
archived is not read again: that run says under which number it is sealed
(format 3, section 7), and its data key must still open. So an app whose data
keys are gone is found by the first object that the run before calls sealed,
though nothing says any more that the app is, and nothing of it changed.

**An archive is not the live app.** What `backup` reads back from one may be
sealed under a number below the oldest the app takes, or plain in an app that
no longer takes plain objects (section 7, "Who opens an object below the
oldest number"). The opener is told which of the two it reads from.

### 5. Writing: every history writer seals

Every writer of an LTX object for a sealed app seals it before it leaves
the process: the uploader (`replica/upload.rs`, `actor/uploads.rs`), the
batched uploader (`replica/batched.rs`), snapshots (`replica/snapshots.rs`,
the idle snapshot), resets and deletes that write a reset segment, the
replacement segment of `actor restore`, the takeover's upload of what a
witness held, and the CLI's staged object.

A type holds this, not a search of the sources: the two functions that PUT
history (`replica/upload.rs`) and the witness's append take a value that
only the sealer builds, sealed for a sealed app and as it is for another
(`cluster/sealing/object.rs`). It carries the key it was sealed as, so it goes
nowhere else. Every request of an actor's history is made in one place, which
refuses an object whose bytes are not what it was made to be, or that the app
takes no more. The gate does not compile open in a build where that place would
let one through. Each writer has a name, and a test runs them all in a
`sealed-only` app and finds nothing in the clear.

**The number is chosen as the object is made, and counted until it is sent.** A
node that reads a later number may still be sending under an earlier one for
long: an upload has 20 s and a second for each megabyte, and a backlog waits its
turn. So what a node says it seals under (section 9) is the lowest number of all
that it has not sent, and nothing while some of that is in the clear.

**A node that may not write.** When an app turns out to be sealed under a key
that a node holding its actors cannot open, or what says how it stands is wrong,
that node writes nothing more for it: in the clear is the one way it must not. A
strict write gets an error. A batched class loses the writes it was not told
were kept, as when a hold is given up; a metric counts them, and the log names
the app. A node that did know the app as sealed goes on under its last good key
while it hands its actors over, so that nothing is lost.

**A takeover** uploads what the witness held as it is if that is sealed under the
data key in use. Otherwise it opens it and seals it again under that one. A tail
may be all that is left of an actor's last writes, under a number from before a
rotation, or plain from before a conversion: when that ended, nothing in the
bucket showed the tail, and an owner that is dead and whose lease is gone reported
nothing. Sent as it is, it would be the end of a history that nobody can open.
The rule on the oldest number (section 8) does not hold for it: it is for what is
in the bucket, where a leaked key could put objects, and a tail comes from a node
of the app over an authenticated call. The object is then not the owner's, byte
for byte. So a taker that finds the name taken compares the files, not the
objects: the owner's upload may have landed, or a taker's before it.

### 6. The node's disk and the witness

- **The data directory is not sealed.** The actor's SQLite database, its
  WAL and the sidecar stay plain on the node's disk, where SQLite reads
  them. Encrypting the disk is the operator's (full-disk encryption);
  the docs say so beside the setting. Sealing protects the bucket, its
  replicas and its backups, not a node's disk.
- **The witness holds sealed bytes.** The owner sends the witness the
  sealed object it will upload; the witness store keeps them on its disk
  and the takeover uploads them under the same name: as they are, or sealed
  again if they are not under the data key in use (section 5). A witness never
  needs the key to hold them, and a
  witness's disk holds nothing readable: its store checks no LTX content. Its
  sweep, which drops what the bucket shows to have landed, counts no object that
  the app takes no more: the bytes may be the same, and nobody opens them there.
- **CLI caches** (`actor sql`'s cached database, `actor export`'s output,
  the feed's local files) are plain: they are outputs, protected like the
  bucket credentials that produced them, as the feed's docs already say. For
  a sealed app, and in the feed for whoever gives a secrets key, they are this
  account's alone: files 0600, directories 0700.
  One is not an output anybody asked for: `backup --cache` keeps the
  replayed database of every actor. For a sealed app it keeps the sealed
  objects instead, no plain one, and removes the databases that were there.
- **Replays are plain files while they last.** SQLite opens a database by its
  name, so `backup create` and `backup verify` write one in a scratch
  directory (0700). It goes when the command ends, fails or gets SIGINT or
  SIGTERM. SIGKILL leaves it: the next backup command removes it, which it
  tells from a live one by a lock that ends with its process.

### 7. Rotation, a lost key, and other clusters

**Rotating the secrets key** (ADR 0016's four steps). Step 2,
`secrets rotate-key`, also wraps every data key of the app under the new
secrets key, as `state-keys/<n:016x>.<new key id>` beside the existing
copy (section 2): the data key and its number `n` do not change, so no
history object changes either. Step 4 (`--finish`) deletes the copies
wrapped under the old secrets key, only once a copy under the new one
exists for every `n`. Cost: one small PUT per data key per app.

Without `--app`, `secrets rotate-key` finds the apps to visit by their
`secrets/current`. **A sealed app may have no secrets**, and would be
passed over: the operator would finish the rotation, destroy the old key
file, and lose the app's state. So it also visits every app that has
anything under `formats/<tenant>/<app>/state-keys/`. `--finish` refuses, naming
them, while any data key of any app has no copy under the secrets key that
is kept, a number reserved and never wrapped included. It judges each app by
itself: one that is refused keeps every copy it has, the others end, and the
command fails, saying to keep the old key. `--finish` checks
first, as the other writers do, that this CLI may write to the app.

A number reserved and never wrapped stops counting in two cases, both only
once no object of the history names it (the check of `state rotate-key
--finish`, below), and only while `current` is authentic or `none`: it is below
`current`, so it can no longer come into use; or its reservation is 15 minutes
old by the bucket's clock, so its command is dead. A command that was paused
for longer still finds, before it moves `current`, that it lacks a secrets key
(section 2), unless it draws the app's first key: `state seal` run with a key
file that is being given up is not covered, and nothing is sealed by then.

**Two runs in opposite directions**, one keeping the key that the other gives
up, would each delete the copy that the other relies on, and the bucket has no
delete on a condition. So:

1. before its first delete, a run creates
   `formats/<tenant>/<app>/state-keys-retired/<id>` (If-None-Match; one that
   exists is fine) for each secrets key id whose copies it will delete;
2. it then reads whether there is one for the id it keeps, and refuses if so;
3. the marks stay for good.

This rests on a `HEAD` being consistent after a write, not on listings: one that
said "absent" a moment before must see the mark once it is written. A run tries
that on an object of its own before its first mark, and refuses the bucket if it
does not hold.

A run that passes step 2 read before the other's mark was written, so the other
one's step 2 comes after this one's mark, and is refused. A mark removed at the
end would let a run through that had been paused at its step 2. A run that dies
goes on when it is run again, and the opposite one is refused. The folder is
beside `state-keys/`, where it would count as a data key.

Three states that `--finish` refuses need something from the operator, and it
says so:

- **The secrets key to keep is marked as retired.** Either both runs refused, or
  the rotation is being undone after it had begun to delete, or `--new-key`
  names the wrong file. The operator who wants that key all the same deletes the
  one mark by hand, once no other `--finish` runs, none paused or stuck either,
  and `state status` with that key shows that every data key opens under it. `rotate-key` still wraps under
  a retired key, and warns.
- **A number that was just reserved.** It passes, as above.
- **A damaged copy under the secrets key that is kept.** No command writes
  over a copy, or deletes one that another may need. The operator deletes that
  one object by hand, by the name the command gives, while another copy of
  the number opens; then `secrets rotate-key` makes it again.

**Rotating the data key** (`wasmkeep state rotate-key --app T/A`), after
a suspected leak of a data key or of a secrets key that wrapped it, or
because a policy asks for it at an age. An operator runs it. Running it by
itself, at a maximum age that an app opts into, is left for after it works by
hand; what is stored has what that needs (section 2).

1. **Reserve the number** (section 2 has the whole order). Create
   `state-keys/<n+1:016x>.id`, holding the new data key id, with
   If-None-Match. Whoever creates it owns `n+1`; a command that loses the
   race starts again at the next number.
   Then wrap the data key under each secrets key the command holds, as
   `state-keys/<n+1>.<key id>`; every copy of one number carries the same
   data key and the id the reservation names, and a node refuses a copy
   whose id differs. Copies for another secrets key are only ever made by
   opening an existing copy and wrapping its plaintext again (the secrets
   key rotation above), never by drawing. Then move `state-keys/current`
   to `n+1` with If-Match. The command refuses unless every live node of
   the app announces the secrets key id that wraps it (heartbeat,
   [section 9](#9-the-gate-and-mixed-versions)). Run while a live node does not yet
   follow the last rotation, the command draws nothing and waits for that one.
2. Nodes seal new objects under `n+1` once they have read `current`. The
   command waits until every live node says that it does. **When nothing older can
   come from any node any more** is a rule of its own, which the pass of step 3 asks
   before it begins and `--finish` before it reads (`sealed_state::Quiet`). **Two
   minutes** (120 s) must have passed, for every process that had a node lease of the
   app, since it first said `seals` at `n+1` or later (section 9); or since it was
   released; or since the last lease it can have had was over: ttl and grace after a
   lease that is not written again, after a fence (`cluster fence` can come while the
   lease lasts), or after the first look that finds its object gone or another
   process's. The times are the bucket's own, on the lease objects, and for "now" the
   bucket's time from before the listing was asked for. A listing is looked at whole or
   not at all, and the first time that nobody is left is final. Two minutes are
   longer than a bucket, or a gateway before it, keeps a connection on which nothing
   comes.

   What it stands on: every request of an actor's history is made in one place, which
   asks the node's lease each time the request goes on, also in a process that was
   frozen meanwhile. A node that comes back reads `current` in its new epoch before it
   writes. So a crashed node costs two minutes, not the day for which its lease object
   stays. The staged and copied objects of `actor restore` and `backup restore` come
   from a command without a lease: step 4 looks for those by themselves.

   **Not covered: a machine whose clock stood still**, a virtual machine that its host
   paused. By its own clock its lease is valid for a few seconds after it wakes, and one
   small upload can land before its next lease write is refused; a fence does not
   prevent it. `--finish` names the nodes that it counted as ended without a word, and
   says to run `cluster verify` a day later.

   It proves nothing about what is in the bucket. A witness, or an owner that kept a
   copy, may hold bytes sealed under `n`, and that holds nothing up: whoever takes the
   actor over seals them again (section 5).
3. **Re-sealing** (`actor/resealing.rs`). The nodes do it by themselves, each once
   nothing older can come from any node any more. An actor is picked by **what its
   objects need**, not by snapshot age: by the first 32 bytes of each (a ranged GET, a
   kind of read for history that this adds), if any is plain or sealed under a number
   below `n+1`. That includes the segment at a snapshot's position, which collection
   keeps even when the snapshot itself is new. An actor found clean stays clean.

   **Who picks.** The app's collecting node (the lowest id among the live nodes that
   seal under `n+1` and take part) lists the app's history in key order, for the actors
   that nobody holds; every node goes over those it holds itself, and those it keeps
   parked, every ten minutes. The first of these is by the history and not by the
   ownership records, since `--finish` judges objects, and an actor's may have no
   record. The cursor is in memory: a restart costs requests. A round that finds nothing
   says in the log that `--finish` can run, and the next is a day later; one that
   got on, a retention window later.

   **What it does**, with the actor held and no guest code run, from the history
   listed then:
   - if all that is old lies below a snapshot that is not, which this hold may collect
     from, only the collection is owed: nothing is written. Under one that may not,
     since others held the actor in between, it waits until what is old may go, and
     writes once more then;
   - otherwise one write of the host's own that changes no data of the guest
     (`state_key`: the data key number and the hold's generation, in the database's
     host metadata), an ordinary segment, and an idle snapshot (ADR 0042) at it.
     Before it, what a restore of the whole app owes the actor is counted as before any
     first write (ADR 0049), and the bucket is asked once more for a restore request of
     it, which goes first.

   An actor that nobody holds is taken only as its record was read, and given back with
   the idle time that it had; its alarm is this node's to ring meanwhile. The actor's
   incarnation, its count of restores and the namespace of its files stay. Four run at
   once, only while the node has room, and an event that waits goes first.

   **Collection.** What is older than the retention window already goes in the job that
   writes, under its hold, as it does when an actor that wrote goes to sleep: a later
   hold that only reads would otherwise have the actor written again. The rest is
   the idle pass's (ADR 0042), a window after the release, or the holder's own. It runs also for a class with an idle limit
   and with `--no-idle-compaction`, or the old objects would stay for good. An actor
   that is woken in between makes the node forget what it owes, so while the pass runs,
   whoever lets an actor go looks at its history once more: one that wrote takes the
   snapshot that is needed, and one that was only read deletes below the snapshot of the
   hold right before its own. No other hold was in between, whose late upload could need
   what lies below (ADR 0012, condition 2). That rests on every loss of an ownership
   record raising the app's generation floor before; `holder_collectable` names each
   writer of it.

   **The idle clock** of an actor goes on in its ownership record, which has a place for
   it since version 2. In an app without the recorded-head format (ADR 0035), whose
   records are version 1, each write of the record begins it anew: an actor that the pass
   cannot do, and tries once a day, would never reach an idle limit of more than a day.
   `state seal` therefore refuses an app without that format.

   **Four kinds of actor** would not get to the end that way:
   - **Deleted.** One line more would move its head past the delete, so that it counts as
     living and is never removed (ADR 0054). It is deleted once more instead, as it is: a
     new reset and snapshot, and the history before goes at once. Unlike any other
     delete, it keeps the namespace of its files, also where that is the first one, which
     a database of before there were several does not name; and no file is swept. Its removal
     counts from then on. One with an alarm has something to come, and goes the
     ordinary way.
   - **Larger than an idle snapshot may be** (64 MiB). It gets one that is sent as a
     segment is, for up to a second per megabyte, off the mailbox, one at a time on a
     node, in the room that the node has for such copies. It waits for that room with the
     mailbox free, and what others give back is kept for it, so on a slow bucket it has its
     turn before smaller ones. Whatever would wait for its upload (a
     delete, a move, a drain, a node that needs the room) ends it, and it is made again
     later.
   - **With a long name**, which its keys give as a hash. The name is in its database: it
     is read in the smallest snapshot that the actor has, and counts if the same folder
     is made of it.
   - **Of a class that is not deployed any more.** No mailbox makes a state for it. This
     job gets a class without code; an event that comes meanwhile is told what it is told
     of any class that went, and an alarm stays where it is: this node does not ring it.

   **An actor without an ownership record** is one of two. A restore of the whole app leaves
   none a record, and says up to which generation it brought histories (`restored-to`, ADR
   0058): one that ends there is taken as any wake takes it. One above that, and at or below
   the app's generation floor, was removed since (ADR 0054), and the pass does not bring it
   back. If what is left has a beginning, a snapshot or a first segment, it is `stuck`: an
   operator moves it away, or asks for the actor to have it back. If not, it landed late:
   nobody can read it, and whoever used that name again could not begin beside it. It is
   deleted once it is as old as an ended actor's record must be, a day by default, after a
   second listing that shows nothing else.

   **An app restored by a version before 0.20** has no `restored-to`, and its actors that have
   not run since look like removed ones: `stuck`, in the clear, and `--finish` never ends. A
   request has each back. For all of them there is **`state was-restored`**, by which the
   operator says what nothing in the bucket does. Without `--yes` it names them. It writes
   `was-restored` beside `restored-to`: the generation floor of that moment, and the time by
   the bucket's clock. The pass then takes what has no record, ends at or below that
   generation **and** has nothing younger than that time. The second condition is for later
   removals: one deletes all that was there, and what is left of it landed after. `--finish`
   names the command where it finds such actors, before the advice to move anything away.
   - It also brings back an actor that was removed, if what its removal left has a beginning.
     The command says so. Such an actor is as its delete left it.
   - It does not write a `restored-to` in place of the one that is missing. By that object an
     actor counts a restore, and begins a new life (ADR 0058): right for what ends at or below
     what was restored. The floor is higher than that, since each removal raises it, past
     actors that were never put back. Each of these would begin a new life, and each sharded
     map wait for a repair that nothing calls for.
   - An older `backup restore` cannot come while a `--finish` reads, though it would leave
     nothing to see it by: an encrypted app has its floor at the release that encrypts, and
     every version that restores a whole app refuses below that floor, before it writes.

   **`backup restore` into a place where the app is new enables the recorded-head format**,
   if the run is encrypted: `state seal` refuses an app without it, and a run does not say
   what it had, but it cannot have been encrypted otherwise. After the quiet wait and before
   any history, by the same create-only write as `app format --enable`, on a resume too. A
   setting there that this version cannot read ends the restore before it writes.

   **What it cannot do** is counted as `stuck`: an actor that does not restore, and what is
   said above. Such an
   actor is remembered, and tried again after a day or when its history has changed: each
   time writes its ownership record.

   `serve --no-resealing` (`[process] resealing = false`) keeps a node out of it, its own
   actors included; it says so in its heartbeat (`pass=off`), and another collects.

   Two other ways were refused. A new snapshot at the existing head: its
   name exists already, and the segment at that position would stay. A
   replacement segment built as `actor restore` builds its own: it says
   that the actor was restored, so the pass would give every actor a new
   incarnation, with a new namespace for its files, and would label it
   restored for the backup and the feed, when nothing about it changed.
4. `wasmkeep state rotate-key --finish` and `state seal --finish` are one routine with
   another line at its end (`state_keys/operate/finish.rs`):
   1. every live node is asked as by the commands before, and the line is read;
   2. it waits until nothing older can come from any node any more (step 2). The bucket's
      time is that of the change marker, which it writes each time it looks;
   3. it refuses while a restore request of the app is pending, or the whole app is being
      restored or deleted;
   4. it reads the first bytes of every object that a reader would take for history, under
      `actors/`, and of the databases staged under `restores/`. It refuses if the line
      to be written would refuse one: the readers' own rule. An object that is history by
      its name and neither plain nor sealed refuses too; one that is none by its name is
      named, and in nobody's way;
   5. as that can take hours, it asks 1 and 3 again, whether a node began since or took
      back what it had said, and whether the whole app was restored since, which may have
      brought objects behind where the reading was (the id in `restored-to`, read at 3
      too). If so it begins again at 2, three times at most;
   6. the lock of a restore of the whole app, `restore-lock`, which every version of
      `backup restore` takes before it writes anything, and holds until its fence is gone.
      The fence is another object than the line, so no condition covers both, and a look on
      each side leaves a moment between the last look and the write. Held by a restore, it
      refuses. Under it the command looks once more for the fence of a restore that was cut
      off, and for one that ended since 5, after which it begins again at 2. Held by another
      `--finish`, it waits, and asks 5 again before each try;
   7. the line, on the condition that it is still the one of 1, and the lock is let go.

   **The lock of a `--finish` that was cut off holds nobody up for long.** The command sends
   nothing later than 20 seconds from before it asked for the lock, by a clock that counts
   the machine's sleep, and what it had sent lands within 40 more. So a restore, or another
   `--finish`, that has seen the same lock of a `--finish` for those 60 seconds takes it
   over. The command itself leaves the lock there if the bucket did not say whether it took
   the line. An older `backup restore` refuses such a lock, and says to clear it by hand.

   **Not covered:** a `--finish` from before 0.26.1 takes no lock. So `backup restore` still
   looks at the line as its last step before it takes its fence away, and fails if it is
   another one than it began with. An older `--finish` whose write lands after that look is
   seen by neither.

   So `rotate-key --finish` can end a rotation while plain objects are left, which need no
   key; it says how many, and that whoever can write to the bucket needs none either until
   `state seal --finish`. **What is in the way** is named by actor, with why and what to do:
   not written again yet; waiting for the retention window, and for how long; held by a
   node that takes no part; acknowledged writes on a witness that is gone; late objects of
   a removed actor; a staged database without its request; no history object at all. A
   `--finish` that refused for one asks the nodes, by a word in the change marker, to look
   at everything again now and not a day after their last clean round.

   It names the nodes that had ended without a word, and says to run `cluster verify` a
   day later.

   After `rotate-key --finish` the oldest number accepted is `n+1` (section 8). From then, a
   node that
   has seen the raised line takes no object sealed under the leaked key `n`.
   One that never saw it can still be given an older line, or one that the
   holder of key `n` made and that names `n`; and a command that finds such a
   line carries it on, unless a live node reports a later one (section 8). It
   **deletes no data key.** Old wrapped data keys stay for good: an
   attacker who has key `n` gains nothing from its wrapped copy, and a
   backup taken before still needs it. So may a witness: whatever it holds under
   `n` can only be sealed again by who can still open it. A later command that
   removes data keys would first have to know that no witness of the app holds
   anything below the oldest number, which nothing says today.

**An object that the app takes no more, and is there all the same**, landed late from a
machine whose clock had stood still, or was put there by somebody. The restore plans once
more without it, looking at the first bytes of the actor's whole history, and the actor
opens if no acknowledged write can be in it:

- what is left is one whole chain, and proves the recorded head, as every restore must
  (ADR 0035);
- and the object is not past the end of that chain, unless the last holder recorded where its
  acknowledged writes ended. That the chain reaches the recorded head is not enough: after
  a crash the recorded head is the one of the hand-over before, and the last object there
  may be a write that a client was told is kept.

Then a warning names the actor and the object, `wasmkeep_restore_left_out_objects_total`
counts it, and it stays where it is: only a collection removes it, as any late upload. It is
not opened and not sealed again. Otherwise the actor stays closed (500), and the log says
why and what to do. Where the recorded head may only not be listed yet, it is "later" (503),
as for any restore. In the simulation, only an actor that had nothing in the bucket when its
node was paused is closed: every other one was taken over by the pass before the end of the
rotation. `cluster verify` names every such object.

Collection plans from names. So in a sealed app, a holder that
relies on a snapshot it did not make itself (an idle pass, or an upload that
finds its name taken) looks at the snapshot's first bytes, and does not count
one that the app takes no more.

The pass reads the first bytes of every object of the app once a round, and once a day
while nobody finishes it.

Rotation does not reach copies: a backup taken before step 4 still holds
objects sealed under `n` and the wrapped `n`. After a compromise, the
operator deletes those runs or accepts that holders of the old keys read
them; the docs say so, as ADR 0016 says for secrets.

**Losing the secrets key** loses the app's state. Unlike secrets (ADR
0016's `reset` writes a set from a file), there is nothing to write state
back from. `wasmkeep state seal` therefore takes the path of a copy of the
key, `--key-is-backed-up COPY`, which is another file than the one given. That copy
must open the app's data key before the app is sealed under it. A word that there is a
copy is not enough: what is lost when it is not true is everything. `wasmkeep state
try-copy COPY` does the same at any later time, for every data key that is wrapped under
that secrets key. Each try leaves an object, `formats/T/A/state-keys-tried/<secrets key
id>`, whose time is when: `state status` shows it, and says "to do" for a key of which no
copy was ever tried, as after a change of the secrets key. Nothing else relies on it. The
docs put this first. A lost data key object (deleted from the bucket)
is the same loss for every object sealed under it; no command removes a
data key (section 2), and a backup copies every wrapped key its run needs.

**A backup** copies sealed objects as bytes (content-addressed, ADR 0033) and
every wrapped data key of the app, with its `current`, **both read after the
history was listed and copied**: a number is drawn before anything is sealed
under it, so every number the run's objects name is then among its keys.
`backup` checks that, and so does `backup verify`: a run that holds an object
whose number it has no wrapped copy of has failed. A run that carries them is
**backup run format 3**: an older CLI refuses it (ADR 0043, section 2's backup
row: what an older CLI must not drop in silence gets a new number); a run of
an app that is not sealed stays format 2 or 1. `backup` itself needs the key,
because it records each actor's head and checksum by replaying. `backup
verify` checks content with the key. Without it, it checks digests, and gives no
verdict (exit code 2) unless `--digests-only` says that this is enough.

**Format 3** adds this to format 2, and nothing to a run in which no app is
sealed, which stays format 1 or 2:

- the app's record has `state_keys`: the objects under the app's
  `state-keys/`, by name, each with its body as it is in the bucket. A key
  stays wrapped. They are in the record and not among the content-addressed
  objects, so that the digests that hold the record hold them, and a prune
  that keeps the run keeps them;
- each object of the history that is sealed has `sealed`: the `number` and the
  `id` of its data key, from its header. One without it is plain. Whoever
  reads the object compares the two, and refuses the run if they differ;
- `complete` has `source_endpoint`: where the bucket is, beside its name. It is
  the endpoint's address, or one name for all of AWS's, and holds no credential.

From 0.19, `complete` of a run in any format has `written_by`: the version of
`wasmkeep` that wrote it. It is information. Nothing is refused by it, and an
older CLI passes over it.

The number is 3 if and only if an app's record has `state_keys`; a floor, which
such an app has, goes with it. `backup create` reads the run's keys back from
the record it is about to write, and opens with them every number that the run's
objects name, before the run is completed.

**Restore into another bucket or prefix, or another cluster.** History
objects restore as they are: their associated data binds the app and the
name, not the prefix. The wrapped keys are bound to the prefix (as
secrets are), so `backup restore` into another prefix asks for the
source's secrets key and writes the data keys wrapped for the target
prefix and the target's secrets key (`--from-secrets-key FILE`). It keeps
the bytes of the history where it can. It draws a new number for the copy and
names it in the copy's `current`, with the run's oldest number and use: what the
copy writes from then on does not open in the app it was made from (section 8). A
restore under another tenant or app name is refused for a sealed app:
every object's associated data names its app.

**A target of another bucket, prefix or endpoint than the run records is a
copy**: under the same prefix it parts from the app just as well. An endpoint
that was renamed makes one too, which costs a number and nothing else. The other
way about, **one address, bucket and prefix is one place**, whatever answers
there: through a tunnel to `localhost` two stores look the same, and what is a
copy would go on under the app's own key. A restore cannot tell, so it says which
of the two it took, and where.

**A copy seals under a number of its own at every moment**, not only once it is
restored. The number is above every one of the app and of the copy; it is
reserved, wrapped and read back, and then `current` moves to it in one write. If
the restore stops before that write, `current` is what it was, and the number
stays unused. A copy whose `current` is its own already, and above every number
it is brought, draws none.

**A copy can be made anew from the app** as often as wanted, in place or into its
empty root, though both have drawn data keys since. Their numbers then name
different keys. The copy keeps its own, so that the run which undoes the restore
and its older runs still open. An object of the app that is sealed under such a
number is sealed again under the copy's current one as it is written, in the way
of an object below the oldest number (below), and that key of the app is not
brought. The app's oldest number is about its own numbers: it is taken with a
first copy, and does not change a line that the copy has. The same holds for any
target that has another key of a needed number: an app of that name whose first
key was drawn there, sealed or not, and one in which a wrapped copy of that number
is damaged, though another opens: no copy is written over, and what is restored
does not rest on a number that a node may not open.

**Giving up a data key in the app does not give it up in its copies.** A copy has
the keys that its restored history needs, and an oldest number of its own. After a
leak, each copy needs its own `state rotate-key` and `--finish`, or is deleted.

It costs no request more than a copy of the bytes. It costs the processor: one
opening, one sealing and one digest for each such object.

**A run from before the secrets key was changed** has its keys wrapped under
the old one, which the operator may have destroyed. The app itself has the
same data keys under the new one. So `backup restore` and `actor restore
--from`, which are given the app's bucket, open a number that the run's copies
do not open with the target's copy of it, if number and id are the same. Where
the target does not have them (another cluster, a bucket that was lost), the
old secrets key is needed: it must be kept for as long as such runs are.
`backup verify` is given no bucket, and needs it too.

**The secrets keys of a target** are given with `--secrets-key`, all those
that its current number is wrapped under, as for a rotation. The run's data
keys are wrapped under these and under no other: a copy under a key that the
target does not have, or gave up, is not brought. One that is marked as retired
there (above) is refused; the marks are read again once the copies are written,
so that a `secrets rotate-key --finish` at the same time sees them or is seen. A
restore that finds a mark then stops, and leaves what it wrote: the bucket has no
delete on a condition, and a copy of that name may be another command's by then.
The change of secrets key, run once more, wraps those data keys under the key that
is kept and removes the copies; the error says so.
Marks are the target's own: an app that never changed its secrets key with data
keys there has none, and a restore cannot know that the key it is given was given
up elsewhere.

`actor restore --from` an archive opens the archive's objects in the same way,
and `actor restore` seals what it stages under the live app's current number,
as the object it is staged as. It refuses to stage an actor of a sealed run in
an app that is not sealed: that would write in the clear what was not.

The node that holds the actor opens the staged object as the one that the
request names, so an object copied from another request or actor does not open.
That, an object that was altered, a plain one once the app takes sealed objects
only, and one under a data key that this node lacks alone, end the request as
`refused`, with the reason. So does a sealed one in an app that is not sealed,
and the app is served as before: what is staged says nothing of the app, unlike
an object of its history. While the node may not serve the app at all, or may
not read its data keys, or the bucket does not say how the app stands, nothing
is applied and the request stays, for that node or another, until it expires.
The database is made in the node's scratch space first, in the clear like every
local database; a node that starts empties what a killed process left there. The
reset that puts the restored database in the actor's place is sealed as any
write is (section 5), under the number in use by then.

**A restore that may not read `state-keys/`** follows the rule of the nodes that
may not (section 9). An app that was never sealed is restored as before, with a
warning that names the missing right: the app's upgrade floor has no line
`state-sealed`, or there is no floor and no history, as in an empty root. The restore
is refused if the floor has the line, if it cannot be read, if there is none and the
app has history (a restore sets a floor before it copies any), or if the newest
object of the first actor listed is sealed. It looks again once the app's nodes are quiet, and before it
replaces anything, so that an app encrypted meanwhile can still be let go with
`--abort`. A run that is sealed is refused there in any case, since its
data keys are to be written. A secrets key that was given changes nothing of this.
The undo backup of a restore in place is then made without it: it opens nothing.
Nobody may take a denial for an app that is not sealed on any other ground: a
failure that is no denial is an error, as everywhere.

**`backup restore` reconciles before it writes anything**, whatever
`--deploy` says (the in-place default is `--deploy keep`, which skips the
deploy and secrets step of ADR 0033, section 5; the state keys are not part
of that step). Everything that is refused is refused before the fence: a key that
does not open, plain history for a sealed-only app, secrets keys that are not the
target's, a target whose
`current` cannot be read or checked, and a target whose floor, once raised to
the run's, is below the release that seals state (section 9: a restore of a
sealed run asks the gate as `state seal` does). Then, in this order:

1. the fence, the quiet wait, and in place the undo backup, which is made and
   verified with the target's secrets keys;
2. the floor;
3. the data keys and `current`, as below. In place this comes before the old
   state is removed: a bucket that refuses these writes has lost nothing;
4. the removal of the old state, then the history, floors, alarms, files and
   deploy;
5. every actor read back from the target, with the target's keys, as a node
   will;
6. into an empty root only, `sealed-only`, if the run said so and holds no plain
   object that was restored;
7. the end of the fence.

Steps 2 to 7 are done again by a command that goes on, whichever was reached,
and none needs to be remembered: each looks at what is there. A restore given
up with `--abort` in the moment between steps 6 and 7 leaves an empty app that is
`sealed-only`; at any other, `sealed` at most.

What becomes of the target's keys, its `current` and the history:

- Run sealed, target not sealed (a fresh root, or in place): write the
  wrapped data keys, then `current`, before the first history object, so no
  node serves sealed history without them.
- Target sealed-only, run holding plain history (a run older than the
  conversion): refused, naming the run. The operator restores into a
  fresh root and converts it there.
- Target sealed, run plain or partly plain, target not sealed-only:
  allowed; the re-sealing pass converts it.
- **`current` is merged**, after the keys and before the first history
  object. Where the run was made: field by field, the higher number, the higher
  oldest number, the later use, and a MAC under the key of the number that
  results. In a copy the number and the oldest number are as said above. Into a
  fresh root that is `none`, then the keys, then the line with its use.

  One exception: in place, a restore moves the use to `sealed` at most,
  unless the target was `sealed-only` already. The run that undoes it may
  hold plain history, which `sealed-only` refuses, so an interrupted restore
  could not be undone. When the run said `sealed-only`, the restore's output
  says that the app is now `sealed` and no longer `sealed-only`, that plain
  history is read again until that changes, and gives the command that ends
  it: `state seal --finish`, which moves the use on once it has checked.

  So no restore, finished, interrupted, given up or undone, leaves `current`
  absent, `none` or `unused` over sealed history. An undo does not take the
  sealing back: an app that was not sealed and into which a sealed run was
  restored stays sealed, and the command says so before it starts. A run
  whose `current` is `none` or `unused` is a run of an app that is not
  sealed, and carries neither it nor its keys.
- A target's `current` never goes back in a restore; a run's data keys
  are added beside the target's, never in place of them. Only those are added
  that a restored object needs, and, where the run was made, its current one if
  the target knows of no later: a number that the target retired does not come
  back with an old run.
- Objects of a run that are sealed under a number below the target's oldest
  (the run was taken before a rotation that finished, or before the app was
  deleted and created again), or under one that is another key in the target, are
  sealed again under the target's current
  number as they are written; the others keep their bytes. The target's
  oldest number is never lowered. No two sealings are alike, so a restore that
  is run again takes such an object for its own if it opens as the same file.

**Who opens an object below the oldest number:** `backup restore`, `backup
verify` with the key, and `actor restore --from` an archive, each on an
archive the operator names. What they write into the live app is sealed
again. No node does, and no reader of the live app.

**Which prefix.** The wrapped keys and the MAC of a run's `current` are
checked as those of the prefix the run **recorded** (`source`, in its
`complete`), never of the place the archive is read from: an archive copied
elsewhere opens as it did. `backup verify`, `backup restore` and `actor
restore --from` take the prefix from there today, for the history's names
too, and refuse a run that records none. No run is known to: every version
wrote it.

**What restoring such a run means.** Whoever held a leaked key could write to
the archive objects that open as well as the real ones, and the restore makes
them current. After a leak, an archive is taken on the operator's word: its
manifests and its digests are plain. The run's own digests tell less than they
seem to: each object's is in the run's manifests, theirs in `complete`, and
its in `root`, so damage is found, and so is any change if the digest in
`root` was kept somewhere the archive's writers cannot reach. Without that,
whoever can write to the archive can rewrite the chain. And no digest says
that an object was genuine when the backup read it. The command says so when
it seals a run again.

### 8. Opting in, converting, and turning it off

- **`wasmkeep state seal --app T/A --key-is-backed-up COPY --backups-are-upgraded`**
  first says what the pass of section 7 will do, from one listing: actors, objects,
  about how many requests and how many bytes more, and that `--finish` cannot pass
  before the nodes' retention window has gone since the last actor was written. Without
  `--yes` it stops there. Then it:
  1. refuses unless the gate is open (section 9: the floor and the word
     `sealed-state`) and every live node of the app could serve it: it holds one of
     the secrets keys given, does not refuse the app, and saw no line later than the
     one that is there. It names each that could not, with what to do;
  2. creates `state-keys/current` as `none`, draws data key 0 (section 2)
     and names it in `current` as `unused`. The copy of the secrets key must open it;
  3. waits until every live node says in its heartbeat that it opened key 0, for
     `--wait` seconds (600), writing the app's change marker again every 10 s;
  4. marks the app's upgrade floor (section 9), checks everything of step 1
     again, then moves `current` to `sealed`.
     This check is the one that counts: a node of an earlier version, or
     one without the word, reads nothing under `state-keys/`, which harms
     nothing up to here and would write plain history from here on. The
     first check only saves drawing a key for nothing;
  5. waits in the same way until every live node says that it seals the app under
     key 0. Nothing is stored about it: whoever needs that moment, the pass or
     `--finish`, asks the leases itself.

  Each write is made on the version read before, so there is no state
  between two of them. Up to step 4 the app goes on in the clear, whatever
  becomes of the command; from step 4 it is sealed, and refuses to go back.
  Run again, the command goes on from the line it finds. A wait that ends too early
  names the nodes; before step 4 the app is not encrypted, after it is.
- **Nodes** read `current` at start, at each lease epoch and when the app's
  change marker says so (section 2). **At a lease epoch they read it before
  the first object they seal or write.** A node that was paused past its
  lease may have missed the end of a rotation or of a conversion, since
  `--finish` waits for live nodes only: going on with what it knew, it would
  acknowledge a write sealed under a number that is refused by then, or a
  plain one after `sealed-only`, and nobody could read it.

  When `current` is absent, a node lists `state-keys/`, at start and at a
  lease epoch only, and for an app that is not sealed that is one empty
  listing. With anything there, it reads `current` once more, since a `state
  seal` may have begun between the two, and then refuses the app. The reads in
  between ask for `current` alone: absent then as before says that nothing
  changed, and absent after it was there refuses the app. From `sealed` on,
  every object they write for the app is sealed. A node that has not seen it
  yet writes plain objects, which stay readable and are converted: `--finish`
  relies on what each node reported, not on a time by which it must have read.
  A node that knows the app is sealed and cannot open its current data key
  fails closed (below).
- **Converting.** Plain history stays readable. The re-sealing pass of
  section 7 runs, picking actors with any plain object. `wasmkeep state
  seal --finish` refuses while:
  - any object under the app's `actors/` or `restores/` keys is plain,
    judged by its first bytes (the pass's ranged read), never by its
    last-modified time;
  - any `actor restore` request of the app is pending: its staged object
    may be plain (written by a CLI of before the build) or still being
    uploaded.

  A witness that holds plain bytes of a tenure from before does not hold it up:
  a takeover seals them again (section 5).

  An actor whose objects
  [ADR 0054](0054-ownership-records-that-are-removed.md) removes is not
  in the way: its removal and the re-sealing pass each run under a hold
  of the actor, so they never overlap, and an object that is gone is
  neither plain nor sealed. The removal never reads the history it
  deletes, so it needs no key.

  Its steps are those of `rotate-key --finish` (section 7). Then it moves `current` to
  `sealed-only`. From then a plain `LTX1` object
  in the app is refused (section 4), for as long as `current` says so
  (section 10).
- **Turning it off: refused.** No command writes the history back in the
  clear. An operator who wants plain state exports it (`actor export`)
  into a new app. A later record may add a decrypting rewrite; nothing
  here prevents it.
- **Failing closed.** A node of a sealed app with no secrets key, with
  `--no-secrets`, or without a key that opens the current data key:
  refuses the app's events with 503, stops claiming its actors as a
  draining node does, and reports not ready. Its log and its heartbeat
  (`cluster status`) name the key id it lacks; the 503 does not. It never
  writes a plain object for a sealed app. A version that opens sealed history
  and does not seal what it writes yet is refused the same way, whatever key it
  has.

  **One type says whether an app is encrypted, and whether the node refuses it**
  (`sealed_state::standing::Standing` in the cluster crate). It asks nothing and holds no
  key: the node tells it what each read found and which sealed objects it met, in the order
  the bucket was asked, and does what it answers. A simulation gives the same type every
  order of reads, denials, lines put back, lost keys, restarts and lapses
  (`madsim_sealed_standing`). What must hold: a node that was told that the app is
  encrypted makes nothing in the clear; it serves nothing beside a line that is behind the
  furthest that it or a live node checked; and an app that never was encrypted is not
  refused for a denied read, nor for longer than something is wrong. So a node that runs in
  the clear, and reads that the app is encrypted under a key that is not there, refuses it
  at once: only one that seals already goes on for a while under the last key it opened.

  A read that the credentials are denied says nothing of what is there: S3
  answers so for an absent object too, to whoever may not list. The node then
  asks the app's upgrade floor, which it can read, whether the app was ever
  sealed ([below](#nodes-that-may-not-read-the-keys)). A node that knows the app
  as sealed refuses it after 30 s of denied reads, and at once at a lease epoch.
  A bucket that does not answer refuses only what is being acquired.

- **Files** stay in the clear, but in an app that is encrypted from its first deploy on
  ([ADR 0063](0063-files-encrypted-in-the-bucket.md)). `state seal` refuses an app whose deployed version uses files
  unless it is given `--files-stay-plain`, and says what that means.
- **How far it is** is in the heartbeats: whether a node waits to begin with old history,
  is at it, or looked at the whole of it and found nothing (`pass=waits`, `runs`, `clean`),
  how many actors it knows of that are left or that it cannot do, and when the data key in
  use was drawn. `cluster status` makes one line of them for each encrypted app, and says
  when `--finish` can run.
- **`wasmkeep state status --app T/A`** prints whether the app is sealed and
  sealed-only, its data key numbers, the current and the oldest accepted
  one, the age of each (which takes a secrets key), the ids of the secrets
  keys that wrap each, and how many plain objects are left. Never a key.

- **`wasmkeep state seal --app T/A --rewrite-current --oldest N`** writes a
  `current` that was lost or damaged again. Nobody can write one by hand,
  since it has a MAC. The command cannot know what the lost line said, and a
  line too low would quietly bring back what the lost one had closed: a
  retired number, perhaps of a leaked key, or plain history. So:
  - it refuses while `current` is there, its MAC is right, and it is not
    behind what any live node reports. A live node says in its heartbeat the
    furthest `current` it saw, whose MAC it checked itself;
  - **when a live node reports a line**, the command writes that one again:
    the highest number, oldest number and use that live nodes report, field
    by field, `sealed-only` included. This is the normal case, and nothing is
    guessed. It needs the key of that number, and refuses naming the secrets
    key ids it is wrapped under when it lacks them. `--oldest` may raise what
    the nodes report, not lower it;
  - **with no live node to ask**, it does not guess:
    - it names the highest number whose key opens. It refuses if a higher one
      has a wrapped copy, naming the secrets key ids that copy is under, or
      if any object of the history names a higher one: that is a key the
      operator lacks, and going on below it would split the history. A higher
      number that is only reserved, and that no object names, was never in
      use; the command says so and goes on;
    - the oldest number is the operator's to give, and has no default.
      Without it, the command lists the numbers there are, the ones that
      objects of the history are sealed under, and says what a value too low
      accepts;
    - it writes `sealed`, and `sealed-only` only when the operator says that
      the lost line did (`--sealed-only`), which is refused while the history
      holds a plain object;
    - an oldest number above one that objects of the history are sealed under
      gives those up for good, so it takes `--give-up-older-objects`;
  - a node that is stopped cannot be asked. If the mark in its data directory
    is further on than what was written, it refuses the app when it starts
    (rule 2 below), naming both lines and the mark's file. The operator who
    is sure of the line that was written removes that one file while the node
    is stopped; but for a restore of the whole app (rule 2), nothing else
    clears a mark. The command says so beforehand.

  A heartbeat is an object of the bucket too. Whoever can write there can add
  a report that makes the command write a stricter line than there was. Taking
  the reports away only leads to the case with no live node, and the command
  says that it is in it.

#### Rules against going back

Everything above is in the bucket, so whoever can write there can put an
older state of it back (section 10). Three rules bound that, for the pull
requests that build the parts they concern:

1. **An oldest number accepted**, one way, in `state-keys/current` (section
   2). A reader of the live app refuses an object sealed under a lower number
   as corrupt. Two commands raise it:
   - `rotate-key --finish`, once nothing is sealed under a lower one;
   - `deploy --recreate` of a sealed app, which draws a new number first. No
     live history is left, so nothing is lost, and no sealed object of the deleted
     app opens in the new one. It takes the secrets key (`--secrets-key`), and refuses
     without it before it changes anything. The number and the oldest one move in one
     write, before the tombstone goes. A node that had the deleted app stopped it, or was
     fenced, before its data went, and one that starts the new app reads the line first, so
     none writes under the older number. Stopped in between, the app is still deleted, and the next run goes on with
     that data key: one is drawn for each delete, so of two commands at once the slower
     one does not refuse what the new app wrote. A line that says `unused` while the app's
     floor says that it was sealed is not believed. Where the deleted app was not `sealed-only`, an object in the clear
     of its history still opens, until `state seal --finish` in the new one.
     **Built in 0.26:** 0.22 to 0.25 did not do it
     ([what to do then](../deploy/encrypting-an-app.md#deleting-the-app-and-using-its-name-again)).

   A restore into another prefix draws a new number and does **not** raise
   it, since the copy's history keeps its bytes. The copy's new objects do
   not open in the live app; the live app's open in the copy until
   `rotate-key --finish` there.
2. **A node does not believe an app that went back.** That `current` only
   moves forward is what the commands do, and the bucket does not hold
   anybody to it. So a node keeps the furthest line it has seen, in the
   process and in a mark in its data directory, and refuses the app when it
   reads one that is lower in number, in oldest number or in use, `none` and
   absent included. It refuses it also when `current` is absent and anything
   else is under `state-keys/`.

   The mark is `state-keys-seen/<tenant>/<app>` at the top of the data
   directory, not in the app's folder there, which `deploy --recreate` has a
   node remove. It names the bucket prefix and the restore of the whole app
   (the marker `restored`) that it was made under. Once another restore's
   marker is there it counts no more: a run of before a rotation, restored where
   the app was lost, starts from an older line, and that is right. No marker, as
   after `app delete`, changes nothing, since the data keys and `current` outlive
   the app: created again, it is still sealed, and its nodes still need the
   secrets key. So whoever can write both an older `current`
   and that marker gets past the mark, as they do with a fresh node.

   A node that never saw the app has no mark. It holds the line against the
   furthest one that live nodes of the app say in their heartbeats that they
   checked, now or at any time while it runs, and refuses the app if the
   line is behind that, or gone. What another node says counts from the moment on at which its
   heartbeat is read, and not at the next look: a node that writes in the clear and hears that
   the app is encrypted writes nothing more before it looked at the line again, which it does
   at once. A write waits for that look, and does not fail. This matters most for a line that says
   `unused`: whoever has no key for the number it names cannot check its MAC,
   and goes on, so anybody who can write to the bucket can write one.

   Whom each protects against:

   | | Someone who can write `formats/` | who can also write heartbeats (`nodes/`) |
   |---|---|---|
   | The mark: a node that saw the app | Yes, in the process and after a restart | Yes; a heartbeat does not touch it. Not with the marker `restored` (`apps/`) |
   | The heartbeats: a node that never did | Yes, while a node that saw the app is live and this one has read its heartbeat | No: it is taken away or written over like any object |

   With no mark and no such node, nothing tells. So whoever meets a **sealed
   object while `current` is absent, `none` or `unused`** treats the app as
   broken, not that object alone: it refuses the app, names the object, says
   that the app's data keys or its `current` are missing, that they were
   under `formats/<tenant>/<app>/state-keys/`, and that a backup carries
   them. It has read the object's first bytes anyway. One sealed object put
   into an app that was never sealed therefore stops that app: accepted,
   since the error names the object and the refusal ends once it is gone. No
   command of ours leaves one there when it is stopped: a restore writes the
   keys and `current` before any history, and neither an undo nor an abort
   takes them back. Another tool that copies the bucket does, until it has
   copied `formats/`: no node may start on the copy before it is complete.
3. **These records are as strong as the bucket's permissions, and little
   more.** The MAC keeps a bucket writer from making a line; it does not keep
   them from putting an old one back, or from deleting it, which rule 2
   catches only where a later one was seen. Whoever holds a leaked data key
   can also make a line that names it.

**Every writer of `current`** (`state seal` and `state rotate-key`, their
`--finish`, `deploy --recreate`, `backup restore`) reads the line, checks its
MAC, **refuses it if it is behind what a live node reports**, changes the
fields that are its own, and writes the whole with If-Match on what it read.
None writes a line from what it knew before. Without the comparison, a command
run after an old line was put back would carry it on, under a new MAC.
`--rewrite-current` is the way out of that refusal.

### 9. The gate and mixed versions

Three rows in the gate table (ADR 0043, section 2):

| Form | Rule |
|---|---|
| History content `WKSEAL\x00\x01` | Gate on the floor at the release that builds it and the word `sealed-state`; written only for an app whose `current` says `sealed` or `sealed-only` |
| `wasmkeep-state-key 1`, and beside it the reservation `state-keys/<n>.id` and `state-keys/current`, exact bodies, and the marks `state-keys-retired/<id>`, whose presence is all that counts | Gate, same floor and word. `current` holds every setting of an app's sealing: a new use or a new field in it is a new form, with a gate of its own, and a reader refuses the app on one it does not know: it reads as corrupt, on purpose, since passing over it could take a stricter setting for none |
| Backup run format 3 (carries the state keys and `current`) | Not a cluster format (CLI only): a newer CLI reads 1 to 3, an older one refuses 3 |

- **Why a gate.** A node of the previous minor version reading a sealed
  segment answers 500 for the actor (the gate table's history row). The
  floor keeps such a node from starting once the app is finalized at the
  release that builds it; the word covers a node that started while the
  floor was written, and a node configured without a secrets key, which
  does not announce `sealed-state`.
- **The gate opens in a minor version's first release.** Floors are minor
  versions: a node of `X.Y.0` that was stopped starts under a floor of
  `X.Y`. If a later patch of `X.Y` brought the last reader or writer, that
  node would start on an app it cannot read, or write plain history into
  it. So every reader and every writer of the three forms is in `X.Y.0`,
  the release that builds it, and the rows say `X.Y`. Parts may ship
  before, as long as nothing writes a sealed object: the first is the row
  of `wasmkeep-sealed 1` with the code of section 3, and that row gains the
  word with the first node that announces it.
- **The heartbeat** gains appended lines, under the table's "extend"
  rule (no gate): the secrets key ids this node holds (ids only), and per
  app the data key numbers it opened, the furthest `current` it saw (its
  number, oldest number and use), the number it seals under (`seals`: the lowest
  of all it has not sent, section 5), for how long it keeps old history and whether
  it keeps all of an idle actor's (for the estimate of section 8), and, if it refuses
  the app, why and which secrets key it lacks.
  A node writes the line, and the word, only once its version seals state, or
  after it met a sealed object. ADR 0016 had no such line; the
  commands of sections 7 and 8 need it to refuse instead of turning a
  node into a 503.
- **0.19 to 0.21 hold sections 2 to 7 and the nodes' part, and let no app be sealed.** 0.22
  does. A node of 0.19 announces no
  word, so `state seal` refuses beside one. It asks the bucket nothing about an app that
  is not sealed. It does not start on an app that was finalized at that release; past that, it refuses the app as soon as the
  floor's line or a sealed object says that it is sealed, whatever key it has. Its
  commands read such an app and its backups, and write nothing into it.
- **Before opt-in**, nothing differs: a mixed cluster across the release
  that builds it writes plain history, and going back is an ordinary
  rollback.
- **After opt-in**, going back below the release that builds it is not
  possible: the floor refuses the older node's start, and `current` only
  moves forward. This is the same promise ADR 0035 makes for its setting.
- **The next minor version** reads `WKSEAL\x00\x01` and `current` for
  as long as 0.x promises N-1 compatibility; a later sealed form gets a
  new magic and its own row.

#### What a command asks a node

`map check` and `map repair` reach the operator of a sharded map through the bucket
(`control/asks/`, [ADR 0049](0049-sharding-on-the-directory.md), section 9). A repair stops
for rows that the map leaves behind and names up to a hundred keys for each range; accepted,
they go back in the next request. So for an encrypted app both the call and what came of it
are sealed.

- **As what:** a sealed object of section 3 under the data key in use. Its name, which is
  associated data beside tenant and app, is `control/asks/<id>/request`, or
  `control/asks/<id>/answer/<node>`. So a request is no answer, and neither fits another id,
  app or node. The map and the operation are inside.
- **In the clear** stay the run, the deploy, how long the request holds, the held maps, and of
  an answer the deploy, the version and whether the node has settled: every node answers by
  these, also one that does not make the call.
- **No way down.** A node of an encrypted app makes no call that came in the clear. It says
  so, in the clear, in words that hold no key. The command reads how the app stands before
  each call: denied is not absent, a floor that says `state-sealed` without a line is not
  either, and without the secrets key it writes nothing. A plain answer to a sealed request is
  not believed, but for why there is none.
- **Not once more:** the deploy that the request is for, and how long it holds, are inside
  too, and must be those outside. Its id begins with the time at which it was made, and a node
  makes no call for a request that the bucket dates more than ten minutes from it: one that
  was put back.
  **Within those ten minutes** it makes the call once more: nodes keep no list of what they
  did. A `check` changes nothing, and a `repair` finds done what it did. The time in the id is
  the operator's clock and the date the bucket's, so a shorter time would refuse whoever has
  a clock that is some minutes wrong.
- **The answer** is sealed under the key that was in use before the call, so that none is made
  whose answer cannot be sealed.
- **Under a retired number** a request is refused with "run the command again", which reads
  the line anew.
- **`--finish` looks here too**, before the history is read and again right before the line
  moves. It deletes what is older than ten minutes, and refuses beside a call or an answer
  that is in the clear, or under a number that the new line refuses. Why a call failed is in a
  node's own words, and holds up nothing. What comes between that look and the line is
  deleted right after it, and `state status` names what is there all the same.
- **A version before this form** does not know it. Its nodes would leave the request alone, its
  commands could not read the answer. That no node that knows no better is there rests on the
  app's floor,
  which `map check` and `map repair` ask from this release on. 0.21's do not ask it: what one
  sends an encrypted app is in the clear, and has keys of rows only if it was given a list of
  accepted ones. No node acts on it, and `--finish` waits for it.

#### Nodes that may not read the keys

Until this release a node needed nothing under `state-keys/`, so credentials
limited by key may not reach it. To refuse every app there would stop apps that
were never sealed; to serve them all, with a warning, would let such a node write
a new actor in the clear into a sealed app. Two rules, one for each side of the
moment an app is sealed:

- **Before: such a node does not announce `sealed-state`**, and says `unread=denied`
  in its heartbeat. `state seal` asks for the word from every live node, so it
  refuses, and names the node and the missing permission. A node that has not
  read yet does not announce the word either.
- **After: the record of the app's upgrade floor says that the app is sealed.**
  Its third line, `state-sealed`, is written before any line of `current` that
  says `sealed` or `sealed-only`, by every command that writes one: `state seal`,
  `state rotate-key`, `--rewrite-current` and `backup restore`. Nothing removes
  it. [ADR 0043](0043-rolling-upgrades.md#3-the-floor-record) froze that record's
  body, and names this exception: why no node or writer of an older version ever
  meets it, and what its commands that only read say of it.

| The read of `state-keys/` is denied, and the floor | The node |
|---|---|
| has no such line, or there is no floor | serves the app as one that is not sealed: a warning, the metric `wasmkeep_state_keys_denied`, and no word |
| has the line | refuses the app, at once, also one that it was serving in the clear |
| may not be read, or is of a later form | as if it knew nothing: refused at a lease epoch, and after 30 s of it |
| does not answer | knows nothing yet, and asks again |

**Denied in the middle of an epoch,** with a floor that may not be read either, a node that
knew the app as not sealed goes on as before for 30 s, as one does that knows it as sealed, and
refuses the app then. Until then it is safe:
- `state seal` moves the line only once every live node has opened the first data key, so
  such a node was denied after that, or stands in the way of the command.
- It hears of the seal from any other live node of the app, whose heartbeat says so, and
  refuses the app at once.
- Alone, or beside others that are denied too, it writes in the clear into a sealed app. What
  it writes is read by everybody: plain objects are taken until `--finish`. The pass seals
  them again.
- `--finish` does not end beside it. It waits for each node to say under which key it
  writes, and this one says nothing.

So what it costs is time in the clear, and no write. To refuse at once would stop an app that
was never sealed, because somebody changed its credentials.

What the node saw itself (rule 2 of section 8) goes before a floor that says
nothing. So does a line that it read and could not check, for want of its key: the
app stays refused through reads that are denied after it. A sealed object that it meets is not explained by such a floor: the
actor is not opened. The floor is asked only when a read is denied: at a lease
epoch, when the change marker moved, and once a minute. An app whose keys can be
read costs no request more.

**No node falls between the two.** A node writes its lease, and reads the floor
after it. `state seal` checks the nodes, draws the key, writes the line in the
floor, **lists the nodes again**, and only then moves `current` to `sealed`. So a
node that starts meanwhile finds the line, or is found by the second listing.

If that second listing stops the command, the line stays on an app that is not
sealed: it is **half way**. Nodes that may not read `state-keys/` refuse the app from
then on. The others are below. The command says so, and goes on from there when it is
run again. No command takes the line
off: whether `current` says `unused` and whether another `state seal` is about to
change that cannot be tested together, on two objects.

**A floor that says `state-sealed`, and a line that says `none` or `unused`,** come from a
command that was stopped half way, or from an older `current` that somebody put back.
The bucket does not tell the two apart. A node that took the line at its word would, in
the second case, write new history in the clear into an encrypted app, acknowledge it,
and have it refused once the right line is back. So the permission is one
sentence, and the code has it in one place (`may_write_in_the_clear`):

> **A node may write in the clear only if the app's floor is not marked; or if the line says
> `unused`, and that is borne out: by a live node that serves the app by that very line, or by
> this process, which ran the app in the clear before.**

And never where somebody saw more than the line says, nor where what is there is no line that
anybody can go by. What is wrong with a data key can only be another reason to refuse: a node
without a secrets key runs an app whose line says `unused` under an unmarked floor, and no
other. A test goes through every case (floor, line, each error of the keys, each kind of live
node, what the node went through, about 100,000) and holds the answer against this sentence.

What it means:

- **a node that serves the app in the clear already** goes on. It did so before the
  floor was marked, or began beside one that did;
- **a node that begins** (it reads the floor before the line) serves it if a live node
  *serves the app by that very line*: its heartbeat says that it refuses nothing, and that it
  holds the key of that line, which it does only once it has read and checked the line since it
  started. What a node saw before is no such word. It announces that too, from its disk, and a
  node that was away for the whole conversion would bear out an old line with it. Nor does one
  heartbeat count alone, since it outlives its process: the next one of the same process must
  have been seen. A later line that anybody saw is above all this (rule 2 of section 8);
- **otherwise it refuses the app**, `refused=half-way` in its heartbeat, and says both
  causes. That is all nodes of an app that started again half way: it stands still until
  `state seal` is run again. This is the price, and it is paid only after a command that
  ended with an error that says so.

**A node that was let in so bears the line out for the next,** and that goes in no circle. Whoever
is let in saw a heartbeat that was written after it started itself, by a process that served the
app at that moment. So that one was let in earlier, and the chain leads back in time to a process
that ran the app before the floor was marked, with no moment in which none did. `state seal`
ends such a chain: it waits until each live node follows the line that says `sealed`, or names
those that do not follow, and it has not ended until they do. A node that followed knows a later
line from then on. What stays is a process that stood still for all
of that (below). If the last node that serves the app stops before the next is let in, all refuse it,
and `cluster status` and the node's log say what to do.

`state seal` does not take such a refusal for a node that cannot serve the app: a node that
refuses it so says all the same that it opened the first data key. Before it
goes on beside a marked floor it reads the first bytes of all of the history, and stops at
the first sealed object: then the line was put back, and `--rewrite-current` writes the
later one. `map check` and `map repair` ask nothing of such an app.

**`state give-up-sealing`** is the way back from half way, for an app that cannot be encrypted
after all, or whose operator does not want it any more: it takes the line `state-sealed` off
the floor.

- **It refuses** if `current` says `sealed` or is not there, if a live node saw it say so, or
  beside a restore, of an actor or of the app. And if one sealed object is in any of the
  places that have some: the history, of which it reads all the first bytes, the databases of
  staged restores, and what maps were asked. It does not look at backups: one is encrypted
  only if the line once said `sealed`.
- **A node** that finds the mark gone forgets it and serves the app: beside a `current` of
  `none` or `unused`, and where it may not read `current` and the floor alone told it. For
  that it reads the floor each time it asks, and it is gone only once every look has found it so for
  a minute, twice as long as the command tries to put it back. That gives nothing away: whoever takes the line
  off by hand deceives a fresh node already (below).
- **Beside a `state seal`,** which marks the floor before its line and once more after it: the
  command reads `current` right before it takes the mark off, and again after, whatever came
  of its write, and puts the mark back unless that says `unused`. If it cannot, or if its write
  failed and may still land, its error says that the mark may be off, and `state status` names an encrypted app without one; `state seal`
  again puts it back. Each attempt to restore the mark has its own five-second limit,
  even when the bucket client's timeout is disabled. A timeout does not prove the write
  failed: the command retries with a fresh read and conditional write. It starts retries
  within 30 seconds of beginning to remove the mark, but always tries restoration once
  even if the preceding requests took longer. This is not a deadline for the whole command.
- **What is left:** both at once, and one of them killed between its two steps, or its write on
  its way for longer than it waits. From a floor of 0.27 such a write lands on nothing that a
  later command wrote
  ([Amendment of 2026-12-29](#amendment-of-2026-12-29-a-mark-that-never-returns)). And while the mark is off for a moment, a node that begins
  just then and may not read `current` never saw the mark: it serves the app in the clear until
  it looks again, for up to a minute.

**A line that is lost is put back** by `state seal` on an app that is sealed
already, by an authentic `current`. It asks no node first: the one that needs the
line, since it may not read `current` and serves the app in the clear, would stop
its own repair. Without a floor there is nothing to put it in, and the command
says so: it never makes one up.

**Backups made by an older `wasmkeep`.** Its `backup` reads the floor, refuses the
record, and completes no run for any app it covers (ADR 0043). That is noticed
late, so `state seal` refuses without `--backups-are-upgraded`, by which the
operator says that every machine that makes the backups of the bucket is at the
release that encrypts, or later. The command cannot look: nothing in the cluster
says where its backups go. `wasmkeep backup list` shows the version that wrote each
run of one archive, which helps and proves nothing of a machine that writes to
another, or has not run since. Of an older version's other commands that only read, `cluster verify`
and `cluster upgrade status` report the app's floor as unreadable and end with an
error, `cluster upgrade finalize` refuses that app and goes on with the others,
`cluster status` warns, and `actor where` goes on without a word. The feed, the
inspector and `actor export`, `sql` and `history` do not read the floor. A
restore of an encrypted run marks the floor of its target too, and says there
what it means for that bucket's backups.

**All of `state-keys/` gone.** A node reads the floor at its start in any case. If
the line is there and nothing is under `state-keys/`, it refuses the app: an
expiry rule deleted the keys, or a copy of the bucket is not complete. This holds
in a build that seals nothing too.

**What stays open:** an older `current` put back **and** the mark taken off the floor. A node
that never saw the app sealed then serves it as one that is not, if no live node saw more.
And one order in which the mark is still there: a process that ran the app before the mark is
paused through the whole conversion, and wakes once the older `current` was put back, when no
live node is left that saw the later line. It goes on by what it knew, and new nodes
take its word. A node that starts on a disk that saw the later line ends it (rule 2 of section
8). It is enough that the process heard of the later line once, from whomever: what another
node said is remembered for as long as the process runs, also when that node is gone or starts
again.

**A permission to write in the clear is given anew in each lease epoch.** `state seal` waits for every node
whose heartbeat still counts, so while a node has its lease the app is not encrypted behind its back.
Between two of its lease epochs it may be: the node stood still, or was cut off from the bucket, and
the command did not wait for it. So in a new epoch neither what it did before nor what it heard
before is enough. Where the line says that the app is not encrypted:

- **It goes by what the others say in this epoch, mark or no mark:** it lists all nodes once its lease
  is back, and then reads the line. The nodes that it knew are not enough: one that took another's
  place while it was away is known by nothing else. Apps of one process that wait for that listing
  at the same time share it. If it fails, also for one heartbeat that cannot be read, of whatever
  app, the node knows nothing, acquires no actor, and asks again.
- **It reads the floor once more.** Beside a mark it lists all nodes for this very look, and reads the
  line again. It does the same if this process ever had a sign that somebody encrypts the app, a
  mark or a reason to refuse it: whoever puts things back may take that away again. A floor that a
  node was denied is such a sign too. It is never forgotten while the process runs, since a floor
  that was put back looks like one that never had a mark.

- **It bears no line out for another before it looked,** in each lease epoch, nor once it heard that
  somebody saw more: until then its heartbeat names no data key that it opened. Its word is believed
  for longer than it may live. `state seal` waits for that look too. So a node looks in each lease
  epoch, also of an app at rest.

At rest it costs nothing between lease epochs; each new epoch costs one read of the line, one of the
floor and a listing of the nodes, shared in the process. After a denied read it is one more listing.
A listing that fails is shared too. A node at rest that could not look asks again after a minute, and
at once when somebody wants an actor or the change marker moves. What the node ran before counts
again, once the others were heard and said nothing later.

What a node remembers of the floor cannot stand in for that GET: that there was no mark is what it
would have to know, and the mark may have come while it was away. A floor that cannot be read is no
answer, and the next request asks again.

**What stays open:** no other node of the app that saw the later line is live when it comes back and
reads their heartbeats. Then nobody can say what it missed: it goes on by what it ran before, and
others take its word, or, if the mark was put back as well, by the line. To refuse there would cost
more than it closes: an app of one node that is half
way would stop at each outage of the bucket longer than its lease, until somebody ends `state seal`
or gives it up. And without a mark nothing tells such an app from one that was never encrypted, so
all of those would have to refuse.

This was missing in 0.22.0 and 0.23.0. A node that came back in the few seconds between the end of
its lease and its fence, beside an older line that was put back in just that time, went by what it
had heard before, and wrote in the clear although live nodes had seen the later line. The simulation
found it at one seed of 20,000. Until 0.23.1 a node heard the others anew only beside a mark, so
the same was left where the mark was put back too, as a restore of the app's whole prefix does.

**When what such a node sent can still land:** each request of an actor's history asks for the
lease each time it goes on, so nothing goes out after the lease is over, and `--finish` waits for
two minutes more, for what was on its way (`LATE_MS`). `state seal` alone waits for none of it, since
what is in the clear is taken until `--finish`, and sealed again by the pass.

**A node whose reads of `current` fail for good,** with no answer rather than a denial, while its
lease renews, goes on as it was: there is no bound, since that would refuse apps that were never
encrypted whenever the bucket is slow. It cannot stay behind unseen. `state seal` names it as one
that does not follow, and `--finish` refuses beside it.

**Against whom.** Whoever can delete the line can as a rule write under
`state-keys/` too, and gains nothing by it. Credentials that may write the floor
and not `state-keys/`, as those that only finalize upgrades, could take it off; that
deceives only a node that is itself denied, on an empty data directory. Adding
the line stops the same nodes, as anything unreadable written there stops all of
them.

### 10. What stays visible

To a reader of the bucket or a backup without the key:

- **Names:** tenant, app, class and actor names, in keys. An actor named
  after a user id or an email shows that id. Apps that need it name
  actors by an opaque id (the docs give the pattern).
- **Sizes:** each object's size, within 80 bytes of the compressed LTX
  size, so how much changed per write and how compressible it was. No
  padding (see [Alternatives](#alternatives)).
- **Timing and counts:** when each write landed (last-modified), how many
  transactions an actor ran (txids), its generations, holds and moves.
- **Records around the state:** ownership records (owner node, head, and
  the database's checksum, which no key protects: equal states show as
  equal, and a guess at a small database can be confirmed),
  the alarm index (when each actor's alarm fires), the generation floor,
  control intents, deploy versions and their components, assets, files,
  backup run manifests (each head's position and database checksum, so
  equal states are visible as equal), and, once
  [ADR 0054](0054-ownership-records-that-are-removed.md) is built, its
  index of ended actors and its removal marks (which actors ended, and
  when).
- **That `map check` or `map repair` asks something**, of which map, for which deploy, how
  each node stands, and how long call and answer are. What is asked and answered is
  encrypted ([section 9](#what-a-command-asks-a-node)).

The record says this in the operator docs in these words: sealing hides
what actors store, not that they exist, how much they write or when.

#### What someone who can write to the bucket can still do

Without any key, they cannot alter a sealed object or open it under another
name. They can:

- **Roll an actor back.** Delete the end of its history and rewrite its
  ownership record, which is plain. What is left is authentic, and older.
- **Swap an app and its restored copy.** The live app's objects open in the
  copy under the same names, until `rotate-key --finish` on the copy. The
  copy's own open nowhere else (rule 1 of section 8).
- **Put a deleted app's objects in the place of the live ones** after its
  name was created again: names come again, since generations start over.
  Creating it again raises the oldest number (rule 1), so this takes putting
  an older `current` back too.
- **With a leaked data key, forge** any object under that number, until the
  oldest number accepted is above it (rule 1), and a `current` that names it,
  for a node that never saw a later one (rule 2).
- **Go back to plain.** Until `state seal --finish`, a plain file put in a
  sealed object's place is read. After it, putting back a `current` from
  before, which is authentic, or deleting all of `state-keys/`, does the
  same to a node that never saw a later one. Deleting everything there also
  loses the keys.
- **Lower the oldest number accepted**, by putting an older `current` back,
  in the same way.
- **Add to the end of an actor's history, by a tail of their own.** An ownership
  record is plain, and names the witness that a takeover asks for the actor's last
  writes. Whoever can write the bucket can name another, and answer for it, if they
  can also reach the cluster port and sign as a node, for which the cluster's
  secret, kept in the bucket, is enough. The same goes for whoever can write on a witness's disk. The
  taker cannot tell a plain tail of before a conversion from one that was made up:
  it seals it, and from then on it is authentic. Refusing plain tails would lose
  the real ones. The chain of the tail is checked against the history before it, so
  this adds to the end and changes nothing below.

**What stays open** when an authentic `unused` line is put back, or all of
`state-keys/` is deleted and the line `state-sealed` taken out of the app's floor
with it (section 9), or the mark alone beside an `unused` line: a node that never saw
the app sealed serves it as one that is not, writes new actors and their history in the clear, and
acknowledges them, until it meets a first sealed object. Every fresh node is
such a node: a new machine, or one whose data directory is new.

And with read access only, they can read every copy made before the app was
converted: a backup, an old version of an object in a bucket that keeps
them, a copy elsewhere.

Permissions that let nodes write under `state/` and only operators under
`formats/` narrow the last two of the list. Nothing here detects the
rollback of an actor: that takes a record outside the bucket, which this one
does not add.

### 11. Failure cases

| Case | What happens |
|---|---|
| `state seal` dies while its key is drawn, or before `sealed` | The app is not sealed and goes on in the clear: `current` is absent, `none` or `unused`. No object was sealed. Run again, the command goes on. If the app's floor was marked already, only a node that may not read `state-keys/` refuses the app (section 9) |
| `state seal` dies after `sealed` | The app is sealed, works, and does not go back. `state status` says that the conversion is not finished |
| All of `state-keys/` is gone, or an older `current` was put back | A node that saw a later one refuses the app, and so does any that starts, if all is gone and the app's floor still says that it is sealed. Otherwise a new one does once it meets a sealed object, naming what is missing and where a copy is (rule 2 of section 8) |
| `state-keys/current` was altered | Its MAC is wrong: the app is refused by everyone who holds its key |
| `state-keys/current` is lost, or an older one was put back, and a live node saw a later line | `--rewrite-current` writes what the live nodes report; every other command refuses to carry the older line on |
| `state-keys/current` is lost, no node is live, and the operator lacks a higher key | `--rewrite-current` refuses, naming the secrets key id |
| A node paused past its lease comes back after a rotation or a conversion finished | It reads `current` at its next lease epoch, before it writes, and seals under what it finds. Beside an older line that was put back it hears the live nodes anew first ([section 9](#9-the-gate-and-mixed-versions)) |
| `state-keys/current` is gone and the keys are there | The app is refused, not taken for one that is not sealed. Nothing draws a new key in its place |
| A node has not read `sealed` yet and writes a plain object | Accepted until `--finish`, and converted by the re-sealing pass. `state seal` waits for every live node to say that it seals |
| An upload is retried after an ambiguous failure | The same sealed bytes are sent; a landed first attempt is recognized as this upload's. Never sealed again |
| Two holders race for one snapshot name | Different salts, different ciphertexts; one lands, the other gets 412, as today |
| A takeover uploads what a witness held | Under the data key in use, they are the sealed object: same name, same associated data. Otherwise the taker seals the same file again (section 5) |
| A segment copied to another actor, position or app; a byte flipped | The tag fails: corrupt object, the restore stops, nothing deleted, `cluster verify --deep` names it |
| A sealed object read from a bucket whose LIST and GET report different ETags | Opening it proves what was read; one that does not open is corrupt, never missing (section 4) |
| The app is deleted, or an interrupted in-place restore is undone | The data keys and `current` stay: they are under `formats/` (section 2) |
| The secrets key is rotated and a sealed app has no secrets | Its data keys are wrapped again all the same; `--finish` refuses while one is not (section 7) |
| A plain object written into a sealed-only app, or one under a retired key into any | Not opened. The actor opens without it if no acknowledged write can be in it, and otherwise stays closed and says why (section 7) |
| `--finish` is stopped, or run twice at once | It writes one line, last, and only over the one that it read. Until then nothing has changed |
| A witness holds bytes sealed under an older data key, or plain bytes, and a takeover uploads them late | The takeover opens them and seals them again under the data key in use (section 5) |
| A CLI of before the build stages a plain `actor restore` object | Accepted until sealed-only; afterwards the node refuses the request and writes the refusal (ADR 0033's outcome), nothing applied |
| Two rotations race for one data key number | One creates the reservation; the other waits for it, and finds that `current` moved |
| A restore of an older plain run into a sealed-only app | Refused before anything is written |
| A node without the secrets key, or with `--no-secrets`, starts for a sealed app | Not ready for that app, 503, claims nothing, names the missing key id |
| `state-keys/current` names a number whose object is missing | As ADR 0016's missing set: read again, then fail closed after 30 s. Never seal under an older key silently |
| The clock of the machine that draws a key is wrong | The key works. Its age is wrong or unknown, which costs at most one early rotation (section 2) |
| Data key rotation interrupted at any step | Every key opens (none is deleted). Before `current` moved, running the command again draws the next number, and the one reserved stays unused; after, it goes on with the passes. `--finish` reports what still needs the old key |
| The secrets key is lost | The sealed state is lost. Documented; `state seal` requires a copy that opens the app's data key |
| A backup restored into another prefix | History keeps its bytes; data keys are wrapped again with `--from-secrets-key`, and the copy gets a number of its own |
| A backup restored under another app name | Refused for a sealed app |
| A node of the previous minor version starts after opt-in | Refused by the floor. If started by force, it answers 500 for sealed actors and deletes nothing (the gate table's row) |

## Consequences

- An app's history in the bucket, and in the backups taken after its
  conversion, reads as nothing without the secrets key.
- Integrity is per object. A bucket writer cannot alter an object or open it
  under another name. It can delete, roll an actor back, put another
  authentic object of the same name in an object's place, and bring plain
  history back by undoing `current` (section 10 has each case, section
  8 the rules that narrow them). It can still deploy code that reads the
  state: ADR 0016's "does not protect against bucket writers" stands.
- Every reader of history needs the key: the CLI's data access, backup,
  `cluster verify` and the feed take `--secrets-key FILE` for a sealed
  app, and the machine running them is as sensitive as a node.
- The `ltx` tool of ADR 0005 reads only unsealed apps.
- Losing the key loses the state, for good.
- Cost: one HKDF and one AEAD pass per object written and read, and one
  pass of SHA-256 per object written. The
  target, written before the build measures it: at most 10 % more CPU
  per durable write, and the exit cell's delivery p99 within 5 % (or
  2 ms) of the same app unsealed.

## Alternatives

- **The bucket's server-side encryption.** Protects the provider's disks,
  not a reader with the bucket's credentials; customer-managed keys are
  per provider and not offered by every S3-compatible store WasmKeep
  supports. Operators may still turn it on underneath; it is not this.
- **Full-disk encryption on nodes only.** Does not touch the bucket,
  where the history lives longest.
- **One key per actor.** Would allow erasing one actor by deleting its
  key, but doubles the objects per actor, adds a key read to every
  restore, and multiplies the records this repository already cannot
  remove (#483). Erasure by key is left for a later record.
- **A key derived from the secrets key, no wrapping.** Rotating the
  secrets key would then rewrite every actor's history.
- **A separate state key file.** A second file to back up and rotate,
  with the same holders as the secrets key. Refused.
- **One app key with random nonces.** The 2^32 bound (section 3).
- **A salt of random bytes alone**, or of random bytes and the name. The
  first gives two files away when a machine's generator repeats; the second
  when a machine and its clone go on with one actor, and seal different
  content under one name.
- **Binding the bucket prefix.** Every restore into another prefix would
  open and seal the whole history again. A new number for the copy closes
  half of the same gap at once, and `rotate-key --finish` on the copy the
  rest, for whoever needs it (section 8).
- **ChaCha20-Poly1305, as secrets.** As sound here, and what this record
  first chose. AES-256-GCM was taken for what operators are asked for
  (section 3).
- **A key-committing AEAD.** AES-GCM lets whoever holds two data keys make one
  object that opens under both. Such a holder can already write any object
  of the app, and an opener tries one key only, the one the header names.
- **XChaCha20-Poly1305 for 192-bit nonces.** Not in `ring`; a new
  dependency for what a per-object key gives.
- **Encrypting key names.** Listing order is transaction order and
  planning, collection and compaction work from keys (ADR 0007, 0012,
  0042); hidden names would need an index, a new format for every
  reader.
- **Padding objects to size classes.** Hides compressibility and change
  size at a cost in bytes stored and uploaded on every write. Not now;
  a later setting can add it under a new magic.
- **Encryption in the guest SDKs.** Every language again, and the feed,
  `actor sql` and export would read ciphertext.
- **Turning sealing off in place.** No demand; section 8 says how to
  leave.

## Tests and the soak cell

Tests the build must add:

- The known object, and the independent implementation, for the sealed
  form and for `wasmkeep-state-key 1`.
- Opening fails for: another actor's name, another position, another
  app, another data key, a flipped byte, a truncated object, a plain
  object after `sealed-only`.
- A retried upload sends the bytes of its first attempt (a fault test on
  the uploader); a takeover from a witness opens.
- The keys and `current` are there after `app delete`, `deploy
  --recreate`, a restore into a fresh root, one in place, and an
  interrupted one undone.
- `secrets rotate-key` without `--app` wraps the data keys of a sealed app
  that has no secrets; `--finish` refuses while one has no copy.
- The re-sealing pass leaves an actor's incarnation, its labels and its
  files' namespace as they were.
- A node paused past its lease while `rotate-key --finish` raises the oldest
  number, and one while `state seal --finish` moves to `sealed-only`: back,
  it reads `current` before its first write, and what it acknowledges can be
  read.
- `current` lower than one seen, in number, oldest number or use, in the
  process and after a restart, refuses the app; so do a wrong MAC, another
  app's line, and a use this version does not know.
- `current` after a restore of a sealed run into a fresh root, in place,
  interrupted, given up and undone: never absent, `none` or `unused` over
  sealed history, and never `sealed-only` over plain history.
- `--rewrite-current` beside a live node of a `sealed-only` app: writes back
  what the node reports, `sealed-only` included, also over an authentic line
  that is behind it. With no live node: refused without `--oldest`, and with
  a higher number that does not open or that the history names; never
  `sealed-only` unless asked for. Refused beside a `current` that checks out and is behind
  nobody.
- Every other writer of `current` refuses a line behind what a live node
  reports.
- A data key drawn while a backup runs is in the run; a run that lacks the
  key of one of its objects fails, in `backup` and in `backup verify`.
- A run of a sealed app verified and restored from an archive copied under
  another prefix. A `sealed-only` run restored in place into an app that was
  not: the output says `sealed` and gives the command that finishes.
- A sealed object met while `current` is absent, `none` or `unused` refuses
  the app, by a node and by each reader, and names the object.
- A sealed object, whole and corrupt, on a bucket whose LIST and GET report
  different ETags.
- Every reader of the table above, run on a sealed app: restore,
  takeover, move, `actor read`, `actor export`, `actor sql`, `actor
  restore`, `backup`, `backup verify` (with and without the key),
  `backup restore` (same prefix, another prefix), `cluster verify`, the
  feed, `inspect`.
- The gate: `state seal` refused beside a node of the previous minor
  version, beside a node without the word, and beside a node without the
  secrets key id; a node without the key fails closed and claims nothing.
- Data key rotation under writes, interrupted at each step and resumed.
- A case in `sim/`: an ambiguous upload, a retry, a takeover from the
  witness, and a late upload under the previous data key before T.
- The mixed-version script: the pair across the release that builds it,
  with an app sealed after the finalize and `state seal` refused before.

The soak cell, after the tag of the release that builds it:

- The pair from the previous minor version, the app sealed after the
  finalize, the conversion finished under load.
- A kill soak on that app: 20 kills under writes, no acknowledged write
  lost.
- The restore, backup, backup-restore and verify drills on it.
- A secrets key rotation and a data key rotation under load, each to
  `--finish`.
- A scan of every object under the app's state root and of a backup run
  for a known plaintext the app wrote: zero hits.
- The cost: CPU per durable write and the exit cell's delivery p99,
  sealed and not, against the targets of [Consequences](#consequences).

## Not decided here

- Files (ADR 0030) and their links; assets stay plain.
- Erasing one actor by key.
- A decrypting rewrite that turns sealing off.
- One secrets key per tenant (ADR 0016 plans it); with it, the data keys
  of a tenant's apps are wrapped under that tenant's key, unchanged here.

## Amendment of 2026-12-22

Made before the build, from reading the record against the code of 0.17.
The sections above are the amended text. What changed:

1. **The wrapped data keys live under `formats/`**, not `apps/`, where `app
   delete` and the undo of an interrupted restore would have removed them
   (section 2). Refusing `state-keys` as a version id is no longer needed.
2. **`secrets rotate-key` also visits a sealed app that has no secrets**,
   and `--finish` refuses while any data key has no copy under the key that
   is kept (section 7).
3. **Nodes learn of `current` by the app's change marker**, and the
   commands wait for each node's heartbeat, where the
   record counted on a read every 3 s and a limit of 30 s (sections 2, 7
   and 8).
4. **The re-sealing pass makes a host write and an idle snapshot**, not the
   replacement segment of `actor restore`, which would have marked every
   actor as restored (section 7).
5. **A sealed object is never taken for a missing one** where LIST and GET
   report different ETags (section 4).
6. **The gate opens only in the first release of a minor version**, which
   holds every reader and writer (section 9).

Decided with them: AES-256-GCM for the objects and the wrapped keys
(section 3); files stay readable in the first release (section 1), and
`state seal` asks for `--files-stay-plain` (section 8); an app's data keys
outlive `app delete` (section 2).

Smaller changes:

- A type holds readers to the opener and writers to the sealer, not a test
  that searches the sources (section 5).
- The wrapped key is derived under its own label, not as secrets are
  (section 2).
- The name an object is opened as is given by the caller (section 3).
- `backup --cache` keeps no replayed database of a sealed app (section 6).
- `actor restore --from` an archive of another cluster asks for that
  cluster's key (section 7).
- The database's checksum is among what stays visible (section 10).
- `wasmkeep state status` shows an app's sealing (section 8).

- One object, `state-keys/current`, says whether the app is sealed and
  sealed-only, in place of two settings beside it (sections 2 and 8): a
  command that dies leaves nothing half done.

And from the security review of the sealed object:

- The salt takes the object's name and content beside the random bytes,
  because a machine's generator can repeat (section 3).
- `current` is authenticated, and read at each lease epoch before anything is
  written (sections 2 and 8). One command writes a lost one again, and guesses
  nothing (section 8).
- A restore keeps the bytes it can, seals again what is below the oldest
  number accepted, and says what that trusts (section 7).
- What someone who can write to the bucket can still do is listed (section
  10), with three rules that narrow it (section 8). The record had claimed
  that they could not move an object or add plain history.
- What is wiped from memory is the data key's own buffer, no more (section
  3).

Settled as backups were built (section 7): how a run of format 3 is made; that
a restore into a bucket of another name, or at another endpoint, is a copy too;
that a copy can be made anew after both drew data keys; that a run from before a
change of secrets key opens by the target's own copies; that an actor of a sealed
run is not staged in an app that is not sealed; and the order of a restore's
writes, in which `sealed-only` comes last and only into an empty root.

## Amendment of 2026-12-29: a mark that never returns

From a review of 0.26. Built in 0.27.

**The flaw.** The record of an app's floor had two bodies for each floor: with the line
`state-sealed` and without. Where a bucket names an object's version by a hash of its
content, as S3 does, a body that comes back brings its version back, and a conditional write
that was to replace the first lands on the second. Two orders follow from one request
without an answer:

- `state give-up-sealing` sends the body without the line, gets no answer, and says that the
  mark may be off. The request has not landed. `state seal` finds the mark, writes nothing to
  the floor, and encrypts the app. Then the request lands.
- The request landed. `state seal` writes the mark again, which is the body from before, and
  encrypts the app. A copy of the request, sent again by the client, lands on it.

Either way an encrypted app is left without its mark, and a node that may not read
`state-keys/` serves it in the clear. `state status` names such an app, and `state seal`
again puts the mark back; nothing prevented it.

**The form.** The third line carries a count:

```
wasmkeep-floor 1
0.27
state-sealed 4
```

and an app whose mark was taken off says `state-unsealed 5`.

- The count is decimal, from 1 to 2^64 - 1, without a sign or leading zeros, after one
  space. Decoding stays exact, as [ADR 0043](0043-rolling-upgrades.md#3-the-floor-record)
  has it: a body that does not encode back to the same bytes is unreadable.
- The two older bodies stay valid and count as 0: no third line is an app that was never
  marked, `state-sealed` one that is.
- **Every mark and every unmark writes the next count**, also a mark over a record that says
  `state-sealed` already. That write is what refuses a request still on its way: it was to
  replace a body that is not there any more, and never will be.
- A raise of the floor keeps the line as it is. The floor's number changes the body.
- Once a line has a count, none is written without one.
- Floors only rise and counts only rise, so no body is written twice for as long as the
  record is there.
- At the last count the command refuses, and writes nothing.

**Readers first.** A version that does not know the count reads such a record as unreadable,
as one from before 0.22 reads `state-sealed`. So:

- 0.27 and later read all four shapes, at any floor.
- They write a count only into a record whose floor is 0.27 or above, or that has one
  already. Below that they write the two older bodies, which is all that 0.22 to 0.26 read.
- **The flaw stays open during the roll to 0.27**, and closes at `cluster upgrade finalize`:
  the first mark or unmark after it writes the count 1.
- No node or writer of an older version meets a count: the floor refuses them there. Its
  commands that only read do, as they meet `state-sealed` today: `backup` completes no run
  for any app it covers, `cluster verify` and `cluster upgrade status` say that the record
  is unreadable. An encrypted app gets its count at the first command that marks it after
  the finalize: `state seal`, `state rotate-key`, `--rewrite-current`, a restore. So **every
  machine that runs `wasmkeep` commands, a backup host for one, is upgraded to 0.27 before
  `finalize`**, as before an app is encrypted.

**What it does not cover.**

- A floor record that is deleted and made again starts without a count. Nothing deletes one.
- A bucket whose versions do not follow the content never had the flaw.
- "The mark may be off" is still what `state give-up-sealing` says when its write got no
  answer: it cannot know. The next `state seal` or `state give-up-sealing` settles it, since
  what it writes cannot be replaced by the earlier request.
- Whoever can write to the bucket can still take the line off by hand (section 10).

**Tests.** A bucket whose version is the body, with requests that land late: both orders
above, at floors of 0.27 and 0.28; the same two at 0.26, as the known gap, by name; the
decoder of 0.22 to 0.26, copied, reads every body written below 0.27; the four shapes, and
what is refused; a mark without an answer that landed is not written a second time.
