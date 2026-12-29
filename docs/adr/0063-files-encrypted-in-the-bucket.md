# 0063. An app's files encrypted in the bucket

- Status: accepted, built in 0.26 for apps that begin with it (section 7). For an app that is
  there already, built in 0.27 (section 8)
- [Issue 967](https://github.com/WasmKeep/wasmkeep/issues/967)
- Follows [ADR 0030](0030-files-and-static-assets.md) (files) and
  [ADR 0051](0051-actor-state-encrypted-in-the-bucket.md) (state, the data keys, and the
  line that says how an app stands)

## 1. What it is for

What an app writes as a file is encrypted before it leaves the node, and a sealed file
cannot be changed unseen. **That nobody changes a byte unseen holds from the step on at
which the app refuses plain files** (`only`): until then whoever can write to the bucket can
put a plain file in the place of a sealed one, and an app that never finishes never has it.

It helps against whoever can read the bucket, a bucket key that
leaked, and every copy made after it. It does not help against whoever has a node, the
secrets key or a link to the file.

It is a choice for each app, made at its first deploy, and only together with the encryption of
its state. An app that does not make it stays as it is, byte for byte.

**What the bucket still shows:**

| Shown | Because |
| --- | --- |
| A file's key as the app chose it (`invoices/dupont.pdf`), the class, a hash of the actor's name, the incarnation | It is where the object lies. Listings by prefix need it |
| The exact size | The object's length gives it, and the header says it |
| That it is sealed, and the number and id of the data key | A reader has to find the key. It tells which files are from before a rotation |
| The salt | A reader needs it. It says nothing of the file |
| The length of a content type of more than 62 bytes, to within 64 | The details are written to a multiple of 64 bytes |
| Which chunks of a file somebody read, to whoever sees the requests | A range is read as whole chunks |
| When it was written, how many files there are, which come and go | The bucket's own record |

**What it hides,** beside the content: the content type, which today is an attribute of the
object. A sealed object is stored as `application/octet-stream`. And that two files are the
same: each has its own salt. So equal content has no equal `ETag` any more.

## 2. The stored form

One object for a file, as before.

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 8 | `WKSEAL`, a zero, and 2 |
| 8 | 8 | data key number, big-endian |
| 16 | 16 | data key id |
| 32 | 32 | salt |
| 64 | 8 | size of the file, big-endian, 2^48 at most |
| 72 | 2 | length `d` of the details, big-endian |
| 74 | `d` | details, encrypted |
| 74 + `d` | 16 | their tag |
| 90 + `d` | | the file in chunks of 65,536 bytes, encrypted, the last one shorter, each followed by its tag of 16; none for an empty file |

- **The key** of a file is HKDF-SHA256 of the data key, with the salt, for
  `wasmkeep-file object 2`. No other file has it.
- **The cipher** is AES-256-GCM. Chunk `i` has the nonce of four zero bytes and `i` in
  eight, big-endian. The details have the nonce 0, 0, 0, 1 and eight zeros.
- **What every tag is bound to:** five fields, each after its length in four bytes,
  big-endian: `wasmkeep-sealed 2`; the tenant; the app; the file's name; the header's first
  74 bytes.
- **The file's name** is `blobs/<class>/<name id>/<incarnation>/<key>`:
  - `<class>` is the actor's class as deployed; `<name id>` is the SHA-256 of the actor's
    name in UTF-8, as 64 lowercase hexadecimal digits; `<incarnation>` is `0`, or 16
    lowercase hexadecimal digits after a delete ([ADR 0030](0030-files-and-static-assets.md),
    section 5). For the front these three are `_front/main/0`.
  - `<key>` is the key as the app gave it, in UTF-8, not as a bucket spells it.
- **The details** are the length of the content type in two bytes, big-endian, and the
  content type in UTF-8, then what a later version adds (below).
- **The object's length follows from the header.** An object that is shorter or longer is
  refused before a chunk of it is read.

**What each part prevents.** A chunk that was moved or repeated fails by its nonce, one of
another file or of an older version by the key, a chunk that is missing and a cut end by
the length. The details have a tag of their own, so that a size and a type can be believed
without a chunk: `head`, a listing, and a range that starts past the end read the header
alone.

**A file that was deleted, or one from before a restore, put back under its name, opens,**
and so does an older version of a file. Nothing in the bucket can tell, as with an actor's
history. An app that minds keeps one key for each version.

**Not in an app that was created again:** files have an oldest data key number that is
taken, of their own ([section 3](#3-which-keys)).

**The cipher does not commit to a key.** Somebody who holds two data keys can make an
object that opens under both, to different texts. That matters only where people who do not
trust each other share one app's data keys, and here an app's nodes are the only ones that
have them.

**The epoch is not bound.** `backup restore` gives files another one, and would have to open
and seal each. The bound text is part of this form: a version
that lays files out in another way still binds them to this one.

**A salt never repeats with another content, type, size or name.** That is part of the
form: two files with one salt have one key and the same nonces, which gives both away. How a
writer keeps to it is its own choice. This one takes random bytes, the bound text, the
details and the SHA-256 of the content through a keyed hash, as for state. A machine that
was started twice from one snapshot can draw the same bytes, and then only the same file
under the same name repeats, which is the same object.

So the file is read twice, first for the salt, then to seal it. If it changed in between,
the writer notices at the last chunk and does not complete the object.

**A plain file can begin with the same bytes,** since an app writes what it likes. For an
app that made no choice nobody looks. For one that did, such a file is an error with its
name, never taken for one or the other by a guess. `wasmkeep app files` counts them before.

### What a reader may depend on

**Nothing of its own version.** It applies no limit on a type's length or its spelling, or
on a name. What it needs from a parser is this table and UTF-8. The only bounds are the
form's: 2^48 bytes for a file, and 65,535 for the details. That second one also says how
much a header that somebody forged can make a node read.

**Header and chunks come by two requests.** The second asks for the version that the first
one had, by its `ETag`. Where a store does not keep to that, both are read again before a
file is said to be altered.

Details that were sealed with the app's key and are not of this form are an error of their
own: something wrote them that does not keep to the form, and nobody altered the file.

The [known files](../../crates/wasmkeep-server/src/sealed_known_files.txt) are the
contract. Two implementations that share no code make them, and every later version has to
open them.

### What a later version may add

**Without a new number: what an older reader may miss.** It goes into the details after the
content type, where a reader passes over what it does not know. One of the known files has
such an addition. This version writes zeros there, up to a multiple of 64 bytes, so that
the length does not tell the type; a later one begins its addition with a byte that is not
zero.

**With a new number: everything else.** Another cipher, another size of a chunk, a file
that is compressed, or anything whose absence would make a reader give out something wrong.
A file whose length is not known when its writing begins would need one too, since
the size is in the header. A reader of this form refuses a later number as a later form, and
never guesses.

**State and files count on one line of numbers:** 1 is state's, 2 is this one, and the next
of either is 3. So no reader takes one for the other, whatever its version.

## 3. Which keys

The app's data keys, with their wrapping, backup and rotation. Files have a field of their
own in `state-keys/current`, with an oldest number that is taken, beside the one of history:

- A data key that a file still names must not be retired.
- A file under a lower number does not open. `deploy --recreate` draws a new data key, as
  for state, and raises the number to it: no file of the deleted app opens in the new one.

## 4. Backups and tools of before

- **`backup create` copies the bytes as they are,** by their SHA-256, with the content type
  that the bucket has. A sealed file goes through it unchanged, and `restore` writes it
  under the new epoch, where it opens, since the epoch is not bound. A run of an app whose
  state is encrypted carries the data keys already. Each file's entry says which one it is under
  (`sealed`, as for an object of history), by its first bytes, and no run is made without that key.
  `backup verify` asks the same of every run, also without the secrets key.
  `backup verify --deep` checks every name and every chunk with those keys.
  Restore checks which keys the files need before changing the app. It refuses
  a target that does not take one of them, and files in the clear for a target that takes none.
- **By the app's line first,** here as on a node: where the line in the run says nothing of files,
  each is in the clear, whatever it begins with.
- **A file in the clear in an app that takes none** is not the app's own. `backup create` copies
  it and names it, `verify --deep` fails for it, and a restore of the same app brings it back as it
  was: it holds up nothing, and nodes refuse it there too.
- **An older release does not meet one by accident.** How an app stands with its files is a
  new field in `state-keys/current`. 0.25.0 takes such a line for corrupt and refuses the
  app: a node that runs hands its actors over and answers 503, one that starts does not
  serve it, and `backup`, `restore`, `cluster verify`, `rotate-key` and `seal --finish`
  refuse and change nothing.
- **The app's upgrade floor is raised before that line is written, not after.** `state seal
  --rewrite-current` is there for a corrupt line. Without a later floor 0.25.0 writes the
  line again with it, and the field is lost: nodes would take plain files again. With the
  floor raised it refuses, and a node says which release to install.
- [`sealed-files.py`](../../scripts/mixed-version/sealed-files.py) shows all of this, with
  the released binary.
- **A size limit is in the way.** `backup` refuses an object over 5 GiB, and so does the
  largest file an app may have today: sealed, that one is 1.25 MiB longer. That is for
  whoever writes to keep to, not for whoever reads:
  - An app that seals refuses a file whose object would be over 5 GiB, and says how many
    bytes it may have.
  - `app files` names the plain files that are too large, before anybody begins.
  - The last step does not finish while there is one, and names it. Nothing is passed over
    in silence.
- **`cluster verify`** counts files and does not look into them. **`app files`** counts
  plain files and sealed files by header and key number. It reads at most the first
  1,024 bytes. With the secrets key it checks the headers that fit. It names files
  of a later form and files under a number the app does not have.

## 5. Reading

A guest and a link get the file: its bytes, its size and its content type. The `ETag` stays
the object's. **No byte is given that was not checked first.**

**How a file is judged depends on how the app stands,** and never on what a file looks like
where nobody asked:

| The app | A file in the clear | A sealed one |
| --- | --- | --- |
| made no choice | is given, and nobody looks at how it begins | is given as the bytes that lie there |
| encrypts what it writes | is given | is opened |
| takes sealed files only | **is refused** | is opened |

For an app that made no choice not one request is different from before.

**What is asked of the bucket** is no more than for a plain file, whose size and type come
from a request too:

| Read | Requests |
| --- | --- |
| The size and type: `head`, `HEAD`, each entry of a listing | the object's first 1,024 bytes |
| The whole file | one, for the object. The header is read off its beginning |
| A part | the first 1,024 bytes; then the chunks around the part, of the version that the first request read |

A header that is longer than 1,024 bytes takes one more. An empty object has no first byte
to ask for, so what it is comes from a second request. A listing reads the beginnings of its
entries as it read their heads, at most as many at once.

**A large file is never held.** An open answer has one chunk of it, and what the bucket sent
beyond. Only `get`, which gives a guest all of a file of 16 MiB at most, has it whole.
**What it costs:** one byte of a file reads its whole chunk, 64 KiB, and `HEAD` reads 1,024
bytes. Every download goes through a node.

**An answer begins once its first chunk was good,** so what is wrong there, in the header, or
with the object's length is an error, or a 503 from a link. A later chunk that is bad breaks
the answer: a guest's stream ends with an error, a link's connection is closed before the
length that was announced. The same goes for an object that ends early or goes on too long.
It never looks like the end of the file.

**A part of a file that is written again in between** is an error that says so, never bytes
of two versions; a link looks again by itself, and gives the new version. On a store that
answers whatever version is asked for, the header's key does not open the new chunks, and
both requests are made again before anybody says that a file was altered.

**A file that does not open is an error with its name and why,** to the app and in the log.
A listing that meets one fails and names it: left out, nobody would know that it is there.
The text begins with ``the file `KEY` does not open``, and no key has a backtick in it. The
app goes on with `after` that key, and `delete` removes the file without opening it. Not such an
error is a data key that could not be asked for: that is the bucket's, to be tried again.

**On a store that ignores the version asked for,** a part of a file in the clear is compared
with what was looked at, by `ETag` and size. Else a sealed file that took its place would be
given out as it lies there.

**In the middle of a stream** a guest gets a failed operation from the stream itself. No SDK
tries that again, nor `unavailable`: the app does, if it wants to.

**Links lead to nodes.** A link to the bucket itself would give out the sealed bytes.

**And they are signed under the secrets key, not under what the bucket holds.** A link to a node
([ADR 0030](0030-files-and-static-assets.md), section 4) of any other app is signed under a key
derived from `cluster/secret`, which lies in the bucket in the clear. Whoever can read the bucket
can make one. For an app whose files lie there in the clear too that gives away nothing to read.
For this one it would give every file, through a node that opens it, and a way to write new ones.
So, for an app whose files are encrypted:

- **A link is of a second form** (`2` in the record's first byte, at the same path): the same
  record, signed with HMAC-SHA256 under a key that HKDF-SHA256 derives from a secrets key for
  this use and this bucket prefix, tenant and app alone. The bucket never holds a secrets key.
- **A link of the first form is refused** (`403`), also when its signature holds and it has not
  expired: it is checked under the cluster's key first, without a request to the bucket, and then
  the node asks how the app's files stand. While it cannot tell, it answers `503` and takes none.
  No released version encrypted files, so no link of the first form to such an app was ever
  given out.
- **Several secrets keys.** A node signs under each secrets key that it holds, the first eight,
  one tag each, and takes a link that any of its own keys signed. A change of the secrets key
  goes node by node, twice (the new key added, then the old one removed): at each step every
  node holds a key that every other holds, so a link from any node is good on any other, in
  whatever order the keys were given. A link outlives a step, an hour at most: one that a node
  signed before it got the new key is good only where the old one is. **So the old key goes from
  the first node an hour after the last one got the new key.** Once it is off every node, nothing
  it signed opens anything.
- **A node without a secrets key** makes no such link (`unavailable`, saying why) and takes
  none (`403`). It cannot open the app's state or files either, and serves nothing of it.
- **When the answer changes under a running node.** How the files stand is asked for each
  link that is made and each that is taken, as for a read. An app that begins encrypted has the
  second form alone from its first deploy. In one that is there already, a node signs the second
  form from the moment it reads step 1 of section 8, and refuses the first from the moment it
  reads step 2, the ones it made itself with them.
- **A restore, and an app created again,** have another epoch, which is in the record: a link
  from before is refused for that, as it always was. The secrets key may be the same.
- **What whoever holds a secrets key can do** is what they could before: they open the files
  without a node.

**An app whose state is encrypted and whose files are not** (every one that was encrypted with
0.22 to 0.25) keeps links of the first form. Its files lie in the clear, so a link shows nothing
that the bucket does not. But whoever can read the bucket and reach a node can write through one:
a new file under any key that is free, of any actor's, up to the app's limits. They cannot replace
or delete a file, nor read or change the app's state. This is so for every app whose files are
not encrypted, and it stays so until step 2 of section 8
([#967](https://github.com/WasmKeep/wasmkeep/issues/967)). An app that takes uploads by links
should not trust a file for being there.

**A deploy's static assets are not sealed.** They are public by their nature, lie under the
deployed version and are nobody's upload. What a front keeps with `blobs` is a file like an
actor's, and is.

## 6. Writing

**Every way to write a file seals it,** once the app's files are encrypted: `put`, a streamed
write, an upload to a link of a node, and the front's files as an actor's. The static assets of a
deploy are something else and are not sealed.

**The data key is asked for once for each file that is stored.** If it cannot be had, the
write is refused. It is never stored in the clear instead.

| The file | How it is written |
| --- | --- |
| 16 MiB at most | sealed in memory, then one `PUT` with the conditions it had before |
| Larger | read once for the salt, before anything is sent; then sealed chunk by chunk into parts of 8 MiB, all of one size but the last, since some stores take no others. One part is in memory at a time |

- **A body that comes once waits on the node's disk,** in the file where a streamed write
  or an upload has always waited, and in the clear. This is about the bucket, not about
  who has a node. That file goes when the write ends or is cut, and it takes part in the
  spool budgets. Only the node's own user can read it. What a node left there when it crashed
  goes when any app of that data directory starts, also if this one moved away meanwhile.
- **The second reading must give what the first gave.** If it does not, there is no last
  chunk, the upload is given up, and the file that was there before stays. Otherwise two files
  could have one salt.
- **What is sent again was sealed once.** A repeat after a lost answer is the same bytes.
- **A write that is cut in the middle leaves the file before it.** Parts of a large one may
  stay in the bucket, sealed, until its rule for unfinished uploads takes them, as before.
- **The answer to a write** has the file's size and type, and the object's `ETag`. Writing the
  same content again gives another `ETag`, also where it did not before. Conditions,
  and which of two writers comes first, are as they were.
- **The largest file** is the one whose object has 5 GiB: 5,367,398,550 bytes with a content
  type of 62 bytes at most, or `--max-blob-bytes` if that is less. A guest's stream fails at the byte
  that is too much, with that number in the error; one that is found too large only at the end is
  refused before the first request.
- **What an app stores is counted as the bucket has it,** tags and headers with it.
- **Links to upload by lead to a node, as they always did.** What a browser sent to the
  bucket itself would lie there in the clear.

**A rotation in the middle of a write does no harm.** No data key is ever deleted, and the
oldest number that files may be under does not move with it, only with `deploy --recreate`,
which begins once the app's nodes have stopped. A later pass that seals files anew, so that an old
key can go, has to know what is still being written under it.

## 7. The choice: an app that begins encrypted

```bash
wasmkeep deploy --app acme/shop --bucket s3://live/prod --encrypt \
  --secrets-key FILE --key-is-backed-up COPY ...
```

**On its first deploy, or with `--recreate`, and never after.** No node runs an app before its
first version is published. So what the app's line says before that holds for every object that
it will ever have: none was written in the clear, no link to the bucket is out, there is
nothing to convert and nobody to wait for.

The line gets one more field, `files=<use>:<oldest>`, the use as for state (`sealed`,
`sealed-only`), and the oldest data key number that a file may be under. It is there only for an
app whose files are encrypted: every other line stays as every version reads it. It moves
forward only, and a node that saw it refuses a line without it, as for the rest of the line
([ADR 0051](0051-actor-state-encrypted-in-the-bucket.md), section 8).

**In this order:**

0. No version is published, and the app holds nothing. A deploy waits at its plan for as long as
   somebody looks at it, and another may be done meanwhile: then nothing of that app changes.
1. The app's upgrade floor is raised to the release that serves such an app.
2. The line is read, and then 0 once more.
3. A data key is drawn, and in the same write the line says `sealed`, of files too, if it still is
   what 2 read. The copy of the secrets key has to open it. The id of the version that 4 will
   publish is noted beside it. With `--recreate` of an app that was encrypted this is the write
   that gives the deleted app its new data key, and there is no other: a line of that key which
   says nothing of files would be authentic too, and nodes that never saw a later one would
   believe it.
4. The version is published, if none is.
5. The line says `sealed-only`, of files too.

| What happens | What it does |
| --- | --- |
| Another first deploy, which encrypts nothing, publishes between 2 and 4 | This one stops at 4. **The other one's app is encrypted from then on:** its nodes need the secrets key, or refuse it. What they wrote in the clear until they read the line is still read, since 5 does not come by itself |
| Two that encrypt at once | The second finds the line of the first, and draws no data key |
| It is stopped before 4 | Run again, it goes on with that data key |
| It is stopped between 4 and 5 | The next deploy with `--encrypt` and the secrets key ends it, if the app still has its first version, and that is the one that 3 noted beside the data key: then no other first deploy came between. Else, and after a race that was lost, it looks at the first bytes of every file, once each live node says that it read the line and that is an hour old. It names those in the clear; once there is none, no such file is taken any more. `state seal --finish` does the same for state |
| A node of before | It does not start under the floor. If it did, it would refuse the line as corrupt |
| A node that encrypts state and not files | It refuses the app |
| A node without the secrets key, or that may not read the line | It refuses the app, as for state |

**A node goes by one answer** when it reads a file and when it writes one: in the clear, or
encrypted with this data key number and this oldest one. That it does not know is an error, for
both. It never writes in the clear for want of an answer.

**`state seal --rewrite-current`** writes what live nodes saw of files too. With none to ask it
looks for an encrypted file, and refuses to write a line that says nothing of them:
`--files-oldest N` says it.

**What it cannot do yet:** a restore of a backup from before is refused in such an app, since it
takes nothing in the clear.

## 8. An app that is there already

Its state is encrypted already ([ADR 0051](0051-actor-state-encrypted-in-the-bucket.md)). What
is in the way of its files is what other processes may still do: a link to the bucket that is
out would give the sealed bytes, and a node that has not read of it writes in the clear. So
there are three steps. Each is a command, and one write of the app's line, on the condition that
the line still is the one that was read.

| Step | Command | The line says | Back? |
| --- | --- | --- | --- |
| 1. Links | `state seal --files --links-only` | `files=links:<made>` | yes, with `--files --give-up` |
| 2. Encrypt | `state seal --files --key-is-backed-up COPY --yes` | `files=sealed:<oldest>` | no |
| 3. The end | `state seal --files --finish` | `files=sealed-only:<oldest>` | no |

`<oldest>` is the data key number in use at step 2: no file is under an older one. Step 1 refuses
as long as the app's floor or a live node is of a release that does not know `links`.
An older one takes such a line for corrupt, and refuses the app. `<made>` is when step 1 was made
(Unix ms, the bucket's clock). It can be taken back and made again, and then the line would be the
same to the letter: a command that stood still meanwhile could say of the second time what it
had found of the first.

**What a node does:**

| At | A link | A file it writes | A file it reads |
| --- | --- | --- | --- |
| nothing said | as `--blob-links` says | in the clear | is given as it lies there |
| `links` | leads to a node, whatever `--blob-links` says | in the clear. One that begins with `WKSEAL` and a zero is refused: later nobody could tell it from a sealed one | its beginning is looked at. If it is sealed, the line is read anew: it is opened if files are encrypted by now, else given as it is |
| `sealed` | leads to a node | sealed | is opened, or given if in the clear |
| `sealed-only` | leads to a node | sealed | is opened. In the clear, it is refused |

So nodes may read of a step at different times, and none gives out sealed bytes. A node
without a lease cannot know whether the line it has is the last one. As long as that line says
that files are in the clear, it gives plain files, refuses one that is sealed, and stores nothing.

**A file is stored in the clear on what the node knows right before the request that stores it,**
each time that it is sent, and not on what it knew when the write began. A large one is sent in parts
for hours, and a process can stand still between any two requests. If files are encrypted by then, or
the node has no lease any more, it is given up.

**Links to nodes change their form at step 1** (section 5). From then on a node signs under the
secrets keys, also while it has no lease: its links have to be good at step 2, which does not wait for
such a node. It still takes one of the first form, given out before, for a file in the clear, so no
link that is out stops working there. A file that turns out to be sealed is not given for such a link, by
a node that has not heard of step 2 either: whoever reads the bucket can make one. From when a node
hears of step 2 it refuses the first form, also for an upload whose body began to arrive before: that is
asked again once the body is there. The hour in between is as long as a link lives.

### An hour between two steps

**A step comes an hour after no process goes by the one before the last any more.** An hour is
how long a link to the bucket lives, and how long a node may take to store what it began. To it
comes what a node's clock may be ahead, since the node says when a link ends.
That no process does is found as for state: each live node says in its lease what it goes by,
and one that is gone has been so for long enough. The command that sees it writes that moment
into the line, `files=links:<made>:<ms>` or `files=sealed:<oldest>:<ms>`. So nobody has to keep a command
running for an hour, and it does not matter which machine runs the next one. A node
that starts later reads the line before anything else, so what was seen stays true. The next step
takes the moment out again.

`--wait` that is longer than what is left of the hour waits for it. Else the command says how long
to wait, and writes nothing more.

### The files from before

After step 2 and that hour the app's collecting node, the one that does old history too, reads
each file that is in the clear and writes it back sealed, **on the condition that it still is the
very version that was read.** What the app writes or deletes meanwhile is another version or none,
and the bucket refuses. That is why the pass waits: an `ETag` names content, and
two writers in the clear can write the same. Once every writer seals, no two writes have one `ETag`.

- **It needs no lease and no record.** Two nodes at it, or one that goes on after another took over,
  send requests of which the bucket takes one. After a stop the next round lists
  all files again, and passes over what is sealed.
- **A file of up to 16 MiB** goes by one conditional `PUT`. **A larger one** waits on the node's
  disk within the spool budgets, as every large write, and goes in parts whose last request has the
  condition. Where the bucket takes none there it is left as it is, and named: written back
  without, it could undo what the app writes. The app has to write it again itself.
- **One that is too large to be sealed** (section 4) is left and named too.
- A round that left nothing is followed by one a day later. One that left something is tried again,
  at growing intervals up to a day, and at once when a `--finish` found something.
- **Each file gets another `ETag` and time, once.** A condition with an `ETag` that the app kept
  from before fails.

`wasmkeep_blob_sealed_again_total` counts what came of each, the node's log names three of each
round that it left, and `app files` counts what is in the clear.

### The end

**`--finish` reads the first bytes of every file** and refuses while one is in the clear, too large, or
begins as a sealed one and is not in this form, with up to ten names of each. No node writes in the
clear since the hour after step 2, so what it saw stays true, but for a machine or a process that
stood still ([below](#what-it-does-not-cover)). Only from then on does the app refuse a
file in the clear (section 1).

Steps 1 and 2 look at the files too, for one that begins as a sealed one does: from step 1 on none
is stored any more, and at step 2 there must be none.

**A restore of the whole app brings files that nobody looked at.** Its fence and the line are two
objects, so no condition covers both. Steps 2 and 3 take the lock of a restore, `restore-lock`, as the
end of the state's conversion does ([ADR 0051](0051-actor-state-encrypted-in-the-bucket.md), section 7).
They look at the files first, without it, since that can take hours. Right before they ask for the lock
they read the line and the nodes again, and at step 2 try the kept copy of the secrets key. Under it
they ask whether a restore left its fence, whether one ended since they began to look, and whether the
app's files are still under the epoch that was read before the look. If one of the last two is not so they
look at the files again. The epoch is asked for since a restore in place changes it while it prepares, and
one that is given up puts it back: a look in between finds no file of the app at all. That many objects
are beside the app's files is no sign of it, since that is so after every restore. What is asked under the lock is a few requests, however many nodes
and data keys the app has: it holds for 20 seconds, and a command that needs longer writes nothing more.
So nothing of a command that is long dead lands after a restore. Step 1, taking it back and the moment
since when all go by a step change nothing that a restore is judged by, and take no lock.

A restore still reads the line as its last step before it opens the app, and keeps it closed if what the
app takes has changed: a version from before 0.26.1 takes no lock at the end of the state's conversion.
When it opens an app at `sealed` it asks the nodes to look for files in the clear at once, and not a day
after they last found none.

A restore from before the encryption has files in the clear, and one of them can begin as a sealed one
does: into an app whose files are encrypted that one is not restored. A backup from before 0.26 does not
say how a file begins. For an app at `sealed` the restore then reads the first 32 bytes of each file in
the archive, before it writes anything. For any other app it reads nothing more.

`sim/tests/madsim_sealed_files.rs` runs the three steps with the rules of the nodes and of the commands,
beside nodes that hear late or never or come back on an old disk, writes and links of any age,
restores and their lock, an app created again, and commands that are cut off at any request.

A deploy with `--encrypt` leaves such an app to `--finish`. It ends only what a first deploy began,
which it knows by the version noted beside the data key (section 7).

### What it does not cover

- **A machine whose clock stood still** for longer than the hour can send a write from before, as for
  state. A plain file that comes so before step 3 is found by it. One that comes after is refused by
  every node, and what was there under that name is gone.
- **A process that stood still between a look and its request,** also with a clock that is right. A
  node asks right before each request that stores a file in the clear, and nothing comes between. But
  its machine can be suspended at just that point and wake after more than the hour. Then the request
  goes out, and ends as the one above. A process that has ended sends nothing more: before
  `--finish`, end that of each node that does not answer, and delete a suspended machine instead of
  waking it. `--finish` names those that the bucket shows, and refuses until each is given with
  `--node-has-ended`: a node whose lease ran out or was fenced, and that had not said that it encrypts. A
  clean end writes `released`, so the two are not mixed up. It cannot name one whose lease is gone. The
  other nodes remove it a day after its last write, and a node that starts under the same id replaces it.
  So steps 1 and 2 name those that they see too. The nodes that answer can stay. One that woke has sent what it held back, and
  `--finish` finds it if that came before its look. Afterwards `app files` counts a file in the clear.
- **A command that stood still under the lock.** It asks its clock before each request, and one that
  was handed to the network right then can go out when its machine wakes. After a minute a restore takes the
  lock over, and if it leaves the line as it is, the write still lands. So also end a `state seal` or
  `backup restore` that stood still, and do not wake a suspended machine that ran one.
- **An old line put back.** Who can write to the bucket can put back the line of step 1, which is
  authentic. A node that saw a later one refuses it. One that did not gives links to nodes and reads
  what is sealed; it writes in the clear, as with a line from before the encryption. After a
  `--give-up` and a second step 1, the line of the first one can bring step 2 too early: then a link to
  the bucket that is still out gives sealed bytes until it ends, an hour at most.
- **What was copied before** stays readable: backups, old versions in a bucket that keeps them, and
  the parts of unfinished uploads. Files of an epoch before (a restore, an app created again) are
  not looked at either, until the nodes remove them. `--finish` says all this, and counts those. A
  backup from before is refused by an app at `sealed-only`, as in section 7. A backup that was
  copying files while `--finish` ended the conversion completes no run, and says to run it again:
  it could hold a file in the clear beside a line that takes none.
