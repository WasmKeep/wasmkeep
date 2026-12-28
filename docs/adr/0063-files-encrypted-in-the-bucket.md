# 0063. An app's files encrypted in the bucket

- Status: proposed for 0.27. The form of section 2 and the reading of section 5 are
  built. Nothing writes a sealed file yet, and no app can choose it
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

It is a choice for each app, off until an operator makes it, and only for an app whose
state is encrypted. An app that does not make it stays as it is, byte for byte.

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
  state is encrypted carries the data keys already.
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
  those that begin with the seven bytes, sealed or not, until it can tell them apart.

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

**A deploy's static assets are not sealed.** They are public by their nature, lie under the
deployed version and are nobody's upload. What a front keeps with `blobs` is a file like an
actor's, and is.

## 6. What is still to be written here

Writing through the form, the steps of an app's choice with the gate, the pass
over old files, and what backup and restore check. Each is added with the change that
builds it.
