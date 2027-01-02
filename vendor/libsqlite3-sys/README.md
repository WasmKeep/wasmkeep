# SQLite, as WasmKeep builds it

This is [`libsqlite3-sys`](https://crates.io/crates/libsqlite3-sys), the crate
that builds SQLite for `rusqlite`, with a few changes to SQLite: it looks in more
places whether to stop the running statement, so that an actor's time and CPU
limits hold for every statement. The workspace's `Cargo.toml` puts it in place of
the published crate (`[patch.crates-io]`).

| File | What it is |
| --- | --- |
| `sqlite3/`, `src/`, `Cargo.toml`, `LICENSE`, `wrapper*.h` | upstream's, byte for byte; `UPSTREAM.sha256` has their digests |
| `stops.rs` | our changes to `sqlite3.c`: each is a text found exactly once and what takes its place, with the reason above it |
| `build.rs` | upstream's, with the places marked `WasmKeep:`: they apply `stops.rs`, refuse the system's SQLite, and name no file that is not here |
| `AMALGAMATION` | only while SQLite is newer than the crate: the archive of sqlite.org it came from |
| `../upstream/` | the published crate's name and version, for the security advisories only |

Left out of upstream's crate: SQLCipher, the WebAssembly VFS, the bindings of
older versions and its documents.

**Never edit `sqlite3.c`.** A change goes in `stops.rs`. To build without any of
them: `WASMKEEP_UPSTREAM_SQLITE=1 cargo build`, or for every build of the
repository `"1"` in `.cargo/config.toml`. Actors then work the same, and a
few kinds of statement run long past their limits.

## Why each kind of change is there

SQLite asks its progress handler whether to go on where a loop of its bytecode
turns, and where a row is returned. Everything between two of those runs to its
end. The changes add a look:

- before an opcode, once every so many of them, whichever they are. A step on a
  large value counts for more, by its bytes. This also replaces the look at the
  end of a statement, which could answer "interrupted" for one that had committed;
- in a sort, in memory or through a file, where a long record counts for more, and
  for each page of a `count(*)`;
- every 64 pages that a table gives back as it is cleared or dropped, or a long
  value as its row is. The transaction is rolled back then, as after an I/O error at
  that place;
- in JSON, every 64 KiB that is read, checked, counted, looked through, changed or
  written. A document below that is never asked about;
- in full text indexes, as the words of a long text are read, put in a hash table and
  sorted, and in `printf` and `strftime`, every 1,024 conversions;
- in full text queries, for the words of the query, and for the places where they
  are in a row: as the lists of these are merged and compared, and as `snippet`,
  `highlight`, `offsets`, `matchinfo` and `rank` go through them. Steps are counted
  for the table, each of a few nanoseconds, with a look every 65,536;
- in the calls whose time grows with the square of their input: `json_patch`,
  fts5's `highlight` and `snippet`;
- in those that read a large value once for each argument: `max`, `min`, `concat`,
  `printf`, `json_extract`, `json_set` and its like, `json_remove`;
- while a statement is prepared: for its words, its names and the values of an `IN`,
  once every so many, and where views are copied into it. (Where one is folded
  into the query, SQLite asks the host's authorizer, which looks.)
  Not while the schema is read, or read again by `ALTER TABLE`: SQLite takes any
  failure there for a damaged schema;
- in `rtreecheck`, for each node of 64 KiB or more.

fts5 writes the words of new rows also in statements that SQLite takes for reads: a
`SAVEPOINT`, a `RELEASE`, a query of `fts5vocab`. Stopped there, such a statement has
its transaction rolled back, as a write has. Otherwise the table would answer the
next write with that stop.

One change is there for its speed: fts5 made the tree of a query again for each of its
words, so that 80,000 words took seconds. It now grows in place. The tree is the same.

Two calls also refuse early what SQLite would refuse once it had made it, as the
memory takes long to free: `concat` a result over the limit of a value, and JSON a
text over eight times that.

Freeing memory has no look: the records of a sort, and the words of a text that a full
text index has not written yet, or of a query. It is a tenth or so of the time that
filled it, a third with fts4.

## Update SQLite

A new SQLite comes with a new `rusqlite`. If there is a security fix and no time
for the rest, see [In a hurry](#in-a-hurry).

1. **Take the new files.** Set `rusqlite` in the workspace's `Cargo.toml`. Get the
   `.crate` file of the `libsqlite3-sys` it needs, and replace the files of the
   table's first row with the ones in it. Take the new `build.rs` too, and put the
   marked places back, each with upstream's own lines as `//-`: `git diff` shows
   them, and `compare` below reads them.
2. **Name the version once more.** Set it in `../upstream/Cargo.toml`, then:

   ```sh
   cargo update --manifest-path vendor/upstream/Cargo.toml
   scripts/vendored.py record
   cargo fetch --manifest-path vendor/upstream/Cargo.toml
   scripts/vendored.py compare
   ```

   `compare` checks the file against the digest that crates.io gave to that
   `Cargo.lock`, then each vendored file against it. Do not skip it: `record` alone
   would record whatever is there.
3. **Build.** It fails, on purpose, with the version of SQLite that `stops.rs` was
   read against. Do not change `SOURCE_ID` yet.
4. **Read each change again.** For each entry of `stops.rs`, open its place in the
   old and the new `sqlite3.c`, and read the function around it. An entry whose text
   is still there can be wrong all the same: ask the questions below.
5. **Set `SOURCE_ID`** to the new one. The build now fails at the first entry whose
   text is no longer found once; correct them one by one.
6. **Run the tests** in the next section, give the changes a new mark
   (`scripts/vendored.py mark NEW`), then `scripts/check.sh`.

### Is a stop still right?

At each place, the new look must be one where SQLite can already fail:

- **An error can leave from here.** The code after it frees what the function
  holds, and closes its cursors. Look at how an out-of-memory error leaves the same
  place: the stop takes the same way.
- **The error is `SQLITE_INTERRUPT`,** and reaches the statement's result. A write
  that ends with it has its transaction rolled back by SQLite; a caller that turns
  it into another error, or drops it, breaks that.
- **Nothing is committed yet.** No look comes after the commit in `OP_Halt`.
- **What the caller reads is set.** An output parameter has a value, even on a stop.
- **It is not looked at too often.** A look calls the host, which reads a clock.

And for SQLite as a whole: is there a new loop, over input that an actor chooses,
with no look in it? The release notes name new functions; start there.

### What tells

| Command | What it shows |
| --- | --- |
| `cargo nextest run -p wasmkeep-storage --test sqlite_stops` | each place still looks (`each_place_looks`: one line for each, which fails without its change), and some 40 statements stopped at many looks leave what an interrupt leaves. What is not stopped gives what SQLite as published gives (`tests/sqlite_results.txt`) |
| the same with `WASMKEEP_EVERY_STOP=1` | the same, stopped at every look: about 140,000 stops, two minutes |
| the same with `WASMKEEP_UPSTREAM_SQLITE=1` | the build without the changes: `each_place_looks` then checks that the looks are not there, and the results are compared with the same file |
| `cargo nextest run -p wasmkeep-storage` | the limits hold for the statements that needed the changes |
| SQLite's own tests, with `SQLITE_DEBUG`, on the changed source | that nothing else changed. They are not in this crate: they need SQLite's source tree, of the same version. `target/*/build/libsqlite3-sys-*/out/sqlite3.c` is the changed source |

A new place needs a line in `places` (a write, in `LONG_WRITES`), a statement in
`STATEMENTS` if it is of a new kind, and its reason in `stops.rs`. The results file is
what the test prints in a build without the changes. Take the change out once and see its line fail.

Choose a text to find that names its function or opcode, with enough lines around it:
one that is there once only by chance can be found elsewhere in the next SQLite. Then
give the changes a new mark, which a binary shows at the end of `sqlite_source_id()`:
`scripts/vendored.py mark NEW`.

### In a hurry

1. **Take the new SQLite.** Steps 1 and 2 above. If no release of `libsqlite3-sys`
   has it yet, only SQLite's own files, from the amalgamation on
   [its download page](https://sqlite.org/download.html), which gives the SHA3-256:

   ```sh
   scripts/vendored.py amalgamation path/to/sqlite-amalgamation-X.zip SHA3
   ```

   Only a patch release of the SQLite that is there: another one needs other
   bindings. The version of the crate stays as it is. If an advisory names it, put that
   advisory in `ignore` of `deny.toml`, with the reason, until the crate is out. (A
   patch release of SQLite adds no function, so the bindings fit.)
2. **Build without the changes:** `WASMKEEP_UPSTREAM_SQLITE = "1"` in
   `.cargo/config.toml`, committed. Every build has the new SQLite as published
   then, the release's too, and CI accepts that `stops.rs` was read against another.
   A node says so in its log as it starts. Once `stops.rs` was read against this
   SQLite, CI refuses the switch.
3. **Say it in the release's notes:** statements can run past their limits again.
4. **After the release,** steps 3 to 6 above, `"0"` again, and `AMALGAMATION` deleted
   with the next version of the crate.

## What CI checks

- `scripts/vendored.py check`: the digests, and that the build, the advisories and
  `stops.rs` are all about one version. Also that the changes in `stops.rs` are those
  that its mark was given to.
- `scripts/vendored.py compare`: every file, and `build.rs` outside our marks,
  against the crate as Cargo fetched it.
- `cargo deny` on `../upstream/`: the security advisories. A crate at a path is
  skipped by `cargo deny`, so the build's own lockfile would show none. An advisory
  is known there once it is filed for `libsqlite3-sys`, which can be some days after
  SQLite's own announcement.
- The storage tests, with the changes and without them.

In the SBOM, the crate has the address of the published release, which is what a
scanner looks up, and a pedigree that names `stops.rs` as a patch on it.
