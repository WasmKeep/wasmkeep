# Unreleased

[All versions](../../CHANGELOG.md)

**This is the first 0.20 that is published.** 0.20.0 was tagged, and its files were never made. Coming from 0.19.3, read what
breaks and what is new in [0.20.0](0.20.0.md) first, and the [upgrade page](../deploy/upgrading-to-0.20.md): finalize every
app at 0.19 before you install this version.

### Breaking changes

### Added

- **Python, Go, C and Zig are clients of a database kept by one actor,** as Rust and TypeScript are: `query`,
  `exec`, and several statements at once, all kept or none (`wasmkeep.db`, the package `sdks/go/db`, `wk_db_*`,
  `wk.db`; in C and Zig, add `wasmkeep_db.c` to the build). The errors and their texts are the same, and they bring the
  schema of a `db.wasm` as well. A class of your own that owns the tables stays in Rust or TypeScript
  ([the client](../database.md#python-go-c-and-zig), [#1092](https://github.com/WasmKeep/wasmkeep/issues/1092)).

### Changed

- **A node gives back the memory that compiling a component took,** at a start without its cache and at a deploy. It kept it for
  as long as it ran. Three deploys of a Python component of 19 MB took a node from 82 to 845 MB; now to 283. After a start
  without the cache, a node with that component holds 201 MB instead of 587; in TypeScript 94 instead of 229
  (QuickJS) and 203 instead of 718 (StarlingMonkey), in Go 86 instead of 188, in Rust 44 instead of 61. The new server
  is enough.

### Fixed

- **TypeScript on QuickJS, the default engine: `Math.random()` gave the same numbers in every actor and to every request of
  a front.** A component is a snapshot that the build takes, and the generator was in it. So the first id that a front made
  was the same for every visitor, until the next build. It has been so since 0.1.0. `Math.random()` is now seeded by
  the host in each instance, and `crypto.randomUUID()` and `crypto.getRandomValues()`, which QuickJS did not have, are
  there. Components built for StarlingMonkey, and those in other languages, were right.
  - **Who is concerned:** an app that makes ids, tokens, invitations or keys from `Math.random()`, or through a package that
    does; and one that samples or picks a shard, a leaf or a waiting time with it: all picked the same.
  - **What to do:** build your TypeScript components with this version and deploy them; a new server alone does not mend
    it. **Replace every token and secret that was made with `Math.random()`:** they can be guessed. Make new ones
    with `crypto`, inside a handler. Look for ids that were given twice.
  - WasmKeep's own patterns (maps, queues, workflows, rooms) did not use it. The page-views example did: all its views went
    to one leaf.
  - What the top of a module draws or reads from the clock is still fixed by the build, in TypeScript and in Python
    ([what a build freezes](../languages.md#random-numbers-and-what-a-build-freezes)).

- **A REAL that the Rust SDK sends as text is the same number at the other end, also for 46 powers of two** and their
  negatives, for example 2^-24, 2^-44 and 2^89 (none between 2^-23 and 2^88). It wrote digits that read back as the
  double just nearer to zero: off by the last bit, about one part in 10^16, without an error. Since 0.4.2, in two
  places: a [database kept by one actor](../database.md), for a value that a Rust client sent, and for one that
  a Rust class answered, whatever the language of the other side; and a number in the request of a typed client in
  Rust. The TypeScript SDK, an actor's own `storage`, and the command line's output were right.
  - **What to do:** build the components that use them with this version, and deploy them. A value that a Rust client
    stored stays as it was written: write it again if the last bit matters to you. One that a Rust class only
    read was stored right.
- **A big room (preview) mends itself when its parts do not agree,** in Rust and TypeScript. After a restore or a delete of its
  pusher, an edge or its directory, and rarely after a restore of the whole app (a backup copies each actor at its own
  moment, and the room could be adding or removing an edge just then), some clients were refused for good, or were
  connected and heard nothing. The room's history had every message. The pusher now compares its list with the directory's. The one
  with the later changes holds, and each edge gets its range again: within seconds after the pusher or the whole app
  was put back and runs again, within about a minute and a half otherwise
  ([how](../designing-for-hot-actors.md#when-some-clients-cannot-join-or-hear-nothing)).
  - **What to do:** build the room's classes with this version, and deploy them. A new server alone does not mend it.
    It does not mend a room whose pusher **and** directory you put back by hand beside an edge that still has clients:
    those hear nothing until they connect again.
- **A deploy lifts the hold of no sharded map that it leaves out.** With several maps of a class held
  (`WASMKEEP_SHARD_HOLD=users,orders`), the check that 0.20.0 describes let a deploy or a rollback through that named fewer of them, another
  one, or none after the `=`, for example from an older copy of the file. The others took writes again, also in the middle
  of a repair. It is refused now, and says which maps it would open. `--lift-hold CLASS/MAP` is new and lifts one;
  `--lift-hold CLASS` still lifts every map that the new configuration does not name. The plan of a deploy says which
  maps it holds and which it opens. With `--replace-lost-version` nobody knows what was held: it says so.
  - **What to do:** use this version for `wasmkeep deploy`, in CI too. The nodes and your components need nothing.
- `db.Client` and a database class in TypeScript refuse a body that starts with a byte order mark, and an error whose
  text holds half of a surrogate pair is shown as it came, as in Rust. No SDK sends either.
