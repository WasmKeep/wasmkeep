# 0066. What two SDK releases share

- Status: accepted, 2026-12-29. The rules for tables hold from 0.26, the rest from 0.27.
- Amends [ADR 0015](0015-kv-and-queues-as-sdk-patterns.md), [ADR 0019](0019-workflows-as-an-sdk-pattern.md)

## Context

An app's classes are built one by one, with the SDK of their day, in one of eight languages. Two things outlive a build:
the pattern tables in an actor's database, and the bytes that a class and its callers exchange. Each meets another SDK:

- **in a rollout**: one actor runs the new code, then the old on another node, then the new;
- **after a rollback**: the old code opens what the new one left;
- **between classes**: a front of 0.27 calls a queue of 0.25, or the other way round, for as long as nobody builds both;
- **after a move** of a class to another language.

A mix must work, or fail with a message that says what to do. The worst is a third way, to be misread without a word. We looked
for it by running releases against each other: components of 0.25.0 and of 0.26 in turn on the same queue, and TypeScript's clients of
0.15, 0.16, 0.19, 0.22, 0.25 and 0.26 against one file of requests and answers, which 0.25.0's Rust code reads and writes too.

**What we found.**

1. *Tables.* 0.26 adds the first column to a form. 0.25.0 opens it and works (see the
   [rule](../build/languages.md#the-sdks-own-tables)). Nothing is lost.
2. *Workflow values.* Rust and TypeScript write the same three tables, and different bytes in them. A class that moves from one to the other
   reads the results of the steps that are done as its own. If they happen to decode, the workflow goes on with wrong values.
3. *Wires.* The bytes of the key-value store, the queue and workflows have not changed since 0.15. Every mix of releases works. But
   the next change has two traps:
   - A class answers a path that it does not know with `404`. To a key-value client `404` says *no such key*, and to a workflow client *no such
     instance*. A newer client would take "I am too old for this" for an answer about the data.
   - A class ignores a header and a query parameter that it does not know. A newer condition on a write would be dropped, and the write made.
4. *Dead letters.* A client gets the oldest that fit in 16 MiB, and there is no way to ask for those after them, nor to delete one. With enough of
   them, or a few large ones, the rest cannot be seen.

## Decision

### 1. Tables

The rule is in [languages.md](../build/languages.md#the-sdks-own-tables): a column more with a default keeps the version, all else raises it. Two tests hold
each release to it: `conformance/schema/tables-0.25.0.json` has the statements of 0.25.0 for every form, and a form of the same version
must have all of its columns, and no other one that an `INSERT` of 0.25.0 cannot leave out. It reads the `CREATE` statements. A
column added by `ALTER TABLE` needs a test that runs the older statements on the new table, as the queue has: SQLite takes one without a default while the table is empty. Each release that changes a form adds such a file.

### 2. The mark of a workflow's values

A row in `wasmkeep_schema` says whose values an instance has: the pattern `workflow.values.rust` or `workflow.values.typescript`,
version 1.

- **It is written with the first instance**, in the same durable write, in place of any row of the kind. An actor without an instance gets none, and one
  that stands there says nothing. An older SDK does not look at it: it would start an instance beside a row that an `init` had left, and
  the SDK of that row would later take the instance for its own.
- **It is read before each use of an instance**: in `init`, for each request, and when a run starts or resumes. The `init` alone is not enough. The host
  remembers for which build it ran, and skips it for that build after a replacement by another one that was broken off.
- **A class refuses**, and changes nothing, when an instance is stored and the row is another SDK's, or a later version of its own: *"this workflow
  instance's values were written by the SDK for typescript, and this class is built with the one for rust, which cannot read them: let the class
  before it finish its instances, and give this one another name"*. A run that is refused is tried again after the longest backoff.
- **An instance without a row is left alone.** Nothing says who wrote it. To claim it would turn a class that was moved together with this
  release away from its own old values. Such instances end by themselves, with their retention.

| Who opens it | An instance without a mark | One with its own mark | One with the other's |
| --- | --- | --- | --- |
| An SDK before 0.27 | As before | Works: it asks for the row of `workflow` alone | Misread, as before |
| 0.27 | Works, unmarked until its end | Works | Refused, and nothing is changed |

Going back from 0.27 needs nothing. There is no order for a rollout.

*Not chosen.* **A column in `wasmkeep_schema`:** the SDKs for Go, Python and C fill that table by position, so an insert of theirs would fail.
**Another version for each language:** the SDK before would refuse all of its instances after a rollback. **Conversion:** a `Stored` type is the app's own.

### 3. The wire between classes

**`v1` in a path stands for its bytes, for good.** They are written down in `conformance/patterns/helpers-0.25.0.txt` for the key-value store,
the queue and workflows, as they are for the [other patterns](../../conformance/patterns/README.md), and the SDKs' tests read them. From this follows:

- **Something new gets a path of its own**, under `v1`: never a header, a parameter or a field more on a path that is there. A class that is older
  answers it with an error and does nothing. One answer may grow: every SDK ignores what follows the positions in a workflow's status, so a later one can
  say more there, if a client can do without it. For each of the others there is an SDK that refuses more bytes than it knows. A new *state* cannot come that way: a client refuses one that it does not know.
- **A change of what is there gets `v2`** beside `v1`, and classes serve `v1` for as long as an SDK that speaks it can be in an app.
- **From 0.27 a class answers a path under its own prefix that it does not know with `501`**, and the text *"this queue is built with an SDK that does
  not know POST wasmkeep-queue/v1/x: build its class again with the SDK of its caller, or a later one"*. `404` stays for keys and instances. The same for
  the store and for workflows. Nothing was done, and a client from 0.27 takes it for a refusal. One before 0.27 does so for a read alone. For a write it takes
  `501` for a failed call that may have been done, as it does with any status that it does not know. No such client calls a path that an
  older class lacks, so it can meet this only behind an app that passes calls on.
- **`GET wasmkeep-kv/v1/list*` stays reserved.** Up to 0.26 the store answers every path that begins with `list` as `list`, so a later
  `list/page` would get an ordinary listing from it, and no error. Something new for listings begins with another word.
- **A client that calls a path added after 0.26 knows the `404` of an older class by its bytes**, `not a queue operation` and a newline, before it trims or decodes them, and says *"the queue's class is built with an SDK before 0.27,
  which cannot do this: build it again and deploy it"*, as a refusal.

One answer was added to a path in 0.26, by an older rule: a value of the store too large for one answer with its frame gets a `206` and is
read in a second call. Before, that read failed on both sides, and an older client refuses the `206`: nobody misreads it.

No SDK that is out has to change: what it calls, every class answers.

The other wires have their own version already: a step handler says `x-wasmkeep-steps: 1` with its limits, the aggregation tree and the sharded map are frozen
from 0.16, and a room's pusher and edges say when one of them is too old to disconnect a client.

### 4. Dead letters

Two new paths, by the rule above. `GET dead` stays as it is.

| Path | Request | Answer |
| --- | --- | --- |
| `GET wasmkeep-queue/v1/dead/page?failed_at=T&id=I&limit=N` | The place of the last one that the caller has; `0` and `0` to begin. All three are needed: without a place, a loop would never end, and a limit of 0 would look like the end: `400` | Those after it, in the order (`failed_at`, `id`), as many as fit. None: that was the end. The bytes of `GET dead`, and after each letter a number: 1 if its body is left out, or 0 |
| `POST wasmkeep-queue/v1/dead/delete` | The ids, at most 1,000, framed as counts | For each id, 1 if it was there. In one durable write |

The page has at least one letter if there is one. A body that no call can carry is left out, as in 0.26, and the letter says so: every client has a field for it, `body_omitted`.
In `GET dead`, whose bytes cannot change, a client sees it by an empty body with a reason that begins with `too large: `. Of a reason, both give the first 8 KiB: before 0.26 the queue stored
what a consumer answered whole, and one of those could fill a page and hold up all after it. What is stored stays as it is.

**A page goes on over the letters that are there.** One that comes while somebody pages can have its place before the caller's: an older message that dies in the same millisecond, or after a
clock was set back. Who follows new ones starts again from (0, 0). A sequence of its own for the dead would promise more, at the price of a column that an older SDK does not fill.

A new index, `wasmkeep_queue_dead_order`, begins a page in the middle without reading the bodies before it; an older SDK keeps it right without knowing it. **The queue does
without it if it must**: it can start, work and delete with a full database. The `init` makes the index when there is room, and when there are at most 250,000 letters with at most 512 MiB.
Otherwise pages are slower and the same, and the `init` of a later build tries again.

The limits come from a measurement of the CPU time that an event has for SQL, 2 s by default (the node's own database layer, release build, a desktop processor of 2022, 2026-12-29):

| Letters, body | To count them | To build the index | A page of 100 without it | With it |
| --- | --- | --- | --- | --- |
| 100,000 of 100 bytes | 9 ms | 23 ms | 15 ms | 0.5 ms |
| 100,000 of 2.6 KB (247 MiB) | 98 ms | 109 ms | 202 ms | 0.5 ms |
| 250,000 of 100 bytes | 19 ms | 63 ms | 36 ms | 0.3 ms |
| **250,000 of 2.1 KB (500 MiB)** | 233 ms | 281 ms | 482 ms | 0.5 ms |
| 512 of 1 MiB (512 MiB) | 0.3 ms | 123 ms | 321 ms | 33 ms |
| 1,000 of 1 MB (953 MiB) | 1 ms | 205 ms | 633 ms | 30 ms |

At both limits at once the `init` takes a quarter of the 2 s, so a machine at a quarter of that speed still does it. Above them a page reads every letter each time. On a slow machine
with a database near 1 GiB that can take all of the event's time, and the page fails. Letters can still be deleted by their ids.

An operator can give an app much less than 2 s. A statement that uses up the time fails, and so does every one after it in the same event. So the index is the last thing that
the queue's `init` does. An app that has statements of its own in its `on-init` puts them before it.

| | Rust | TypeScript | Go | Python | C | Zig | D | MoonBit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Page | `dead_letters_after` | `deadLettersAfter` | `DeadLettersAfter` | `dead_letters_after` | `wk_queue_get_dead_letters_after` | `deadLettersAfter` | `deadLettersAfter` | `dead_letters_after` |
| Delete | `delete_dead_letters` | `deleteDeadLetters` | `DeleteDeadLetters` | `delete_dead_letters` | `wk_queue_delete_dead_letters` | `deleteDeadLetters` | `deleteDeadLetters` | `delete_dead_letters` |

A new client on a class before 0.27 gets the error of part 3 from both. An old client on a new class does not see a difference.
Who may call them is who may lease: whoever can acknowledge a message can also delete it. To send a dead letter again, a caller sends its body as a new message and then deletes it. **Not one whose body was left out**: that
would send an empty message and delete the only copy. The queue's own class has the whole body, and recovers it first. A
move in one step is left out: it would need a rule for its attempts, and nobody has asked.

### 5. What no form lists

These are outside the check, and stay so:

- **Indexes.** SQLite keeps an index right whoever writes, so a missing one costs time and an unknown one costs a little at each write. None of them is
  `UNIQUE`: one that is would make an old SDK's write fail, and is no additive change. `CREATE INDEX IF NOT EXISTS` goes by the name alone. So an index
  that changes gets a new name, and the init drops the old one.
- **`wasmkeep_pusher_idle`**, the place where a pusher's children stood when it went idle. It only says where the first pull after a cold start begins.
  A child that is elsewhere answers its own place, and one behind it asks for what it missed; a place that the room refuses is dropped; and without a table, or with one that cannot be read, the first round goes without ([ADR 0040, section 13](0040-directory-broadcast-groups-and-the-reconnecting-room.md#13-the-pusher-amended-2026-11-20)).
  So neither an older nor a newer SDK's row can lose a message. Another meaning gets another table.
- **`wasmkeep_room_confirm`**, which says by being there that a room waits for the durable write. Each `init` creates or drops it anew.

## Consequences

- An app never has to build all of its classes at once.
- A class that moves to another language is told so in place of going on with wrong values, once its instances were started by 0.27.
- The first message about a mix that cannot work is one that names the class to build again.
- Every release adds its fixtures. That is the price for a rollback that somebody has run.

## Tests

- Built: `queue::upgrade_tests`, `queue::wire_tests`, `schema::tests::release_tests`; `schema.test.ts`, `helpers-wire.test.ts` (the clients of all three),
  `kv::wire_tests`, `workflow::wire_tests`.
- `workflow-values.json` (`workflow::store::values_tests`, `workflow-runner.test.ts`): who opens which instance by its init, its answers and its runs, and what a start writes.
- `helpers-0.27.0.txt`: the unknown path of each class, put to the handler of that class, the two new paths, what each client reads, and its error on a class of 0.25. Read by the tests of all
  eight SDKs. `dead_letters_are_paged_and_deleted` runs both on a node.
- `queue::dead_tests`: reasons and bodies at the size of a call, a full database, letters that come meanwhile.
