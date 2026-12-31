# Ledger: checking that no acknowledged write is lost

The ledger guest, a load generator and a checker, to show that a write a
node acknowledged is still there after a node is killed, restarted or
upgraded. A counter cannot show it, because its increments are
interchangeable; here every write carries an id, and the ids are compared.

- `bench/ledger` is the guest (this directory).
- `bench/ledgerload` is the generator (`ledgerload run`) and the exporter
  (`ledgerload export`).
- `bench/ledger_check.py` reads the generators' logs and the exports and
  checks them. `bench/test_ledger_check.py` is its unit test.

## The guest

Each actor name is its own ledger, a table of `(seq, id)` with a UNIQUE
constraint on `id`.

| Request | Answer |
| --- | --- |
| `POST ACTOR/op?id=ID` | `200` and the operation's `seq`. One `exec-durable` statement inserts `(next seq, ID)`; the next number is computed in the same statement. An id already present answers its existing `seq` and inserts nothing, so a client may send it again. |
| `GET ACTOR/export` | every `seq id` line, in `seq` order |
| `POST ?t=N`, `GET` | the token API of the cluster comparison, unchanged |

An id is 1 to 128 characters of `A-Za-z0-9._-:`. A request for an id already
present still waits for a durable write (it touches the row without changing
it), so a retry is never answered before the first write is durable.

The class's `writes` mode decides what "durable" means: `strict` waits for
the bucket, `peer-held` waits for a second node
([project file](../../docs/reference/project-file.md), [what saved
means](../../docs/build/what-saved-means.md)). To run it in each, deploy the same
component as two classes with different `writes`:

```toml
[classes.ledger]
component = "bench/ledger/target/wasm32-wasip2/release/ledger.wasm"
access = "open"

[classes.ledgerheld]
component = "bench/ledger/target/wasm32-wasip2/release/ledger.wasm"
access = "open"
writes = "peer-held"
```

The generator's `--path` then names the class (its URL path, before the
actor name, with or without the leading slash): `actor/ledger` or
`actor/ledgerheld`.

## Build

```sh
cargo build --release -p wasmkeep-cli -p wasmkeep-ledgerload
(cd bench/ledger && cargo build --release --target wasm32-wasip2 --locked)
```

## Run

One node, for a first try (data under `target/`):

```sh
target/release/wasmkeep serve \
  --actor ledger=bench/ledger/target/wasm32-wasip2/release/ledger.wasm \
  --data-dir target/ledger-run/n0/data --cache-dir target/ledger-run/n0/cache \
  --listen 127.0.0.1:8081
```

Send operations. Each of `--actors` actors sends `--rate` operations a
second for `--duration` seconds, to the nodes in turn:

```sh
target/release/ledgerload run \
  --target http://127.0.0.1:8081 \
  --path actor/ledger --actors 4 --rate 2 --duration 30 \
  --gen g0 --log target/ledger-run/g0.log
```

Repeat `--target` for each node of a cluster. Run several generators
against the same ledgers by giving each its own `--gen` and its own `--log`:
ids are `GEN-ACTOR-N`, so they never meet.

The log has one line per event, the time in Unix seconds:

```text
sent <time> <actor> <id>             the first attempt of an operation
ack  <time> <actor> <id> <seq>       the node answered with a number
err  <time> <actor> <id> <reason>    an attempt failed and is retried
```

A failed attempt (a refused or dropped connection, a timeout, a 5xx such as
a `503` while a node restarts) is sent again with the same id, to the next
target, after `--retry-ms`, until it is acknowledged or `--give-up-secs`
have passed. Kill a node, or upgrade the nodes one by one, while it runs:
the `err` lines show the retries, and the idempotent write makes them safe.
For a soak, give `--duration` hours and a low `--rate`.

## Export and check

When the generators have finished (and the nodes are up), export every
actor's table, then check:

```sh
target/release/ledgerload export \
  --target http://127.0.0.1:8081 \
  --path actor/ledger --actors 4 --out-dir target/ledger-run/export

python3 bench/ledger_check.py \
  --log target/ledger-run/g0.log --exports target/ledger-run/export
```

`--actors` and `--actor-prefix` must be the generator's. The checker
exits 0 only if, for every actor:

- every acknowledged id is in the export exactly once, with the number it
  was acknowledged with;
- no id is in the export that was never sent to that actor;
- no id and no number is in the export twice;
- the numbers run 1, 2, 3 and so on, with no hole.

An id that was sent and not acknowledged (the generator was cut off, or gave
up) may be in the export or not, and is counted either way. The summary
prints, with each count that must be zero marked `(0)`:

```text
acknowledged and found:            224
acknowledged and missing (0):      0
present but never sent (0):        0
duplicates (0):                    0
sequence holes (0):                0
sent, not acknowledged:            0
  present:                         0
  absent:                          0
attempts that failed (retried):    connect:connection x44, read:connection x4
PASS
```

## Tests

```sh
python3 -I bench/test_ledger_check.py
```

`scripts/check.sh` runs it when the checker or its test changes.

## One busy ledger

Use a strict class. `POST ACTOR/batch?ids=x,y` takes one to ten distinct
IDs. The comma-separated list is limited to 1,024 bytes. The ID rules
above apply. A malformed list returns 400 before any write. The guest
uses one transaction and one durable commit. It returns one `seq id` line
per input on success. A retry can mix old and new entries. A repeated
ID keeps its number. `GET ACTOR/head` returns the largest number or zero.

On the node above, use a fresh actor name for each test.

```sh
target/release/ledgerload hot --target http://127.0.0.1:8081 \
  --actors 1 --actor-prefix hot --mode queued --writers 10 --half-reads \
  --duration 60 --log target/ledger-run/hot.log
```

Each writer waits for its answer. `single` uses the existing operation
route. `prefilled` submits ten ready IDs per writer. `queued` allows one
request in flight. It sends the first ID immediately and takes adjacent
waiting IDs up to both limits. A GET ends the group. At most 64 writers
can each have one pending job. In queued mode each holds at most one
128-byte ID. Retries keep the group and its IDs. Use `--give-up-secs`
and `--timeout-ms` to limit retries and each attempt.

The generator always uses fresh IDs within a run. Use a distinct `--gen`
for a second run on the same actor. It checks every ID and number before
writing a single acknowledgement line for a group. In the example the
first number belongs to x and the second to y.

```text
sent-batch 1.0 hot0 x,y
ack-batch 1.1 hot0 x,y 1,2
```

The checker expects these fresh groups in input order with consecutive
numbers. Even if no answer arrived, it rejects a partial group. The old
single-ID log still works. An `err` counts one failed attempt. Reads have
no write ID. They appear in the CSV statistics.

See [the local run](../results/2026-12-28-a2bf5d02-dirty-hot-ledger/README.md)
for the delay proxy, repeated trials and bucket cost estimate.
