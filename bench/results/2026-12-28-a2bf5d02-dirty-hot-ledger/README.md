# One warm strict ledger on 0.25.0

Base `a2bf5d02` plus the uncommitted benchmark changes. Linux, Ryzen 9
7950X, 32 logical CPUs, Rust 1.99.1. One node and one client on this
shared machine. The bucket was Moto 5.2.5 on loopback. No provider was
contacted. The HTTP proxy from [restore.py](../../restore.py) delayed
each bucket request by the specified amount before forwarding it.
Zero still includes HTTP, Moto and local storage work.

## What changed

These are confirmed IDs per second, median (minimum to maximum).
Each cell has three accepted runs. The runner repeated 16 disturbed
attempts. The 162 accepted runs confirmed 2,623,818 IDs with no timeouts.
The earlier pilot let a writer join the group waiting for its own reply.
All pilot data was discarded before running this matrix.

| Added ms | Writers | Reads | Single | Prefilled | Queued |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 0% | 156.74 (152.56 to 156.93) | 1467.46 (1451.57 to 1479.99) | 155.76 (155.55 to 156.05) |
| 0 | 1 | 50% | 153.57 (152.54 to 154.20) | 1291.15 (1247.90 to 1300.67) | 153.51 (150.26 to 153.64) |
| 0 | 4 | 0% | 145.97 (144.66 to 153.27) | 1392.45 (1382.84 to 1436.70) | 290.10 (281.45 to 300.29) |
| 0 | 4 | 50% | 146.13 (140.58 to 147.07) | 1258.07 (1182.99 to 1265.28) | 192.14 (186.29 to 283.24) |
| 0 | 10 | 0% | 154.97 (136.33 to 155.10) | 1400.31 (1263.82 to 1426.95) | 714.71 (655.94 to 735.66) |
| 0 | 10 | 50% | 149.03 (145.53 to 150.20) | 1265.69 (1244.50 to 1279.91) | 457.63 (432.84 to 465.18) |
| 20 | 1 | 0% | 42.04 (41.97 to 42.66) | 406.42 (405.65 to 410.11) | 42.69 (42.59 to 42.92) |
| 20 | 1 | 50% | 41.95 (40.47 to 42.33) | 387.56 (377.63 to 392.02) | 41.56 (40.30 to 42.20) |
| 20 | 4 | 0% | 41.53 (41.08 to 41.79) | 407.88 (403.51 to 410.13) | 82.28 (81.82 to 82.99) |
| 20 | 4 | 50% | 42.31 (42.25 to 42.53) | 393.02 (386.98 to 397.87) | 82.51 (80.63 to 83.01) |
| 20 | 10 | 0% | 42.12 (40.18 to 42.36) | 401.77 (392.08 to 408.01) | 201.94 (201.90 to 202.41) |
| 20 | 10 | 50% | 41.32 (40.22 to 41.50) | 389.80 (351.70 to 391.86) | 196.95 (196.83 to 197.23) |
| 200 | 1 | 0% | 4.85 (4.83 to 4.86) | 48.36 (48.09 to 48.44) | 4.85 (4.84 to 4.85) |
| 200 | 1 | 50% | 4.84 (4.84 to 4.85) | 47.88 (47.65 to 48.07) | 4.84 (4.83 to 4.86) |
| 200 | 4 | 0% | 4.84 (4.84 to 4.85) | 48.33 (48.28 to 48.41) | 9.69 (9.68 to 9.69) |
| 200 | 4 | 50% | 4.85 (4.84 to 4.85) | 48.04 (48.03 to 48.13) | 9.66 (9.64 to 9.67) |
| 200 | 10 | 0% | 4.85 (4.84 to 4.86) | 48.31 (48.11 to 48.35) | 24.17 (24.10 to 24.24) |
| 200 | 10 | 50% | 4.84 (4.82 to 4.85) | 48.08 (48.02 to 48.14) | 24.04 (23.97 to 24.11) |

No ratio of median rates reached ten. Prefilled came closest at 200 ms.
At 0 ms and half reads, prefilled achieved 8.41 to 8.61 times the single
rate. It still paid for one GET per ID. The test does not isolate the
cost of SQLite, the client or the bucket.

With ten writers at 200 ms and no reads, queued groups usually alternated
one and nine. The client dispatched the nine waiting writers before
the first could rejoin. The median mean size was five. Queued throughput
was 4.98 times single. With a lone writer the queue had nothing to combine.

At 0 ms, four writers and half reads, the queued mean group sizes were
2.00, 1.33 and 1.33. The first run grouped ones and threes. The other
two grouped ones and twos. See the size counts before interpreting the
wide rate range. The test does not establish why the grouping changed.

## Reproduce

Run from the repository root with the toolchain and Moto already cached.
Put the cached Moto environment's bin directory on PATH for the Python
runner, or let it use uvx offline. Use a fresh output directory. A second
invocation resumes the same trial by skipping completed cells.

```sh
cargo build --offline --locked --release -j 8 -p wasmkeep-cli -p wasmkeep-ledgerload
(cd bench/ledger && cargo build --offline --locked --release --target wasm32-wasip2)
out=target/hot-ledger
mkdir -p "$out"
python3 bench/hot.py --output "$out/runs.csv"
python3 bench/hot_summary.py "$out"
```

The [runner](../../hot.py) starts a fresh node with a fresh bucket for
each trial. It loads the Rust ledger, checks overlapping retries and a
rejected list, then warms a single write through the delay. It starts
writers 1 ms apart and runs each cell alone. The order is delays 200, 20, 0 ms,
writers 10, 4, 1, writes only then half reads. Each combination gets
three passes of single, prefilled, queued. The exact load command below uses
the local port selected by the runner. Add `--half-reads` for mixed runs.
The runner uses a fresh temporary log per trial.

```sh
target/release/ledgerload hot --target "http://127.0.0.1:$port" --actors 1 \
  --writers "$writers" --mode "$mode" --duration 60 --log "$log"
```

A writer waits for the reply before continuing. In mixed runs it then
issues one GET per ID, in sequence. Prefilled writers bring ten IDs
at once, then do ten reads. Other writers offer one ID at a time.
Only queued writers share a single flight. A read stops a group.
The GET reads the largest sequence number. Its cost does not grow with
the size of an export. This is a closed loop. Request counts and timing
of reads differ even at equal logical read fractions.

## How to read the files

- [runs.csv](runs.csv) records each attempt. The admission period lasts
  60 seconds. Elapsed time includes draining the last cycle. Confirmed
  IDs per second use that full time. The final head must equal warm-up
  entries plus confirmed IDs. A refused group or a bad reply fails the
  trial. Timeouts count HTTP attempts, including retried ones.
- `b1` through `b10` count successful write requests by size. Mean size
  is IDs divided by groups. The proxy counts all bucket PUT requests
  during load, including snapshots and background work. `puts_id`
  divides that count by confirmed IDs. `requests` includes every method.
  `including_setup` also includes startup, warm-up and shutdown.
- Write latency is per ID from submission through validated reply and
  logging. Queue wait is the part before the client starts the request.
  Read latency is per GET, including any client wait. These are nearest
  rank p50 and p99 in milliseconds. Empty read fields mean no reads.
- The runner records the one-minute load average before and after each
  trial and samples it and machine CPU use about once per second.
  It waits before admission at load 24 or CPU use of 75% or more.
  Peak load at least 32 or busy CPU at least 90% flags a disturbed run.
  It keeps that row and repeats the cell. These are machine-wide signals.
  Other processes are outside the runner's process namespace.
- [summary.csv](summary.csv) gives the median and minimum and maximum
  of the three accepted runs for each metric. Percentiles are summarized
  across runs. They are not calculated from a pooled sample.

## Local recovery check

After the same offline builds, run these separately from the measurements.
The recovery integration test also needs Moto (or its cached `uvx` package).
It runs explicitly, outside the toolchain-free `bench/test_*.py` checker suite.

```sh
python3 -I bench/hot_recovery_test.py
python3 -I bench/test_ledger_check.py
python3 -I bench/test_tenures_check.py
python3 bench/hot.py --smoke --output target/hot-smoke.csv
```

The local kill test stopped the single node with a batch in flight.
An export from the bucket kept the acknowledged pair in both cases.
The new pair was absent when the proxy dropped the upload before Moto.
It was present when the proxy withheld Moto's success reply. The checker
accepted both whole outcomes. Its synthetic test rejects a missing half
even if no sequence number is skipped. This did not test a takeover by
another node.

## Real bucket plan only

```sh
WASMKEEP_COMPARE_BUCKET=s3://example-bucket python3 bench/hot_bucket.py trial \
  --local "$out/runs.csv"
```

This prints the destination and estimated requests without using any
credentials or contacting the bucket. The plan uses an existing bucket,
a user prefix and a fresh random subdirectory. The real service supplies
its own latency. The cost range uses the three sets of local trials,
one set per delay, with setup. It is not a spending cap. The script
requires explicit execution and a new output path to make writes.
It takes AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and any
endpoint or session token from the environment. It would read the node's
bucket counters for real runs. A store call may require multiple HTTP
requests. There is no automatic removal of the created prefixes.
