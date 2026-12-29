# Two apps sharing SQLite workers

Run from the repository root on four quiet CPUs. Allow several minutes.
Use the local Rust test prerequisites, cargo-nextest, Python 3 and Linux
`taskset`. Choose four CPUs available to the process. Use a fresh file.

```sh
nice -n 15 taskset -c 0-3 env CARGO_BUILD_JOBS=4 RAYON_NUM_THREADS=4 \
  python3 bench/sql-pair/run.py bench/results/local-sql.csv
python3 bench/sql-pair/report.py bench/results/local-sql.csv
```

The runner builds offline once. Each row runs a fresh test process.
The [workload](../../crates/wasmkeep-server/tests/cluster/sql_pair.rs)
uses the server test profile with optimized SQLite, loopback HTTP,
the two-app supervisor and an in-memory bucket. Both tenants use the
same app name. No cloud service or credentials are needed.

B sends 60 short reads and 20 durable increments per second for five
seconds. Measure from each scheduled time to the full response. Count
late starts too. After a clean stop, restore B from the bucket in an
empty directory. Check every returned counter value against the full
sequence up to the restored value. This does not simulate a crash.

A runs one request per actor at a time. Each new sort starts as soon
as its predecessor answers. The five rounds alternate forward and
reverse order. Use `--rounds 1` for a quick check.

| Mode | Work beside B | SQL limits |
|---|---|---|
| `solo` | None | Node defaults |
| `one` | One actor sorting | Node defaults |
| `default` | Eight actors sorting | Node defaults |
| `budget` | Eight actors sorting | A gets 40 ms per event |
| `both` | Eight actors sorting | A gets 40 ms and two slots |
| `solo_capped` | None | B gets 40 ms and two slots |
| `wide` | One actor sorting wide rows | Shared SQLite heap of 64 MiB |

The CSV records A's completions, quota refusals, other errors and
charged SQL milliseconds, including the final calls that drain.
B's p50 and p99 are nearest ranks in microseconds. Its error count
includes any quota failures. The lease delay is the largest observed
gap between consecutive lease dates above the 100 ms renewal interval,
across both apps. A 10 ms poll can miss a renewal and overstate a gap.

The runner checks one-minute load every quarter second. It waits above
12, marks any affected row `disturbed` and repeats it. The report uses
only complete rounds with clean rows. It shows medians, the p99 range
and the worst lease delay. Treat a lost write or an error as a failure.
Look for a lower p99 than under default contention and less than twice
the solo p99. Check that capping B alone adds at most 5% to its p99.

To check solo overhead again, run the two cases back to back.

```sh
nice -n 15 taskset -c 0-3 env CARGO_BUILD_JOBS=4 RAYON_NUM_THREADS=4 \
  python3 bench/sql-pair/run.py bench/results/local-solo.csv \
  --rounds 10 --modes solo solo_capped
python3 bench/sql-pair/report.py bench/results/local-solo.csv
```

Five seconds gives 400 requests. Only four lie above the p99 rank.
For [five longer pairs](../results/2026-12-28-sql-minute.csv), replace
`--rounds 10` with `--seconds 60` and choose a new file. Each sample then
has 4,800 requests. Allow about twelve minutes.

To let long sorts finish, compare the default with two slots for A
and the same node CPU budget. Both cases use eight actors.

```sh
nice -n 15 taskset -c 0-3 env CARGO_BUILD_JOBS=4 RAYON_NUM_THREADS=4 \
  python3 bench/sql-pair/run.py bench/results/local-slots.csv --modes default slots
python3 bench/sql-pair/report.py bench/results/local-slots.csv
```

The [five rounds](../results/2026-12-28-sql-pair.csv),
[solo check](../results/2026-12-28-sql-solo.csv) and
[slot check](../results/2026-12-28-sql-slots.csv) used four logical CPUs
on a shared machine. Other tests ran on separate CPUs. The load check
cannot rule out interference below the cutoff.
