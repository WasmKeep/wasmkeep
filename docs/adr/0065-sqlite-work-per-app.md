# 0065. SQLite work per app

- Status: accepted, 2026-12-28

## Context

Guest code and SQLite have separate CPU meters. A long sort can use
the whole SQL budget. Even a short budget lets many actors sort at once.
They share the node with apps that make short reads and durable writes.

## Decision

Set either key in a [node file](../reference/node-file.md) entry.
Both take positive integers. Neither needs a cluster port.

- `sql-cpu-budget-ms` lowers the node's SQL budget for one event.
  Reject a value above `--sql-cpu-budget-ms`. The existing meter charges
  all guest statements together, including failed work.
- `max-sql-in-flight` limits concurrent guest SQLite calls. The supervisor
  keeps one FIFO semaphore per tenant and app in this process. All actors
  share it across deploys and runtime restarts. A resident actor runs one
  event at a time and can have only one outstanding wait.

Take a slot before sending work to the blocking pool. For a replicated
durable commit, take it before the replica lock too. Waiting uses the
event's wall time and no SQL CPU. A cut removes the waiter. If a slot
and the deadline arrive together, the deadline wins.

The worker owns the slot. Check at entry that the caller is still there.
A cut while SQLite runs uses the existing statement interrupt. The
worker returns its slot when it exits, even if the guest is already gone.
Drain that worker before reusing its connection. Never replay a statement.

This applies to `query`, `exec` and every form of `exec-durable`.
Release the slot before an upload. Host rollback, capture, alarm work
and flush never need a slot. A cut at commit can leave a committed row.
Keep the commit guard and capture the row once. Roll back an open
transaction before the next event. SQL exhaustion still gives
`quota-exceeded`. After a lost transaction the guest still gets
`not-allowed` until rollback or the next event.

## Measurements

The [local workload](../../bench/sql-pair/README.md) ran on four logical
CPUs. A kept eight actors sorting. B sent 60 reads and 20 durable writes
per second. These are medians from [five rounds](../../bench/results/2026-12-28-sql-pair.csv).
The last column shows the worst extra delay between lease renewals.

| A's limits | B p50 | B p99 | A SQL CPU | Sorts done | Refused | Lease delay |
|---|---:|---:|---:|---:|---:|---:|
| Node defaults | 3.224 ms | 9.184 ms | 18.654 s | 64 | 0 | 27 ms |
| 40 ms | 3.306 ms | 6.851 ms | 18.078 s | 0 | 358 | 18 ms |
| 40 ms and two slots | 2.949 ms | 5.784 ms | 10.138 s | 0 | 204 | 3 ms |

Keep both controls. The budget stopped every long sort. The next call
could start at once. Two slots reduced A's total SQL CPU in every round.
B's p99 fell again in four of five rounds. With both limits it ranged
from 3.668 to 7.797 ms. The machine was shared. Two wide-row runs
crossed load 12. We marked them and repeated them. All 3,500 acknowledged
writes in the clean runs survived a fresh restore. B had no errors.

With the node budget unchanged, [two slots alone](../../bench/results/2026-12-28-sql-slots.csv)
let the sorts finish. The median count rose from 64 to 92. B's median
p99 fell from 7.558 to 4.806 ms. One of the five rounds got worse.
The worst lease delay rose from 8 to 16 ms.

The solo check missed the 5% target. B's median p99 went from 4.030
to 4.557 ms when B had both limits. In [ten more pairs](../../bench/results/2026-12-28-sql-solo.csv)
it went from 4.090 to 3.944 ms. Each case won five times.
In [five one-minute pairs](../../bench/results/2026-12-28-sql-minute.csv)
it went from 4.870 to 4.308 ms. Load was uneven. In round four the
uncapped run reached 31.786 ms at load 11.94. It stayed in the results.
These runs cannot establish a 5% bound.

## Consequences

A slot cap can delay short calls in the same app. Keep the total below
the number of cores if possible. Watch [waits and timeouts](../reference/metrics.md#app-limits).
Neither control reserves CPU or space on SQLite's shared heap.

Omit both keys to keep the node budget and no queue. Each node enforces
its own settings. Remove the keys before a downgrade. No database,
replication or guest interface changes are needed.
