# aggload: adds to an aggregation tree, and what reached the root

A load generator, a probe and a checker for the
[page-views example](../../examples/ts-page-views/README.md), to measure an
aggregation tree ([ADR 0047](../../docs/adr/0047-aggregation-trees-on-the-directory.md))
the way its workload section describes: adds sent through each node's front,
no retry by the generator, every add's outcome logged, and the root's counts
compared with what was acknowledged.

- `aggload run` sends `POST /hit/<page>` (and, with `--paid-rate`,
  `POST /paid`, a durable add) open loop at a fixed rate and logs each add.
- `aggload probe` adds to a page of its own and measures how late the root
  shows each add.
- `bench/aggcheck.py` reads the root through the front and compares it with
  the logs. `bench/test_aggcheck.py` is its unit test.

The front's routes it uses are the example's: `POST /hit/<page>`,
`POST /paid`, `GET /count/<page>`, `GET /counts?after=<page>` and
`GET /stats`. The leaves an add can reach are `LEAVES` in the front's
environment.

## The generator

`aggload run --target http://HOST:PORT --rate R --duration S --log FILE`
starts `R` adds a second for `S` seconds, whether or not earlier ones were
answered (open loop), up to `--max-in-flight` at once (an add due beyond it
is logged `skip` and never sent). Pages `PREFIX0` to `PREFIX(N-1)`
(`--pages`, 1,000 by default; `--page-prefix`, `p`) are drawn with a Zipf
skew (`--skew`, 1.0; 0 is uniform). Each add carries a random
`X-Forwarded-For`, which the front uses as the key that picks the leaf.
Several `--target`s are used round robin. Nothing is retried.

Adds are due every `1/R` seconds. Several generators at the same rate
would send together: give generator `g` of `G` the phase `g/G` written as
a decimal (`--phase 0`, `0.333`, `0.667` for three), or `--phase random`. `--scrape URL` (repeatable: each
node's `http://HOST:9200/metrics`) reads the page at the start and at the
end of the run into `LOG.start-I.prom` and `LOG.end-I.prom`;
`python3 bench/metrics_delta.py --log LOG` gives what each node counted in
between (events by class and outcome, traps included; the mailbox wait by
class; bucket requests, so bucket requests per add). Its percentiles are
bucket bounds: diagnostic only.

The log (`--log`, which must not exist) has one JSON object per line; `time`
is the add's start, in Unix seconds:

| `t` | Fields |
| --- | --- |
| `start` | the settings |
| `add`, `paid` | `page` (`paid` for a durable add), `outcome`, `status`, `ms` (time to the answer), `target` |
| `skip` | `kind`: an add that was due and not sent |
| `scrape` | `at` (`start`, `end`), `url`, `file` (or `reason`) |
| `end` | counts: `sent`, `ack`, `unknown`, `refused`, `unsent`, `skipped` |

`outcome` is `ack` (the front answered `204`), `refused` (a `4xx`: not
counted), `unknown` (a `5xx`, a timeout, or a connection lost after the
request was written: the add may or may not count) or `unsent` (the
connection or the write failed: it does not count). The share of adds
acknowledged and their latency per window give a step of a knee.

## The probe

`aggload probe --target http://HOST:PORT --page probe-CELL --count N --log FILE`
reads the page's count, then `N` times: adds one to its page (no other
generator may use it), waits for the answer, and reads `GET /count/<page>`
every `--poll-ms` (100) until the root shows it. Each add is logged
`visible` with `visible_s`, the seconds from the answer to the first read
that shows it, or `not-visible` after `--give-up-secs` (10); an add with no
answer is logged `probe-err`. One add starts every `--every-ms` at most.
Each add is preceded by a `probe-sent` line, and every line is on disk as
soon as it is logged: an add the probe was stopped in counts as unknown.

`--page` has no default: name it after the cell (`probe-t2s`), so a probe
left running by an earlier cell cannot add to this cell's series unseen
(the checker then reports that page as `unlogged`). With `--leaves N
--min-leaf M`, each add's key is one the tree's route (`Leaves(N)`, `N` the
front's `LEAVES`) sends to a leaf numbered `M` or above, and the lines say
which: `--leaves 256 --min-leaf 64` probes leaves under a middle.

The probe stops, writing an `end` line with `stopped`, after
`--deadline-secs` (by default what `--count` adds can take, plus a minute),
when its standard input closes with `--stop-on-stdin-eof` (run it in the
cell's ssh session, so it ends with the session; not with `ssh -n` or
`< /dev/null`, whose input is closed at once), and, on Linux, with
`--die-with-parent`, when the process that started it exits (run it in the
foreground of the cell's script; not under `nohup … &`).

## The checker

```sh
python3 bench/aggcheck.py --log run-a.ndjson --log run-b.ndjson --log probe.ndjson \
    --target http://HOST:PORT [--wait 10] [--lossy] [--visible-p99 6] [--json report.json]
```

It waits `--wait` seconds (the tree's flushes), reads every page of
`GET /counts` and `GET /stats` through the front, and fails when:

- a series (`total`, a page, `paid`) is above its acknowledged adds plus
  its unknown ones;
- `total` or a page is below its acknowledged adds (a plain add was lost):
  with `--lossy`, when nodes were killed, this is reported per series and
  in all, not failed;
- `paid` is below its acknowledged durable adds, killed nodes or not;
- the root's `gaps` is not 0;
- the probe's p99 is above `--visible-p99` seconds, when given (an
  acknowledged add never seen counts as later than any bound).

A series at the root that no log names is not excluded: it fails as above
and is listed in `unlogged`. An acknowledged probe add never seen counts as
later than any `--visible-p99` bound (`p99_never_seen`). Probe adds whose leaf is 64 or above are also
summarized apart (`under_middle_n`, `under_middle_p99_s`). With
`--settle SECS`, the root is read again every `--every` seconds (5) until
every check passes or SECS have passed: `settled_s` is how long the tree
took to catch up, `null` when it did not.

The root's `/stats` are its own counters; a leaf's pending series and
seals are not exposed through the front, so the checker does not report
them per leaf. Events, traps and bucket requests by class come from the
nodes' metrics (`--scrape` and `bench/metrics_delta.py`).

It exits with status 0 when every check passes, 1 when one fails and 2 when
the logs or the front cannot be read.

## The tree's shape

`LEAVES` in the front's environment sets the leaves the setup route asks
for. Leaves 0 to 63 report to the root, and each further 64 to a middle
(`sum/<tree>.m1`, `.m2`, …; ADR 0047): `LEAVES=256` is 256 leaves under 3
middles and the root. `GET /stats` shows `wanted` and `reached`: wait until
`reached` equals `wanted` before loading the tree.
