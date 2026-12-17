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

The log (`--log`, which must not exist) has one JSON object per line; `time`
is the add's start, in Unix seconds:

| `t` | Fields |
| --- | --- |
| `start` | the settings |
| `add`, `paid` | `page` (`paid` for a durable add), `outcome`, `status`, `ms` (time to the answer), `target` |
| `skip` | `kind`: an add that was due and not sent |
| `end` | counts: `sent`, `ack`, `unknown`, `refused`, `unsent`, `skipped` |

`outcome` is `ack` (the front answered `204`), `refused` (a `4xx`: not
counted), `unknown` (a `5xx`, a timeout, or a connection lost after the
request was written: the add may or may not count) or `unsent` (the
connection or the write failed: it does not count). The share of adds
acknowledged and their latency per window give a step of a knee.

## The probe

`aggload probe --target http://HOST:PORT --page probe --count N --log FILE`
reads the page's count, then `N` times: adds one to its page (no other
generator may use it), waits for the answer, and reads `GET /count/<page>`
every `--poll-ms` (100) until the root shows it. Each add is logged
`visible` with `visible_s`, the seconds from the answer to the first read
that shows it, or `not-visible` after `--give-up-secs`; an add with no
answer is logged `probe-err`. One add starts every `--every-ms` at most.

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
- an acknowledged probe add was never seen, or the probe's p99 is above
  `--visible-p99` seconds.

It exits with status 0 when every check passes, 1 when one fails and 2 when
the logs or the front cannot be read.
