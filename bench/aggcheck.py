#!/usr/bin/env python3
"""Checks an aggregation tree's root against what `aggload` logged.

Reads the logs of `aggload run` and `aggload probe` (`--log`, repeatable),
then, through the page-views front (`--target`), the root's counts:
`GET /counts` page by page (`?after=`) and `GET /stats`. For each series it
compares the root's count with the adds the logs show acknowledged (`ack`)
and those with no answer (`unknown`):

- **never above**: every series (`total`, each page, `paid`) at most
  acknowledged plus unknown;
- **exact** (unless `--lossy`): `total` and each page at least
  acknowledged, so equal to it when unknown is 0. With `--lossy` (nodes
  killed: plain adds may be lost) the shortfall is reported, not failed;
- **durable**: `paid` at least its acknowledged count, always;
- **gaps**: the root's `gaps` is 0.

The probe's visibility latencies (`visible` lines) are summarized, and the
check fails when their p99 is above `--visible-p99` seconds (when given):
an acknowledged probe add never seen (`not-visible`) counts as a sample
later than any bound. A probe add sent (`probe-sent`) with no outcome
logged (the probe was stopped while it waited) counts as unknown. Probe adds that name their leaf
(`aggload probe --leaves N`) are also summarized for the leaves under a
middle (leaf 64 and above).

Nothing is excluded by hand: a series at the root that no log names (a
probe or generator of another run adding to this app) fails `above`, and is
listed in `unlogged`, so the report says where it came from.

With `--settle SECS`, the root is read again every `--every` seconds until
every check passes or SECS have passed (a tree catching up after
overloaded steps); the report's `settled_s` is how long that took, `null`
when it never passed.

    python3 bench/aggcheck.py --log run-a.ndjson --log probe.ndjson \\
        --target http://HOST:PORT [--wait 10] [--settle 600] [--lossy] [--visible-p99 6] \\
        [--json report.json]

Exit status 0 when every check passes, 1 when one fails, 2 when the logs or
the front cannot be read. `bench/test_aggcheck.py` is its test.
"""

import argparse
import json
import math
import sys
import time
import urllib.error
import urllib.request


# A leaf numbered 64 or above reports to a middle (ADR 0047).
FAN_IN = 64


class Bad(Exception):
    pass


def read_logs(paths):
    """Returns (series, probes): series maps a series name (`total`,
    `page:<p>`, `paid`) to {ack, unknown}; probes lists the probe lines."""
    series = {}
    probes = {"visible": [], "visible_under_middle": [], "not_visible": 0, "errors": 0,
              "acked": 0}

    def bump(name, outcome):
        rec = series.setdefault(name, {"ack": 0, "unknown": 0})
        if outcome in rec:
            rec[outcome] += 1

    sent, resolved = set(), set()
    # k161 patch (2026-12-19): each probe log's adds go to that log's page, not to the last log's.
    page_of, acked_by = {}, {}
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise Bad(f"{path}:{number}: not JSON: {error}") from None
                kind = event.get("t")
                if kind == "add":
                    bump("total", event["outcome"])
                    bump(f"page:{event['page']}", event["outcome"])
                elif kind == "paid":
                    bump("paid", event["outcome"])
                elif kind == "start" and event.get("probe"):
                    probes["page"] = event["page"]
                    page_of[path] = event["page"]
                elif kind == "probe-sent":
                    sent.add((path, event["n"]))
                if kind in ("visible", "not-visible", "probe-err") and "n" in event:
                    resolved.add((path, event["n"]))
                if kind == "visible":
                    probes["visible"].append(event["visible_s"])
                    if (event.get("leaf") or 0) >= FAN_IN:
                        probes["visible_under_middle"].append(event["visible_s"])
                    probes["acked"] += 1
                    acked_by[path] = acked_by.get(path, 0) + 1
                elif kind == "not-visible":
                    probes["not_visible"] += 1
                    probes["acked"] += 1
                    acked_by[path] = acked_by.get(path, 0) + 1
                elif kind == "probe-err":
                    probes["errors"] += 1
                    # A probe add without an answer may still count.
                    if event.get("outcome") == "unknown":
                        bump("total", "unknown")
                        bump(f"page:{page_of.get(path, '?')}", "unknown")
    unresolved = sent - resolved
    probes["unresolved"] = len(unresolved)
    for path, _n in unresolved:
        bump("total", "unknown")
        bump(f"page:{page_of.get(path, '?')}", "unknown")
    for path, n in acked_by.items():
        page = page_of.get(path)
        if page is not None and n:
            for name in ("total", f"page:{page}"):
                series.setdefault(name, {"ack": 0, "unknown": 0})["ack"] += n
    return series, probes


def fetch_json(url, timeout, give_up):
    end = time.time() + give_up
    while True:
        try:
            with urllib.request.urlopen(url, timeout=timeout) as answer:
                return json.loads(answer.read().decode())
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as error:
            if time.time() >= end:
                raise Bad(f"{url}: {error}") from None
            time.sleep(1)


def read_root(base, timeout, give_up):
    """The root's counts: {series: count} and its stats."""
    counts, after = {}, None
    while True:
        url = f"{base}/counts" + (f"?after={after}" if after else "")
        page = fetch_json(url, timeout, give_up)
        counts["total"] = page["total"]
        counts["paid"] = page.get("paid", 0)
        for entry in page["pages"]:
            counts[f"page:{entry['page']}"] = entry["views"]
        if not page.get("more") or not page["pages"]:
            break
        after = page["pages"][-1]["page"]
    stats = fetch_json(f"{base}/stats", timeout, give_up)
    return counts, stats


def percentile(values, q):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, math.ceil(q * len(ordered)) - 1))]


def judge(series, counts, stats, probes, lossy, visible_p99):
    problems, short = [], {}

    def bad(kind, text):
        problems.append(f"{kind}: {text}")

    unlogged = sorted(name for name in counts if name not in series and counts[name])
    for name in sorted(set(series) | set(counts)):
        rec = series.get(name, {"ack": 0, "unknown": 0})
        have = counts.get(name, 0)
        if have > rec["ack"] + rec["unknown"]:
            bad("above", f"{name} {have} > acknowledged {rec['ack']} + unknown {rec['unknown']}")
        if have < rec["ack"]:
            if name == "paid":
                bad("durable_lost", f"paid {have} < acknowledged {rec['ack']}")
            elif lossy:
                short[name] = rec["ack"] - have
            else:
                bad("short", f"{name} {have} < acknowledged {rec['ack']}")
    if stats.get("gaps", 0) != 0:
        bad("gaps", f"the root's gaps is {stats['gaps']}")
    # An add never seen is later than any bound.
    p99 = percentile(probes["visible"] + [math.inf] * probes["not_visible"], 0.99)
    if visible_p99 is not None and p99 is not None and p99 > visible_p99:
        bad("visible_late", f"probe p99 {p99} s > {visible_p99} s "
            f"({probes['not_visible']} acknowledged adds never seen)")
    total = series.get("total", {"ack": 0, "unknown": 0})
    return {
        "ok": not problems,
        "problems": problems,
        "counts": {
            "series": len(set(series) | set(counts)),
            "total_root": counts.get("total", 0),
            "total_ack": total["ack"],
            "total_unknown": total["unknown"],
            "paid_root": counts.get("paid", 0),
            "paid_ack": series.get("paid", {}).get("ack", 0),
            "paid_unknown": series.get("paid", {}).get("unknown", 0),
            "short_total": sum(short.values()),
            "short_series": len(short),
            "gaps": stats.get("gaps"),
        },
        "short": short,
        "unlogged": unlogged,
        "visible": {
            "n": len(probes["visible"]),
            "p50_s": percentile(probes["visible"], 0.5),
            "p99_s": None if p99 is None or math.isinf(p99) else p99,
            "p99_never_seen": p99 is not None and math.isinf(p99),
            "max_s": max(probes["visible"]) if probes["visible"] else None,
            "under_middle_n": len(probes["visible_under_middle"]),
            "under_middle_p99_s": percentile(probes["visible_under_middle"], 0.99),
            "not_visible": probes["not_visible"],
            "probe_errors": probes["errors"],
            "probe_unresolved": probes.get("unresolved", 0),
        },
        "stats": stats,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--log", action="append", required=True)
    parser.add_argument("--target", required=True, help="the front, http://HOST:PORT[/PATH]")
    parser.add_argument("--wait", type=float, default=10.0, help="seconds to wait before reading")
    parser.add_argument("--settle", type=float, default=0.0,
                        help="read again until every check passes, for up to this many seconds")
    parser.add_argument("--every", type=float, default=5.0, help="seconds between reads (--settle)")
    parser.add_argument("--lossy", action="store_true", help="plain adds may be lost (kills)")
    parser.add_argument("--visible-p99", type=float, help="fail when the probe's p99 is above (s)")
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--give-up", type=float, default=60.0)
    parser.add_argument("--json", help="write the report here too")
    args = parser.parse_args(argv)
    try:
        series, probes = read_logs(args.log)
        time.sleep(args.wait)
        started = time.monotonic()
        reads = 0
        while True:
            counts, stats = read_root(args.target.rstrip("/"), args.timeout, args.give_up)
            reads += 1
            report = judge(series, counts, stats, probes, args.lossy, args.visible_p99)
            waited = time.monotonic() - started
            if report["ok"] or waited >= args.settle:
                break
            time.sleep(min(args.every, max(0.0, args.settle - waited)))
    except Bad as error:
        print(f"aggcheck: {error}", file=sys.stderr)
        return 2
    report["settled_s"] = round(waited, 3) if report["ok"] else None
    report["reads"] = reads
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2)
    for problem in report["problems"]:
        print(problem)
    print(json.dumps({k: report[k] for k in ("ok", "settled_s", "counts", "visible")}))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
