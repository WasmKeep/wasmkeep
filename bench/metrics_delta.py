#!/usr/bin/env python3
"""What a node's metrics counted during one step: the difference between
two reads of its metrics page (Prometheus text), read at the step's start
and end (`shardload run --scrape URL`, `aggload run --scrape URL`).

    metrics_delta.py BEFORE.prom AFTER.prom [--family NAME ...] [--json FILE]
    metrics_delta.py --log run.ndjson [--family NAME ...] [--json FILE]

With `--log`, the pairs are the `scrape` lines of a generator's log (the
`start` and `end` files of each URL). Files may be gzipped (`.gz`).

The families compared are, unless `--family` names others:
`wasmkeep_durable_write_seconds` (a direct durable write's time),
`wasmkeep_mailbox_wait_seconds` (a request waiting for its actor's turn, by
class), `wasmkeep_events_total` (events by class, kind and outcome) and
`wasmkeep_bucket_requests_total` (bucket requests). The pages are cumulative,
so a step's figures are the difference: for a counter, its increase; for a
histogram, the count, sum and mean of what it observed during the step,
and its p50, p90 and p99 as the upper bound of the bucket each falls in
(`"+Inf"` beyond the last). A series that went down (the node restarted
during the step) is reported with `"reset": true` and its after value, as
the step's figure is then unknown.
The percentiles are bucket bounds (as coarse as the buckets: 0.25 s, 1 s,
5 s for some families): diagnostic, too coarse to set a bound's number.

Prints one JSON object (per pair with `--log`). Exit status 0, or 2 when a
file cannot be read. `bench/test_metrics_delta.py` is its test. Standard
library only.
"""

import argparse
import gzip
import json
import math
import re
import sys

FAMILIES = (
    "wasmkeep_durable_write_seconds",
    "wasmkeep_mailbox_wait_seconds",
    "wasmkeep_events_total",
    "wasmkeep_bucket_requests_total",
)
QUANTILES = (0.5, 0.9, 0.99)
LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+\S+)?$')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


class Bad(Exception):
    pass


def read_text(path):
    try:
        if path.endswith(".gz"):
            with gzip.open(path, "rt", encoding="utf-8") as handle:
                return handle.read()
        with open(path, encoding="utf-8") as handle:
            return handle.read()
    except OSError as error:
        raise Bad(f"{path}: {error}") from None


def parse(text):
    """Returns {(name, ((label, value), ...)): value}, labels sorted."""
    series = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = LINE.match(line)
        if not match:
            continue
        name, _, labels, value = match.group(1, 2, 3, 4)
        try:
            number = float(value)
        except ValueError:
            continue
        pairs = tuple(sorted(LABEL.findall(labels or "")))
        series[(name, pairs)] = number
    return series


def family_of(name, families):
    for family in families:
        if name == family or name in (f"{family}_bucket", f"{family}_sum", f"{family}_count"):
            return family
    return None


def label_text(pairs):
    return ",".join(f'{k}="{v}"' for k, v in pairs)


def quantile(buckets, count, q):
    """The upper bound of the bucket the q-quantile falls in."""
    if count <= 0:
        return None
    want = q * count
    for bound, cumulative in buckets:
        if cumulative >= want:
            return "+Inf" if math.isinf(bound) else bound
    return "+Inf"


def delta(before, after, families=FAMILIES):
    """The step's figures: {family: {labels: figures}}."""
    out = {}
    histograms = {}
    for (name, pairs), value in sorted(after.items()):
        family = family_of(name, families)
        if family is None:
            continue
        old = before.get((name, pairs), 0.0)
        reset = value < old
        diff = value if reset else value - old
        if name == f"{family}_bucket":
            le = dict(pairs).get("le")
            rest = tuple(p for p in pairs if p[0] != "le")
            entry = histograms.setdefault((family, rest), {"buckets": [], "reset": False})
            bound = math.inf if le in ("+Inf", "Inf") else float(le)
            entry["buckets"].append((bound, diff))
            entry["reset"] |= reset
        elif name in (f"{family}_sum", f"{family}_count") and name != family:
            entry = histograms.setdefault((family, pairs), {"buckets": [], "reset": False})
            entry[name.rsplit("_", 1)[1]] = diff
            entry["reset"] |= reset
        else:
            figure = {"delta": diff}
            if reset:
                figure["reset"] = True
            out.setdefault(family, {})[label_text(pairs)] = figure
    for (family, pairs), entry in sorted(histograms.items()):
        buckets = sorted(entry["buckets"])
        count = entry.get("count", buckets[-1][1] if buckets else 0.0)
        total = entry.get("sum")
        figure = {"count": count}
        if total is not None:
            figure["sum"] = round(total, 6)
            figure["mean"] = round(total / count, 6) if count else None
        for q in QUANTILES:
            figure[f"p{round(q * 100)}"] = quantile(buckets, count, q)
        if entry["reset"]:
            figure["reset"] = True
        out.setdefault(family, {})[label_text(pairs)] = figure
    return out


def pairs_from_log(path):
    """[(url, before file, after file)] from a generator log's scrape lines."""
    found = {}
    with open(path, encoding="utf-8") as handle:
        for number, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as error:
                raise Bad(f"{path}:{number}: not JSON: {error}") from None
            if event.get("t") != "scrape" or "file" not in event:
                continue
            found.setdefault(event["url"], {})[event["at"]] = event["file"]
    return [(url, files["start"], files["end"])
            for url, files in found.items() if "start" in files and "end" in files]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="*", help="BEFORE AFTER")
    parser.add_argument("--log", help="a generator log with scrape lines")
    parser.add_argument("--family", action="append", help="a metric family (repeatable)")
    parser.add_argument("--json", help="write the report here too")
    args = parser.parse_args(argv)
    families = tuple(args.family) if args.family else FAMILIES
    try:
        if args.log:
            pairs = pairs_from_log(args.log)
            if not pairs:
                raise Bad(f"{args.log}: no start and end scrape of one URL")
        elif len(args.files) == 2:
            pairs = [(None, args.files[0], args.files[1])]
        else:
            parser.error("give BEFORE AFTER, or --log")
        reports = []
        for url, before, after in pairs:
            report = {"before": before, "after": after,
                      "families": delta(parse(read_text(before)), parse(read_text(after)), families)}
            if url is not None:
                report["url"] = url
            reports.append(report)
    except Bad as error:
        print(f"metrics_delta: {error}", file=sys.stderr)
        return 2
    for report in reports:
        print(json.dumps(report))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(reports, handle, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
