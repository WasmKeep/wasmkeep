#!/usr/bin/env python3
"""What one cell of bench/results/2026-12-24-v0.18.3-restore-reads/gates.md
measured, early and late.

    reads.py CELL_DIR [--csv FILE]

CELL_DIR holds events-[abc].jsonl (node.py) and, for each node n: sample-n.jsonl
(sample.py), p1-n.log to p6-n.log (getprobe) and curl-n.log (curlprobe.py). For every kill and surviving
node it takes the 14 s to 40 s after the kill, when the restores run. "Early" is
kills 2 to 4, "late" the last five; "slower" is a late median at least 1.5 times
the early one, over nodes b and c (the load generator runs beside a). Prints the
numbers and which rows of the table in the gates they fit; the sentence is
written by hand from them. Standard library only.
"""

import argparse
import json
import pathlib
import statistics
import sys

WINDOW = (14_000, 40_000)
SLOWER = 1.5
READ = "wasmkeep_restore_read_seconds_"


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def growth(samples, field):
    """last - first of a counter, over what has it (a restart starts again)."""
    values = [v for v in map(field, samples) if v is not None]
    return values[-1] - values[0] if len(values) > 1 and values[-1] >= values[0] else None


def metric(name):
    return lambda s: s["metrics"].get(name) if isinstance(s.get("metrics"), dict) else None


def cpu(name):
    return lambda s: s["cpu"].get(name) if isinstance(s.get("cpu"), dict) else None


def bucket(samples, name):
    return [s["bucket"][name] for s in samples if s.get("bucket")]


def probe(path):
    """(start_ms, ms) of each good read, and how many were not."""
    good, bad = [], 0
    if not path.exists():
        return good, bad
    for line in path.read_text(encoding="utf-8").splitlines():
        words = line.split()
        if line.startswith("#") or len(words) not in (5, 6):
            continue
        if words[3] == "ok":
            good.append((int(words[0]), int(words[1]) / 1000))
        elif words[3] == "error":
            bad += 1
    return good, bad


def curls(path):
    """(start_ms, connect, first byte) of each good `curl`, by route."""
    out = {"direct": [], "relay": []}
    if path.exists():
        for words in map(str.split, path.read_text(encoding="utf-8").splitlines()):
            if len(words) == 7 and words[6] == "200":
                out[words[1]].append((int(words[0]), float(words[2]), float(words[4])))
    return out


def one(samples, probes, plain, begin, end):
    """The numbers of one node in one window."""
    now = [s for s in samples if begin <= s["at_ms"] < end]
    count, total = growth(now, metric(READ + "count")), growth(now, metric(READ + "sum"))
    periods, throttled = growth(now, cpu("nr_periods")), growth(now, cpu("nr_throttled"))
    ticks, steal = growth(now, lambda s: s["machine"]["ticks"]), growth(now, lambda s: s["machine"]["steal"])
    row = {"restore_reads": count, "restore_read_ms": total / count * 1000 if count else None,
           "throttled_share": throttled / periods if periods else None, "throttled_ms": (growth(now, cpu("throttled_usec")) or 0) / 1000,
           "steal_share": steal / ticks if ticks else None, "rtt_ms": median(bucket(now, "rtt_ms")),
           "connections": max(bucket(now, "open"), default=None), "opened": sum(bucket(now, "new")),
           "resent": max(bucket(now, "resent"), default=None)}
    for name, (reads, _) in probes.items():
        row[name + "_ms"] = median([ms for at, ms in reads if begin <= at < end])
    for route, reads in plain.items():
        row[f"curl_{route}_connect_ms"] = median([c for at, c, _ in reads if begin <= at < end])
        row[f"curl_{route}_ms"] = median([f for at, _, f in reads if begin <= at < end])
    return row


def show(value):
    return "" if value is None else f"{value:.3f}" if isinstance(value, float) else str(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("cell", type=pathlib.Path)
    parser.add_argument("--csv", type=pathlib.Path)
    args = parser.parse_args()
    kills = sorted((e["at_ms"], n) for n in "abc" for e in map(json.loads, open(args.cell / f"events-{n}.jsonl", encoding="utf-8"))
                   if e["event"] == "kill")
    samples = {n: [json.loads(line) for line in open(args.cell / f"sample-{n}.jsonl", encoding="utf-8")] for n in "abc"}
    probes = {n: {p: probe(args.cell / f"{p}-{n}.log") for p in ("p1", "p2", "p3", "p4", "p5", "p6")} for n in "abc"}
    plain = {n: curls(args.cell / f"curl-{n}.log") for n in "abc"}
    rows = []
    for number, (at, dead) in enumerate(kills, 1):
        rows += [{"kill": number, "node": n, **one(samples[n], probes[n], plain[n], at + WINDOW[0], at + WINDOW[1])} for n in "abc" if n != dead]
    names = list(rows[0])
    if args.csv:
        args.csv.write_text("\n".join([",".join(names), *(",".join(show(r[k]) for k in names) for r in rows)]) + "\n", encoding="utf-8")
    judged = [r for r in rows if r["node"] != "a"]
    early = [r for r in judged if 2 <= r["kill"] <= 4]
    late = [r for r in judged if r["kill"] > len(kills) - 5]
    print(f"{len(kills)} kills; medians over nodes b and c: early (kills 2 to 4), late (the last 5)")
    slower = {}
    for name in names[2:]:
        first, last = median([r[name] for r in early]), median([r[name] for r in late])
        ratio = last / first if first and last is not None else None
        slower[name] = ratio is not None and ratio >= SLOWER
        print(f"{name:24} {show(first):>10} {show(last):>10}  {show(ratio)}{'  slower' if slower[name] and name.endswith('_ms') else ''}")
    # What a probe reads when the others are quiet, against when they are not.
    alone = median([r["p1_ms"] for r in judged if (r["kill"] - 1) % 3 == 2])
    beside = median([r["p1_ms"] for r in judged if (r["kill"] - 1) % 3 != 2])
    print(f"p1 alone {show(alone)} ms, beside the bursts {show(beside)} ms")
    errors = {f"{p}-{n}": bad for n in "abc" for p, (_, bad) in probes[n].items() if bad}
    print(f"probe errors: {errors or 'none'}")
    if len(kills) < 15:
        print("VOID: fewer than 15 kills")
    if alone and beside and beside >= SLOWER * alone:
        print("VOID: the probes disturb what they measure")
    node, p1, p2, p3, p4, p5, rtt = (slower[k] for k in ("restore_read_ms", "p1_ms", "p2_ms", "p3_ms", "p4_ms", "p5_ms", "rtt_ms"))
    fits = [text for good, text in (
        (not node, "not slower: nothing to name in this cell"),
        (node and p1 and rtt, "the link"),
        (node and p1 and not rtt, "the bucket, for everybody"),
        (node and not p1 and p4, "the bucket, for keys with a long history beside them"),
        (node and not p1 and not p4 and p5, "the bucket, for objects nobody has read before"),
        (node and not p1 and not p2 and p3 and slower["throttled_ms"], "the CPU limit (cell C must confirm it)"),
        (node and not p1 and p2 and p3, "the bucket or the link, under many reads at once"),
        (node and not (p1 or p2 or p3 or p4 or p5), "the node itself"),
    ) if good]
    print("rows of the table that fit:", "; ".join(fits) or "none")
    return 0


if __name__ == "__main__":
    sys.exit(main())
