#!/usr/bin/env python3
"""The pause after each kill of many deaths, one run beside another: reported, not judged.

    pause.py BEFORE_RUN_DIR AFTER_RUN_DIR

Each directory is one that check.py judges. For each actor of the ledgers and the rooms
that a killed node held: the time from the kill to its first acknowledged write, cut at
what the other nodes logged. A kill counts only if both other nodes ran the version that
the run ended with: the first ones of an upgrade do not. The actors of one kill are not
independent, so the two runs are compared by kill (its median actor; a bootstrap over the
kills). The mean time of the bucket's requests stands beside it, since two runs never meet
an equally fast bucket. Standard library only.
"""

import argparse
import bisect
import collections
import json
import pathlib
import random
import re
import statistics
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check  # noqa: E402
from tenures_check import moment  # noqa: E402

LEASE = 15  # seconds: ttl plus grace, from the last write of the lease
CUTS = ("the 15 s of the lease, from the kill", "until the node is fenced", "until the actor is taken", "until it is restored",
        "until its first answer")


def field(line, name):
    found = re.search(rf"\b{name}=\"?([^\s\"]+)", line)
    return found[1] if found else ""


def kills(run):
    """(time, node) of each kill at which the two others ran the run's last binary."""
    events = {n: [json.loads(line) for line in open(run / f"events-{n}.jsonl", encoding="utf-8")] for n in "abc"}
    starts = {n: [(e["at_ms"], e.get("binary")) for e in es if e["event"] == "start"] for n, es in events.items()}
    last = {n: s[-1][1] for n, s in starts.items()}

    def runs(node, at):
        return [b for t, b in starts[node] if t < at][-1:] == [last[node]]
    every = [(e["at_ms"], n) for n, es in events.items() for e in es if e["event"] == "kill"]
    return sorted((at / 1000, n) for at, n in every if all(runs(x, at) for x in "abc" if x != n)), len(every)


def pauses(run):
    """For each kill, {"ledgers": [cuts of an actor], "rooms": [...]}."""
    fences, takes, ends = [], collections.defaultdict(list), collections.defaultdict(list)
    for _, line in check.logged(run, "fenced a node that"):
        fences.append((moment(line.split()[0]), field(line, "node"), int(field(line, "written_at_ms")) / 1000))
    for _, line in check.logged(run, "took over an actor whose"):
        takes[field(line, "from")].append((moment(line.split()[0]), field(line, "actor")))
    for _, line in check.logged(run, "restored the acquired actor"):
        ends[field(line, "actor")].append(moment(line.split()[0]))
    answers = {}
    for name, class_ in (("ledger", "ledger"), ("ledgerb", "ledgerb"), ("ledgerh", "ledgerh"), ("rooms", "room")):
        for actor, at in check.latencies(run / "logs" / f"{name}.log")[1].items():
            answers[f"{class_}/{actor}"] = sorted(at)
    out = []
    counted, every = kills(run)
    for killed, node in counted:
        this = {"ledgers": [], "rooms": []}
        for name in (node, f"held-{node}"):
            fence = min(((at, wrote) for at, who, wrote in fences if who == name and killed < at < killed + 60), default=None)
            if not fence:
                continue
            for taken, actor in takes[name]:
                restored = min((at for at in ends[actor] if taken <= at < taken + 60), default=None)
                told = answers.get(actor.removeprefix("default/"), [])
                if not fence[0] - 5 < taken < fence[0] + 60 or restored is None:
                    continue
                i = bisect.bisect_left(told, restored)
                if i < len(told) and told[i] < restored + 60:
                    points = (killed, fence[1] + LEASE, fence[0], taken, restored, told[i])
                    kind = "rooms" if "room/" in actor else "ledgers"
                    this[kind].append([b - a for a, b in zip(points, points[1:])])
        out.append(this)
    return out, every


def bucket(run):
    """Mean milliseconds of a request, by kind, over the last page of each life of a node."""
    total = collections.defaultdict(lambda: [0.0, 0.0])
    for page in (run / "soak").glob("metrics-*.txt"):
        for what, labels, value in re.findall(r"^wasmkeep_bucket_request_seconds_(sum|count)\{([^}]*)\} (\S+)", page.read_text(encoding="utf-8"), re.M):
            total[re.search(r'operation="(\w+)"', labels)[1]][what == "count"] += float(value)
    return {kind: 1000 * s / n for kind, (s, n) in total.items() if n}


def less(before, after, rounds=20_000):
    """The mean of `after` less that of `before`, and the 95 % interval of it."""
    draw = random.Random(1)
    mean = statistics.mean
    many = sorted(mean(draw.choices(after, k=len(after))) - mean(draw.choices(before, k=len(before))) for _ in range(rounds))
    return mean(after) - mean(before), many[int(0.025 * rounds)], many[int(0.975 * rounds)]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("runs", type=pathlib.Path, nargs=2)
    args = parser.parse_args()
    (old, all_old), (new, all_new) = (pauses(run) for run in args.runs)
    print(f"kills counted: {len(old)} of {all_old}, and {len(new)} of {all_new}\n")
    print("| Seconds | Before | After |\n| --- | ---: | ---: |")
    for kind in ("ledgers", "rooms"):
        each = [[sum(cuts) for kill in run for cuts in kill[kind]] for run in (old, new)]
        for label, p in (("median", 0.5), ("90th percentile", 0.9), ("slowest", 1)):
            print(f"| {kind.capitalize()}, {label} | " + " | ".join(f"{check.percentile(x, p):.1f}" for x in each) + " |")
        for n, name in enumerate(CUTS):
            print(f"| {kind.capitalize()}, mean {name} | " + " | ".join(f"{statistics.mean(c[n] for kill in run for c in kill[kind]):.2f}" for run in (old, new)) + " |")
    slow = [bucket(run) for run in args.runs]
    for kind in sorted(set(slow[0]) & set(slow[1])):
        print(f"| Bucket, mean {kind}, ms | {slow[0][kind]:.0f} | {slow[1][kind]:.0f} |")
    print()
    for kind in ("ledgers", "rooms"):
        # What came before the lease ran out is chance: how long before its death a node had renewed it.
        for what, first in (("the whole pause", 0), ("after the 15 s of the lease", 1)):
            by_kill = [[statistics.median(sum(c[first:]) for c in kill[kind]) for kill in run if kill[kind]] for run in (old, new)]
            print("{}, {}, by kill: {:+.2f} s (95 %: {:+.2f} to {:+.2f})".format(kind, what, *less(*by_kill)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
