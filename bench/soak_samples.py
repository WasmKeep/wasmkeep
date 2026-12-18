"""Read a soak's samples.csv (crates/wasmkeep-cli/tests/soak.rs) and report,
for each kill, how long the killed node's actors took to be writable again,
how late its alarms fired and how long the node took to restart.

Usage: python3 -I bench/soak_samples.py <soak dir>/samples.csv

"Writable again" is, per actor probed after a kill, the time from the kill
to the end of its first acknowledged probe write. Only Python's standard
library is used.

With --requests <soak dir> it reports instead the bucket requests the
nodes made during the run, by operation, key family and status, summed
over the nodes, from the metrics pages the soak keeps
(`metrics-start-<id>.txt`, `metrics-kill<n>-<id>.txt`, the killed node's
`metrics-before-kill<n>-<id>.txt`, `metrics-<id>.txt`). The page after a
node's `before-kill` page counts from zero (the node restarted); so does a
page with any series below the page before it, in case the page before the
kill is missing, and then what the node counted since its last page is
lost. --seconds adds a rate.
"""

import argparse
import csv
from collections import Counter
import pathlib
import re
import sys


def percentile(sorted_values, p):
    """The soak's own rule: the value at the rank rounded half away from
    zero, as Rust's `f64::round` does (Python's `round` rounds half to
    even, which would pick another sample)."""
    if not sorted_values:
        return 0
    return sorted_values[int((len(sorted_values) - 1) * p + 0.5)]


def per_kill(rows):
    """One dict per kill, in order."""
    kills = []
    current = None
    writable = {}
    for row in rows:
        kind = row["kind"]
        at = int(row["at_ms"])
        if kind == "kill":
            current = {"at_ms": at, "node": row["node"], "writable_ms": [], "alarm_late_ms": [], "ready_ms": None}
            kills.append(current)
            writable = {}
        elif current is None:
            continue
        elif kind == "probe" and row["value"]:
            actor = row["actor"]
            if actor not in writable:
                writable[actor] = at + int(row["took_ms"]) - current["at_ms"]
                current["writable_ms"].append(writable[actor])
        elif kind == "alarm_fired":
            current["alarm_late_ms"].append(int(row["took_ms"]))
        elif kind == "ready":
            current["ready_ms"] = int(row["took_ms"])
    return kills


def report(rows):
    lines = ["kill,node,actors,writable_p50_ms,writable_p99_ms,writable_max_ms,alarms,alarm_late_max_ms,ready_ms"]
    every = []
    for n, kill in enumerate(per_kill(rows), start=1):
        w = sorted(kill["writable_ms"])
        every.extend(w)
        late = kill["alarm_late_ms"]
        lines.append(
            ",".join(
                str(v)
                for v in (
                    n,
                    kill["node"],
                    len(w),
                    percentile(w, 0.5),
                    percentile(w, 0.99),
                    w[-1] if w else 0,
                    len(late),
                    max(late) if late else 0,
                    "" if kill["ready_ms"] is None else kill["ready_ms"],
                )
            )
        )
    every.sort()
    lines.append(
        "all,,{},{},{},{},,,".format(
            len(every), percentile(every, 0.5), percentile(every, 0.99), every[-1] if every else 0
        )
    )
    return lines


def bucket_requests(page):
    """`wasmkeep_bucket_requests_total` of one metrics page, by
    (operation, family, status)."""
    result = Counter()
    for labels, value in re.findall(
        r"^wasmkeep_bucket_requests_total\{([^}]*)\} (\d+)$", page, re.M
    ):
        label = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        result[label["operation"], label["family"], label["status"]] += int(value)
    return result


def requests(directory):
    """The requests of every node with a start page, from it to its last
    page, restarts counted from zero."""
    directory = pathlib.Path(directory)
    starts = sorted(directory.glob("metrics-start-*.txt"))
    if not starts:
        raise ValueError(f"no metrics-start-<id>.txt in {directory}")
    total = Counter()
    for start in starts:
        node = start.name[len("metrics-start-") : -len(".txt")]
        # (kill, 0 after it / 1 just before it), the end last.
        order = []
        for path in directory.glob(f"metrics-*kill*-{node}.txt"):
            match = re.fullmatch(rf"metrics-(before-)?kill(\d+)-{re.escape(node)}\.txt", path.name)
            if match:
                order.append(((int(match[2]), 0 if match[1] else 1), path))
        pages = [path for _, path in sorted(order)]
        if (directory / f"metrics-{node}.txt").exists():
            pages.append(directory / f"metrics-{node}.txt")
        before = bucket_requests(start.read_text())
        ended = False
        for path in pages:
            now = bucket_requests(path.read_text())
            restarted = ended or any(now[k] < v for k, v in before.items())
            total.update(now if restarted else now - before)
            before = now
            ended = path.name.startswith("metrics-before-kill")
    return total


def requests_report(directory, seconds):
    lines = ["operation,family,status,requests,per_s"]
    for (op, family, status), count in sorted(requests(directory).items()):
        if count:
            rate = f"{count / seconds:.3f}" if seconds else ""
            lines.append(f"{op},{family},{status},{count},{rate}")
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", nargs="?", type=argparse.FileType("r", encoding="utf-8"))
    parser.add_argument("--requests", metavar="DIR", help="the soak's directory")
    parser.add_argument("--seconds", type=float, help="the run's length, for a rate")
    args = parser.parse_args()
    if args.requests:
        try:
            lines = requests_report(args.requests, args.seconds)
        except ValueError as error:
            parser.error(str(error))
        sys.stdout.write("\n".join(lines) + "\n")
        return
    if args.input is None:
        parser.error("name samples.csv, or --requests DIR")
    with args.input as source:
        try:
            lines = report(list(csv.DictReader(source)))
        except (KeyError, ValueError) as error:
            parser.error(str(error))
    sys.stdout.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
