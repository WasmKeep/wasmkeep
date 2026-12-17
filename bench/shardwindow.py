#!/usr/bin/env python3
"""The steps of each map change, and its closed window, from a status log
(`shardload status --out FILE`; bench/shardload/README.md).

    shardwindow.py --status status.ndjson [--status ...] [--interval-ms 200]
                   [--json report.json]

The poller writes a line each time the status answer changes. For each
change (`op`), in the order the lines were written, this reports when each
step was first seen and how long it lasted until the next step was seen,
and the **closed window**: from the first poll showing the source in
`closed`, `sealed` or `committed` (the range refused `503 closed`) to the
first poll showing any later step (`cleaning`, `finishing`, `unknown`) or
`idle`. A poll happens every `--interval-ms`, so each end is known to one
interval; that resolution is in the report. When the status answer carries
the source's own `closed_ms` (the time a window that was reopened stayed
closed, ADR 0049) and `reopenings`, their last values are reported too.
Failed polls (`poll-err`) inside a change are counted: a window measured
across them is less precise; the summary counts them all.

A change can start and end between two polls (on an idle node it takes a
fraction of a second, and a status call that reads every shard can take
longer than that): then only `last_ended` moves. Such changes are counted
in `not_seen`, never passed over. With `--require-window`, the exit status
is 1 when a change was not seen, or ended without a measured window.

Prints one JSON line per change, then a summary line. Exit status 0 (or 1,
above), or 2 when a log cannot be read. `bench/test_shardwindow.py` is its test.
Standard library only.
"""

import argparse
import json
import sys

WINDOW = ("closed", "sealed", "committed")


class Bad(Exception):
    pass


def read_lines(paths):
    lines = []
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for number, text in enumerate(handle, 1):
                text = text.strip()
                if not text:
                    continue
                try:
                    lines.append(json.loads(text))
                except json.JSONDecodeError as error:
                    raise Bad(f"{path}:{number}: not JSON: {error}") from None
    lines.sort(key=lambda line: line.get("time", 0.0))
    return lines


def changes(lines, interval_ms):
    """Returns one record per change seen, in order."""
    return analyze(lines, interval_ms)["changes"]


def analyze(lines, interval_ms):
    """Returns {"changes": one record per change seen, "not_seen": changes
    that ended between two polls, "poll_errors": failed polls}."""
    out, current = [], None
    not_seen, poll_errors = [], 0
    last_idle = None  # (time, last_ended, changes closed by then)

    def close(at):
        nonlocal current
        if current is None:
            return
        steps = current["steps"]
        for i, step in enumerate(steps):
            end = steps[i + 1]["at"] if i + 1 < len(steps) else at
            step["seconds"] = None if end is None else round(end - step["at"], 3)
        if current["window_from"] is not None and current["window_to"] is None:
            current["window_to"] = at
        frm, to = current.pop("window_from"), current.pop("window_to")
        current["closed_window_s"] = (
            None if frm is None or to is None else round(to - frm, 3)
        )
        current["ended_at"] = at
        out.append(current)
        current = None

    for line in lines:
        kind = line.get("t")
        if kind == "poll-err":
            poll_errors += 1
            if current is not None:
                current["poll_errors"] += 1
            continue
        if kind != "status":
            continue
        at, step, op = line["time"], line.get("step"), line.get("op")
        if step == "idle":
            close(at)
            ended = line.get("last_ended")
            if ended is not None:
                if last_idle is not None:
                    missed = ended - last_idle[1] - (len(out) - last_idle[2])
                    if missed > 0:
                        not_seen.append({"after": last_idle[0], "before": at,
                                         "count": missed, "last_ended": ended})
                last_idle = (at, ended, len(out))
            continue
        if current is not None and op is not None and current["op"] != op:
            close(at)
        if current is None:
            current = {
                "op": op,
                "source": line.get("source"),
                "target_shard": line.get("shard"),
                "started_at": at,
                "steps": [],
                "window_from": None,
                "window_to": None,
                "poll_errors": 0,
                "resolution_ms": interval_ms,
            }
        if not current["steps"] or current["steps"][-1]["step"] != step:
            current["steps"].append({"step": step, "at": at})
            if step in WINDOW and current["window_from"] is None:
                current["window_from"] = at
            elif step not in WINDOW and current["window_from"] is not None \
                    and current["window_to"] is None:
                current["window_to"] = at
        for name in ("closed_ms", "reopenings", "pages", "delta"):
            if name in line:
                current[name] = line[name]
    close(None)
    return {"changes": out, "not_seen": not_seen, "poll_errors": poll_errors}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--status", action="append", required=True)
    parser.add_argument("--interval-ms", type=int, default=200,
                        help="the poller's --interval-ms (the resolution)")
    parser.add_argument("--require-window", action="store_true",
                        help="exit 1 when a change was not seen or has no window")
    parser.add_argument("--json", help="write the report here too")
    args = parser.parse_args(argv)
    try:
        report = analyze(read_lines(args.status), args.interval_ms)
    except (Bad, OSError) as error:
        print(f"shardwindow: {error}", file=sys.stderr)
        return 2
    found = report["changes"]
    for change in found:
        print(json.dumps(change))
    windows = [c["closed_window_s"] for c in found if c["closed_window_s"] is not None]
    summary = {
        "changes": len(found),
        "ended": sum(1 for c in found if c["ended_at"] is not None),
        "closed_window_max_s": max(windows) if windows else None,
        "without_window": sum(1 for c in found
                              if c["ended_at"] is not None and c["closed_window_s"] is None),
        "not_seen": sum(n["count"] for n in report["not_seen"]),
        "poll_errors": report["poll_errors"],
        "resolution_ms": args.interval_ms,
    }
    print(json.dumps(summary))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump({"changes": found, "not_seen": report["not_seen"],
                       "summary": summary}, handle, indent=2)
    if args.require_window and (summary["not_seen"] or summary["without_window"]):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
