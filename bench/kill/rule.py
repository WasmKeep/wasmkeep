#!/usr/bin/env python3
"""Whether the ownership records said which history is an actor's, all through a cell
(PLAN.md, "What a read said stands"; docs/protocols/hand-over.md).

    rule.py --target IP:PORT [--target ...] --binary BINARY --bucket s3://BUCKET/PREFIX --out FILE

Every 5 s a line with what the metrics page of each node counts of it, and every minute
one with what `cluster status` and `app format` say of each app: its upgrade floor, its
setting, and the words of its live nodes. Runs until it is ended. --target is the port of
the metrics. The checkers judge the file (`judge`). Standard library only.
"""

import argparse
import collections
import concurrent.futures
import http.client
import json
import pathlib
import re
import signal
import string
import subprocess
import sys
import threading
import time

WORD, SINCE = "history-by-record", (0, 28)
APPS = ("kill/main", "kill/held")
METRICS = ("ownership_anchors_total", "restore_late_objects_total", "unproven_actors", "proved_actors_total")
SERIES = re.compile(r"^wasmkeep_(" + "|".join(METRICS) + r")\{([^}]*)\} (\d+)$", re.M)
EVERY, STATES = 5, 12


def page(target):
    """{series: value} of one node, those that it has yet, or None if it gives no metrics."""
    con = http.client.HTTPConnection(target, timeout=5)
    try:
        con.request("GET", "/metrics", headers={"Host": "localhost"})
        response = con.getresponse()
        if response.status != 200:
            return None
        text = response.read().decode()
    except (OSError, UnicodeError, http.client.HTTPException):
        return None
    finally:
        con.close()
    if not re.search(r"^wasmkeep_", text, re.M):
        return None
    return {f"{name} {labels}": int(n) for name, labels, n in SERIES.findall(text)}


def state(args):
    """What the commands say of each app, or why they do not."""
    def run(*words):
        done = subprocess.run([args.binary, *words, "--bucket", args.bucket], capture_output=True, text=True, timeout=60, check=False)
        if done.returncode or not done.stdout:
            raise RuntimeError(f"{' '.join(words)}: exit {done.returncode}: {done.stderr.strip()[-300:]}")
        return done.stdout
    try:
        said, apps = json.loads(run("cluster", "status", "--json")), {}
        for app in said["upgrade"]:
            nodes = [n for n in said["nodes"] if n["app"] == app["app"] and n["live"]]
            apps[app["app"]] = {"floor": app["floor"], "live": len(nodes), "say": sum(WORD in n["words"] for n in nodes),
                                "heads": "recorded-head format is enabled" in run("app", "format", "--app", app["app"])}
            if len(args.target) > 3:
                apps[app["app"]]["ids"] = sorted(n["id"] for n in nodes)
        return apps
    except (RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        return f"{type(error).__name__}: {error}"


def watch(args, stop):
    with open(args.out, "a", encoding="utf-8", buffering=1) as out, concurrent.futures.ThreadPoolExecutor(len(args.target)) as pool:
        for n in range(10**9):
            final = stop.is_set()
            begun = time.monotonic()
            line = {"at": time.time(), "nodes": dict(zip(string.ascii_lowercase, pool.map(page, args.target)))}
            if final or n % STATES == 0:
                line["apps"] = state(args)
            out.write(json.dumps(line) + "\n")
            if final:
                return
            stop.wait(max(0, EVERY - (time.monotonic() - begun)))


def by_record(app, size=3):
    if not isinstance(app, dict) or not re.fullmatch(r"\d+\.\d+", str(app.get("floor"))):
        return False
    floor = tuple(map(int, app["floor"].split(".")))
    return floor >= SINCE and app.get("heads") is True and app.get("live") == app.get("say") == size


def counted(rows):
    """What the nodes counted in all: a counter begins again at 0 with its node."""
    total, last = collections.Counter(), {}
    for row in rows:
        for node, series in (row.get("nodes") or {}).items():
            if not isinstance(series, dict):
                continue
            for name, n in series.items():
                metric, _, labels = name.partition(" ")
                if metric == "unproven_actors" or type(n) is not int:
                    continue
                before = last.get((node, name), 0)
                outcome = re.search('outcome="([a-z_]+)"', labels)
                total[f"{metric}/{outcome[1]}" if outcome else metric] += n - before if n >= before else n
                last[node, name] = n
    return total


def judge(run, anchors=False, expected=APPS, ids="abc"):
    """[(what, good, detail)] of a cell's rule.jsonl. `anchors`: the cell has holds that wrote
    nothing and died, so that without a record written once more the rule was not on."""
    path = pathlib.Path(run) / "rule.jsonl"
    try:
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    except (OSError, ValueError) as error:
        return [("the ownership records", False, f"cannot read rule.jsonl: {error}")]
    out = []
    states = [(row["at"], row["apps"]) for row in rows if "apps" in row]
    if not states or not isinstance(states[-1][1], dict) or (len(ids) > 3 and "apps" not in rows[-1]):
        return [("the ownership records", False, "no final app status")]
    last = states[-1][1]
    states = [(at, said) for at, said in states if isinstance(said, dict)]
    for app in sorted(set(expected) | {app for _, said in states for app in said}):
        mine = [(at, said[app]) for at, said in states if isinstance(said.get(app), dict)]
        since = next((at for at, said in mine if by_record(said, len(ids))), None)
        good = by_record(last.get(app), len(ids))
        if good and len(ids) > 3:
            prefix = "held-" if app == "kill/held" else ""
            good = last[app].get("ids") == [prefix + n for n in ids]
        off = sum(1 for at, said in mine if since is not None and at > since and said.get("live") == len(ids) and not by_record(said, len(ids)))
        detail = (f"from {since - rows[0]['at']:.0f} s on, {len(mine)} looks, {off} later ones with a node that did not say so"
                  if good else f"the last look: {last.get(app, 'missing')}")
        out.append((f"{app} goes by its ownership records", good, detail))
    nodes = rows[-1].get("nodes") or {}
    bad, missing = {}, []
    for node in ids:
        series = nodes.get(node)
        if not isinstance(series, dict) or not all(
                name.partition(" ")[0] in METRICS and type(n) is int and n >= 0 for name, n in series.items()):
            if len(ids) > 3:
                missing.append(node)
            else:
                bad[node] = "no readable metrics"
        elif stuck := {name: n for name, n in series.items() if name.startswith("unproven_actors ") and 'state="stuck"' in name and n}:
            bad[node] = stuck
    if len(ids) > 3:
        out.append(("final metrics from every node", not missing, f"missing: {missing}" if missing else ", ".join(ids)))
    # One node of an app goes through the sleeping actors, every half hour, and only then says
    # how many are left: a shorter cell has not tried this.
    looked = any(name.startswith("unproven_actors ") for row in rows for series in (row.get("nodes") or {}).values() for name in series or {})
    out.append(("no sleeping actor whose restore failed", not bad,
                str(bad) if bad else "none at the end" if looked else "not tried: no node went through them in this cell"))
    total = counted(rows)
    numbers = ", ".join(f"{name} {n}" for name, n in sorted(total.items())) or "nothing counted"
    out.append(("records written before an actor ran", not anchors or total["ownership_anchors_total/written"] > 0, numbers))
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--target", action="append", required=True)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--out", required=True)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    watch(parser.parse_args(), stop)


if __name__ == "__main__":
    sys.exit(main())
