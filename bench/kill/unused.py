#!/usr/bin/env python3
"""Actors that nobody uses while their nodes are killed (bench/kill/PLAN.md, "Unused copies").

    unused.py load  --node a=ADDR:HTTP:CTL:METRICS [--node ...] --out RUN_DIR [--after 660]
    unused.py check RUN_DIR

`load` waits, then writes five ids to each of 20 actors `u<n>` of three classes, one of each write mode, each
actor through one node, and then leaves them alone. It waits because a new node removes only copies written
after its removal began, which is ten minutes after its start: written before that, none of the 60 is ever
removed. Until SIGTERM it reads from each node, twice a minute, how many
local copies it removed for want of use: RUN_DIR/unused.jsonl. The writes are in RUN_DIR/logs/unused.log, in the
lines of `ledgerload`. The nodes must run with `local-copy-retention-secs = 3600`.

`check` is for after the end of the cell, which read every actor of the bucket: at once, through each node, and
with every node stopped. PASS: each of the 60 held exactly its five ids in every reading. VOID: by their logs
(node-*.log) the nodes removed the copies of fewer than 30 of the 60, or of none of one write mode, or fewer
than two nodes did; or not every id was acknowledged. Copies of other actors do not count. Standard library only.
"""

import argparse
import asyncio
import json
import pathlib
import re
import signal
import sys
import time
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check as judge  # noqa: E402
from extra import Log  # noqa: E402
from pairs import Client  # noqa: E402

CLASSES, ACTORS, IDS = ("ledger", "ledgerb", "ledgerh"), 20, 5
TRIED = 30  # of the 60, at least
REMOVED = re.compile(r'^wasmkeep_local_reclaimed_total\{[^}]*reason="unused"[^}]*\} (\S+)$', re.M)
OURS = re.compile(rf'reclaimed local files .*actor=(({"|".join(CLASSES)})[/]u\d+) .*reason="unused"')


def removed(page):
    """Copies removed for want of use since the node's start, over its apps."""
    return sum(int(float(n)) for n in REMOVED.findall(page))


def total(counts):
    """What a counter counted over a node's lives: each start begins at 0 again."""
    before, whole = 0, 0
    for now in counts:
        whole += now - before if now >= before else now
        before = now
    return whole


async def written(log, class_, index, targets):
    actor, turn, client = f"u{index}", index, None
    for n in range(IDS):
        op = f"{class_}-{actor}-{n}"
        log.line("sent", f"{class_}/{actor}", op)
        for _ in range(60):
            client = client or Client(targets[turn % len(targets)])
            status, _, body = await client.ask("POST", class_, f"{actor}/op?id={op}", 30)
            if status == 200:
                log.line("ack", f"{class_}/{actor}", op, body.strip())
                break
            log.line("err", f"{class_}/{actor}", op, f"http-{status}" if status else body)
            client.close()
            client, turn = None, turn + 1
            await asyncio.sleep(1)
    if client:
        client.close()


async def load(args):
    nodes = {}
    for spec in args.node:
        name, _, rest = spec.partition("=")
        address, http, _, metrics = rest.split(":")
        nodes[name] = (f"{address}:{http}", f"http://{address}:{metrics}/metrics")
    over = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, over.set)
    log = Log(args.out / "logs/unused.log")
    targets = [http for http, _ in nodes.values()]
    try:
        await asyncio.wait_for(over.wait(), args.after)
    except TimeoutError:
        pass
    await asyncio.gather(*(written(log, c, i, targets) for c in CLASSES for i in range(ACTORS)))

    def look(url):
        try:
            with urllib.request.urlopen(url, timeout=10) as page:
                return removed(page.read().decode())
        except OSError:
            return None  # a node that is down

    with open(args.out / "unused.jsonl", "a", encoding="utf-8", buffering=1) as out:
        while True:
            last = over.is_set()
            for name, (_, url) in nodes.items():
                if (count := await asyncio.to_thread(look, url)) is not None:
                    out.write(json.dumps({"at": round(time.time(), 1), "node": name, "removed": count}) + "\n")
            if last:
                return
            try:
                await asyncio.wait_for(over.wait(), 30)
            except TimeoutError:
                pass


def verdict(run):
    """(RESULT, lines)."""
    acked = {}
    for line in (run / "logs/unused.log").read_text(encoding="utf-8").splitlines():
        kind, _, actor, op, *more = line.split()
        if kind == "ack":
            acked.setdefault(actor, {})[op] = more[0]
    whole = len(acked) == len(CLASSES) * ACTORS and all(len(ids) == IDS for ids in acked.values())
    seen = {}
    for line in (run / "unused.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        seen.setdefault(row["node"], []).append(row["removed"])
    counts = {node: total(rows) for node, rows in sorted(seen.items())}
    tried = {node: set() for node in seen}
    for path in sorted(run.glob("node-*.log")):
        with open(path, encoding="utf-8", errors="replace") as log:
            tried[path.stem.removeprefix("node-")] = {m[1] for m in map(OURS.search, log) if m}
    ours = set().union(*tried.values()) & set(acked)
    enough = len(ours) >= TRIED and {a.partition("/")[0] for a in ours} == set(CLASSES) and sum(map(bool, tried.values())) >= 2
    readings = [run / "read/bucket1", *(run / "read/nodes" / node for node in sorted(seen)), run / "read/bucket2"]
    bad = []
    for folder in readings:
        for actor, ids in sorted(acked.items()):
            class_, _, name = actor.partition("/")
            lines = judge.lines_of(folder, class_, name)
            if lines is None or sorted(lines) != sorted(f"{seq} {op}" for op, seq in ids.items()):
                bad.append(f"{folder.relative_to(run)}: {actor}: {'not readable' if lines is None else lines}")
    said = [f"{len(acked)} actors, {sum(map(len, acked.values()))} acknowledged ids, {len(readings)} readings, {len(bad)} not as acknowledged",
            f"of the {len(CLASSES) * ACTORS}, copies removed for want of use: {len(ours)} ({', '.join(f'{node} {len(a)}' for node, a in sorted(tried.items()))})",
            f"copies removed for want of use, of any actor: {', '.join(f'{node} {n}' for node, n in counts.items()) or 'no node read'}", *bad[:20]]
    if bad:
        return "FAIL", said
    return "PASS" if whole and enough else "VOID", said


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    what = parser.add_subparsers(dest="what", required=True)
    one = what.add_parser("load")
    one.add_argument("--node", action="append", required=True)
    one.add_argument("--out", type=pathlib.Path, required=True)
    one.add_argument("--after", type=float, default=660)
    what.add_parser("check").add_argument("run", type=pathlib.Path)
    args = parser.parse_args()
    if args.what == "load":
        asyncio.run(load(args))
        return 0
    result, said = verdict(args.run)
    print("\n".join([*said, f"RESULT {result}"]))
    return {"PASS": 0, "FAIL": 1, "VOID": 3}[result]


if __name__ == "__main__":
    sys.exit(main())
