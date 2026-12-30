#!/usr/bin/env python3
"""Reads what the kill test's actors hold (bench/kill/README.md).

    collect.py bucket --binary BINARY --bucket s3://... --out DIR
    collect.py nodes  --target IP:PORT [--target ...] --actors DIR/actors.json --out DIR
    collect.py owners --binary BINARY --bucket s3://... --out FILE --every 30

`bucket` lists every actor of every class in the bucket (`wasmkeep actor
list`, written to OUT/actors.json) and exports each one's database from the
bucket alone (`wasmkeep actor export`: no node, no hold). `nodes` asks every
node for the same actors. Both write one text file per actor,
OUT/[NODE/]CLASS/ACTOR.txt: `seq id` lines for ledgers and rooms, one token a
line for tokens, `name value` lines for the harness's own actors. An actor
that cannot be read leaves ACTOR.error instead, and the exit status is 1.
`owners` appends a JSON line of `wasmkeep actor where` each period, until it
is killed. Bucket credentials come from AWS_*. Standard library only.
"""

import argparse
import concurrent.futures
import http.client
import json
import pathlib
import sqlite3
import string
import subprocess
import sys
import tempfile
import time

# The two apps, their hostname and their classes.
APPS = {
    "kill/main": ("t", ["t", "tb", "ledger", "ledgerb", "room"]),
    "kill/held": ("held", ["ledgerh", "hledger", "hledgerb"]),
}
HOST = {c: host for host, classes in APPS.values() for c in classes}
APP = {c: app for app, (_, classes) in APPS.items() for c in classes}


def rows(database, name, class_):
    """The lines of one actor's file, from its database."""
    con = sqlite3.connect(f"file:{database}?mode=ro&immutable=1", uri=True)
    try:
        bad = con.execute("PRAGMA integrity_check").fetchall()
        if bad != [("ok",)]:
            raise ValueError(f"integrity_check: {bad[:3]}")
        if class_ == "room":
            return [f"{s} {b}" for s, b in con.execute("SELECT seq, body FROM messages ORDER BY seq")]
        if class_ in ("t", "tb"):
            held = dict(con.execute("SELECT key, value FROM config"))
            fired = con.execute("SELECT count(*) FROM fired").fetchone()[0]
            return [f"durable {held.get('durable', 0)}", f"plain {held.get('plain', 0)}", f"fired {fired}"]
        if name.startswith("p"):
            return [str(t) for (t,) in con.execute("SELECT token FROM ledger ORDER BY rowid")]
        return [f"{s} {i}" for s, i in con.execute("SELECT seq, id FROM ops ORDER BY seq")]
    finally:
        con.close()


def write(out, class_, name, read):
    """Runs `read` into the actor's file; False if it failed."""
    folder = out / class_
    folder.mkdir(parents=True, exist_ok=True)
    try:
        lines = read()
    except Exception as error:  # every fault is a reading that failed
        (folder / f"{name}.error").write_text(f"{type(error).__name__}: {error}\n", encoding="utf-8")
        print(f"{class_}/{name}: {error}", file=sys.stderr)
        return False
    (folder / f"{name}.txt").write_text("".join(line + "\n" for line in lines), encoding="utf-8")
    return True


def tool(args, *words):
    done = subprocess.run([args.binary, *words, "--bucket", args.bucket],
                          capture_output=True, text=True, timeout=300, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(words)}: exit {done.returncode}: {done.stderr.strip()[-400:]}")
    return done.stdout


def listed(args):
    """Every actor in the bucket, as {class: [name]}."""
    found = {}
    for class_, app in APP.items():
        page = tool(args, "actor", "list", app, class_, "--json")
        found[class_] = names(json.loads(page), class_)
    return found


def names(page, class_):
    """The names in `actor list --json`, whether bare or as CLASS/NAME."""
    actors = page["actors"] if isinstance(page, dict) else page
    got = [a if isinstance(a, str) else a.get("name") or a["actor"] for a in actors]
    return sorted(n.removeprefix(class_ + "/") for n in got)


def from_bucket(args):
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    found = listed(args)
    (out / "actors.json").write_text(json.dumps(found, indent=1), encoding="utf-8")

    def one(class_, name):
        def read():
            with tempfile.TemporaryDirectory(dir=out) as folder:
                database = pathlib.Path(folder) / "db"
                tool(args, "actor", "export", APP[class_], f"{class_}/{name}", "--output", str(database),
                     "--tmpdir", folder)
                return rows(database, name, class_)
        return write(out, class_, name, read)

    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        jobs = [pool.submit(one, c, n) for c, ns in found.items() for n in ns]
        return all([j.result() for j in jobs])


def get(target, class_, path):
    """A GET's body; a 503 is asked again for a minute."""
    deadline = time.monotonic() + 60
    while True:
        con = http.client.HTTPConnection(target, timeout=35)
        try:
            con.request("GET", f"/actor/{class_}/{path}", headers={"Host": HOST[class_]})
            answer = con.getresponse()
            body = answer.read().decode()
            if answer.status == 200:
                return body
            if answer.status != 503 or time.monotonic() > deadline:
                raise ValueError(f"http {answer.status}: {body[:200]}")
        finally:
            con.close()
        time.sleep(0.5)


def from_nodes(args):
    found = json.loads(pathlib.Path(args.actors).read_text(encoding="utf-8"))

    def one(out, class_, name, target):
        def read():
            if class_ in ("t", "tb"):
                return [f"{k} {get(target, class_, f'{name}/{k}').strip()}" for k in ("durable", "plain", "fired")]
            if class_ == "room" or name.startswith("p"):
                return get(target, class_, name).splitlines()
            return get(target, class_, f"{name}/export").splitlines()
        return write(out, class_, name, read)

    good = True
    for index, target in enumerate(args.target):
        out = pathlib.Path(args.out) / string.ascii_lowercase[index]
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            jobs = [pool.submit(one, out, c, n, target) for c, ns in found.items() for n in ns]
            good &= all([j.result() for j in jobs])
    return good


def owners(args):
    while True:
        started = time.monotonic()
        line = {"at_ms": time.time_ns() // 1_000_000}
        for app, (_, classes) in APPS.items():
            try:
                wanted = [f"{c}/{n}" for c in classes if c not in ("t", "tb")
                          for n in names(json.loads(tool(args, "actor", "list", app, c, "--json")), c)]
                line[app] = json.loads(tool(args, "actor", "where", "--app", app, "--json", *wanted)) if wanted else []
            except (RuntimeError, subprocess.TimeoutExpired, ValueError) as error:
                line[app] = str(error)
        with open(args.out, "a", encoding="utf-8") as out:
            out.write(json.dumps(line) + "\n")
        time.sleep(max(0, args.every - (time.monotonic() - started)))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("what", choices=("bucket", "nodes", "owners"))
    parser.add_argument("--binary")
    parser.add_argument("--bucket")
    parser.add_argument("--target", action="append", default=[])
    parser.add_argument("--actors")
    parser.add_argument("--every", type=float, default=30)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    if args.what == "owners":
        owners(args)
    good = from_bucket(args) if args.what == "bucket" else from_nodes(args)
    return 0 if good else 1


if __name__ == "__main__":
    sys.exit(main())
