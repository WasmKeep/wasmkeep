#!/usr/bin/env python3
"""Load, kills and readings for the cell of two apps that begin with this version (PLAN.md).

    apps.py --out DIR --node a=IP --node b=IP --node c=IP --http PORT --ctl PORT
            --metrics PORT --binary BINARY --bucket s3://BUCKET/PREFIX --key FILE
            --seconds S --every E --kills N [--rate R --burst B]
    apps.py project --app open|sealed --component FILE --out DIR

`project` writes the project file that the cell deploys (apps.sh). The two apps are the
same: bench/keeper in a class for each write mode, twelve jobs that are due every minute,
one that is only started by hand, and the operator's limits. `kill/sealed` was begun with
`deploy --encrypt`, `kill/open` was not: what the scan finds of the open one shows that
it would find it.

While it writes, a node is killed every --every seconds and started again 75 s later.
A minute before each kill but the first, one node gets far more requests for the open app
than its limit lets through. The bucket is listed all the time, and every object read
once and searched for the text that each write, each file and each run carries.

It leaves, in DIR: logs/CLASS.log (the lines of bench/ledger/README.md), sizes.jsonl (the
writes with a file), kills.jsonl, flood.jsonl, hand.jsonl, scan.jsonl, jobs.json,
files.jsonl (each file read back), files-APP.json and read/ (each actor as each node and
the bucket alone have it). Bucket settings come from AWS_*. Standard library only.
"""

import argparse
import asyncio
import collections
import http.client
import json
import pathlib
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import collect  # noqa: E402
import pages  # noqa: E402
import rule  # noqa: E402
from extra import Log  # noqa: E402
from pairs import Client  # noqa: E402

APPS = {"open": "o", "sealed": "s"}
MODES = {"strict": "strict", "batched": "batched", "held": "peer-held"}
JOBS, ACTORS = 12, 4
BLOCK = 65_536  # as bench/keeper/src/lib.rs
# The bytes of every sixteenth write's file, in turn: under a block, one, just over, several, many.
FILES = (900, 65_536, 70_000, 300_000, 900, 131_072, 40_000, 2_000_000)
# A node writes what is over 16 MiB in parts: a file like that for the first actor of a class, now and then.
LARGE = 20_000_000
ROUTE = "/" + "record"  # of the actor, for a job
collect.HOST.update({f"{short}-{mode}": app for app, short in APPS.items() for mode in MODES})


def project(app, component):
    """The project file of one of the two apps."""
    short = APPS[app]
    out = [f'[app]\ntenant = "kill"\nname = "{app}"\n']
    for mode, writes in MODES.items():
        out.append(f'[classes.{short}-{mode}]\ncomponent = "{component}"\nconfig = "mark"\naccess = "open"\nwrites = "{writes}"\n')
    out.append(f'[classes.{short}-runs]\ncomponent = "{component}"\nconfig = "mark"\naccess = "internal"\n')
    for n in range(JOBS):
        out.append(f'[jobs.each-{n:02}]\ncron = "* * * * *"\nactor = "{short}-runs/each-{n:02}"\npath = "{ROUTE}"\n')
    # Due once, half a year from any of these tests: it runs by hand only.
    out.append(f'[jobs.hand]\ncron = "0 0 30 6 *"\nactor = "{short}-runs/hand"\npath = "{ROUTE}"\n')
    return "\n".join(out)


def content(app, op, size):
    """The bytes of a file as the actor writes them."""
    line = f"WKKILL-{app}-{op}\n"
    text = (line * (BLOCK // len(line) + 1))[:BLOCK]
    blocks = [f"{n:015}\n" + text[16:] for n in range(-(-size // BLOCK))]
    return "".join(blocks)[:size]


def lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []


class Cell:
    def __init__(self, args):
        self.args, self.begun = args, time.monotonic()
        self.end = self.begun + args.seconds
        self.targets = [f"{args.nodes[n]}:{args.http}" for n in "abc"]
        (args.out / "logs").mkdir(parents=True, exist_ok=True)
        self.logs = {f"{s}-{m}": Log(args.out / "logs" / f"{s}-{m}.log") for s in APPS.values() for m in MODES}
        self.acked, self.over, self.writing = set(), threading.Event(), threading.Lock()

    def note(self, name, **what):
        with self.writing, open(self.args.out / f"{name}.jsonl", "a", encoding="utf-8") as out:
            out.write(json.dumps({"at_ms": time.time_ns() // 1_000_000, **what}) + "\n")

    async def writer(self, class_, index):
        """One write every two seconds to one actor, each sent again until it is acknowledged."""
        log, actor, node, n = self.logs[class_], f"a{index}", index % 3, 0
        client, due = Client(self.targets[node]), self.begun + index / 2
        while (due := max(due + 2, time.monotonic())) < self.end:
            await asyncio.sleep(max(0, due - time.monotonic()))
            n += 1
            op, size = f"{class_}-{actor}-{n}", FILES[(n // 16 + index) % len(FILES)] if n % 16 == 0 else 0
            if index == 0 and n % 400 == 40:
                size = LARGE
            log.line("sent", actor, op)
            if size:
                self.note("sizes", app="open" if class_[0] == "o" else "sealed", actor=f"{class_}/{actor}", id=op, bytes=size)
            tries = time.monotonic()
            while True:
                status, _, body = await client.ask("POST", class_, f"{actor}/op?id={op}&file={size}", 40)
                if status == 200:
                    log.line("ack", actor, op, body.strip())
                    self.acked.add(op)
                    break
                log.line("err", actor, op, f"http-{status}" if status else body)
                if time.monotonic() - tries > 300:
                    log.line("err", actor, op, "gave-up")
                    break
                if status != 429:
                    client.close()
                    node = (node + 1) % 3
                    client = Client(self.targets[node])
                await asyncio.sleep(0.25)
        client.close()

    async def control(self, node, what):
        def go():
            url = f"http://{self.args.nodes[node]}:{self.args.ctl}/{what}"
            return subprocess.run(["curl", "-sS", "-m", "70", "-X", "POST", url], capture_output=True, text=True, check=False).stdout.strip()
        at = time.time_ns() // 1_000_000
        self.note("kills", node=node, what=what, begun_ms=at, said=await asyncio.to_thread(go))

    async def deaths(self):
        for n in range(self.args.kills):
            await asyncio.sleep(max(0, self.begun + (n + 1) * self.args.every - time.monotonic()))
            node = "abc"[n % 3]
            await self.control(node, "kill")
            await asyncio.sleep(75)
            await self.control(node, "start")
            # Until the next kill, once this node takes requests again.
            await asyncio.sleep(max(0, self.begun + (n + 1) * self.args.every + self.args.every - 45 - time.monotonic()))
            if time.monotonic() < self.end - 45:
                await self.flood(node)

    async def flood(self, node, seconds=20, workers=24):
        """For 20 s as many requests for the open app through one node as it answers: how
        many it let through."""
        until, told, begun = time.monotonic() + seconds, collections.Counter(), time.monotonic()

        async def one():
            client = Client(self.targets["abc".index(node)])
            while time.monotonic() < until:
                status, _, _ = await client.ask("GET", "o-strict", "flood/export", 10)
                told[str(status)] += 1
                await asyncio.sleep(0.05)
            client.close()
        await asyncio.gather(*(one() for _ in range(workers)))
        self.note("flood", node=node, seconds=round(time.monotonic() - begun, 2), told=told)

    def command(self, app, *words, timeout=100):
        """A command of the operator, for one app: (exit, output)."""
        key = ["--secrets-key", self.args.key] if app == "sealed" else []
        try:
            done = subprocess.run([self.args.binary, *words, "--bucket", self.args.bucket, *key],
                                  capture_output=True, text=True, timeout=timeout, check=False)
            return done.returncode, done.stdout, done.stderr.strip()[-400:]
        except subprocess.TimeoutExpired:
            return None, "", "timeout"

    def jobs(self, app, what, *words, timeout=100):
        return self.command(app, "app", "jobs", what, *words, "--app", f"kill/{app}", "--json", timeout=timeout)

    async def hand(self, app):
        """A run by hand every minute, sent again with its own id until it is accepted, and
        once more after that: the second must change nothing."""
        n = 0
        while (due := max(self.begun + 20 + 60 * n, time.monotonic())) < self.end - 60:
            await asyncio.sleep(max(0, due - time.monotonic()))
            n += 1
            asked, said, answers = f"WKKILL-{app}-hand-{n}", [], []
            for _ in range(2):
                # A command that asked the node that died gives up after 75 s: it is then sent
                # again as it was.
                for _ in range(3):
                    begun = time.monotonic()
                    code, text, why = await asyncio.to_thread(self.jobs, app, "run", "hand", "--request-id", asked)
                    said.append([code, why, round(time.monotonic() - begun, 1)])
                    if code == 0:
                        answers.append('"duplicate": true' in text)
                        break
                    await asyncio.sleep(1)
                if not answers:
                    break
            self.note("hand", app=app, id=asked, accepted=bool(answers), said=said, duplicate=len(answers) == 2 and answers[1])

    def scan(self):
        """Reads every object once, as often as its content changes, and says which app's
        text it has. Runs in a thread of its own until `over`, and then once more."""
        name, _, prefix = self.args.bucket.removeprefix("s3://").partition("/")
        bucket, seen, rounds, last = pages.Bucket(name), set(), 0, False
        mine = threading.local()

        def look(key, tag):
            """(what it was, bytes) of one object; None if it was read before."""
            if (key, tag) in seen:
                return None
            for again in (True, False):
                if not hasattr(mine, "bucket"):
                    mine.bucket = pages.Bucket(name)
                try:
                    status, data = mine.bucket.raw(key)
                    break
                except (OSError, http.client.HTTPException):
                    # A connection that the bucket had closed.
                    del mine.bucket
                    if not again:
                        raise
            if status == 404:  # collected since the listing
                return "gone", 0
            if status != 200:
                raise RuntimeError(f"{key}: http {status}")
            seen.add((key, tag))
            found = [app for app in APPS if f"WKKILL-{app}".encode() in data or f"WKKILL-{app}" in key]
            self.note("scan", key=key[len(prefix) + 1:], bytes=len(data), found=found, sealed=data[:7] == b"WKSEAL\0")
            return "read", len(data)
        pool = collect.concurrent.futures.ThreadPoolExecutor(8)
        while not last:
            last, begun, more, counts = self.over.is_set(), time.monotonic(), {}, collections.Counter()
            try:
                while True:
                    body, _ = bucket.page(prefix=f"{prefix}/", **more)
                    for told in pool.map(look, pages.tags(body, "Key"), pages.tags(body, "ETag")):
                        if told:
                            counts[told[0]] += 1
                            counts["bytes"] += told[1]
                    token = pages.tags(body, "NextContinuationToken")
                    if not token:
                        break
                    more = {"continuation-token": token[0]}
            except (OSError, RuntimeError, ValueError, http.client.HTTPException) as error:
                # The listing begins anew; the last one has to end well.
                self.note("scan", error=f"{type(error).__name__}: {error}")
                bucket, last = pages.Bucket(name), False
                time.sleep(1)
                continue
            rounds += 1
            self.note("scan", round=rounds, last=last, seconds=round(time.monotonic() - begun, 1), **counts)
            if not last:
                self.over.wait(max(0, 20 - (time.monotonic() - begun)))

    async def settle(self):
        """The jobs are paused, and none runs any more: then what each says of itself."""
        out, places = {}, asyncio.Semaphore(6)

        async def pause(app, name):
            async with places:
                for _ in range(20):
                    code, _, why = await asyncio.to_thread(self.jobs, app, "pause", name)
                    if code == 0:
                        break
                    self.note("pause", app=app, job=name, said=why)
                    await asyncio.sleep(1)
        await asyncio.gather(*(pause(app, f"each-{n:02}") for app in APPS for n in range(JOBS)))
        begun = time.monotonic()
        while time.monotonic() - begun < 120:
            for app in APPS:
                code, text, why = await asyncio.to_thread(self.jobs, app, "list")
                out[app] = json.loads(text)["jobs"] if code == 0 else [{"unavailable": True, "reason": why}]
            if not any(j.get("unavailable") or j.get("active") for js in out.values() for j in js):
                break
            await asyncio.sleep(1)
        (self.args.out / "jobs.json").write_text(json.dumps(out, indent=1), encoding="utf-8")

    async def from_nodes(self):
        """Every actor through each node, and each file that was acknowledged through one."""
        limit = asyncio.Semaphore(8)

        async def ask(node, class_, path):
            begun = time.monotonic()
            async with limit:
                while True:
                    client = Client(self.targets["abc".index(node)])
                    status, _, body = await client.ask("GET", class_, path, 40)
                    client.close()
                    if status == 200 or time.monotonic() - begun > 90:
                        return status, body
                    await asyncio.sleep(0.5)

        async def actor(node, class_, name):
            status, body = await ask(node, class_, f"{name}/export")
            folder = self.args.out / "read/nodes" / node / class_
            folder.mkdir(parents=True, exist_ok=True)
            (folder / (f"{name}.txt" if status == 200 else f"{name}.error")).write_text(body, encoding="utf-8")

        async def file(number, asked):
            node, (class_, name), op, size = "abc"[number % 3], asked["actor"].split("/"), asked["id"], asked["bytes"]
            status, body = 200, ""
            while status == 200 and len(body) < size:
                status, part = await ask(node, class_, f"{name}/file?id={op}&from={len(body)}")
                if not part:
                    break
                body += part
            self.note("files", node=node, id=op, bytes=size, status=status, got=len(body), whole=status == 200 and body == content(asked["app"], op, size))
        await asyncio.gather(*(actor(n, c, f"a{i}") for n in "abc" for c in self.logs for i in range(ACTORS)))
        wanted = [f for f in lines(self.args.out / "sizes.jsonl") if f["id"] in self.acked]
        await asyncio.gather(*(file(k, f) for k, f in enumerate(wanted)))

    def from_bucket(self):
        """Every actor from the bucket alone, the targets of the jobs too; and one of the
        encrypted app without its key, which must be refused."""
        out = self.args.out / "read/bucket"
        queries = {"txt": "SELECT seq, id FROM ops ORDER BY seq"}
        jobs = {"runs": "SELECT run_id, job, scheduled_ms, manual, attempt FROM runs ORDER BY scheduled_ms",
                "deliveries": "SELECT run_id, attempt, at_ms FROM deliveries ORDER BY rowid"}
        actors = [(app, f"{s}-{m}", f"a{i}", queries) for app, s in APPS.items() for m in MODES for i in range(ACTORS)]
        actors += [(app, f"{s}-runs", name, jobs) for app, s in APPS.items() for name in [*(f"each-{n:02}" for n in range(JOBS)), "hand"]]

        def one(app, class_, name, wanted):
            (out / class_).mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=out) as folder:
                database = pathlib.Path(folder) / "db"
                code, _, why = self.command(app, "actor", "export", f"kill/{app}", f"{class_}/{name}", "--output", str(database),
                                            "--tmpdir", folder, timeout=300)
                if code != 0:
                    (out / class_ / f"{name}.error").write_text(why, encoding="utf-8")
                    return
                con = sqlite3.connect(f"file:{database}?mode=ro&immutable=1", uri=True)
                whole = con.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
                for kind, query in wanted.items():
                    text = "".join(" ".join(map(str, row)) + "\n" for row in con.execute(query))
                    (out / class_ / f"{name}.{kind if whole else 'error'}").write_text(text, encoding="utf-8")
                con.close()
        with collect.concurrent.futures.ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda a: one(*a), actors))
        with tempfile.TemporaryDirectory(dir=out) as folder:
            # As the open app's: without the key.
            code, _, why = self.command("open", "actor", "export", "kill/sealed", "s-strict/a0", "--output", f"{folder}/db", "--tmpdir", folder)
        self.note("keyless", exit=code, said=why)

    async def run(self):
        scan = threading.Thread(target=self.scan, daemon=True)
        stop = threading.Event()
        args = argparse.Namespace(**vars(self.args))
        args.out = args.out / "rule.jsonl"
        args.target = [f"{args.nodes[n]}:{args.metrics}" for n in "abc"]
        watcher = asyncio.create_task(asyncio.to_thread(rule.watch, args, stop))
        scan.start()
        self.note("kills", what="begun")
        writers = [self.writer(c, i) for c in self.logs for i in range(ACTORS)]
        try:
            await asyncio.gather(self.deaths(), *(self.hand(app) for app in APPS), *writers)
            await self.settle()
            await self.from_nodes()
        finally:
            stop.set()
            await watcher
        for node in "abc":
            await self.control(node, "stop")
        await asyncio.to_thread(self.from_bucket)
        self.over.set()
        await asyncio.to_thread(scan.join)
        for app in APPS:
            # Without a key: it counts the files that begin as sealed state does.
            code, text, why = await asyncio.to_thread(self.command, "open", "app", "files", "--app", f"kill/{app}", "--json", timeout=600)
            (self.args.out / f"files-{app}.json").write_text(text if code == 0 else json.dumps({"files": 0, "marked_files": -1, "why": why}), encoding="utf-8")
            code, text, why = await asyncio.to_thread(self.command, app, "cluster", "verify", "--deep", "--app", f"kill/{app}", timeout=900)
            (self.args.out / f"verify-{app}.log").write_text(f"{text}\n{why}\nverify-exit={code}\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("what", nargs="?", choices=("run", "project"), default="run")
    parser.add_argument("--out", type=pathlib.Path, required=True)
    parser.add_argument("--app", choices=APPS)
    parser.add_argument("--component")
    parser.add_argument("--node", action="append", default=[])
    for name in ("--http", "--ctl", "--metrics", "--binary", "--bucket", "--key"):
        parser.add_argument(name)
    parser.add_argument("--seconds", type=float)
    parser.add_argument("--every", type=float)
    parser.add_argument("--kills", type=int)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    if args.what == "project":
        (args.out / "wasmkeep.toml").write_text(project(args.app, args.component), encoding="utf-8")
        (args.out / "mark").write_text(f"MARK={args.app}\n", encoding="utf-8")
        return 0
    args.nodes = dict(n.split("=") for n in args.node)
    asyncio.run(Cell(args).run())
    return 0


if __name__ == "__main__":
    sys.exit(main())
