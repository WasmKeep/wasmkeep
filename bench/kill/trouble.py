#!/usr/bin/env python3
"""The bucket stops for a minute while gated answers wait for it. See PLAN.md and README.md.

Writes RUN_DIR: trial.json (what was done and when), samples.jsonl (each node, each second),
CLASS-ACTOR.log (each request and what became of it) and one folder for each reading.
trouble_check.py judges them. Needs Python 3.11, its standard library only.

    sent AT ID NODE               a write, sent once, to that node
    done AT ID NODE WHAT          the number answered, `ok` of a large answer, `unknown`, `not-run`,
                                  `http-N`, or why there was no answer; NODE is the one that answered
    told SENT AT NODE SEQ:ID,...  what a reader was told
"""

import argparse
import asyncio
import concurrent.futures
import contextlib
import json
import pathlib
import re
import resource
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import collect
import live
from pairs import Client

# One app: two gated classes, small answers and large ones, and a strict one beside them.
SMALL, LARGE, STRICT = "ledger", "big", "strict"
collect.HOST.update({LARGE: "t", STRICT: "t"})
SIZES = (200, 400, 800)  # KiB of a large answer
PAGE, TAIL = 2000, 20
# Kind, what the relays do with the writes of every actor, and the letter of the node that dies.
FULL = (("hang", "lost", None), ("fail", "refuse", None), ("hang", "late", None), ("hang", "lost", None), ("kill", "late", "b"))
SHORT = (FULL[0], FULL[1], FULL[4])
GAUGES = {"resident": "actors_resident", "answers": "gated_answers", "bytes": "gated_answer_bytes", "room": "gated_room_bytes",
          "told": "gated_answer_wait_seconds_count", "waited": "gated_answer_wait_seconds_sum",
          "uploads": "segment_upload_seconds_count"}
now = time.monotonic


async def page(ip, port, path):
    """A small GET that keeps no thread: one is sent each second to each node."""
    async with asyncio.timeout(4):
        reader, writer = await asyncio.open_connection(ip, port)
        try:
            writer.write(" ".join(["GET", "/" + path, "HTTP/1.0\r\nHost: localhost\r\n\r\n"]).encode())
            head, _, body = (await reader.read()).partition(b"\r\n\r\n")
            if head.split()[1] != b"200":
                raise ValueError(head.split(b"\r\n")[0].decode())
            return body.decode()
        finally:
            writer.close()


def gauges(text):
    """The numbers of one metrics page; `room` only from a version that has it."""
    found = {}
    for key, name in GAUGES.items():
        if value := re.search(rf"^wasmkeep_{name} (\S+)$", text, re.M):
            found[key] = float(value[1]) if key == "waited" else int(float(value[1]))
    found["unknown"] = {reason: int(n) for reason, n in
                        re.findall(r'^wasmkeep_gated_answers_unknown_total\{reason="(\w+)"\} (\d+)$', text, re.M)}
    return found


class Trial(live.Trial):
    def __init__(self, args, stack):
        super().__init__(args)
        self.plan = SHORT if args.short else FULL
        self.actors = ([(SMALL, f"g{i}") for i in range(args.small)] + [(LARGE, f"l{i}") for i in range(args.large)]
                       + [(STRICT, f"x{i}") for i in range(args.strict)])
        self.data.update(plan=self.plan, seconds=args.seconds, rounds=[], reads={}, said={}, sizes=SIZES,
                         callers={SMALL: args.small_callers, LARGE: args.large_callers, STRICT: 1},
                         actors=[f"{c}/{n}" for c, n in self.actors])
        # An actor starts on the node that is asked first, and is asked there until it moved.
        self.at = {a: "abc"[i % 3] for i, a in enumerate(self.actors)}
        self.up, self.stack, self.logs = set(), stack, {}
        self.samples = stack.enter_context((args.out / "samples.jsonl").open("x", buffering=1))
        self.serial = 0
        self.good = {}  # actor: when the last acknowledged write of it was sent
        self.top = {}  # small actor: the highest number acknowledged
        self.over = asyncio.Event()

    def log(self, actor, line):
        if actor not in self.logs:
            self.logs[actor] = self.stack.enter_context((self.args.out / f"{actor[0]}-{actor[1]}.log").open("x"))
        self.logs[actor].write(line + "\n")

    def target(self, node):
        return f"{self.args.nodes[node]}:{self.args.http}"

    def another(self, node):
        """The next node that is up."""
        ring = "abcab"
        start = ring.index(node) + 1
        return next((n for n in ring[start:start + 2] if n in self.up), node)

    async def start(self, node):
        said = await self.ctl("start", node)
        self.up.add(node)
        await self.ready(node)
        self.data.setdefault("starts", []).append([node, said, now()])

    async def write(self, client, actor, lane, node):
        """One write, sent once. Its log lines say all that the checker knows of it."""
        cls, name = actor
        self.serial += 1
        op = f"{name}-{lane}-{self.serial}"
        size = SIZES[self.serial % len(SIZES)]
        path = f"{name}/big-answer?kb={size}" if cls == LARGE else f"{name}/op?id={op}"
        sent = now()
        self.log(actor, f"sent {sent} {op} {node}")
        status, by, body = await client.ask("POST", cls, path, 120)
        if status == 200:
            if cls == LARGE:
                what = "ok" if len(body) == size * 1024 and not body.strip("Z") else "invalid-answer"
            else:
                what = body.strip() if body.strip().isdecimal() else "invalid-answer"
        elif status is None:
            what = body
        elif client.fields.get("x-wasmkeep-outcome") == "unknown":
            what = "unknown"
        elif status == 503 and "retry-after" in client.fields:
            what = "not-run"
        else:
            what = f"http-{status}"
        self.log(actor, f"done {now()} {op} {by or '-'} {what}")
        if what.startswith("http-"):
            # What it said, without its numbers and names: a few lines at most.
            text = f"{cls} {what}: {re.sub(r'[0-9a-f]*[0-9][0-9a-f]*', 'N', body.strip())[:160]}"
            self.data["said"][text] = self.data["said"].get(text, 0) + 1
        if status != 200:
            return None
        self.good[actor] = max(sent, self.good.get(actor, 0))
        if cls == SMALL and what.isdecimal():
            self.top[actor] = max(int(what), self.top.get(actor, 0))
        return by

    async def caller(self, actor, lane, every=0.0):
        """Writes again as soon as it hears back, or every so many seconds."""
        client, node, due = None, self.at[actor], now() + every * (self.serial % 97) / 97
        try:
            while not self.over.is_set():
                if every:
                    await self.pause(due - now())
                    due = max(due + every, now())
                if node not in self.up:
                    node = self.another(node)
                if client is None or client.target != self.target(node):
                    if client:
                        client.close()
                    client = Client(self.target(node))
                by = await self.write(client, actor, lane, node)
                if by is None:
                    await self.pause(0.5)
                else:
                    node = self.at[actor] = by
        finally:
            if client:
                client.close()

    async def pause(self, seconds):
        """Until then, or until the load is over."""
        if seconds > 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.over.wait(), seconds)

    async def reader(self, via):
        """Reads the end of one small ledger after the other, through a node that need not have it."""
        mine = [a for a in self.actors if a[0] == SMALL]
        client, turn = Client(self.target(via)), "abc".index(via)
        try:
            while not self.over.is_set():
                actor = mine[turn * 7 % len(mine)]
                turn += 1
                if via not in self.up:
                    await self.pause(0.5)
                    continue
                sent, after = now(), max(0, self.top.get(actor, 0) - TAIL)
                status, by, body = await client.ask("GET", SMALL, f"{actor[1]}/page?after={after}", 120)
                if status == 200 and body:
                    self.log(actor, f"told {sent} {now()} {by} {','.join(':'.join(line.split()) for line in body.splitlines())}")
                await self.pause(0.02 if status == 200 else 0.5)
        finally:
            client.close()

    async def sampler(self):
        """Each second, each node: its metrics, its memory, or why there is none."""
        async def one(node):
            entry = dict(node=node, at=now())
            try:
                text, memory = await asyncio.gather(page(self.args.nodes[node], self.args.metrics, "metrics"),
                                                    page(self.args.nodes[node], self.args.ctl, "memory"))
                entry.update(gauges(text), **json.loads(memory))
            except (OSError, ValueError, IndexError, TimeoutError) as error:
                entry["error"] = repr(error)
            entry["took"] = now() - entry["at"]
            self.samples.write(json.dumps(entry) + "\n")
        due = now()
        async with asyncio.TaskGroup() as group:
            while True:
                for node in "abc":
                    group.create_task(one(node))
                due = max(due + 1, now())
                await asyncio.sleep(due - now())

    async def relays(self, path, method="POST"):
        return dict(zip("abc", await asyncio.gather(*(self.ctl(path, n, method, relay=True) for n in "abc"))))

    async def pids(self):
        return {n: i for n, i in zip("abc", await asyncio.gather(*(self.info(n) for n in "abc")))}

    async def trouble(self, index, kind, how, victim):
        r = dict(index=index, kind=kind, how=how, victim=victim)
        self.data["rounds"].append(r)
        r["before"] = await self.pids()
        before = {n: json.loads(t) for n, t in (await self.relays("", "GET")).items()}
        r["hold"] = now()
        await self.relays(f"hold?how={how}&of=actors")
        r["held"] = now()  # from here on no write of an actor reaches the bucket
        print(f"round {index}: {kind} ({how})", flush=True)
        if victim:
            await asyncio.sleep(self.args.seconds / 2)
            r["kill"] = now()
            self.up.discard(victim)
            r["exit"] = await self.ctl("kill", victim)
            r["dead"] = now()
        await asyncio.sleep(max(0, r["held"] + self.args.seconds - now()))
        after = {n: json.loads(t) for n, t in (await self.relays("", "GET")).items()}
        r["stopped"] = {n: after[n]["total"] + after[n]["refused"] - before[n]["total"] - before[n]["refused"] for n in "abc"}
        r["pass"] = now()  # up to here
        await self.relays("pass")
        r["passed"] = now()
        self.save()
        async with asyncio.TaskGroup() as group:
            if victim:
                group.create_task(self.start(victim))
            for node in "abc":
                group.create_task(self.serves(index, node, r["passed"] + 120))
            group.create_task(self.all_answer(r["passed"], r["passed"] + 120))
        r["recovered"] = now()
        r["after"] = await self.pids()
        print(f"round {index}: recovered after {r['recovered'] - r['passed']:.1f} s", flush=True)
        self.save()

    async def serves(self, index, node, until):
        """A new actor through this node, which therefore starts there, until it takes a write."""
        actor, client = (SMALL, f"new{index}{node}"), Client(self.target(node))
        self.data["actors"].append("/".join(actor))
        while now() < until and await self.write(client, actor, "probe", node) is None:
            await asyncio.sleep(0.25)
        client.close()

    async def begin(self):
        """Every actor in memory, some at a time: each start is a snapshot."""
        gate = asyncio.Semaphore(24)

        async def one(actor):
            async with gate:
                client, until = Client(self.target(self.at[actor])), now() + 120
                while now() < until and await self.write(client, actor, "first", self.at[actor]) is None:
                    await asyncio.sleep(0.5)
                client.close()
        await asyncio.gather(*(one(a) for a in self.actors))

    async def all_answer(self, since, until):
        while now() < until and any(self.good.get(a, 0) < since for a in self.actors):
            await asyncio.sleep(0.25)

    def every_actor(self):
        return [tuple(a.split("/")) for a in self.data["actors"]]

    async def pages(self, client, actor):
        """All of an actor through a node: the rows of a ledger, or how many large answers."""
        async def get(path):
            async with asyncio.timeout(120):
                while True:
                    status, _, body = await client.ask("GET", actor[0], f"{actor[1]}/{path}", 60)
                    if status == 200:
                        return body.splitlines()
                    await asyncio.sleep(0.5)
        if actor[0] == LARGE:
            return await get("plain")
        lines = []
        while True:
            part = await get(f"page?after={len(lines)}")
            lines += part
            if len(part) < PAGE:
                return lines

    def exported(self, actor):
        """The same from the bucket alone."""
        with tempfile.TemporaryDirectory(dir=self.args.out) as folder:
            database = pathlib.Path(folder) / "db"
            collect.tool(self.args, "actor", "export", "kill/main", "/".join(actor), "--output", str(database), "--tmpdir", folder)
            if actor[0] == LARGE:
                words = dict(line.split() for line in collect.rows(database, actor[1], "t"))
                return [words["plain"]]
            return collect.rows(database, actor[1], SMALL)

    async def read(self, phase, via=None):
        print("reading", phase, flush=True)
        entry = self.data["reads"][phase] = dict(at=now(), via=via, errors={})
        gate = asyncio.Semaphore(24 if via else self.args.exports)

        async def one(actor):
            async with gate:
                client = Client(self.target(via)) if via else None
                try:
                    lines = await self.pages(client, actor) if via else await asyncio.to_thread(self.exported, actor)
                    collect.write(self.args.out / phase, *actor, lambda: lines)
                except Exception as error:
                    entry["errors"]["/".join(actor)] = repr(error)[:300]
                finally:
                    if client:
                        client.close()
        await asyncio.gather(*(one(a) for a in self.every_actor()))
        entry["done"] = now()
        self.save()

    async def last(self, via):
        """One more write to each actor through this node."""
        async def one(actor):
            client, until = Client(self.target(via)), now() + 120
            while now() < until and await self.write(client, actor, "last" + via, via) is None:
                await asyncio.sleep(0.5)
            client.close()
        await asyncio.gather(*(one(a) for a in self.every_actor()))

    async def state(self):
        said = await self.status()
        return dict(floor=said["upgrade"][0]["floor"], gated=sorted(said["apps"][0]["gated"]),
                    versions={n["id"]: n["version"] for n in said["nodes"] if n["live"] and n["app"] == "kill/main"})

    async def exercise(self):
        self.data["initial"] = await self.state()
        if self.data["initial"]["gated"] != sorted([SMALL, LARGE]) or set(self.data["initial"]["versions"]) != set("abc"):
            raise RuntimeError(f"need `{SMALL}` and `{LARGE}` gated on three nodes: {self.data['initial']}")
        self.data["begun"] = now()
        await self.begin()
        callers = [asyncio.create_task(self.caller(a, lane, self.args.large_every if a[0] == LARGE else 0))
                   for a in self.actors for lane in range(self.data["callers"][a[0]])]
        callers += [asyncio.create_task(self.reader(n)) for n in "abc"]
        try:
            self.data["warm"] = now()
            for index, (kind, how, victim) in enumerate(self.plan):
                await asyncio.sleep(self.args.settle)
                await self.trouble(index, kind, how, victim)
            await asyncio.sleep(self.args.settle)
        finally:
            self.over.set()
            for result in await asyncio.gather(*callers, return_exceptions=True):
                if isinstance(result, Exception):
                    raise result
        self.data["ended"] = now()

    async def run(self):
        asyncio.get_running_loop().set_default_executor(concurrent.futures.ThreadPoolExecutor(max(16, self.args.exports)))
        sampling = None
        try:
            async with asyncio.TaskGroup() as group:
                for node in "abc":
                    group.create_task(self.start(node))
            sampling = asyncio.create_task(self.sampler())
            await self.exercise()
            await self.read("bucket1")
            for node in "abc":
                await self.read(node, node)
            for node in "abc":
                await self.last(node)
            self.data["final"] = await self.state()
        finally:
            # No hold may outlive the driver: the nodes stop, and the bucket is read.
            with contextlib.suppress(OSError, RuntimeError):
                await self.relays("pass")
            self.data["stops"] = await asyncio.gather(*(self.ctl("stop", n) for n in sorted(self.up)), return_exceptions=True)
            self.data["stops"] = [str(s) for s in self.data["stops"]]
            if sampling:
                sampling.cancel()
                await asyncio.gather(sampling, return_exceptions=True)
            self.save()
        await self.read("bucket2")
        with (self.args.out / "verify.log").open("wb") as log:
            self.data["verify"] = (await asyncio.to_thread(subprocess.run, [
                self.args.binary, "cluster", "verify", "--deep", "--bucket", self.args.bucket],
                stdout=log, stderr=log, timeout=900, check=False)).returncode
        self.data["finished"] = now()
        self.save()


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", required=True, type=pathlib.Path)
    parser.add_argument("--binary", required=True, type=pathlib.Path)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--node", action="append", required=True, metavar="ID=IP", help="a, b and c")
    for name in ("http", "ctl", "metrics", "relay"):
        parser.add_argument("--" + name, type=int, required=True)
    parser.add_argument("--short", action="store_true", help="three rounds and not five, for one machine")
    parser.add_argument("--seconds", type=float, help="of each trouble (60; 28 with --short)")
    parser.add_argument("--settle", type=float, help="of load before each trouble (12; 8 with --short)")
    parser.add_argument("--small", type=int, default=210, help="gated actors with small answers")
    parser.add_argument("--large", type=int, default=120, help="gated actors with answers of 200 to 800 KiB")
    parser.add_argument("--strict", type=int, default=30)
    parser.add_argument("--small-callers", type=int, default=4, help="callers of each")
    parser.add_argument("--large-callers", type=int, default=6)
    parser.add_argument("--large-every", type=float, default=5, help="seconds from one call of such a caller to its next")
    parser.add_argument("--exports", type=int, default=8, help="actors read from the bucket at once")
    parser.add_argument("--bound", type=int, help="bytes that each node may hold (trouble_check.py)")
    args = parser.parse_args()
    args.nodes = dict(n.split("=", 1) for n in args.node)
    if set(args.nodes) != set("abc"):
        parser.error("supply --node a=IP, b and c")
    args.seconds = args.seconds or (28 if args.short else 60)
    args.settle = args.settle or (8 if args.short else 12)
    args.cell = "trouble"
    args.binary = str(args.binary.resolve())
    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=False)
    # A socket for each caller, and a log for each actor.
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    with contextlib.ExitStack() as stack:
        asyncio.run(Trial(args, stack).run())
    import trouble_check
    return trouble_check.report(args.out, args.bound)


if __name__ == "__main__":
    sys.exit(main())
