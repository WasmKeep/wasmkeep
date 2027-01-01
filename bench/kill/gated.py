#!/usr/bin/env python3
"""Kill the owners of busy gated ledgers. See PLAN.md and README.md."""

import argparse
import asyncio
import concurrent.futures
import contextlib
import json
import pathlib
import re
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import collect
import extra
import live
import live_local
from pairs import Client

now = time.monotonic
HOT = [f"h{i}" for i in range(4)]
SINGLE = {f"s{i}": ("socket", "call", "fetch", "")[i % 4] for i in range(20)}
ACTORS = [*HOT, *SINGLE, "receipts"]
PAGE = 2000  # rows of one answer of the guest
READERS = 8  # callers that read one ledger


def at_least(floor, needed=(0, 31)):
    """The app is on the first version with this mode, or on a later one."""
    return tuple(map(int, floor.split("."))) >= needed


class Trial(live.Trial):
    def __init__(self, args, stack):
        super().__init__(args)
        self.data.update(seconds=args.seconds, kills=args.kills, rounds=[], reads={}, starts=[])
        self.via = {actor: "abc"[i % 3] for i, actor in enumerate(ACTORS)}
        self.logs = {a: stack.enter_context((args.out / f"{a}.log").open("x", buffering=1)) for a in ACTORS}
        self.heard = stack.enter_context((args.out / "heard.log").open("x", buffering=1))
        self.clients = {}
        self.running = set()
        self.serial = 0

    def status(self):
        status = json.loads(collect.tool(self.args, "cluster", "status", "--json"))
        nodes = [n for n in status["nodes"] if n["live"] and n["app"] == "kill/main"]
        return dict(floor=status["upgrade"][0]["floor"], gated=status["apps"][0]["gated"],
                    versions={n["id"]: n["version"] for n in nodes if "gated" in n["words"]},
                    heads="recorded-head format is enabled" in collect.tool(
                        self.args, "app", "format", "--app", "kill/main"))

    async def start(self, node):
        started = await self.ctl("start", node)
        self.running.add(node)
        await self.ready(node)
        self.data["starts"].append([node, started, now()])

    def target(self, node):
        return f"{self.args.nodes[node]}:{self.args.http}"

    async def write_one(self, actor, lane, via, phase):
        key = actor, lane
        client = self.clients.get(key)
        if not client or client.target != self.target(via):
            if client:
                client.close()
            client = self.clients[key] = Client(self.target(via))
        self.serial += 1
        op = f"{actor}-{lane}-{self.serial}"
        way = SINGLE.get(actor) if phase == "load" else None
        path = f"{actor}/op?id={op}" + (f"&tell={way}" if way else "")
        log = self.logs[actor]
        log.write(f"sent {now()} {op} {via} {phase}\n")
        status, owner, body = await client.ask("POST", "ledger", path, 120)
        result = body.strip() if status == 200 or not status else f"http-{status}"
        if status == 200 and not result.isdecimal():
            result = "invalid-number"
        log.write(f"done {now()} {op} {owner or '-'} {result}\n")
        return status == 200 and result.isdecimal()

    async def load(self, actor, lane):
        while now() < self.end:
            due = now() + 1
            ok = await self.write_one(actor, lane, self.via[actor], "load")
            if actor in SINGLE:
                await asyncio.sleep(max(0, due - now()))
            elif not ok:
                await asyncio.sleep(0.5)

    async def listen(self, actor):
        while now() < self.end:
            writer = None
            try:
                async with asyncio.timeout(120):
                    reader, writer = await extra.connect(self.target(self.via[actor]), "t", "/actor/ledger/" + actor)
                while True:
                    code, payload = await extra.read_frame(reader)
                    if code == 8:
                        break
                    if code == 9:
                        writer.write(extra.frame(10, payload))
                    if code == 1:
                        self.heard.write(f"socket {now()} {actor} {payload.decode()}\n")
            except TimeoutError:
                self.heard.write(f"timeout {now()} {actor} open\n")
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                if writer:
                    writer.close()
            await asyncio.sleep(0.4)

    async def receive(self, reader, writer):
        try:
            async with asyncio.timeout(5):
                line = (await reader.readline()).decode().split()
                if len(line) == 3 and line[0] == "GET":
                    pair = line[1].removeprefix("/")
                    self.heard.write(f"fetch {now()} {pair.partition(':')[2].split('-')[0]} {pair}\n")
                    writer.write(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()

    async def sample(self, node):
        before = now()
        page = await asyncio.to_thread(live.request, self.args.nodes[node], self.args.metrics, "metrics", "GET")

        def value(name):
            return int(re.search(rf"^wasmkeep_{name} (\d+)$", page, re.M)[1])

        return dict(node=node, before=before, held=value("gated_answers"),
                    uploads=value("segment_upload_seconds_count"), at=now())

    async def kill(self, index):
        victim, survivor = "abc"[index % 3], "bca"[index % 3]
        # Sample even if the gauge stays at zero. A loss still counts.
        until = now() + 2
        while True:
            entry = await self.sample(victim)
            if entry["held"] or now() >= until:
                break
            await asyncio.sleep(0.05)
        entry["kill"] = now()
        entry["exit"] = await self.ctl("kill", victim)
        self.running.remove(victim)
        entry["dead"] = now()
        self.data["rounds"].append(entry)
        print(entry, flush=True)
        for actor in ACTORS:
            if self.via[actor] == victim:
                self.via[actor] = survivor
        self.save()

        async def restart():
            await asyncio.sleep(30)
            await self.start(victim)
            entry["ready"] = now()

        await asyncio.gather(restart(), self.read(f"kill{index}", survivor),
                             self.probes(f"kill{index}", survivor))
        self.save()

    async def probes(self, phase, via):
        async def one(actor):
            deadline = now() + 120
            while now() < deadline:
                if await self.write_one(actor, phase, via, phase):
                    return
                await asyncio.sleep(0.5)
        await asyncio.gather(*(one(a) for a in ACTORS))

    async def pages(self, actor, via):
        # Bound the read even under load. Do not chase a moving tail. Each answer of a gated class
        # waits for an upload, so READERS callers share the pages: one after the other, those of a
        # ledger of 40 minutes would take most of the 120 s after a kill.
        async def reader(paths):
            client = Client(self.target(via))
            try:
                got = []
                for path in paths:
                    async with asyncio.timeout(120):
                        while True:
                            status, _, body = await client.ask("GET", "ledger", actor + "/" + path, 120)
                            if status == 200:
                                break
                            await asyncio.sleep(0.5)
                    got.append(body.splitlines())
                return got
            finally:
                client.close()

        head = int((await reader(["head"]))[0][0])
        paths = [f"page?after={after}" for after in range(0, head, PAGE)]
        parts = await asyncio.gather(*(reader(paths[n::READERS]) for n in range(min(READERS, len(paths)))))
        lines = []
        for n in range(len(paths)):
            page = parts[n % READERS][n // READERS]
            if len(page) < min(PAGE, head - len(lines)):
                raise ValueError("page ended before head")
            lines.extend(page)
        return lines[:head]

    async def read(self, phase, via=None):
        print("reading", phase, flush=True)
        folder = self.args.out / phase
        entry = self.data["reads"][phase] = dict(at=now(), via=via)

        async def one(actor):
            try:
                if via:
                    lines = await self.pages(actor, via)
                else:
                    rows = await asyncio.to_thread(self.export, "ledger/" + actor)
                    lines = [f"{s} {op}" for s, op in rows]
                collect.write(folder, "ledger", actor, lambda: lines)
            except Exception as error:
                entry.setdefault("errors", {})[actor] = repr(error)
            entry.setdefault("done", {})[actor] = now()

        # A call in this snapshot must already be in the sender when we ask it.
        await one("receipts")
        await asyncio.gather(*(one(a) for a in ACTORS if a != "receipts"))
        self.save()

    async def exercise(self):
        state = self.data["initial"] = await asyncio.to_thread(self.status)
        if (not at_least(state["floor"]) or not state["heads"] or state["gated"] != ["ledger"]
                or set(state["versions"]) != set("abc")):
            raise RuntimeError(f"need a gated ledger, recorded heads and a floor of 0.31 or later on all three nodes: {state}")
        await asyncio.gather(*(self.write_one(a, "seed", self.via[a], "seed") for a in ACTORS))
        self.data["baseline"] = await asyncio.gather(*(self.sample(n) for n in "abc"))
        begun = self.data["begun"] = now()
        self.end = begun + self.args.seconds
        self.save()
        print("load", self.data["initial"], flush=True)
        listeners = [asyncio.create_task(self.listen(a)) for a in SINGLE if SINGLE[a] == "socket"]
        try:
            async with asyncio.TaskGroup() as group:
                for actor in HOT + list(SINGLE):
                    for lane in range(32 if actor in HOT else 1):
                        group.create_task(self.load(actor, lane))
                for index in range(self.args.kills):
                    due = begun + (index + 1) * self.args.seconds / (self.args.kills + 1)
                    await asyncio.sleep(max(0, due - now()))
                    await self.kill(index)
                await asyncio.sleep(max(0, self.end - now()))
        finally:
            for task in listeners:
                task.cancel()
            for result in await asyncio.gather(*listeners, return_exceptions=True):
                if isinstance(result, Exception):
                    raise result
        self.data["ended"] = now()
        self.data["last"] = await asyncio.gather(*(self.sample(n) for n in "abc"))
        await self.read("bucket1")
        for n in "abc":
            await self.read(n, n)
        for n in "abc":
            await self.probes("last" + n, n)
        self.data["final"] = await asyncio.to_thread(self.status)

    async def run(self):
        asyncio.get_running_loop().set_default_executor(concurrent.futures.ThreadPoolExecutor(4))
        host, port = self.args.receiver.rsplit(":", 1)
        async with await asyncio.start_server(self.receive, host, int(port)):
            try:
                async with asyncio.TaskGroup() as group:
                    for node in "abc":
                        group.create_task(self.start(node))
                await self.exercise()
            finally:
                for client in self.clients.values():
                    client.close()
                self.data["stops"] = await asyncio.gather(*(self.ctl("stop", n) for n in sorted(self.running)))
                self.save()
            await self.read("bucket2")
            with (self.args.out / "verify.log").open("wb") as log:
                self.data["verify"] = subprocess.run([self.args.binary, "cluster", "verify", "--deep",
                    "--bucket", self.args.bucket], stdout=log, stderr=log, timeout=900).returncode
            self.save()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=pathlib.Path)
    parser.add_argument("--local", action="store_true")
    parser.add_argument("--binary", type=pathlib.Path, default=pathlib.Path("target/debug/wasmkeep"))
    parser.add_argument("--bucket")
    parser.add_argument("--node", action="append", default=[], metavar="ID=IP")
    parser.add_argument("--receiver", help="driver IP:port as configured on the ledger")
    for name in ("http", "ctl", "metrics"):
        parser.add_argument("--" + name, type=int)
    parser.add_argument("--seconds", type=int, default=2400)
    parser.add_argument("--kills", type=int, default=9)
    args = parser.parse_args()
    args.nodes = dict(n.split("=", 1) for n in args.node)
    if not args.local and (set(args.nodes) != set("abc") or not all(
            [args.bucket, args.http, args.ctl, args.metrics, args.receiver])):
        parser.error("supply --node a=IP, b and c, --http, --ctl, --metrics, --receiver and --bucket")
    if args.kills < 2 or args.seconds <= 0:
        parser.error("need at least two kills and a positive duration")
    args.cell = "gated"
    args.binary = str(args.binary.resolve())
    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=False)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    with live_local.local(args) if args.local else contextlib.nullcontext(), contextlib.ExitStack() as stack:
        asyncio.run(Trial(args, stack).run())
    import gated_check
    return gated_check.report(args.out)


if __name__ == "__main__":
    sys.exit(main())
