#!/usr/bin/env python3
"""Paused owners and moving clocks (PLAN.md). Run with -IB, Python 3.11+."""

import argparse
import asyncio
import concurrent.futures
import contextlib
import http.client
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import collect
import live_check
import live_local
import pages
from pairs import Client, rows

collect.HOST["ledgerh"] = "t"  # one app, one lease and instance per process
now = time.monotonic


def request(ip, port, path, method):
    con = http.client.HTTPConnection(ip, port, timeout=70 if path == "stop" else 5)
    try:
        con.request(method, "/" + path)
        response = con.getresponse()
        text = response.read().decode().strip()
        if response.status != 200:
            raise RuntimeError(f"{path}: {response.status} {text[:160]}")
        return text
    finally:
        con.close()


class Trial:
    def __init__(self, args):
        self.args = args
        self.data = {"cell": args.cell, "rounds": [], "version": subprocess.check_output(
            [args.binary, "--version"], text=True).strip()}
        self.bucket, _, self.prefix = args.bucket.removeprefix("s3://").partition("/")

    def save(self):
        path = self.args.out / "trial.json"
        temp = path.with_suffix(".new")
        temp.write_text(json.dumps(self.data, indent=1) + "\n")
        temp.replace(path)

    async def ctl(self, path, node="a", method="POST", relay=False):
        port = self.args.relay if relay else self.args.ctl
        return await asyncio.to_thread(request, self.args.nodes[node], port, path, method)

    async def info(self, node="a"):
        return json.loads(await self.ctl("info", node, "GET"))

    async def ready(self, node):
        async with asyncio.timeout(120):
            while True:
                try:
                    await asyncio.to_thread(request, self.args.nodes[node], self.args.http, "_wasmkeep/ready", "GET")
                    return
                except (OSError, RuntimeError, http.client.HTTPException):
                    if (await self.info(node))["exit"] is not None:
                        raise RuntimeError(f"{node} exited before ready")
                    await asyncio.sleep(0.3)

    async def ask(self, via, actor, suffix, method="GET", timeout=5):
        client = Client(f"{self.args.nodes[via]}:{self.args.http}")
        cls, name = actor.split("/")
        try:
            status, owner, body = await client.ask(method, cls, name + "/" + suffix, timeout)
            return [status, owner, body.strip()]
        finally:
            client.close()

    async def write(self, r, actor, via, phase):
        op = f"w{r['index']}-{len(r['ops'])}"
        entry = dict(actor=actor, via=via, phase=phase, id=op, sent=now())
        r["ops"].append(entry)
        status, owner, body = await self.ask(via, actor, f"op?id={op}", "POST", 55 if via == "a" else 3)
        entry.update(done=now(), status=status, owner=owner)
        if status == 200:
            entry["seq"] = int(body)
        else:
            entry["error"] = body[:160]
        return status == 200

    async def writer(self, r, actor, via, stop):
        while not stop.is_set():
            await self.write(r, actor, via, "load")
            await asyncio.sleep(0.35)

    def records(self, actors):
        store = pages.Bucket(self.bucket)
        found = {}
        try:
            for actor in actors:
                status, body = store.get(f"{self.prefix}/state/kill/main/owners/{actor}")
                if status != 200:
                    raise RuntimeError(f"{actor}: owner http {status}")
                lines = body.splitlines()
                owner, instance = lines[1].split()
                witness = next((line.split()[1] for line in lines if line.startswith("witness ")), None)
                found[actor] = dict(at=now(), owner=owner, instance=instance, generation=int(lines[2]), witness=witness)
            return found
        finally:
            store.con.close()

    async def observe(self, r, stop):
        while not stop.is_set():
            r["records"].append(await asyncio.to_thread(self.records, r["actors"]))
            await asyncio.sleep(0.4)

    async def status(self):
        text = await asyncio.to_thread(collect.tool, self.args, "cluster", "status", "--json")
        return json.loads(text)

    async def offset(self, r, ms):
        pid = int(await self.ctl(f"clock/{ms}"))
        r["changes"].append(dict(at=now(), pid=pid, ms=ms))

    async def measure(self, r, ms):
        # The heartbeat is written by the tested binary, read by an unshifted CLI.
        end = now() + 12
        while True:
            status = await self.status()
            r["samples"].append(status)
            if live_check.measured(status, ms):
                return
            if now() > end:
                self.save()
                raise RuntimeError(f"no matching heartbeat with offset {ms} ms")
            await asyncio.sleep(0.35)

    async def proof(self):
        proof = self.data["proof"] = dict(pid=(await self.info())["pid"], changes=[], samples=[])
        await self.measure(proof, 0)
        try:
            await self.offset(proof, 5000)
            await self.measure(proof, 5000)
            await asyncio.sleep(4)
            proof["info"] = await self.info()
            proof["peers"] = await asyncio.gather(self.info("b"), self.info("c"))
        finally:
            await self.offset(proof, 0)
        await self.measure(proof, 0)
        self.save()
        if errors := live_check.proof_errors(proof):
            raise RuntimeError(str(errors))
        print("clock proof passed", flush=True)

    async def alarm(self, r):
        alarm = r["alarm"]
        while now() < r["begin"] + 120:
            sent = time.time_ns() // 1_000_000
            via = "b" if "paused" in r else "a"
            status, owner, body = await self.ask(via, alarm["actor"], "fired", timeout=2)
            if status == 200:
                alarm["polls"].append([sent, time.time_ns() // 1_000_000, owner, int(body)])
                if int(body):
                    return
            await asyncio.sleep(0.1)

    async def move(self, r):
        step = r["fault"]
        alarm = r["alarm"] = dict(actor=f"t/r{r['index']}", polls=[], due=time.time_ns() // 1_000_000 + 3000)
        if step == "drift":
            alarm["due"] += 9000
        alarm["arm"] = await self.ask("a", alarm["actor"], f"alarm?at={alarm['due']}", "POST")
        alarm["check"] = await self.ask("a", alarm["actor"], "alarm")
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.alarm(r))
            await asyncio.sleep(0.25)
            if step == "rewind":
                await self.pause(r, 20, rewind=True)
                return
            try:
                if step == "drift":
                    for ms in range(100, 3001, 100):
                        await self.offset(r, ms)
                        await asyncio.sleep(0.5)
                        if ms in (1000, 2000):
                            r["samples"].append(await self.status())
                    await self.measure(r, 3000)
                else:
                    await self.offset(r, step)
                    await self.measure(r, step)
                    await asyncio.sleep(4)
            finally:
                await self.offset(r, 0)
            await self.measure(r, 0)

    async def pause(self, r, duration, rewind=False):
        hold = duration == 32
        try:
            if hold:
                await self.ctl("hold?how=late", relay=True)
                async with asyncio.timeout(5):
                    while True:
                        r["upload"] = json.loads(await self.ctl("", method="GET", relay=True))
                        if r["upload"]["held"]:
                            break
                        await asyncio.sleep(0.02)
            r["pause_pid"] = int(await self.ctl("pause"))
            r["paused"] = now()
            if hold:
                r["paused_wall"] = time.time()
                r["stopped_upload"] = json.loads(await self.ctl("", method="GET", relay=True))
                await self.ctl("pass", relay=True)
            await asyncio.sleep(max(0, r["paused"] + duration - 1 - now()))
            if rewind:
                # The previous fast heartbeat may still be pinned on b. Do
                # not let the old owner run until every successor has acted.
                async with asyncio.timeout(25):
                    while not all(live_check.taken(r, a, now()) for a in r["actors"]):
                        await asyncio.sleep(0.2)
            r["stopped_status"] = await self.status()
            if hold:
                r["answered"] = json.loads(await self.ctl("", method="GET", relay=True))["answered"]
            if rewind:
                await self.offset(r, -3600000)
            await asyncio.sleep(max(0, r["paused"] + duration - now()))
        finally:
            if hold:
                await self.ctl("pass", relay=True)
            if "paused" in r:
                r["resume_wall"] = time.time()
                r["resume"] = now()
                r["resume_pid"] = int(await self.ctl("resume"))
        await asyncio.sleep(2)
        r["after"] = await self.info()
        if r["after"]["exit"] is not None:
            await self.ctl("start")
        elif rewind:
            await self.offset(r, 0)
        await self.ready("a")

    async def round(self, index, fault):
        actors = [f"{c}/r{index}" for c in live_check.CLASSES]
        r = dict(index=index, fault=fault, actors=actors, ops=[], records=[], changes=[], samples=[],
                 pid=(await self.info())["pid"])
        self.data["rounds"].append(r)
        print(f"round {index} {fault}", flush=True)
        for actor in actors:
            if not await self.write(r, actor, "a", "seed"):
                raise RuntimeError(str(r["ops"][-1]))
        r["initial"] = await asyncio.to_thread(self.records, actors)
        stop = asyncio.Event()
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.observe(r, stop))
            for actor in actors:
                for via in "ab":
                    tasks.create_task(self.writer(r, actor, via, stop))
            await asyncio.sleep(1)
            async with asyncio.timeout(45):
                while not any(s[actors[-1]]["witness"] in ("b", "c") for s in r["records"]):
                    await asyncio.sleep(0.2)
            r["begin"] = now()
            if self.args.cell == "paused":
                await self.pause(r, fault)
            else:
                await self.move(r)
            r["recovered"] = now()
            async with asyncio.timeout(120):
                while not all(any(o["actor"] == actor and o["sent"] >= r["recovered"] and o.get("status") == 200
                                  and o["via"] == "a" for o in r["ops"]) for actor in actors):
                    await asyncio.sleep(0.25)
            stop.set()
        r["healthy"] = await self.info()
        self.save()

    def export(self, actor):
        cls, name = actor.split("/")
        with tempfile.TemporaryDirectory(dir=self.args.out) as folder:
            db = pathlib.Path(folder) / "db"
            collect.tool(self.args, "actor", "export", "kill/main", actor, "--output", str(db), "--tmpdir", folder)
            lines = collect.rows(db, name, cls)
            return int(lines[-1].split()[1]) if cls == "t" else rows("\n".join(lines))

    async def read(self, actor, via):
        try:
            if via.startswith("bucket"):
                return await asyncio.to_thread(self.export, actor)
            alarm = actor.startswith("t/")
            async with asyncio.timeout(120):
                while True:
                    status, _, body = await self.ask(via, actor, "fired" if alarm else "export")
                    if status == 200:
                        return int(body) if alarm else rows(body)
                    await asyncio.sleep(0.5)
        except Exception as error:
            return {"error": str(error) or type(error).__name__}

    async def ending(self):
        rounds = self.data["rounds"]
        actors = [a for r in rounds for a in r["actors"]]
        actors += [r["alarm"]["actor"] for r in rounds if "alarm" in r]
        reads = self.data["reads"] = {}
        for via in ["bucket1", "a", "b", "c", "bucket2"]:
            print(f"reading {via}", flush=True)
            if via == "bucket2":
                for r in rounds:
                    # A read can wake an idle actor under a new generation.
                    r["before_last"] = await asyncio.to_thread(self.records, r["actors"])
                    for actor in r["actors"]:
                        for node in "abc":
                            await self.write(r, actor, node, "last")
                self.data["stops"] = await asyncio.gather(*(self.ctl("stop", n) for n in "abc"))
            result = await asyncio.gather(*(self.read(a, via) for a in actors))
            reads[via] = dict(zip(actors, result))
            self.save()
        with (self.args.out / "verify.log").open("wb") as log:
            self.data["verify"] = subprocess.run([self.args.binary, "cluster", "verify", "--deep", "--bucket",
                                                  self.args.bucket], stdout=log, stderr=log, timeout=300).returncode

    async def run(self):
        asyncio.get_running_loop().set_default_executor(concurrent.futures.ThreadPoolExecutor(6))
        started = []
        try:
            for node in "abc":
                await self.ctl("start", node)
                started.append(node)
            await asyncio.gather(*(self.ready(n) for n in started))
            if self.args.cell == "clock":
                await self.proof()
            for index, fault in enumerate(live_check.ROUNDS[self.args.cell]):
                await self.round(index, fault)
            await self.ending()
        finally:
            self.save()
            if "stops" not in self.data:
                await asyncio.gather(*(self.ctl("stop", n) for n in started), return_exceptions=True)
        return live_check.report(self.data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cell", choices=live_check.ROUNDS)
    parser.add_argument("out", type=pathlib.Path)
    parser.add_argument("--remote", action="store_true", help="use stopped node.py children and KILL_* as in README.md")
    args = parser.parse_args()
    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=False)
    args.binary = str(pathlib.Path(os.environ["KILL_BIN"] if args.remote else "target/debug/wasmkeep").resolve())
    if args.remote:
        args.nodes = {n: os.environ["KILL_" + n.upper()] for n in "abc"}
        args.bucket = os.environ["KILL_BUCKET"]
        args.http, args.ctl, args.relay = (int(os.environ[k]) for k in ("KILL_HTTP", "KILL_CTL", "KILL_RELAY"))
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    with contextlib.nullcontext() if args.remote else live_local.local(args):
        return asyncio.run(Trial(args).run())


if __name__ == "__main__":
    sys.exit(main())
