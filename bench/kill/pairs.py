#!/usr/bin/env python3
"""Kills an actor's node and its witness together, round after round
(bench/results/2026-12-24-v0.18.3-two-nodes-lost/gates.md).

    pairs.py --out DIR --node a=IP --node b=IP --node c=IP --http PORT --ctl PORT --metrics PORT
             --binary BINARY --bucket s3://BUCKET/PREFIX --rounds back,gone,late,...

The three nodes run under node.py (with --data), with the two apps of the kill
test deployed (README.md). A round is written as DIR/round-NNN.json, for
pairs_check.py: every write sent and acknowledged, the times of the two kills,
the ownership records after them, what the bucket held, each answer during the
wait, the loss as accepted and what the operator was told, and every reading
after it. The bucket's settings come from AWS_*. Needs the `aws` command for the
records; otherwise Python's standard library only.

A round's name may end in `-take` (a write is taken away from an actor that lost
one node only) or `-again` (a lost id is sent again): rounds that the checker
must fail.
"""

import argparse
import asyncio
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import collect  # noqa: E402

HELD, STRICT = "ledgerh", "ledger"
PAIRS = ("ab", "bc", "ca")


class Client:
    """One kept-open HTTP/1.1 connection."""

    def __init__(self, target):
        self.target, self.reader, self.writer = target, None, None

    async def ask(self, method, class_, path, timeout):
        """(status, node, body), or (None, None, reason)."""
        try:
            async with asyncio.timeout(timeout):
                if self.writer is None:
                    ip, port = self.target.rsplit(":", 1)
                    self.reader, self.writer = await asyncio.open_connection(ip, int(port), limit=1 << 24)
                self.writer.write((f"{method} /actor/{class_}/{path} HTTP/1.1\r\nHost: {collect.HOST[class_]}\r\n"
                                   "Content-Length: 0\r\n\r\n").encode())
                head = (await self.reader.readuntil(b"\r\n\r\n")).decode().split("\r\n")
                status = int(head[0].split()[1])
                fields = {k.lower(): v.strip() for k, _, v in (line.partition(":") for line in head[1:])}
                if "chunked" in fields.get("transfer-encoding", ""):
                    body = b""
                    while size := int((await self.reader.readuntil(b"\r\n")).split(b";")[0], 16):
                        body += (await self.reader.readexactly(size + 2))[:-2]
                    await self.reader.readexactly(2)
                else:
                    body = await self.reader.readexactly(int(fields.get("content-length", 0)))
                if fields.get("connection", "").lower() == "close":
                    self.close()
                return status, fields.get("x-wasmkeep-node"), body.decode()
        except TimeoutError:
            self.close()
            return None, None, "timeout"
        except (OSError, asyncio.IncompleteReadError, ValueError, IndexError) as error:
            self.close()
            return None, None, type(error).__name__

    def close(self):
        if self.writer:
            self.writer.close()
        self.reader = self.writer = None


def letter(node):
    """`held-b` and `b` are both node b."""
    return (node or "").rpartition("-")[2]


def rows(text):
    return [[int(s), i] for s, _, i in (line.partition(" ") for line in text.splitlines())]


class Round:
    def __init__(self, args, number, name):
        self.args = args
        self.nodes = args.nodes
        self.ending, _, self.fault = name.partition("-")
        self.pair = PAIRS[number % 3]
        if number // 3 % 2:
            self.pair = self.pair[::-1]
        self.third = next(n for n in "abc" if n not in self.pair)
        self.actors = [(HELD, f"r{number}-{i}") for i in range(args.held)]
        self.actors += [(STRICT, f"r{number}-{i}") for i in range(args.strict)]
        self.out = {"round": number, "ending": self.ending, "fault": self.fault, "pair": self.pair,
                    "actors": [f"{c}/{n}" for c, n in self.actors], "ops": [], "kills": [], "wait": [],
                    "readings": {}, "operator": [], "steps": []}
        self.prefix = f"w{number}"

    def step(self, what):
        self.out["steps"].append([time.time(), what])
        print(f"{time.strftime('%H:%M:%S', time.gmtime())} round {self.out['round']} {self.ending} {self.pair}: {what}", flush=True)

    def target(self, node):
        return f"{self.nodes[node]}:{self.args.http}"

    async def control(self, node, what):
        def go():
            done = subprocess.run(["curl", "-fsS", "-m", "70", "-X", "POST", f"http://{self.nodes[node]}:{self.args.ctl}/{what}"],
                                  capture_output=True, text=True, check=False)
            if done.returncode:
                raise RuntimeError(f"{what} {node}: {done.stderr.strip()}")
            return done.stdout.strip()
        return await asyncio.to_thread(go)

    async def kill(self, entry, after):
        """SIGKILL through node.py, over a connection already open."""
        reader, writer = await asyncio.open_connection(self.nodes[entry["node"]], int(self.args.ctl))
        await asyncio.sleep(0.2 + after)
        entry["before"] = time.time()
        writer.write(b"POST /kill HTTP/1.0\r\n\r\n")
        entry["said"] = (await reader.read()).decode().splitlines()[-1]
        entry["after"] = time.time()
        writer.close()
        if "exit -9" not in entry["said"]:
            raise RuntimeError(f"kill {entry['node']}: {entry['said']}")

    async def write(self, client, class_, name, op, timeout=10):
        """Sends one write, once; whether it was acknowledged, and by whom."""
        entry = {"actor": f"{class_}/{name}", "id": op, "sent": time.time(), "acked": None, "seq": None}
        self.out["ops"].append(entry)
        status, node, body = await client.ask("POST", class_, f"{name}/op?id={op}", timeout)
        if status == 200:
            entry.update(acked=time.time(), seq=int(body))
        else:
            entry["why"] = f"http-{status}" if status else body
        return status == 200, node

    async def writer(self, class_, name, index, stop):
        """Writes to the actor's own node, one every --every seconds, until a
        failure. Without a pause a `peer-held` actor is answered faster than
        its uploads go, and at the backlog's bound it stops being answered."""
        client = Client(self.target("abc"[index % 3]))
        n = 0
        due = time.monotonic()
        while not stop.is_set():
            await asyncio.sleep(max(0, due - time.monotonic()))
            due = max(due + self.args.every, time.monotonic())
            good, node = await self.write(client, class_, name, f"{self.prefix}-{index}-{n}")
            n += 1
            if not good:
                # Before the kill a refusal is an actor on its way to a node.
                if self.out["kills"]:
                    break
                await asyncio.sleep(0.2)
            elif self.target(letter(node)) != client.target:
                client.close()
                client = Client(self.target(letter(node)))
        client.close()

    async def ready(self, nodes):
        end = time.monotonic() + 120
        for node in nodes:
            address = self.target(node)
            for class_ in (HELD, STRICT):
                while True:
                    done = await asyncio.to_thread(subprocess.run, [
                        "curl", "-s", "-m", "3", "-o", "/dev/null", "-w", "%{http_code}", "-H", f"Host: {collect.HOST[class_]}",
                        f"http://{address}/_wasmkeep/ready"], capture_output=True, text=True, check=False)
                    if done.stdout == "200":
                        break
                    if time.monotonic() > end:
                        raise RuntimeError(f"{node} not ready in 120 s")
                    await asyncio.sleep(0.5)

    def records(self):
        """Every actor's ownership record of this round, as it is in the bucket."""
        bucket = self.args.bucket
        with tempfile.TemporaryDirectory(dir=self.args.out) as folder:
            for class_ in (HELD, STRICT):
                app = collect.APP[class_]
                subprocess.run(["aws", "--endpoint-url", os.environ["AWS_ENDPOINT"], "s3", "cp", "--recursive", "--quiet",
                                "--exclude", "*", "--include", f"r{self.out['round']}-*",
                                "/".join([bucket, "state", app, "owners", class_, ""]), f"{folder}/{class_}/"],
                               check=True, timeout=60, env={**os.environ, "AWS_DEFAULT_REGION": os.environ["AWS_REGION"]})
            return {f"{c}/{n}": (pathlib.Path(folder) / c / n).read_text(encoding="utf-8") for c, n in self.actors
                    if (pathlib.Path(folder) / c / n).exists()}

    async def from_bucket(self, label):
        def one(class_, name):
            with tempfile.TemporaryDirectory(dir=self.args.out) as folder:
                database = pathlib.Path(folder) / "db"
                collect.tool(self.args, "actor", "export", collect.APP[class_], f"{class_}/{name}", "--output",
                             str(database), "--tmpdir", folder)
                return rows("\n".join(collect.rows(database, name, class_)))
        gate = asyncio.Semaphore(4)

        async def limited(class_, name):
            async with gate:
                return f"{class_}/{name}", await asyncio.to_thread(one, class_, name)
        got = await asyncio.gather(*(limited(c, n) for c, n in self.actors), return_exceptions=True)
        self.keep(label, got)

    async def from_node(self, label, node, actors=None):
        """Each actor asked through one node, again for 120 s while it is refused."""
        async def one(class_, name):
            client, end = Client(self.target(node)), time.monotonic() + 120
            while True:
                status, _, body = await client.ask("GET", class_, f"{name}/export", 45)
                if status == 200 or time.monotonic() > end:
                    client.close()
                    if status != 200:
                        raise RuntimeError(f"{class_}/{name}: {status} {body[:100]}")
                    return f"{class_}/{name}", rows(body)
                await asyncio.sleep(0.5)
        self.keep(label, await asyncio.gather(*(one(c, n) for c, n in actors or self.actors), return_exceptions=True))

    def keep(self, label, got):
        self.out["readings"][label] = {"at": time.time(), "rows": dict(g for g in got if not isinstance(g, BaseException)),
                                       "errors": [str(g)[:400] for g in got if isinstance(g, BaseException)]}

    async def wait_for_answers(self, seconds):
        """Asks the third node for every actor, reads and one write each."""
        end = time.monotonic() + seconds

        async def one(class_, name, index):
            client = Client(self.target(self.third))
            first = True
            while time.monotonic() < end:
                begun = time.time()
                if first and class_ == HELD:
                    op = f"{self.prefix}-wait-{index}"
                    good, node = await self.write(client, class_, name, op, 45)
                    why = next(o.get("why") for o in self.out["ops"] if o["id"] == op)
                    status, kind = (200 if good else why), "write"
                    first = False
                else:
                    status, node, body = await client.ask("GET", class_, f"{name}/export", 45)
                    status, kind = status or body, "read"
                self.out["wait"].append([f"{class_}/{name}", begun, time.time(), kind, status, node])
                await asyncio.sleep(1)
            client.close()
        await asyncio.gather(*(one(c, n, i) for i, (c, n) in enumerate(self.actors)))

    async def operator(self, *words):
        """What an operator types, and is told."""
        def go():
            begun = time.time()
            done = subprocess.run([self.args.binary, *words, "--bucket", self.args.bucket], capture_output=True, text=True,
                                  timeout=300, check=False)
            self.out["operator"].append({"at": begun, "took": time.time() - begun, "words": list(words), "exit": done.returncode,
                                         "stdout": done.stdout[-6000:], "stderr": done.stderr[-6000:]})
        await asyncio.to_thread(go)

    async def looks(self):
        """The commands an operator would look at the wait with."""
        both = [a for a in self.out["actors"] if a.startswith(HELD)]
        await self.operator("actor", "where", "--app", "kill/held", *both)
        await self.operator("cluster", "verify", "--app", "kill/held")

    async def run(self):
        out = self.out
        await self.ready("abc")
        stop = asyncio.Event()
        writers = [asyncio.create_task(self.writer(c, n, i, stop)) for i, (c, n) in enumerate(self.actors)]
        self.step("writing")
        await asyncio.sleep(self.args.load)
        # The second a moment after the first, not after its process is gone:
        # what only the two of them hold is uploaded in the meantime.
        out["kills"] = [{"node": node} for node in self.pair]
        await asyncio.gather(self.kill(out["kills"][0], 0), self.kill(out["kills"][1], 0.005))
        self.step("both killed")
        await asyncio.sleep(1)
        out["records"] = await asyncio.to_thread(self.records)
        await asyncio.sleep(max(0, out["kills"][-1]["after"] + 6 - time.time()))
        stop.set()
        await asyncio.gather(*writers)
        await asyncio.sleep(max(0, out["kills"][-1]["after"] + 30 - time.time()))
        self.step("reading the bucket")
        await self.from_bucket("bucket after the kills")
        self.step("asking the third node")
        await self.wait_for_answers(self.args.wait)
        await self.looks()
        if self.ending == "gone":
            for node in self.pair:
                out["steps"].append([time.time(), await self.control(node, "wipe")])
        if self.ending in ("gone", "late"):
            # By name: `--node` would give up what a stopped round left on that node too.
            for actor in sorted(both_lost(out)):
                await self.operator("actor", "accept-loss", "--app", "kill/held", actor)
            out["accepted"] = time.time()
            self.step("loss accepted")
            await self.from_node("after the loss was accepted", self.third)
        await asyncio.gather(*(self.control(n, "start") for n in self.pair))
        out["started"] = time.time()
        await self.ready(self.pair)
        self.step("both back")
        for node in "abc":
            await self.from_node(f"back, node {node}", node)
        await self.looks()
        if self.fault == "take":
            await self.take_away()
        if self.fault == "again":
            await self.send_again()

        async def more(index, class_, name):
            client = Client(self.target("abc"[index % 3]))
            for n in range(20):
                await self.write(client, class_, name, f"{self.prefix}-more-{index}-{n}", 45)
            client.close()
        await asyncio.gather(*(more(i, c, n) for i, (c, n) in enumerate(self.actors)))
        for node in "abc":
            await self.from_node(f"end, node {node}", node)
        await self.landed()
        for node in "abc":
            await self.control(node, "stop")
        self.step("all stopped")
        await self.from_bucket("bucket at the end")
        for node in "abc":
            await self.control(node, "start")
        self.step("done")

    async def landed(self):
        """Until every node says that the bucket has what its actors acknowledged: a
        clean stop gives its uploads some seconds and leaves the rest on the witness,
        and the last reading is of the bucket alone. How long it took is noted."""
        begun = time.monotonic()
        while True:
            owed = {}
            for node, ip in self.nodes.items():
                async with asyncio.timeout(10):
                    reader, writer = await asyncio.open_connection(ip, int(self.args.metrics))
                    writer.write("\r\n".join([" ".join(["GET", "/" + "metrics", "HTTP/1.0"]), "Host: localhost", "", ""]).encode())
                    text = (await reader.read()).decode()
                    writer.close()
                found = re.findall(r"^wasmkeep_witness_backlog_bytes(?:\{[^}]*\})? (\d+)", text, re.M)
                if not found:
                    raise RuntimeError(f"node {node} does not say what it owes the bucket")
                owed[node] = max(map(int, found))
            if not any(owed.values()):
                break
            if time.monotonic() - begun > 120:
                raise RuntimeError(f"the bucket still lacks writes after 120 s: {owed}")
            await asyncio.sleep(0.25)
        self.step(f"the bucket has everything after {time.monotonic() - begun:.1f} s")

    async def take_away(self):
        """The checker's proof: an actor that lost one node only goes back."""
        lost_both = both_lost(self.out)
        actor = next(a for a in self.out["actors"] if a.startswith(HELD) and a not in lost_both)
        out = await asyncio.to_thread(subprocess.run, [
            self.args.binary, "actor", "history", "kill/held", actor, "--json", "--bucket", self.args.bucket],
            capture_output=True, text=True, check=False)
        self.out["steps"].append([time.time(), f"history: {out.stdout[:200]}"])
        last = max(o["acked"] for o in self.out["ops"] if o["actor"] == actor and o["acked"] and "wait" not in o["id"])
        at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(last - 5))
        await self.operator("actor", "restore", "--app", "kill/held", actor, "--at", at, "--wait", "60")
        if self.out["operator"][-1]["exit"]:
            raise RuntimeError("the write could not be taken away: nothing is proven")
        self.out["tampered"] = actor

    async def send_again(self):
        """The checker's proof: a lost id comes back."""
        after = self.out["readings"]["after the loss was accepted"]["rows"]
        for actor in sorted(both_lost(self.out)):
            there = {i for _, i in after.get(actor, [])}
            gone = [o["id"] for o in self.out["ops"] if o["actor"] == actor and o["acked"] and o["id"] not in there]
            if gone:
                client = Client(self.target(self.third))
                name = actor.partition("/")[2]
                await client.ask("POST", HELD, f"{name}/op?id={gone[0]}", 45)
                client.close()
                self.out["tampered"] = actor
                return
        raise RuntimeError("nothing was lost, so nothing could be sent again: nothing is proven")


def record_of(text):
    """(holder, witness) of an ownership record, as node letters or ''."""
    lines = text.splitlines()
    holder = "" if lines[1] == "-" else letter(lines[1].split()[0])
    named = next((line.split()[1] for line in lines if line.startswith("witness ")), "-")
    return holder, "" if named == "-" else letter(named)


def both_lost(out):
    """The peer-held actors whose holder and witness are the two dead nodes."""
    dead = set(out["pair"])
    return {a for a, text in out["records"].items() if a.startswith(HELD) and set(record_of(text)) == dead}


async def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", type=pathlib.Path, required=True)
    parser.add_argument("--node", action="append", required=True)
    parser.add_argument("--http", required=True)
    parser.add_argument("--ctl", required=True)
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--rounds", required=True)
    parser.add_argument("--first", type=int, default=0, help="the first round's number")
    parser.add_argument("--held", type=int, default=12)
    parser.add_argument("--strict", type=int, default=4)
    parser.add_argument("--load", type=float, default=20)
    parser.add_argument("--every", type=float, default=0.04, help="seconds from one write of an actor to the next")
    parser.add_argument("--wait", type=float, default=40)
    args = parser.parse_args()
    args.nodes = dict(n.split("=") for n in args.node)
    args.out.mkdir(parents=True, exist_ok=True)
    for number, name in enumerate(args.rounds.split(","), args.first):
        if (args.out / "stopped").exists():
            return 1
        this = Round(args, number, name)
        try:
            await this.run()
        except Exception as error:  # the round is kept as it is, with its fault
            this.out["harness"] = f"{type(error).__name__}: {error}"
            this.step(this.out["harness"])
        (args.out / f"round-{number:03}.json").write_text(json.dumps(this.out), encoding="utf-8")
        if "harness" in this.out:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
