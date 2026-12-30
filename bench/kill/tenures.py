#!/usr/bin/env python3
"""Load, deaths, stops and starts for the cells of PLAN.md in which actors stay on
one node for long, and for the one about starts.

    tenures.py --out DIR --node a=IP --node b=IP --node c=IP --http PORT --ctl PORT
               --metrics PORT --binary BINARY --bucket s3://BUCKET/PREFIX --seconds S --every E
               --do "900 kill a" --do "6300 stop2 b" ...

For six nodes, --node ID=ADDR:HTTP:CTL:METRICS per node. Only ledgers,
all steady. "600 kill cd 60" kills c and d together for 60 seconds.

The three nodes run under node.py with the two apps of README.md. The load is one
write a second to each of 144 ledgers, 48 for each write mode, each write with an id
of its own and sent again with it until acknowledged (logs/CLASS.log, the lines of
bench/ledger/README.md), and to 12 strict and 12 batched actors that answer after
`storage.flush` (logs/t.log, logs/tb.log). A third of the ledgers write steadily, a third pause for 30 s
every 180 s, a third pause once in the middle of each --every seconds. After an
actor lost its node, half of the clients write again at once; the other half wait
until it answers a read, and ten seconds more.

What --do can do, SECONDS after the start:

    kill X          SIGKILL; started again after 75 s
    kill0 X         SIGKILL; started again at once
    stop X          a clean stop; started again at once
    stop2 X         that twice in a row
    stopkill X D    a clean stop, a start, and SIGKILL D seconds after it was ready
    all             clean stops of all three together; all started again at once
    allkill X       that, and SIGKILL of X one second after it was ready

No flush that is to be cut begins from 80 s before a clean stop to 45 s after its
time, since a stop with such an event running, or with its upload cut within 40 s, is
not complete. A time with ! after it ("2040! all") lets them go on beside that stop.

Just before each action on a node, actors.jsonl gets, for every actor it holds, what
the bucket has of its history (the snapshots, the oldest and the newest segment, with
their times). actions.jsonl gets the time of each step. leases.jsonl
gets every change of the six node leases in the bucket, read several times a second. While a node
starts again, actors on the two others call one on it, until 3 s after it said that it
is ready: calls.jsonl has what each call was told. (Not where the next step is a kill
or stop, nor when all three start.) Bucket settings come from
AWS_*. Standard library only.
"""

import argparse
import asyncio
import concurrent.futures
import dataclasses
import http.client
import json
import pathlib
import re
import sys
import threading
import time
import urllib.parse

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import collect  # noqa: E402
import pages  # noqa: E402
from extra import Log  # noqa: E402
from pairs import Client, record_of  # noqa: E402

# (class, how many actors): 48 for each write mode, over both record formats.
LEDGERS = (("ledger", 24), ("hledger", 24), ("ledgerb", 24), ("hledgerb", 24), ("ledgerh", 48))
SIX = {"ledger": 6, "hledger": 6, "ledgerb": 6, "hledgerb": 6, "ledgerh": 48}
FLUSH, FLUSHERS = 12, ("t", "tb")
# The wall clock of an event is 30 s: a flush asked for this long into it is cut.
CUT_MS = 29_950


@dataclasses.dataclass
class Node:
    addr: str
    http: str
    ctl: str
    metrics: str

    @property
    def target(self):
        return f"{self.addr}:{self.http}"


def request(method, path, host="localhost"):
    """A request whose answer ends with the connection."""
    line = " ".join([method, "/" + path, "HTTP/1.0"])
    return "\r\n".join([line, f"Host: {host}", "", ""]).encode()


class Load:
    def __init__(self, args, logs):
        self.args, self.begun, self.end = args, time.monotonic(), time.monotonic() + args.seconds
        self.targets = [node.target for node in args.nodes.values()]
        self.ledgers = SIX.items() if args.six else LEDGERS
        self.flushers = () if args.six else FLUSHERS
        # When clean stops are due that such an event would spoil.
        self.stops = [float(at) for at, what, *_ in (d.split() for d in args.do) if what[0] in "sa" and not at.endswith("!")]
        self.logs = {c: Log(logs / f"{c}.log") for c, _ in self.ledgers}
        self.logs.update({c: Log(logs / f"{c}.log") for c in self.flushers})

    async def ledger(self, class_, index):
        name, log = f"a{index}", self.logs[class_]
        pattern, late = index % 3, index // 9 % 2 == 1
        node, n, due = index // 3 % len(self.targets), 0, self.begun + index / 48
        if self.args.six:
            node, pattern, late = index * len(self.targets) // SIX[class_], 0, False
        client = Client(self.targets[node])
        while True:
            since = time.monotonic() - self.begun
            if pattern == 1 and since % 180 > 150:
                due = self.begun + (since // 180 + 1) * 180
            elif pattern == 2 and self.args.every / 2 < since % self.args.every < self.args.every / 2 + 30:
                due = self.begun + since // self.args.every * self.args.every + self.args.every / 2 + 30
            if max(due, time.monotonic()) >= self.end:
                break
            await asyncio.sleep(max(0, due - time.monotonic()))
            due = max(due + 1, time.monotonic())
            n += 1
            op = f"g-{name}-{n}"
            log.line("sent", name, op)
            tries = time.monotonic()
            while True:
                status, owner, body = await client.ask("POST", class_, f"{name}/op?id={op}", 10)
                if status == 200:
                    log.line("ack", name, op, body.strip())
                    break
                log.line("err", name, op, f"http-{status}" if status else body)
                if time.monotonic() - tries > 300:
                    log.line("err", name, op, "gave-up")
                    break
                client.close()
                node = (node + 1) % len(self.targets)
                client = Client(self.targets[node])
                await asyncio.sleep(0.25)
                if late:
                    # Its next tenure begins with a read, and the write comes 10 s later.
                    while time.monotonic() - tries < 300 and (await client.ask("GET", class_, name, 10))[0] != 200:
                        client.close()
                        node = (node + 1) % len(self.targets)
                        client = Client(self.targets[node])
                        await asyncio.sleep(0.25)
                    log.line("err", name, op, "waited-10-s")
                    await asyncio.sleep(10)
        client.close()

    async def flusher(self, class_, index):
        """One client an actor: each answer `ok:N` says that N plain writes are
        durable. Once in two and a half minutes the event is cut in the middle of its flush, and
        the next one writes nothing itself: what it says is about the cut one's write."""
        name, log = f"f{index}", self.logs[class_]
        node, n, due, look = index % len(self.targets), 0, False, False
        client = Client(self.targets[node])
        await asyncio.sleep(index)
        while time.monotonic() < self.end - 35:
            n += 1
            since = time.monotonic() - self.begun
            due = due or n % 120 == 20
            cut = due and not any(at - 80 < since < at + 45 for at in self.stops)
            op = f"{'cut' if cut else 'look' if look else 'flush'}-{index}-{n}"
            due, look = due and not cut, cut
            log.line("sent", name, op)
            status, _, body = await client.ask("POST", class_, f"{name}/flush?n={0 if op.startswith('look') else 1}" + (f"&sleep={CUT_MS + n % 7 * 10}" if cut else ""), 40)
            said = re.fullmatch(r"ok:(\d+)", body.strip()) if status == 200 else None
            if said:
                log.line("ack", name, op, said[1])
            else:
                log.line("err", name, op, re.sub(r"\s+", "_", f"http-{status}:{body[:60]}" if status else body))
                client.close()
                node = (node + 1) % len(self.targets)
                client = Client(self.targets[node])
            await asyncio.sleep(1)
        client.close()

    async def run(self):
        await asyncio.gather(*(self.ledger(c, i) for c, many in self.ledgers for i in range(many)), *(self.flusher(c, i) for c in self.flushers for i in range(FLUSH)))


class Leases(threading.Thread):
    """Follows one node's lease in the bucket: each body that differs from the one
    before, when it was seen and when the read before that ended."""

    def __init__(self, args, node, writing):
        super().__init__(daemon=True)
        self.args, self.node, self.writing = args, node, writing

    def run(self):
        bucket, _, prefix = self.args.bucket.removeprefix("s3://").partition("/")
        store, last, before = None, None, None
        while True:
            try:
                store = store or pages.Bucket(bucket)
                status, body = store.get("/".join([prefix, "nodes", self.node]))
                now = time.time_ns() // 1_000_000
                if status == 200 and body != last:
                    lines = body.splitlines()
                    state, instance = lines[1].split()
                    line = {"node": self.node, "at_ms": now, "before_ms": before, "state": state, "instance": instance, "written_at_ms": int(lines[2]),
                            "complete": f"complete={instance}" in body.split()}
                    with self.writing, open(self.args.out / "leases.jsonl", "a", encoding="utf-8") as out:
                        out.write(json.dumps(line) + "\n")
                    last = body
                if status in (200, 404):
                    before = now
            except (OSError, http.client.HTTPException, ValueError, IndexError):
                store = None
            time.sleep(0.25)


class Deaths:
    def __init__(self, args, begun):
        self.args, self.begun = args, begun
        self.pool = concurrent.futures.ThreadPoolExecutor(16)
        self.round, self.calling = 0, []
        self.bucket, _, self.prefix = args.bucket.removeprefix("s3://").partition("/")

    def note(self, what, **more):
        line = {"at_ms": time.time_ns() // 1_000_000, "what": what, **more}
        with open(self.args.out / "actions.jsonl", "a", encoding="utf-8") as out:
            out.write(json.dumps(line) + "\n")
        print(time.strftime("%H:%M:%S", time.gmtime()), what, more, flush=True)

    async def control(self, node, what):
        reader, writer = await asyncio.open_connection(self.args.nodes[node].addr, int(self.args.nodes[node].ctl), limit=1 << 16)
        self.note(what, node=node)
        writer.write(request("POST", what))
        said = (await asyncio.wait_for(reader.read(), 70)).decode().splitlines()[-1]
        writer.close()
        self.note(f"{what} done", node=node, said=said)
        wanted = {"kill": "exit -9", "stop": "exit 0", "start": "started"}[what]
        if wanted not in said:
            raise RuntimeError(f"{what} {node}: {said}")

    async def ready(self, node, moment=None):
        """Until both apps say so; how long each took since the call."""
        begun, took = time.monotonic(), {}
        for class_ in ("ledger", "ledgerh"):
            while True:
                try:
                    async with asyncio.timeout(3):
                        reader, writer = await asyncio.open_connection(self.args.nodes[node].addr, int(self.args.nodes[node].http))
                        writer.write(request("GET", "_wasmkeep/ready", collect.HOST[class_]))
                        status = (await reader.read(12)).split()[1:2]
                        writer.close()
                    if status == [b"200"]:
                        break
                except (OSError, TimeoutError):
                    pass
                if time.monotonic() - begun > 120:
                    self.note("not ready in 120 s", node=node, app=collect.APP[class_])
                    return
                await asyncio.sleep(0.02)
            if moment is not None:
                # Of the app that `t` is in, asked first.
                moment.setdefault("ready", time.monotonic())
            took[collect.APP[class_]] = round(time.monotonic() - begun, 2)
        self.note("ready", node=node, seconds=took)

    async def early(self):
        """What each node read early for a takeover so far (its metrics)."""
        out = {}
        for node, spec in self.args.nodes.items():
            try:
                async with asyncio.timeout(10):
                    reader, writer = await asyncio.open_connection(spec.addr, int(spec.metrics))
                    writer.write(request("GET", "metrics"))
                    text = (await reader.read()).decode()
                    writer.close()
                out[node] = {}
                for outcome, many in re.findall(r'^wasmkeep_early_objects_total\{[^}]*outcome="(\w+)"[^}]*\} (\d+)', text, re.M):
                    out[node][outcome] = out[node].get(outcome, 0) + int(many)
            except (OSError, TimeoutError) as error:
                out[node] = type(error).__name__
        self.note("early", nodes=out)

    async def callers(self, nodes):
        """One actor on each other node, before anything happens to `nodes`."""
        self.round += 1
        self.calling = [n for n in self.args.nodes if n not in nodes] or list(self.args.nodes)
        for n in self.calling:
            client = Client(self.args.nodes[n].target)
            await client.ask("GET", "t", f"caller-{self.round}-{n}/fired", 20)
            client.close()

    async def started(self, node):
        """Starts the node, waits until it is ready, and has the others call an actor on
        it from before that moment until 3 s after it."""
        await self.control(node, "start")
        moment = {}
        calling = asyncio.create_task(self.calls(node, moment))
        await self.ready(node, moment)
        await calling

    async def calls(self, node, moment):
        """Calls between actors to a node that starts: `after` says whether one was sent
        once the node had said that it is ready."""
        target, called, lines = self.args.nodes[node].target, f"called-{self.round}-{node}", []
        give_up = time.monotonic() + 130

        def over():
            return time.monotonic() > moment.get("ready", give_up) + 3

        def note(origin, sent, status, body):
            lines.append({"node": node, "from": origin, "after": sent >= moment.get("ready", give_up), "status": status, "body": body[:200],
                          "at_ms": time.time_ns() // 1_000_000})

        client = Client(target)
        while not over():
            sent = time.monotonic()
            status, _, body = await client.ask("POST", "t", f"{called}/durable", 5)
            note(node, sent, status, body)
            if status == 200:
                break
            client.close()
            await asyncio.sleep(0.02)
        client.close()

        asked = urllib.parse.urlencode({"to": f"t/{called}", "path": "/" + "durable"}, safe="/")

        async def one(origin):
            client = Client(self.args.nodes[origin].target)
            while not over():
                sent = time.monotonic()
                status, _, body = await client.ask("POST", "t", f"caller-{self.round}-{origin}/call?{asked}", 10)
                note(origin, sent, status, body)
                await asyncio.sleep(0.01)
            client.close()
        await asyncio.gather(*(one(n) for n in self.calling if n != node))
        with open(self.args.out / "calls.jsonl", "a", encoding="utf-8") as out:
            out.writelines(json.dumps(line) + "\n" for line in lines)

    def history(self, class_, name):
        """What the bucket has of one actor: snapshots, first and last segment."""
        base = "/".join([self.prefix, "state", collect.APP[class_], "actors", class_, name])
        found = {}
        for kind in ("snapshot", "wal"):
            asked, keys = {}, []
            store = pages.Bucket(self.bucket)
            while True:
                body, _ = store.page(prefix=f"{base}/{kind}/", **asked)
                keys += list(zip((k.rpartition("/")[2] for k in pages.tags(body, "Key")), pages.tags(body, "LastModified")))
                token = pages.tags(body, "NextContinuationToken")
                if not token:
                    break
                asked = {"continuation-token": token[0]}
            store.con.close()
            found[kind] = keys if kind == "snapshot" else [len(keys), *keys[:1], *keys[-1:]]
        return found

    def held(self):
        """Every ledger's owner, by the ownership records."""
        out = {}
        for app in ("kill/main", "kill/held"):
            wanted = [f"{c}/a{i}" for c, many in LEDGERS if collect.APP[c] == app for i in range(many)]
            for row in json.loads(collect.tool(self.args, "actor", "where", "--app", app, "--json", *wanted)):
                out[row["actor"].removeprefix("default/")] = (row["owner"] or "").rpartition("-")[2]
        return out

    async def look(self, nodes):
        """Writes down the histories of what these nodes hold, before they go."""
        def go():
            owners = self.held()
            mine = [a for a, owner in owners.items() if owner in nodes]
            got = self.pool.map(lambda a: (a, self.history(*a.split("/"))), mine)
            line = {"at_ms": time.time_ns() // 1_000_000, "nodes": nodes, "owners": owners, "histories": dict(got)}
            with open(self.args.out / "actors.jsonl", "a", encoding="utf-8") as out:
                out.write(json.dumps(line) + "\n")
            return len(mine)
        many = await asyncio.to_thread(go)
        self.note("looked", nodes=nodes, actors=many)

    def records(self):
        def read(actor):
            app = collect.APP[actor.split("/")[0]]
            store = pages.Bucket(self.bucket)
            try:
                status, body = store.get(f"{self.prefix}/state/{app}/owners/{actor}")
                if status != 200:
                    raise RuntimeError(f"{actor}: owner http {status}")
                return actor, record_of(body)
            finally:
                store.con.close()

        actors = (f"{c}/a{i}" for c, many in SIX.items() for i in range(many))
        return dict(self.pool.map(read, actors))

    async def down(self, nodes, seconds):
        self.note("before", records=await asyncio.to_thread(self.records))
        await asyncio.gather(*(self.control(n, "kill") for n in nodes))
        await asyncio.sleep(seconds)
        if len(nodes) == 1:
            self.note("survivors", records=await asyncio.to_thread(self.records))
        await asyncio.gather(*(self.control(n, "start") for n in nodes))
        await asyncio.gather(*(self.ready(n) for n in nodes))

    async def one(self, words):
        what, node = words[0], words[1] if len(words) > 1 else None
        await self.callers(node or "".join(self.args.nodes))
        await self.look(node or "".join(self.args.nodes))
        if what in ("kill", "kill0"):
            await self.control(node, "kill")
            await asyncio.sleep(75 if what == "kill" else 0)
            await self.started(node)
        elif what in ("stop", "stop2", "stopkill"):
            if what != "stop":
                await self.control(node, "stop")
                await self.control(node, "start")
                await self.ready(node)
            if what == "stopkill":
                await asyncio.sleep(float(words[2]))
            await self.control(node, "kill" if what == "stopkill" else "stop")
            await self.started(node)
        elif what in ("all", "allkill"):
            await asyncio.gather(*(self.control(n, "stop") for n in self.args.nodes))
            await asyncio.gather(*(self.control(n, "start") for n in self.args.nodes))
            await asyncio.gather(*(self.ready(n) for n in self.args.nodes))
            if what == "allkill":
                await asyncio.sleep(1)
                await self.control(node, "kill")
                await self.started(node)
        else:
            raise ValueError(f"--do: {what}")

    async def run(self):
        for asked in self.args.do:
            at, *words = asked.split()
            await asyncio.sleep(max(0, self.begun + float(at.rstrip("!")) - time.monotonic()))
            self.note("begin", action=" ".join(words))
            if self.args.six:
                await self.down(words[1], int(words[2]))
            else:
                await self.one(words)
            self.note("end", action=" ".join(words))
            if not self.args.six:
                # The takeovers are over by then: what they used is counted.
                await asyncio.sleep(30)
                await self.early()


async def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", type=pathlib.Path, required=True)
    parser.add_argument("--node", action="append", required=True)
    for name in ("--http", "--ctl", "--metrics"):
        parser.add_argument(name)
    for name in ("--binary", "--bucket"):
        parser.add_argument(name, required=True)
    parser.add_argument("--seconds", type=float, required=True)
    parser.add_argument("--every", type=float, required=True, help="the time between two deaths")
    parser.add_argument("--do", action="append", default=[])
    args = parser.parse_args()
    args.nodes = {}
    for spec in sorted(args.node):
        name, value = spec.split("=")
        args.nodes[name] = Node(*value.split(":")) if ":" in value else Node(value, args.http, args.ctl, args.metrics)
    args.six = len(args.nodes) == 6
    (args.out / "logs").mkdir(parents=True, exist_ok=True)
    if not args.six:
        writing = threading.Lock()
        for node in args.nodes:
            Leases(args, node, writing).start()
            Leases(args, "held-" + node, writing).start()
    load = Load(args, args.out / "logs")
    deaths = asyncio.create_task(Deaths(args, load.begun).run())
    writing = asyncio.create_task(load.run())
    # A driver that failed ends the load too: the cell is then void, not quiet.
    done, _ = await asyncio.wait({deaths, writing}, return_when=asyncio.FIRST_EXCEPTION)
    for task in done:
        task.result()
    await asyncio.gather(deaths, writing)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
