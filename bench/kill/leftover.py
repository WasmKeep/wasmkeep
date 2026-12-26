#!/usr/bin/env python3
"""What a clean stop leaves on a witness, and whether it reaches the bucket by itself.

    leftover.py --out FILE --node a=IP --node b=IP --node c=IP --http PORT --ctl PORT
                --relay IP:PORT --binary BINARY --bucket s3://BUCKET/PREFIX [--minutes 12]

The three nodes run under node.py, with their bucket behind relay.py (its control port
is --relay). Six `peer-held` actors get writes until each has a witness. Then the bucket
answers a second late, each actor gets 20 writes at once, acknowledged by its witness,
and all three nodes are stopped cleanly: the stop ends with uploads left. The bucket is
quick again, the nodes start, and **nobody calls the actors**: the newest write that the
bucket has of each is looked up every 5 s. At the end `cluster verify` says what it
thinks, one read goes to each actor, and the time until the bucket has everything is
noted. FILE gets a JSON object. Bucket settings from AWS_*. Standard library only.
"""

import argparse
import asyncio
import json
import pathlib
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import collect  # noqa: E402
import pages  # noqa: E402
from pairs import HELD, Client  # noqa: E402

ACTORS = [f"left-{i}" for i in range(6)]


async def post(where, path):
    ip, port = where.rsplit(":", 1)
    reader, writer = await asyncio.open_connection(ip, int(port))
    writer.write("\r\n".join([" ".join(["POST", "/" + path, "HTTP/1.0"]), "", ""]).encode())
    said = (await asyncio.wait_for(reader.read(), 90)).decode().splitlines()[-1]
    writer.close()
    return said


def newest(args, name):
    """The highest transaction the bucket has of the actor, a segment's or a snapshot's."""
    bucket, _, prefix = args.bucket.removeprefix("s3://").partition("/")
    store, top = pages.Bucket(bucket), 0
    for kind in ("wal", "snapshot"):
        asked = {}
        while True:
            under = "/".join([prefix, "state", collect.APP[HELD], "actors", HELD, name, kind, ""])
            body, _ = store.page(prefix=under, **asked)
            for key in pages.tags(body, "Key"):
                top = max(top, int(key.rpartition("/")[2].partition("-")[0], 16))
            token = pages.tags(body, "NextContinuationToken")
            if not token:
                break
            asked = {"continuation-token": token[0]}
    store.con.close()
    return top


async def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--node", action="append", required=True)
    for name in ("--out", "--http", "--ctl", "--relay", "--binary", "--bucket"):
        parser.add_argument(name, required=True)
    parser.add_argument("--minutes", type=float, default=12)
    args = parser.parse_args()
    nodes = dict(n.split("=") for n in args.node)
    out = {"steps": [], "acknowledged": {}, "bucket": []}
    begun = time.monotonic()

    def step(what):
        out["steps"].append([round(time.monotonic() - begun, 1), what])
        print(time.strftime("%H:%M:%S", time.gmtime()), what, flush=True)

    async def seen():
        got = await asyncio.gather(*(asyncio.to_thread(newest, args, a) for a in ACTORS))
        out["bucket"].append([round(time.monotonic() - begun, 1), dict(zip(ACTORS, got))])
        return dict(zip(ACTORS, got))

    clients = {a: Client(f"{list(nodes.values())[i % 3]}:{args.http}") for i, a in enumerate(ACTORS)}

    async def write(name, many, pause, mark):
        for n in range(many):
            status, _, body = await clients[name].ask("POST", HELD, f"{name}/op?id={mark}-{n}", 30)
            if status != 200:
                raise RuntimeError(f"{name}: {status} {body}")
            # A segment for each write, and one before them for the tables.
            out["acknowledged"][name] = int(body) + 1
            await asyncio.sleep(pause)

    step("25 s of writes, so that each actor has a witness")
    await asyncio.gather(*(write(a, 50, 0.5, "w") for a in ACTORS))
    await asyncio.sleep(3)
    before = await seen()
    if before != out["acknowledged"]:
        raise RuntimeError(f"a transaction is not a write here: bucket {before}, acknowledged {out['acknowledged']}")
    step(await post(args.relay, "rule?from=*&how=delay-1000"))
    await asyncio.sleep(1)
    await asyncio.gather(*(write(a, 20, 0, "burst") for a in ACTORS))
    step("20 more each, acknowledged")
    for client in clients.values():
        client.close()
    for node, ip in nodes.items():
        step(f"{node}: {await post(f'{ip}:{args.ctl}', 'stop')}")
    step(await post(args.relay, "rule?from=*&how=delay-15"))
    left = {a: out["acknowledged"][a] - n for a, n in (await seen()).items()}
    out["left_on_the_witness"] = left
    step(f"writes that the bucket lacks: {left}")
    if not any(left.values()):
        raise RuntimeError("the stop left nothing on a witness: nothing to look at")
    await asyncio.gather(*(post(f"{ip}:{args.ctl}", "start") for ip in nodes.values()))
    step("all three nodes started; nobody calls the actors")
    end = time.monotonic() + args.minutes * 60
    while time.monotonic() < end:
        now = await seen()
        if now == out["acknowledged"]:
            break
        await asyncio.sleep(5)
    lacks = {a: out["acknowledged"][a] - n for a, n in now.items()}
    out["left_after_the_wait"] = lacks
    step(f"writes that the bucket lacks now: {lacks}")
    done = subprocess.run([args.binary, "cluster", "verify", "--app", collect.APP[HELD], "--bucket", args.bucket], capture_output=True, text=True, check=False)
    out["verify"] = {"exit": done.returncode, "said": done.stdout}
    step(f"verify: exit {done.returncode}")
    asked = time.monotonic()
    for i, a in enumerate(ACTORS):
        client = Client(f"{list(nodes.values())[i % 3]}:{args.http}")
        status, _, body = await client.ask("GET", HELD, f"{a}/export", 40)
        client.close()
        rows = len(body.splitlines()) if status == 200 else None
        step(f"{a} asked: {status}, {rows} rows of {out['acknowledged'][a] - 1}")
        out.setdefault("rows_when_asked", {})[a] = rows
    while await seen() != out["acknowledged"] and time.monotonic() - asked < 60:
        await asyncio.sleep(1)
    step(f"the bucket has everything {time.monotonic() - asked:.1f} s after the first was asked: {out['bucket'][-1][1] == out['acknowledged']}")
    pathlib.Path(args.out).write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
