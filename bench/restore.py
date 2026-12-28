#!/usr/bin/env python3
"""Times `wasmkeep backup restore`, or with `--command` `backup verify` or
`actor restore --from` (one actor, its request filed and not waited for),
against moto with a delay added to every
request, for one or more builds of `wasmkeep`, and compares the buckets they
write.

    cargo build --release -p wasmkeep-cli
    cargo build --release -p wasmkeep-cli --example restore_fixture
    bench/restore.py --delay-ms 200 --shape 57x3 --shape 1x1000 \\
        --build new=target/release/wasmkeep --build old=../wasmkeep-0.17.6 \\
        --output bench/results/<date>-<commit>-restore.csv

A shape is ACTORSxSEGMENTS, or ACTORSxSEGMENTSxMIB for databases of that many
MiB that do not compress. For each, the fixture is written, and backed up by
the last build named, without the delay; then each build restores that run into
a bucket of its own. With `--in-place` it restores over the source, which is
written again for each build. Requests are counted, and the most in flight, by the proxy that adds the
delay. It needs `moto_server`, or `uvx`, and nothing of the network.
`--compare` reads every object of both buckets and fails if they differ but
for the operation's own ID. For `verify` it compares the report each build
left in the archive, for `actor-restore` the database each build staged.
"""

import argparse
import asyncio
import csv
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

MOTO = "moto[server]==5.2.5"
APP = "bench/app"
ROOT = Path(__file__).resolve().parent.parent


class Proxy:
    """HTTP/1.1 to moto and back, each request held for `delay` first."""

    def __init__(self, upstream):
        self.upstream = upstream
        self.delay = 0.0
        self.reset()

    def reset(self):
        self.requests = {}
        self.now = self.peak = 0

    @staticmethod
    async def message(reader, bodiless=False):
        head = await reader.readuntil(b"\r\n\r\n")
        fields = head.lower()
        length = re.search(rb"\r\ncontent-length: *(\d+)", fields)
        body = b""
        if bodiless:
            pass
        elif b"\r\ntransfer-encoding: chunked" in fields:
            while True:
                size = await reader.readline()
                body += size
                body += await reader.readexactly(int(size, 16) + 2)
                if int(size, 16) == 0:
                    break
        elif length:
            body = await reader.readexactly(int(length.group(1)))
        return head, body

    async def serve(self, reader, writer):
        up = None
        try:
            while True:
                head, body = await self.message(reader)
                method = head.split(b" ", 1)[0].decode()
                self.requests[method] = self.requests.get(method, 0) + 1
                self.now += 1
                self.peak = max(self.peak, self.now)
                try:
                    await asyncio.sleep(self.delay)
                    if up is None or up[0].at_eof():
                        up = await asyncio.open_connection("127.0.0.1", self.upstream, limit=1 << 20)
                    up[1].write(head + body)
                    await up[1].drain()
                    answer = await self.message(up[0], bodiless=method == "HEAD")
                    if b"\r\nconnection: close" in answer[0].lower():
                        up[1].close()
                        up = None
                finally:
                    self.now -= 1
                writer.write(answer[0] + answer[1])
                await writer.drain()
                if up is None:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            if up:
                up[1].close()


# moto refuses an anonymous read; it does not check a signature.
SIGNED = {
    "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/s3/aws4_request, "
    "SignedHeaders=host, Signature=0"
}


def bucket(moto, name):
    """Every object of a bucket, read straight from moto."""

    def get(path):
        return urllib.request.urlopen(
            urllib.request.Request(f"http://127.0.0.1:{moto}/{name}/{path}", headers=SIGNED)
        )

    space = "{http://s3.amazonaws.com/doc/2006-03-01/}"
    objects, after = {}, ""
    while True:
        query = "list-type=2" + (f"&continuation-token={urllib.parse.quote(after)}" if after else "")
        with get(f"?{query}") as page:
            tree = ET.fromstring(page.read())
        for key in tree.iter(f"{space}Key"):
            with get(urllib.parse.quote(key.text)) as got:
                objects[key.text] = got.read()
        token = tree.find(f"{space}NextContinuationToken")
        if token is None:
            return objects
        after = token.text


def put_files(moto, count, kib):
    """Files of the front, in the epoch of an app never restored."""
    epoch = hashlib.sha256(b"\0").hexdigest()[:16]
    for n in range(count):
        body = os.urandom(1024) * kib
        path = f"source/state/{APP}/blobs/{epoch}/_front/main/0/f{n:06}"
        headers = SIGNED | {"Content-Type": "application/octet-stream"}
        put = urllib.request.Request(f"http://127.0.0.1:{moto}/{path}", body, headers, method="PUT")
        urllib.request.urlopen(put).close()


def same(one, two):
    """The buckets but for each operation's ID, its lock and its change marker."""

    def plain(objects):
        own = objects[f"apps/{APP}/restored"]
        return {
            key.replace(own.decode(), "ID"): value.replace(own, b"ID")
            for key, value in objects.items()
            if not key.endswith(("restore-lock", "changed"))
        }

    one, two = plain(one), plain(two)
    differ = sorted(k for k in one.keys() | two.keys() if one.get(k) != two.get(k))
    if differ:
        sys.exit(f"the buckets differ: {len(differ)} objects, first {differ[:5]}")
    return len(one)


def left(moto, command):
    """What `verify` reported, or a digest of what `actor restore` staged last."""
    if command == "verify":
        reports = [v for k, v in bucket(moto, "archive").items() if k.split("/")[-1] == "verified"]
        return [{k: v for k, v in json.loads(report).items() if k != "at_ms"} for report in reports]
    staged = [(k, v) for k, v in bucket(moto, "source").items() if "restores" in k.split("/") and k.endswith(".ltx")]
    return sorted({hashlib.sha256(v).hexdigest() for _, v in staged})


async def run(env, *command):
    """Runs a command to its end: its time and the most memory it held, in
    KiB. Not wait4's figure: that one starts from this process's own."""
    with tempfile.TemporaryFile() as log:
        began = time.monotonic()
        process = subprocess.Popen([*map(str, command)], env=env, stdout=log, stderr=log)
        peak = 0
        while process.poll() is None:
            try:
                status = Path(f"/proc/{process.pid}/status").read_text()
                peak = max([peak, *map(int, re.findall(r"VmHWM:\s+(\d+)", status))])
            except OSError:
                pass  # no /proc here, or it just ended
            await asyncio.sleep(0.05)
        took = time.monotonic() - began
        if process.returncode:
            log.seek(0)
            text = log.read().decode(errors="replace")
            sys.exit(f"{command} exited {process.returncode}:\n{text[-4000:]}")
        return took, peak


async def main():
    parse = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parse.add_argument("--build", action="append", required=True, metavar="NAME=PATH")
    parse.add_argument("--shape", action="append", required=True, metavar="ACTORSxSEGMENTS[xMIB]")
    parse.add_argument("--delay-ms", type=float, default=200)
    parse.add_argument("--command", choices=["restore", "verify", "actor-restore"], default="restore")
    parse.add_argument("--files", default="0x0", metavar="COUNTxKIB", help="files of the front, each of its own content")
    parse.add_argument("--skip-file-bodies", action="store_true", help="pass that flag to the command")
    parse.add_argument("--in-place", action="store_true", help="restore over the source itself")
    parse.add_argument("--compare", action="store_true")
    parse.add_argument("--port", type=int, default=5066)
    parse.add_argument("--output", type=Path)
    args = parse.parse_args()
    fixture = ROOT / "target/release/examples/restore_fixture"
    server = ["moto_server"] if shutil.which("moto_server") else ["uvx", "--quiet", "--from", MOTO, "moto_server"]
    with socket.socket() as probe:
        if probe.connect_ex(("127.0.0.1", args.port)) == 0:
            sys.exit(f"port {args.port} is in use: another service would answer in moto's place")
    log = tempfile.TemporaryFile()
    moto = subprocess.Popen([*server, "-p", str(args.port)], stdout=log, stderr=log, start_new_session=True)
    rows = []
    try:
        for _ in range(120):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{args.port}/moto-api/").close()
                break
            except OSError:
                await asyncio.sleep(0.5)
        proxy = Proxy(args.port)
        listener = await asyncio.start_server(proxy.serve, "127.0.0.1", 0, limit=1 << 20)
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")} | {
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_REGION": "us-east-1",
            "AWS_ENDPOINT": f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}",
            "AWS_ALLOW_HTTP": "true",
        }

        def fresh(name):
            urllib.request.urlopen(
                urllib.request.Request(f"http://127.0.0.1:{args.port}/{name}", method="PUT")
            ).close()

        builds = [build.split("=", 1) for build in args.build]

        async def prepare(*shape):
            urllib.request.urlopen(
                urllib.request.Request(f"http://127.0.0.1:{args.port}/moto-api/reset", method="POST")
            ).close()
            fresh("source")
            fresh("archive")
            await run(env, fixture, "source", *shape)
            await asyncio.to_thread(put_files, args.port, *map(int, args.files.split("x")))
            await run(env, builds[-1][1], "backup", "create", "--bucket", "s3://source", "--to", "s3://archive",
                      "--app", APP)

        for shape in args.shape:
            actors, segments, mib = map(int, [*shape.split("x"), 0][:3])
            written = []
            for turn, (name, path) in enumerate(builds):
                target = "source" if args.in_place or args.command == "actor-restore" else f"target-{turn}"
                if turn == 0 or args.in_place:
                    await prepare(actors, segments, mib)
                if target != "source":
                    fresh(target)
                proxy.reset()
                proxy.delay = args.delay_ms / 1000
                command = {
                    "restore": ["backup", "restore", "--app", APP, "--bucket", f"s3://{target}"],
                    "verify": ["backup", "verify"],
                    "actor-restore": ["actor", "restore", "counter/a", "--app", APP, "--bucket", f"s3://{target}",
                                      "--txid", segments, "--no-wait"],
                }[args.command]
                into = ["--in-place"] * args.in_place + ["--skip-file-bodies"] * args.skip_file_bodies
                took, peak = await run(env, path, *command, "--from", "s3://archive", *into)
                proxy.delay = 0
                row = {
                    "build": name,
                    "command": args.command,
                    "actors": actors,
                    "objects": actors * segments,
                    "mib_each": mib,
                    "files": args.files,
                    "skip_file_bodies": args.skip_file_bodies,
                    "in_place": args.in_place,
                    "delay_ms": args.delay_ms,
                    "seconds": round(took, 1),
                    "requests": sum(proxy.requests.values()),
                    "puts": proxy.requests.get("PUT", 0),
                    "most_in_flight": proxy.peak,
                    "peak_rss_mib": round(peak / 1024),
                }
                rows.append(row)
                print(row, flush=True)
                if args.compare and args.command == "restore":
                    written.append(bucket(args.port, target))
                elif args.compare:
                    written.append(left(args.port, args.command))
            for other in written[1:]:
                if args.command != "restore":
                    if not other or other != written[0]:
                        sys.exit(f"{shape}: the builds left different results: {written}")
                    print(f"{shape}: the same result from both builds", flush=True)
                    continue
                print(f"{shape}: {same(written[0], other)} objects, the same in both buckets", flush=True)
    finally:
        os.killpg(moto.pid, 15)
        moto.wait()
    if args.output:
        with args.output.open("w", newline="") as out:
            table = csv.DictWriter(out, rows[0].keys(), lineterminator="\n")
            table.writeheader()
            table.writerows(rows)


if __name__ == "__main__":
    asyncio.run(main())
