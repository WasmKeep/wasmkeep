#!/usr/bin/env python3
"""The load the soak harness does not make (bench/kill/README.md): plain
writes told apart by a number, and WebSocket rooms whose messages are stored
durably before they are broadcast.

    extra.py tokens --target IP:PORT [--target ...] --host NAME --class ledger
                    --actors 4 --rate 3 --duration SECS --log FILE
    extra.py rooms  --target IP:PORT [--target ...] --host NAME
                    --rooms 4 --clients 3 --rate 1 --duration SECS --log FILE

    extra.py reads  --target IP:PORT [--target ...] --host NAME --class ledger
                    --actors 6 --rate 0.2 --duration SECS --log FILE

    extra.py last   --target IP:PORT [--target ...] --host NAME --class ledger
                    --actors 10 --log FILE

All write the lines of `ledgerload` (bench/ledger/README.md):
`sent TIME ACTOR ID`, `ack TIME ACTOR ID SEQ`, `err TIME ACTOR ID REASON`.

`tokens` sends `POST CLASS/ACTOR?t=N` to bench/ledger, a plain `exec`, once
each and never again; the answer is its acknowledgement (SEQ is N).

`rooms` keeps CLIENTS sockets open to each room `durable-<n>` of bench/room,
each through another node, and says one message a period on each. A message is
acknowledged when any socket receives it back with its number: the room
stores it with `exec-durable` before it broadcasts. It is sent once and never
again. A socket that closes, or that hears nothing for 5 s, is opened again
through the next node (`err ... - socket-...`).

`reads` writes five ids to each actor q0, q1, ... and from then on only reads it, each time
through the next node: `told TIME ACTOR SEQ:ID,...` for each answer. No later one may say
anything else.

`last` is the end of a cell: one more write with an id (`last-NODE-ACTOR`) to each
ledger a0, a1, ... through each node, sent again for 120 s. Exit 1 if one was not
acknowledged. Standard library only.
"""

import argparse
import asyncio
import base64
import os
import pathlib
import string
import struct
import sys
import time


class Log:
    def __init__(self, path):
        self.file = open(path, "a", encoding="utf-8", buffering=1)

    def line(self, kind, actor, op, *more):
        self.file.write(" ".join([kind, f"{time.time():.6f}", actor, op, *map(str, more)]) + "\n")


async def post(target, host, path, timeout):
    """Status and body of a POST, or None and the reason there was none."""
    ip, port = target.rsplit(":", 1)
    writer = None
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(ip, int(port))
            writer.write((f"POST {path} HTTP/1.1\r\nHost: {host}\r\n"
                          "Content-Length: 0\r\nConnection: close\r\n\r\n").encode())
            head, _, body = (await reader.read()).partition(b"\r\n\r\n")
            return int(head.split()[1]), body.decode()
    except TimeoutError:
        return None, "timeout"
    except (OSError, IndexError, ValueError) as error:
        return None, type(error).__name__
    finally:
        if writer:
            writer.close()


async def token_actor(args, log, index, end):
    actor, class_ = f"p{index}", args.class_
    n, node = 0, index
    due = time.monotonic()
    while due < end:
        await asyncio.sleep(max(0, due - time.monotonic()))
        due = max(due + 1 / args.rate, time.monotonic())
        n += 1
        op = str((index + 1) * 10_000_000 + n)
        log.line("sent", actor, op)
        target = args.target[node % len(args.target)]
        status, body = await post(target, args.host, f"/actor/{class_}/{actor}?t={op}", 5)
        if status == 200 and "ok" in body:
            log.line("ack", actor, op, op)
        else:
            log.line("err", actor, op, f"http-{status}" if status else body)
            node += 1
            await asyncio.sleep(0.25)


def frame(opcode, payload):
    """A client's frame: masked, whole."""
    mask = os.urandom(4)
    size = len(payload)
    length = bytes([0x80 | size]) if size < 126 else bytes([0xFE]) + struct.pack(">H", size)
    return bytes([0x80 | opcode]) + length + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload))


async def read_frame(reader):
    head = await reader.readexactly(2)
    size = head[1] & 0x7F
    if size == 126:
        size = struct.unpack(">H", await reader.readexactly(2))[0]
    elif size == 127:
        size = struct.unpack(">Q", await reader.readexactly(8))[0]
    return head[0] & 0x0F, await reader.readexactly(size)


async def connect(target, host, path):
    ip, port = target.rsplit(":", 1)
    reader, writer = await asyncio.open_connection(ip, int(port))
    key = base64.b64encode(os.urandom(16)).decode()
    writer.write((f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                  f"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\r\n").encode())
    try:
        status = (await reader.readuntil(b"\r\n\r\n")).split()[1].decode()
        if status != "101":
            raise ConnectionError(f"http-{status}")
    except BaseException:
        writer.close()
        raise
    return reader, writer


class RoomClient:
    def __init__(self, args, log, room, client, end, seen):
        self.args, self.log, self.end, self.seen = args, log, end, seen
        self.actor, self.client, self.n = f"durable-{room}", client, 0

    async def listen(self, reader, writer):
        while True:
            async with asyncio.timeout(5):
                opcode, payload = await read_frame(reader)
            if opcode == 8:
                code = struct.unpack(">H", payload[:2])[0] if len(payload) >= 2 else 0
                raise ConnectionError(f"close-{code}")
            if opcode == 9:
                writer.write(frame(10, payload))
            if opcode == 1:
                seq, _, op = payload.decode().partition(" ")
                if (op, seq) not in self.seen:
                    self.seen.add((op, seq))
                    self.log.line("ack", self.actor, op, seq)

    async def talk(self, writer):
        while time.monotonic() < self.end:
            self.n += 1
            op = f"r{self.client}-{self.actor}-{self.n}"
            self.log.line("sent", self.actor, op)
            writer.write(frame(1, op.encode()))
            await writer.drain()
            await asyncio.sleep(1 / self.args.rate)
        # The last echoes.
        await asyncio.sleep(3)

    async def run(self):
        node = self.client
        while time.monotonic() < self.end:
            writer = None
            try:
                async with asyncio.timeout(35):
                    target = self.args.target[node % len(self.args.target)]
                    reader, writer = await connect(target, self.args.host, "/actor/room/" + self.actor)
                self.log.line("err", self.actor, "-", "socket-open")
                tasks = [asyncio.create_task(self.listen(reader, writer)), asyncio.create_task(self.talk(writer))]
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                for task in done:
                    task.result()
            except TimeoutError:
                self.log.line("err", self.actor, "-", "socket-silent")
            except (OSError, asyncio.IncompleteReadError) as error:
                plain = isinstance(error, ConnectionError) and str(error).startswith(("http-", "close-"))
                self.log.line("err", self.actor, "-", "socket-" + (str(error) if plain else type(error).__name__))
            finally:
                if writer:
                    writer.close()
            node += 1
            await asyncio.sleep(0.25)


async def reader(args, log, index, end):
    from pairs import Client  # which imports from this folder too
    actor, turn = f"q{index}", index

    async def ask(method, path):
        """Until an answer 200, each try through the next node."""
        nonlocal turn
        while time.monotonic() < end:
            client = Client(args.target[turn % len(args.target)])
            turn += 1
            status, _, body = await client.ask(method, args.class_, f"{actor}/{path}", 30)
            client.close()
            if status == 200:
                return body
            log.line("err", actor, "-", f"http-{status}" if status else body)
            await asyncio.sleep(0.5)
        return None

    for n in range(5):
        op = f"{actor}-{n}"
        log.line("sent", actor, op)
        if (body := await ask("POST", f"op?id={op}")) is not None:
            log.line("ack", actor, op, body.strip())
    due = time.monotonic() + index / args.rate / args.actors
    while due < end:
        await asyncio.sleep(max(0, due - time.monotonic()))
        due = max(due + 1 / args.rate, time.monotonic())
        if (body := await ask("GET", "export")) is not None:
            log.line("told", actor, ",".join(":".join(line.split(" ", 1)) for line in body.splitlines()) or "-")


async def run(args):
    log = Log(args.log)
    end = time.monotonic() + args.duration
    if args.what == "reads":
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
        await asyncio.gather(*(reader(args, log, i, end) for i in range(args.actors)))
        return
    if args.what == "tokens":
        await asyncio.gather(*(token_actor(args, log, i, end) for i in range(args.actors)))
        return
    clients = []
    for room in range(args.rooms):
        seen = set()
        clients += [RoomClient(args, log, room, c, end, seen) for c in range(args.clients)]
    await asyncio.gather(*(c.run() for c in clients))


async def last(args):
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    from pairs import Client  # which imports from this folder too
    log, places = Log(args.log), asyncio.Semaphore(16)

    async def one(index, node, target):
        actor, begun = f"a{index}", time.monotonic()
        op = f"last-{node}-{actor}"
        log.line("sent", actor, op)
        while True:
            async with places:
                client = Client(target)
                status, _, body = await client.ask("POST", args.class_, f"{actor}/op?id={op}", 30)
                client.close()
            if status == 200:
                log.line("ack", actor, op, body.strip())
                return True
            log.line("err", actor, op, f"http-{status}" if status else body)
            if time.monotonic() - begun > 120:
                return False
            await asyncio.sleep(0.5)

    return all(await asyncio.gather(*(one(i, string.ascii_lowercase[n], t) for n, t in enumerate(args.target) for i in range(args.actors))))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("what", choices=("tokens", "rooms", "reads", "last"))
    parser.add_argument("--target", action="append", required=True)
    parser.add_argument("--host", required=True)
    parser.add_argument("--class", dest="class_", default="ledger")
    parser.add_argument("--actors", type=int, default=4)
    parser.add_argument("--rooms", type=int, default=4)
    parser.add_argument("--clients", type=int, default=3)
    parser.add_argument("--rate", type=float, default=1.0)
    parser.add_argument("--duration", type=float, default=0)
    parser.add_argument("--log", required=True)
    args = parser.parse_args()
    if args.what == "last":
        return 0 if asyncio.run(last(args)) else 1
    asyncio.run(run(args))
    return 0


if __name__ == "__main__":
    sys.exit(main())
