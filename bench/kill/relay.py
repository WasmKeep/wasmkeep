#!/usr/bin/env python3
"""A TCP relay that can be cut, to break a network without touching one
(bench/kill/README.md).

    relay.py --listen IP:PORT --to IP:PORT --control IP:PORT --allow IP[,IP...]
             --events FILE

It sits before one port of a test node (`cluster-advertise` names the relay, not
the node), or before the bucket, and copies bytes: the TLS inside is untouched.
Rules are by the address a connection comes from, so one pair of nodes can be cut
and the third still reach both. `POST /rule?from=IP&how=HOW`, `from=*` for all:

    pass       copy (the start)
    stall      copy nothing either way; connections stay open, new ones too
    stall-in   copy nothing toward --to: requests vanish
    stall-out  copy nothing back: requests arrive, answers vanish
    reset      reset the connections there are, and each new one
    delay-MS   copy each piece MS milliseconds later

A stall holds the bytes back, as packets not acknowledged would be, and `pass`
lets them go again; a real cut long enough ends the connection instead, which is
`reset`. `POST /pass` drops every rule. Bytes wait in memory up to 1 MiB a
connection, then the sender is no longer read. Standard library only.
"""

import argparse
import asyncio
import json
import re
import socket
import struct
import sys
import time
import urllib.parse

HOW = re.compile(r"pass|stall|stall-in|stall-out|reset|delay-(\d{1,5})")


class Relay:
    def __init__(self, to, events):
        self.to, self.events = to, events
        self.rules, self.changed = {}, asyncio.Condition()
        self.open = {}

    def how(self, source):
        return self.rules.get(source, self.rules.get("*", "pass"))

    def event(self, **what):
        with open(self.events, "a", encoding="utf-8") as out:
            out.write(json.dumps({"at_ms": time.time_ns() // 1_000_000, **what}) + "\n")

    async def rule(self, source, how):
        async with self.changed:
            if how == "pass":
                self.rules.pop(source, None)
            else:
                self.rules[source] = how
            self.changed.notify_all()
        if how == "reset":
            for writers, address in list(self.open.items()):
                if source in ("*", address):
                    for writer in writers:
                        self.reset(writer)
        self.event(rule=how, source=source)

    async def clear(self):
        async with self.changed:
            self.rules.clear()
            self.changed.notify_all()
        self.event(rule="pass", source="every rule dropped")

    @staticmethod
    def reset(writer):
        """Ends a connection with a RST, not a clean end."""
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        writer.transport.abort()

    async def copy(self, reader, writer, source, way):
        """One direction: read ahead, then deliver when the rule lets it."""
        pieces = asyncio.Queue(16)

        async def read():
            while piece := await reader.read(65536):
                await pieces.put((time.monotonic(), piece))
            await pieces.put((time.monotonic(), b""))

        reading = asyncio.create_task(read())
        try:
            while True:
                got = asyncio.create_task(pieces.get())
                await asyncio.wait({got, reading}, return_when=asyncio.FIRST_COMPLETED)
                if not got.done() and reading.done() and reading.exception():
                    got.cancel()
                    raise reading.exception()
                came, piece = await got
                async with self.changed:
                    await self.changed.wait_for(lambda: self.how(source) not in ("stall", f"stall-{way}"))
                if late := HOW.fullmatch(self.how(source))[1]:
                    await asyncio.sleep(max(0, came + int(late) / 1000 - time.monotonic()))
                if not piece:
                    if writer.can_write_eof():
                        writer.write_eof()
                    return
                writer.write(piece)
                await writer.drain()
        finally:
            reading.cancel()

    async def serve(self, reader, writer):
        source = writer.get_extra_info("peername")[0]
        if self.how(source) == "reset":
            self.reset(writer)
            return
        try:
            there_reader, there = await asyncio.open_connection(*self.to)
        except OSError:
            # Nobody listens there: refused, as nearly as a relay can.
            self.reset(writer)
            return
        both = (writer, there)
        self.open[both] = source
        ways = [asyncio.create_task(self.copy(reader, there, source, "in")),
                asyncio.create_task(self.copy(there_reader, writer, source, "out"))]
        try:
            await asyncio.gather(*ways)
        except (OSError, asyncio.IncompleteReadError):
            for one in both:
                self.reset(one)
        finally:
            for way in ways:
                way.cancel()
            self.open.pop(both, None)
            for one in both:
                one.close()


def control(relay, allowed):
    async def answer(reader, writer):
        try:
            async with asyncio.timeout(5):
                head = (await reader.readuntil(b"\r\n\r\n")).decode()
            method, target, _ = head.split("\r\n")[0].split()
            path, _, query = target.partition("?")
            asked = dict(urllib.parse.parse_qsl(query))
            if writer.get_extra_info("peername")[0] not in allowed:
                status, text = "403 Forbidden", "not from here"
            elif (method, path) == ("POST", "/pass"):
                await relay.clear()
                status, text = "200 OK", "every rule dropped"
            elif (method, path) == ("POST", "/rule") and "from" in asked and HOW.fullmatch(asked.get("how", "")):
                await relay.rule(asked["from"], asked["how"])
                status, text = "200 OK", f"{asked['from']}: {asked['how']}"
            elif method == "GET":
                status, text = "200 OK", json.dumps({"rules": relay.rules, "open": len(relay.open)})
            else:
                status, text = "400 Bad Request", "POST /rule?from=IP&how=HOW, POST /pass or GET"
            body = text + "\n"
            writer.write(f"HTTP/1.1 {status}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n{body}".encode())
            await writer.drain()
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            pass
        finally:
            writer.close()
    return answer


def place(text):
    ip, port = text.rsplit(":", 1)
    return ip, int(port)


async def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--listen", type=place, required=True)
    parser.add_argument("--to", type=place, required=True)
    parser.add_argument("--control", type=place, required=True)
    parser.add_argument("--allow", required=True)
    parser.add_argument("--events", required=True)
    args = parser.parse_args()
    relay = Relay(args.to, args.events)
    servers = [await asyncio.start_server(relay.serve, *args.listen),
               await asyncio.start_server(control(relay, set(args.allow.split(","))), *args.control)]
    print("ready", flush=True)
    await asyncio.gather(*(s.serve_forever() for s in servers))


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
