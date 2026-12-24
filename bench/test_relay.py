#!/usr/bin/env python3
"""Tests of bench/kill/relay.py on loopback, with an echo server behind it."""

import asyncio
import pathlib
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import relay  # noqa: E402

HERE = "127.0.0.1"


class RelayTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.arrived = []

        async def echo(reader, writer):
            try:
                while piece := await reader.read(1000):
                    self.arrived.append(piece)
                    writer.write(piece)
            except ConnectionError:
                pass  # what a reset does, on purpose
            writer.close()
        self.folder = tempfile.TemporaryDirectory()
        self.behind = await asyncio.start_server(echo, HERE, 0)
        self.relay = relay.Relay(self.behind.sockets[0].getsockname(), f"{self.folder.name}/events")
        self.server = await asyncio.start_server(self.relay.serve, HERE, 0)
        self.reader, self.writer = await self.connect()

    async def asyncTearDown(self):
        await self.relay.clear()
        self.writer.close()
        self.server.close()
        self.behind.close()
        self.folder.cleanup()

    async def connect(self):
        return await asyncio.open_connection(*self.server.sockets[0].getsockname())

    async def says(self, text, within=2.0):
        self.writer.write(text)
        async with asyncio.timeout(within):
            return await self.reader.readexactly(len(text))

    async def test_it_copies(self):
        self.assertEqual(await self.says(b"one"), b"one")

    async def test_a_stall_holds_and_then_lets_go(self):
        await self.relay.rule(HERE, "stall")
        with self.assertRaises(TimeoutError):
            await self.says(b"held", 0.2)
        self.assertEqual(self.arrived, [])
        await self.relay.rule(HERE, "pass")
        async with asyncio.timeout(2):
            self.assertEqual(await self.reader.readexactly(4), b"held")

    async def test_one_way_only(self):
        await self.relay.rule("*", "stall-out")
        with self.assertRaises(TimeoutError):
            await self.says(b"asked", 0.2)
        self.assertEqual(self.arrived, [b"asked"], "the request arrived, its answer did not")

    async def test_another_address_is_not_cut(self):
        await self.relay.rule("192.0.2.1", "stall")
        self.assertEqual(await self.says(b"two"), b"two")

    async def test_a_reset_ends_old_and_new_connections(self):
        await self.says(b"one")
        await self.relay.rule(HERE, "reset")
        with self.assertRaises((ConnectionError, asyncio.IncompleteReadError)):
            await self.says(b"two")
        with self.assertRaises((ConnectionError, asyncio.IncompleteReadError)):
            self.reader, self.writer = await self.connect()
            await self.says(b"three")

    async def test_a_delay(self):
        await self.relay.rule(HERE, "delay-150")
        begun = time.monotonic()
        self.assertEqual(await self.says(b"late"), b"late")
        self.assertGreaterEqual(time.monotonic() - begun, 0.3, "each way is late")

    async def test_the_end_of_a_connection_is_passed_on(self):
        self.writer.write(b"last")
        self.writer.write_eof()
        async with asyncio.timeout(2):
            self.assertEqual(await self.reader.read(), b"last")


if __name__ == "__main__":
    unittest.main()
