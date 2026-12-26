"""What a front asks of a request, and answers: the vectors that every SDK
reads (crates/wasmkeep-sdk/src/front-vectors.txt), and `join` of a big room."""

import os
import unittest
from types import SimpleNamespace

import host_stub  # noqa: F401 - before wasmkeep
from host_stub import Response, fail

import wasmkeep
from wasmkeep import accept_channels, directory, hand_off, is_channel, is_channel_handshake, is_websocket, room
from wasmkeep.headers import Headers
from wasmkeep.wire import Reader

_SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "crates", "wasmkeep-sdk", "src")


def request(headers):
    return SimpleNamespace(fields=Headers([tuple(h.split(": ", 1)) for h in headers.split(" ;; ") if h]))


def words(s):
    return [w for w in s.split(" ") if w]


def said(r):
    ours = [f"{n}: {v}" for n, v in r.headers if n.startswith("x-wasmkeep-")]
    body = r.body if isinstance(r.body, str) else r.body.decode()
    return [str(r.status), " ;; ".join(ours), body.rstrip("\n")]


def or_error(f):
    try:
        return f()
    except (ValueError, room.RoomError):
        return ["an error"]


class Vectors(unittest.TestCase):
    def test_a_front_answers_as_in_every_sdk(self):
        with open(os.path.join(_SRC, "front-vectors.txt"), encoding="utf-8") as f:
            lines = [line for line in f.read().split("\n") if line and not line.startswith("#")]
        for line in lines:
            what, *fields = line.split("|")
            if what == "upgrade":
                req, want = request(fields[0]), fields[1:]
                asked = {"websocket": is_websocket, "channels": is_channel_handshake, "channel": is_channel}
                got = [name for name, ask in asked.items() if ask(req)] or ["-"]
            elif what == "hand-off":
                got, want = said(hand_off(*fields[:3])), fields[3:]
            elif what == "accept":
                req, paths, keep = request(fields[0]), words(fields[1]), words(fields[2])
                got, want = or_error(lambda: said(accept_channels(req, paths, keep))), fields[3:]
            else:
                self.assertEqual(what, "join", line)
                client, target, at, *want = fields
                after = None if at == "-" else room.Position(*map(int, at.split(" ")))
                got = or_error(lambda: [" ".join(v for n, v in room.joined(client, target, after).headers if "handoff" in n)])
            with self.subTest(line):
                self.assertEqual(got, want)
        self.assertGreater(len(lines), 30)


class Join(unittest.TestCase):
    ENTRY = directory.encode_lookup_reply(3, directory.Entry(0, None, "edge/lobby.e1", 2))

    def join(self, *answers):
        """The answer of a join, or its error's text, and the calls made."""
        calls, left = [], list(answers)

        def answer(address, r):
            calls.append((address, r.path, bytes(r.body)))
            if address.startswith("pusher/"):
                return Response(200)
            got = left.pop(0)
            if isinstance(got, Exception):
                raise got
            return got

        host_stub.install(answer)
        try:
            return room.Client("room/lobby").join("directory/bg:lobby", "alice", room.Position(3, 41)), calls
        except (room.CallFailed, room.RoomError) as e:
            return str(e), calls

    def test_the_lookup_and_the_poke_share_a_batch(self):
        batches = len(host_stub.batches)
        r, calls = self.join(Response(200, self.ENTRY))
        self.assertEqual(dict(r.headers)["x-wasmkeep-handoff-path"], "/?c=alice&p=3507d047a67c08f4&e=3&n=41")
        self.assertEqual(host_stub.batches[batches:], [2])
        self.assertEqual(calls[0][:2], ("directory/bg:lobby", "/wasmkeep-directory/v1/lookup"))
        self.assertEqual(Reader(calls[0][2]).u64(), directory.point("alice"))
        self.assertEqual(calls[1], ("pusher/lobby", "/wasmkeep-pusher/v1/poke", b""))

    def test_a_new_directory_is_asked_once_more(self):
        r, calls = self.join(Response(404), Response(200, self.ENTRY))
        self.assertEqual((r.status, len(calls)), (426, 3))
        self.assertEqual(self.join(Response(404), Response(404))[0], "join lookup answered 404")

    def test_no_answer_of_the_directory_is_worded_as_every_call(self):
        failed = "call to directory/bg:lobby failed: gone"
        self.assertEqual(self.join(fail("failed", "gone"))[0], failed)
        self.assertEqual(self.join(Response(404), fail("failed", "gone"))[0], failed)
        unknown = Response(503, b"stopped", [("x-wasmkeep-outcome", "unknown")])
        self.assertEqual(
            self.join(unknown)[0], "call to directory/bg:lobby answered 503 of unknown outcome: stopped"
        )
        self.assertEqual(self.join(Response(503))[0], "join lookup answered 503")
        self.assertEqual(self.join(Response(200, b"x"))[0], "invalid room protocol")

    def test_a_client_without_a_name_is_refused_before_any_call(self):
        host_stub.install(lambda a, r: self.fail("called"))
        with self.assertRaisesRegex(room.RoomError, "a client needs a name to join"):
            room.Client("room/lobby").join("directory/bg:lobby", "")


class Body(unittest.TestCase):
    """A request's body, read up to a limit."""

    def request(self, *chunks):
        taken = []

        class Released:
            def __exit__(self, *_):
                pass

        class Stream(Released):
            left = b"".join(chunks)

            def blocking_read(self, most):
                if not self.left:
                    raise host_stub.Err(wasmkeep.StreamError_Closed())
                got, Stream.left = self.left[:most], self.left[most:]
                taken.append(len(got))
                return got

        body = type("Incoming", (Released,), {"stream": lambda self: Stream()})()
        fields = type("Fields", (Released,), {"entries": lambda self: []})()
        method = type("Method_Post", (), {})()
        incoming = SimpleNamespace(
            method=lambda: method, path_with_query=lambda: "/", authority=lambda: None,
            headers=lambda: fields, consume=lambda: body,
        )
        return wasmkeep.Request(incoming), taken

    def test_a_longer_body_is_not_read_to_its_end(self):
        req, taken = self.request(b"x" * 100_000)
        self.assertIsNone(req.bytes(1000))
        self.assertEqual(taken, [1001])
        # Asked again with no more, the same; with more, or whole, it is gone.
        self.assertIsNone(req.text(10))
        for limit in (1001, None):
            with self.assertRaisesRegex(ValueError, "too large"):
                req.bytes(limit)


if __name__ == "__main__":
    unittest.main()
