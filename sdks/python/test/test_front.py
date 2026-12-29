"""What a front asks of a request, and answers: the vectors that every SDK
reads (crates/wasmkeep-sdk/src/front-vectors.txt), and `join` of a big room."""

import os
import unittest
from contextlib import redirect_stderr
from io import StringIO
from types import SimpleNamespace

import host_stub  # noqa: F401 - before wasmkeep
from host_stub import Response, fail

import wasmkeep
from wasmkeep import _room_serve, accept_channels, directory, hand_off, is_channel, is_channel_handshake, is_websocket, room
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


class Serve(unittest.TestCase):
    """The handler of a page's rooms: its own decision against the vectors of every
    SDK, and what it does with it."""

    @staticmethod
    def access(who):
        async def pending():
            return {"name": "ann", "write": True}

        may, _, name = who.partition(":")
        if may in ("read", "write"):
            name, _, write = name.partition(":")
            return {"name": name, "write": write or may == "write"}
        mistakes = {"nothing": lambda: None, "pending": pending, "other": lambda: int(name), "name": lambda: {"name": int(name)}}
        return mistakes[may]() if may in mistakes else int(may)

    def decided(self, line, asks, who):
        given = {"-": None, "(empty)": ""}
        method, target, upgrade, origin, host, *more = asks.split(" ")
        options = dict(m.split("=", 1) for m in more)
        kind = options.get("type", "application/json")
        facts = _room_serve.Facts(
            method, target, given.get(upgrade, upgrade), given.get(origin, origin), given.get(host, host), options.get("proto") == "https", given.get(kind, kind)
        )

        def answers(_):
            self.assertNotEqual(who, "-", f"the app is asked: {line}")
            return self.access(who)

        d = _room_serve.decide("/rooms/", ["https://app.example"], facts, answers)
        said = {"else": "none", "status": str(d.status), "preflight": f"preflight {d.method}"}.get(d.do)
        if said is None:
            a = d.ask
            after = "" if a.after is None else " %d.%d" % a.after
            said = {"join": f"join {a.room} {a.name}{after}", "history": f"history {a.room} {a.limit}{after}", "publish": f"publish {a.room} {a.name}"}[a.op]
        return said + (" shared" if d.shared else "")

    def test_a_page_is_served_as_in_every_sdk(self):
        with open(os.path.join(_SRC, "broadcast/serve-vectors.txt"), encoding="utf-8") as f:
            lines = [line for line in f.read().split("\n") if line and not line.startswith("#")]
        counts = {"ask": 0, "body": 0}
        for line in lines:
            what, _, rest = line.partition("|")
            counts[what] += 1
            if what == "body":
                sent, _, want = rest.rpartition("|")
                read = _room_serve.message(sent.encode())
                got = "400" if read is None else " ".join(read)
            else:
                asks, who, want = rest.split("|")
                got = self.decided(line, asks, who)
            with self.subTest(line):
                self.assertEqual(got, want)
        self.assertEqual(counts, {"ask": 170, "body": 39})

    def test_what_is_no_text(self):
        long = "é" * 32768
        for sent, ok in [
            (f'{{"id":"k","body":"{long}"}}'.encode(), True),
            (f'{{"id":"k","body":"{long}x"}}'.encode(), False),
            (b'{"id":"k","body":"\xff"}', False),
            (b'{"id":"k","body":"a\nb"}', False),
            (b'{"id":"k","body":"a","n":NaN}', False),
            (b'{"id":"k","body":"a","n":-0.5e+3}', True),
            (b'{"id":"k","body":"a","n":' + b"9" * 5000 + b"}", True),
            (b'{"id":"k","body":"a","n":01}', False),
            # Deeper than the reader itself could go.
            (b'{"id":"k","body":"a","n":' + b"[" * 200000, False),
            # Strings that do not end: read once each, not once for each quote in them.
            (b'{"id":"' + b'\\"' * 190000, False),
            (b'{"id":"' + b'\\"' * 190000 + b"\\", False),
            (b'{"id":"k","body":"[[[[[[[[[[[[[[[[[[[["}', True),
            (b'{"id":"k","body":"a","n":["\\ud800"]}', False),
        ]:
            with self.subTest(sent[:60]):
                self.assertEqual(_room_serve.message(sent) is not None, ok)

    def serve(self, method, path, answer, body=b'{"id":"k","body":"a"}', origin=None, who=lambda room, req: {"name": "ann", "write": True}, **options):
        """The answer, and the paths that the room was asked."""
        asked = []

        def called(address, r):
            asked.append(f"{address}{r.path}")
            return answer

        host_stub.install(called)
        fields = Headers([("Content-Type", "application/json")] + ([("Origin", origin)] if origin is not None else []))
        read = body if callable(body) else lambda limit: body if len(body) <= limit else None
        req = SimpleNamespace(method=method, path=path, fields=fields, authority="h", bytes=read)
        return room.serve(req, "/rooms/", who, **options), asked

    def test_a_who_that_says_nothing_usable_opens_no_room(self):
        async def pending():
            return {"name": "ann", "write": True}

        for who in (None, {}, [], "ann", True, 401.0, "401", 0, 200, {"name": ""}, {"name": None}, {"name": b"ann"}, {"write": True}):
            for method, op in (("GET", "history"), ("POST", "publish")):
                with self.subTest(who=who, op=op), redirect_stderr(StringIO()) as said:
                    r, asked = self.serve(method, f"/rooms/a/{op}", None, who=lambda room, req: who)
                    self.assertEqual((r.status, asked), (500, []))
                    self.assertIn("none of 401, 403", said.getvalue())
        with redirect_stderr(StringIO()) as said:
            r, asked = self.serve("GET", "/rooms/a/history", None, who=lambda room, req: pending())
        self.assertEqual((r.status, asked), (500, []))
        self.assertIn("a coroutine", said.getvalue())
        for write in (1, "yes", None):
            r, asked = self.serve("POST", "/rooms/a/publish", None, who=lambda room, req: {"name": "ann", "write": write})
            self.assertEqual((r.status, asked), (403, []))

    def test_origins_is_a_list_and_no_text(self):
        # `in` finds a part of a text: `https://app.example.co` in the first of these.
        for origins in ("https://app.example.com", b"https://app.example.com"):
            for origin in ("https://app.example.co", "", "https://app.example.com"):
                with self.subTest(origins=origins, origin=origin), self.assertRaises(TypeError):
                    self.serve("GET", "/rooms/a/history", Response(200, b"{}"), origin=origin, origins=origins)
        for origins in (["https://a.example"], ("https://a.example",), {"https://a.example"}):
            r, _ = self.serve("GET", "/rooms/a/history", Response(200, b"{}"), origin="https://a.example", origins=origins)
            self.assertEqual(r.status, 200)

    def test_a_body_that_breaks_off_is_400(self):
        def broken(limit):
            raise RuntimeError("the request body broke off before its end")

        with redirect_stderr(StringIO()):
            r, asked = self.serve("POST", "/rooms/a/publish", None, body=broken)
        self.assertEqual((r.status, asked), (400, []))

    def test_what_the_room_answers_is_told(self):
        for status, want, retry in ((400, 400, False), (503, 503, True)):
            for method, op in (("GET", "history"), ("POST", "publish")):
                with redirect_stderr(StringIO()):
                    r, _ = self.serve(method, f"/rooms/a/{op}", Response(status))
                self.assertEqual((r.status, "retry-after" in dict(r.headers)), (want, retry))
        r, asked = self.serve("GET", "/rooms/a/history", Response(200, b"{}"))
        self.assertEqual((r.body, asked), (b"{}", ["room/a/wasmkeep-room/v1/history-json"]))
        r, _ = self.serve("POST", "/rooms/a/publish", None, body=b"x" * 400000)
        self.assertEqual(r.status, 413)
        self.assertEqual(self.serve("GET", "/x", None), (None, []))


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
