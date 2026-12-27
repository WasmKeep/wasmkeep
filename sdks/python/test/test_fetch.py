"""`http.fetch` and `http.fetch_all` over a fake `wasi:http` host: answers,
errors, limits, retries, and every resource released, children first. The
same requests against a real server are in
crates/wasmkeep-server/tests/fetch_langs.rs."""

import unittest
from pathlib import Path
from unittest.mock import patch

import host_stub  # noqa: F401 - before wasmkeep
from host_stub import Err, Ok

from wasmkeep import http


def code(name):
    """An `error-code` case as componentize-py generates it."""
    return type("ErrorCode_" + name, (), {})()


class Closed:
    pass


class LimitReached:
    pass


class Failed:
    """`stream-error.last-operation-failed`, holding an `error` resource."""

    def __init__(self, error):
        self.value = error


class Res:
    """A resource: records its release."""

    def __init__(self, host, name):
        self.host = host
        self.name = name

    def __exit__(self, *_):
        self.host.events.append("drop " + self.name)

    def subscribe(self):
        return Res(self.host, "pollable")


class Host:
    """Answers each URL with `routes[url]`: a status and body chunks, or an
    `error-code` name (the response's error), or `"raise:NAME"` (`handle`
    fails). `pending` is how many `get`s a response is not ready for."""

    def __init__(self, routes, pending=1, limit_reached=0):
        self.routes = routes
        self.pending = pending
        self.limit_reached = limit_reached
        self.events = []
        self.sent = []
        self.polls = 0
        # Futures not yet released, and the most at once.
        self.open = 0
        self.peak = 0

    def patches(self):
        host = self

        class Fields:
            @staticmethod
            def from_list(entries):
                f = Res(host, "fields")
                f.entries = list(entries)
                return f

        class OutgoingRequest(Res):
            def __init__(self, fields):
                super().__init__(host, "request")
                self.headers = fields.entries

            def set_method(self, m):
                self.method = m

            def set_scheme(self, s):
                self.scheme = s

            def set_authority(self, a):
                self.authority = a

            def set_path_with_query(self, p):
                self.path = p

            def body(self):
                body = Res(host, "outgoing")
                body.request = self
                body.data = b""

                def write():
                    stream = Res(host, "out-stream")

                    def put(chunk):
                        body.data += chunk

                    stream.blocking_write_and_flush = put
                    return stream

                body.write = write
                self.outgoing = body
                return body

        class OutgoingBody:
            @staticmethod
            def finish(body, trailers):
                host.sent.append((body.request.authority + body.request.path, body.data))

        class RequestOptions:
            def __getattr__(self, name):
                return lambda *_: None

        def handle(request, options):
            url = request.authority + request.path
            route = host.routes[url]
            if isinstance(route, str) and route.startswith("raise:"):
                raise Err(code(route[6:]))
            future = Res(host, "future " + url)
            host.open += 1
            host.peak = max(host.peak, host.open)

            def release(*_):
                host.open -= 1
                host.events.append("drop future " + url)

            future.__exit__ = release
            waits = [host.pending]

            def get():
                if waits[0] > 0:
                    waits[0] -= 1
                    return None
                if host.limit_reached > 0:
                    host.limit_reached -= 1
                    return Ok(Err(LimitReached()))
                if isinstance(route, str):
                    return Ok(Err(code(route)))
                return Ok(Ok(host.response(url, *route)))

            future.get = get
            return future

        class Poll:
            @staticmethod
            def poll(pollables):
                assert pollables, "polling nothing traps"
                host.polls += 1
                return [0]

        class Clock:
            @staticmethod
            def subscribe_duration(ns):
                return Res(host, "pollable")

        class IncomingBody:
            @staticmethod
            def finish(body):
                trailers = Res(host, "trailers")
                trailers.get = lambda: Ok(body.trailers)
                return trailers

        return [
            patch.multiple(
                http,
                Fields=Fields,
                OutgoingRequest=OutgoingRequest,
                OutgoingBody=OutgoingBody,
                RequestOptions=RequestOptions,
                IncomingBody=IncomingBody,
                StreamError_Closed=Closed,
                StreamError_LastOperationFailed=Failed,
                ErrorCode_ConnectionLimitReached=LimitReached,
                http_error_code=lambda e: code(e.code),
                _outgoing=type("H", (), {"handle": staticmethod(handle)}),
                _poll=Poll,
                _clock=Clock,
            )
        ]

    def response(self, url, status, chunks, trailers=None):
        host = self
        response = Res(self, "response " + url)
        response.status = lambda: status
        headers = Res(self, "headers")
        headers.entries = lambda: [("content-type", b"text/plain"), ("set-cookie", b"a=1"), ("set-cookie", b"b=2")]
        response.headers = lambda: headers
        body = Res(self, "incoming")
        body.trailers = Ok(None) if trailers is None else Err(code(trailers))
        reads = list(chunks)

        def read(n):
            if not reads:
                raise Err(Closed())
            chunk = reads.pop(0)
            if isinstance(chunk, Exception):
                raise chunk
            if len(chunk) > n:
                reads.insert(0, chunk[n:])
            return chunk[:n]

        def stream():
            s = Res(host, "stream")
            s.read = read
            return s

        body.stream = stream
        response.consume = lambda: body
        return response

    def run(self, f):
        p = self.patches()
        for x in p:
            x.start()
        try:
            return f()
        finally:
            for x in p:
                x.stop()


class SplitUrl(unittest.TestCase):
    def test_parts(self):
        self.assertEqual(http._split_url("http://a.example"), (False, "a.example", "/"))
        self.assertEqual(http._split_url("HTTPS://a:8443?x=1#frag"), (True, "a:8443", "/?x=1"))
        self.assertEqual(http._split_url("http://a/b/c?d"), (False, "a", "/b/c?d"))

    def test_refused(self):
        for url, why in [
            ("ftp://example.com/", "unsupported scheme ftp"),
            ("example.com/x", "not an absolute URL"),
            ("http:///x", "no host"),
        ]:
            with self.subTest(url), self.assertRaises(http.FetchError) as e:
                http._split_url(url)
            self.assertEqual(str(e.exception), f"{url}: {why}")

    def test_error_codes_are_named_as_the_wit_names_them(self):
        self.assertEqual(http._code_name(code("DnsTimeout")), "DNS-timeout")
        self.assertEqual(http._code_name(code("ConnectionRefused")), "connection-refused")
        self.assertEqual(http._code_name(code("HttpRequestUriTooLong")), "HTTP-request-URI-too-long")
        self.assertEqual(http._code_name(code("DestinationIpProhibited")), "destination-IP-prohibited")


class Fetch(unittest.TestCase):
    def test_outcomes(self):
        path = Path(__file__).parents[3] / "crates/wasmkeep-sdk/src/fetch-vectors.txt"
        for line in path.read_text().splitlines():
            name, kind, sent = line.split()
            host = Host({"a/": name.replace("-", "")})
            with self.subTest(name), self.assertRaises(http.FetchError) as failure:
                host.run(lambda: http.fetch("http://a/"))
            self.assertEqual((failure.exception.kind, failure.exception.sent), (kind, sent))

    def test_late_failures_stay_uncertain(self):
        host = Host({"a/": (200, [b"abc"], "ConnectionTerminated"), "b/": (200, [], "ConnectionReadTimeout")})
        got = host.run(lambda: http.fetch_all([http.FetchRequest("http://a/"), http.FetchRequest("http://b/")]))
        self.assertEqual([(r.error.kind, r.error.sent) for r in got], [("unknown-outcome", "maybe"), ("timeout", "maybe")])

    def test_exact_limit_and_prefix(self):
        host = Host({"a/": (200, [b"abc"])})
        for limit in (2, 3, 4):
            r = host.run(lambda: http.fetch("http://a/", limit=limit))
            self.assertEqual((r.body, r.truncated), (b"abc"[:limit], limit < 3))

    def test_a_response_and_its_resources_released_children_first(self):
        host = Host({"a/ok": (200, [b"hel", b"", b"lo"])})
        r = host.run(lambda: http.fetch("http://a/ok", headers={"x-one": "1"}))
        self.assertEqual((r.status, r.body, r.text()), (200, b"hello", "hello"))
        self.assertEqual(r.fields.get_all("set-cookie"), ["a=1", "b=2"])
        self.assertEqual(r.headers["content-type"], "text/plain")
        drops = [e for e in host.events if e != "drop pollable"]
        # The headers' fields, then the stream before its body is finished,
        # then the trailers, the response and the future, each before the
        # one it came from.
        self.assertEqual(drops, ["drop headers", "drop stream", "drop trailers", "drop response a/ok", "drop future a/ok"])
        # Every pollable subscribed was released.
        self.assertEqual(host.events.count("drop pollable"), host.polls)

    def test_a_body_is_sent_with_its_length(self):
        host = Host({"a/echo": (201, [b"got"])})
        r = host.run(lambda: http.fetch("http://a/echo", method="post", body="x" * 5000))
        self.assertEqual(r.status, 201)
        self.assertEqual(host.sent, [("a/echo", b"x" * 5000)])

    def test_the_limit_keeps_the_first_bytes_and_is_not_an_error(self):
        host = Host({"a/big": (200, [b"y" * 3000, b"y" * 3000, b"y" * 3000])})
        r = host.run(lambda: http.fetch("http://a/big", limit=4096))
        self.assertEqual(r.body, b"y" * 4096)
        self.assertNotIn("drop trailers", host.events)
        self.assertIn("drop stream", host.events)
        self.assertIn("drop incoming", host.events)

    def test_failures(self):
        broken = Res(None, "error")
        broken.code = "HttpResponseIncomplete"
        broken.__exit__ = lambda *_: None
        host = Host(
            {
                "a/refused": "raise:ConnectionRefused",
                "a/denied": "DestinationIpProhibited",
                "a/short": (200, [b"abc", Err(Failed(broken))]),
                "a/bad-trailers": (200, [b"abc"], "ConnectionTerminated"),
            }
        )
        for url, want in [
            ("http://a/refused", "http://a/refused: connection-refused"),
            ("http://a/denied", "http://a/denied: destination-IP-prohibited"),
            ("http://a/short", "http://a/short: incomplete body: HTTP-response-incomplete"),
            ("http://a/bad-trailers", "http://a/bad-trailers: incomplete body: connection-terminated"),
            ("ftp://a/", "ftp://a/: unsupported scheme ftp"),
        ]:
            with self.subTest(url), self.assertRaises(http.FetchError) as e:
                host.run(lambda: http.fetch(url))
            self.assertEqual(str(e.exception), want)
            self.assertEqual(e.exception.sent, "maybe" if "incomplete body" in want else "no")


class FetchAll(unittest.TestCase):
    def test_in_order_failures_beside_answers(self):
        host = Host({"a/1": (200, [b"one"]), "a/2": "raise:ConnectionRefused", "a/3": (404, [])})
        got = host.run(
            lambda: http.fetch_all(
                [http.FetchRequest("http://a/1"), http.FetchRequest("http://a/2"), http.FetchRequest("ftp://x"), http.FetchRequest("http://a/3")]
            )
        )
        self.assertEqual([r.ok for r in got], [True, False, False, True])
        self.assertEqual(got[0].response.body, b"one")
        self.assertEqual(str(got[1].error), "http://a/2: connection-refused")
        self.assertEqual(got[3].response.status, 404)

    def test_empty(self):
        self.assertEqual(Host({}).run(lambda: http.fetch_all([])), [])

    def test_twenty_in_order_at_most_sixteen_open(self):
        host = Host({f"a/{i}": (200, [str(i).encode()]) for i in range(20)}, pending=3)
        got = host.run(lambda: http.fetch_all([http.FetchRequest(f"http://a/{i}") for i in range(20)]))
        self.assertEqual([r.response.body for r in got], [str(i).encode() for i in range(20)])
        self.assertEqual(host.peak, 16)
        self.assertEqual(host.open, 0)

    def test_a_request_refused_for_too_many_open_is_retried(self):
        host = Host({"a/1": (200, [b"one"])}, limit_reached=3)
        r = host.run(lambda: http.fetch("http://a/1"))
        self.assertEqual(r.body, b"one")


if __name__ == "__main__":
    unittest.main()
