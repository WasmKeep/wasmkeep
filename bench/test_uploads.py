#!/usr/bin/env python3
"""Tests of bench/kill/uploads.py on loopback, with a small server as the bucket."""

import datetime
import http.client
import http.server
import json
import pathlib
import ssl
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import uploads  # noqa: E402

HERE = "127.0.0.1"
SEGMENT = "/b/run/state/kill/held/actors/ledgerh/r0-0/wal/0001-0001-0001.ltx"
KEY = {"AWS_ACCESS_KEY_ID": "AKIDEXAMPLE", "AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "AWS_REGION": "us-east-1"}


class Bucket(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    asked = None

    def answer(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        self.asked.append((self.command, self.path, body, {k.lower(): v for k, v in self.headers.items()}))
        self.send_response(404 if "absent" in self.path else 200)
        self.send_header("etag", '"e"')
        if "pieces" in self.path:
            self.send_header("transfer-encoding", "chunked")
            self.end_headers()
            self.wfile.write(b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n")
            return
        text = b"" if self.command == "HEAD" else b"told:" + body
        self.send_header("content-length", "7" if self.command == "HEAD" else str(len(text)))
        self.end_headers()
        self.wfile.write(text)

    do_GET = do_PUT = do_HEAD = do_POST = do_DELETE = answer

    def log_message(self, *_):
        pass


class UploadsTest(unittest.TestCase):
    def setUp(self):
        self.asked = []
        self.folder = tempfile.TemporaryDirectory()
        self.bucket = uploads.Server((HERE, 0), type("Of", (Bucket,), {"asked": self.asked}))
        self.uploads = uploads.Uploads({**KEY, "AWS_ENDPOINT": f"http://{HERE}:{self.bucket.server_address[1]}"}, f"{self.folder.name}/events")
        self.relay, self.control = uploads.servers(self.uploads, (HERE, 0), (HERE, 0), {HERE})
        self.all = (self.bucket, self.relay, self.control)
        for server in self.all:
            threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()

    def tearDown(self):
        self.uploads.rule("pass")
        for server in self.all:
            server.shutdown()
            server.server_close()
        self.folder.cleanup()

    def ask(self, method, path, body=None, headers=None, timeout=5, server=None):
        connection = http.client.HTTPConnection(*(server or self.relay).server_address, timeout=timeout)
        try:
            connection.request(method, path, body, headers or {})
            answer = connection.getresponse()
            return answer.status, answer.read(), dict(answer.getheaders())
        finally:
            connection.close()

    def until(self, what):
        end = time.monotonic() + 5
        while not what():
            self.assertLess(time.monotonic(), end)
            time.sleep(0.005)

    def test_it_passes_requests_on_as_they_are(self):
        self.assertEqual(self.ask("PUT", SEGMENT, b"bytes", {"if-none-match": "*"})[:2], (200, b"told:bytes"))
        method, path, body, headers = self.asked[0]
        self.assertEqual((method, path, body, headers["if-none-match"]), ("PUT", SEGMENT, b"bytes", "*"))
        self.assertEqual(headers["host"], f"{HERE}:{self.bucket.server_address[1]}")
        self.assertEqual(self.ask("GET", "/b/absent")[0], 404)
        self.assertEqual(self.ask("GET", "/b/pieces")[1], b"abcde")
        status, body, headers = self.ask("HEAD", "/b/x")
        self.assertEqual((status, body, headers["content-length"], headers["etag"]), (200, b"", "7", '"e"'))

    def test_it_holds_segments_and_nothing_else(self):
        self.uploads.rule("lost")
        for method, path in (("PUT", "/b/run/nodes/held-a"), ("PUT", "/b/run/state/kill/held/owners/ledgerh/r0-0"), ("GET", SEGMENT),
                             ("PUT", "/b/run/state/kill/held/actors/ledgerh/r0-0/snapshot/0001-0001.ltx")):
            self.assertEqual(self.ask(method, path)[0], 200, path)
        self.asked.clear()
        with self.assertRaises(TimeoutError):
            self.ask("PUT", SEGMENT, b"x", timeout=0.2)
        self.assertEqual(self.asked, [])
        seen = json.loads(self.ask("GET", "/", server=self.control)[1])
        self.assertEqual(seen, {"how": "lost", "held": 1, "total": 1, "refused": 0, "late": [], "answered": []})

    def test_it_refuses_at_once(self):
        self.assertEqual(self.ask("POST", "/hold?how=refuse", server=self.control)[0], 200)
        status, body, _ = self.ask("PUT", SEGMENT, b"x")
        self.assertEqual((status, b"ServiceUnavailable" in body), (503, True))
        self.assertEqual(self.ask("PUT", "/b/run/nodes/held-a")[0], 200)
        self.assertEqual([a[1] for a in self.asked], ["/b/run/nodes/held-a"])
        seen = json.loads(self.ask("GET", "/", server=self.control)[1])
        self.assertEqual((seen["how"], seen["held"], seen["refused"]), ("refuse", 0, 1))

    def test_it_holds_all_that_is_of_an_actor(self):
        snapshot = "/b/run/state/kill/held/actors/ledgerh/r0-0/snapshot/0001-0001.ltx"
        self.assertEqual(self.ask("POST", "/hold?how=refuse&of=actors", server=self.control)[0], 200)
        for method, path, status in (("PUT", SEGMENT, 503), ("PUT", snapshot, 503), ("POST", snapshot, 503), ("GET", snapshot, 200),
                                     ("PUT", "/b/run/state/kill/held/owners/ledgerh/r0-0", 200)):
            self.assertEqual(self.ask(method, path)[0], status, path)
        # The next hold is of segments again, unless it says otherwise.
        self.assertEqual(self.ask("POST", "/hold?how=refuse", server=self.control)[0], 200)
        self.assertEqual(self.ask("PUT", snapshot)[0], 200)

    def test_one_whose_sender_waits_goes_on(self):
        for how in ("lost", "late"):
            self.assertEqual(self.ask("POST", f"/hold?how={how}", server=self.control)[0], 200)
            got = []
            waits = threading.Thread(target=lambda: got.append(self.ask("PUT", SEGMENT, b"y")))
            waits.start()
            self.until(lambda: self.uploads.held)
            self.assertEqual(self.ask("POST", "/pass", server=self.control)[0], 200)
            waits.join(5)
            self.assertEqual(got[0][:2], (200, b"told:y"), how)
            seen = json.loads(self.ask("GET", "/", server=self.control)[1])
            self.assertEqual(seen["late"], [])
            answer = seen["answered"][-1]
            self.assertEqual((answer["id"], answer["path"], answer["status"]), (seen["total"], SEGMENT, 200))
            self.assertLessEqual(answer["at"], time.time())

    def test_one_whose_sender_left_is_lost_or_lands_late(self):
        for how, lands in (("lost", 0), ("late", 1)):
            self.asked.clear()
            self.uploads.rule(how)
            with self.assertRaises(TimeoutError):
                self.ask("PUT", SEGMENT, b"z", timeout=0.1)
            self.uploads.rule("pass")
            self.until(lambda: self.uploads.held == 0)
            if lands:
                self.until(lambda: self.asked)
            # Whatever was let go has been sent by now: the next one is answered.
            self.ask("GET", "/b/after")
            self.assertEqual([a[2] for a in self.asked if a[0] == "PUT"], [b"z"] * lands, how)
            seen = json.loads(self.ask("GET", "/", server=self.control)[1])["late"]
            self.assertEqual([(late["path"], late["status"]) for late in seen], [(SEGMENT, 200)] * lands, how)

    def test_the_control_takes_only_what_it_knows(self):
        for path in ("/hold", "/hold?how=pass", "/hold?how=x", "/hold?how=late&of=x", "/x?how=late"):
            self.assertEqual(self.ask("POST", path, server=self.control)[0], 400, path)

    def test_its_connections_share_the_certificates(self):
        # Each list of them is almost 1 MiB: 900 uploads let go at once took the relay's memory.
        here = uploads.Uploads({"AWS_ENDPOINT": "https://bucket.test"}, f"{self.folder.name}/shared")
        one, two = here.connect(), here.connect()
        self.assertIs(one._context, two._context)
        self.assertEqual(one._context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(one._context.check_hostname)

    def test_the_signature_is_the_one_of_the_documentation(self):
        """Two examples of the S3 API reference for Signature Version 4."""
        now = datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc)
        env = {**KEY, "AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE", "AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"}
        empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        host = "examplebucket.s3.amazonaws.com"
        # "GET Bucket (List Objects)": no header but host, date and body is signed.
        got = uploads.signed("GET", "/?max-keys=2&prefix=J", {"X-Amz-Content-Sha256": empty, "Authorization": "old"}, host, env, now)
        self.assertTrue(got["authorization"].endswith("Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"), got)
        # "GET Bucket Lifecycle": a parameter without a value.
        got = uploads.signed("GET", "/?lifecycle", {"x-amz-content-sha256": empty}, host, env, now)
        self.assertTrue(got["authorization"].endswith("Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"), got)


if __name__ == "__main__":
    unittest.main()
