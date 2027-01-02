#!/usr/bin/env python3
"""A relay before one node's bucket that reads the requests and holds the uploads
of segments alone (bench/kill/README.md): the node goes on renewing its lease.

    uploads.py --listen IP:PORT --control IP:PORT --allow IP[,IP...] --events FILE

It runs on the node's machine. The node has `AWS_ENDPOINT=http://IP:PORT` and
`AWS_ALLOW_HTTP=true`; the bucket's own endpoint, its region and the key come from
this relay's AWS_*. Every request is signed again, since the node signed it for the
relay's name. Addresses are path-style.

    POST /hold?how=lost   hold each `PUT .../wal/...`. One whose sender is gone when
                          the relay lets go is dropped: it never reaches the bucket
    POST /hold?how=late   the same, but it is sent all the same: it lands late
    POST /hold?how=refuse answer each at once with the 503 of a bucket in trouble
    POST /pass            let go
    GET /                 how it holds, how many now, how many in all, how many it refused, and the bucket
                          answers to held PUTs

`&of=actors` on a hold: every write below `.../actors/`, snapshots too, so that nothing of
any actor reaches the bucket (trouble.py).

One line in --events for each change and each held request, and what became of it.
Bodies are read whole before they are sent on. Standard library only.
"""

import argparse
import datetime
import hashlib
import hmac
import http.client
import http.server
import json
import os
import re
import select
import socket
import ssl
import sys
import threading
import time
import urllib.parse

SEGMENT = re.compile(r"/actors/.+/wal/[^/]+$")
# What a hold is about, by its `of`: the methods and the paths.
OF = {"segments": (("PUT",), SEGMENT), "actors": (("PUT", "POST"), re.compile(r"/actors/."))}
TROUBLE = b"<Error><Code>ServiceUnavailable</Code><Message>the relay refuses it</Message></Error>"
# Of a connection or of the signature that is replaced, not of the request.
NOT_ON = {"connection", "keep-alive", "proxy-connection", "te", "transfer-encoding", "upgrade", "host", "authorization", "x-amz-date",
          "x-amz-security-token", "content-length", "expect"}


def signed(method, target, headers, host, env, now=None):
    """The headers for `target` at `host`, signed anew (Signature Version 4)."""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    headers = {k.lower(): v for k, v in headers.items() if k.lower() not in NOT_ON}
    sent = {k: " ".join(v.split()) for k, v in headers.items() if k.startswith("x-amz-")}
    sent.update({"host": host, "x-amz-date": stamp})
    if token := env.get("AWS_SESSION_TOKEN"):
        sent["x-amz-security-token"] = token
    body = sent.setdefault("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
    path, _, query = target.partition("?")
    # As the node wrote them, and so encoded; each parameter with its `=`.
    query = "&".join(sorted(p if "=" in p else p + "=" for p in query.split("&") if p))
    names = ";".join(sorted(sent))
    request = "\n".join([method, path, query, *(f"{k}:{sent[k]}" for k in sorted(sent)), "", names, body])
    scope = f"{day}/{env['AWS_REGION']}/s3/aws4_request"
    text = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(request.encode()).hexdigest()])
    key = ("AWS4" + env["AWS_SECRET_ACCESS_KEY"]).encode()
    for part in (day, env["AWS_REGION"], "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    return {**headers, **sent, "authorization":
            f"AWS4-HMAC-SHA256 Credential={env['AWS_ACCESS_KEY_ID']}/{scope}, SignedHeaders={names}, Signature={signature}"}


def left(sock):
    """Whether whoever sent a request has closed its connection since."""
    if not select.select([sock], [], [], 0)[0]:
        return False
    try:
        return not sock.recv(1, socket.MSG_PEEK)
    except OSError:
        return True


class Uploads:
    def __init__(self, env, events):
        self.env, self.events = env, events
        self.there = urllib.parse.urlsplit(env["AWS_ENDPOINT"])
        # One for all connections: each list of certificates is almost 1 MiB.
        self.trust = ssl.create_default_context() if self.there.scheme == "https" else None
        self.how, self.held, self.total, self.late = "pass", 0, 0, []
        self.of, self.refused = "segments", 0
        self.answered = []
        self.changed = threading.Condition()

    def event(self, **what):
        with self.changed, open(self.events, "a", encoding="utf-8") as out:
            out.write(json.dumps({"at_ms": time.time_ns() // 1_000_000, **what}) + "\n")

    def rule(self, how, of="segments"):
        with self.changed:
            self.how, self.of = how, of
            refused = self.refused
            self.changed.notify_all()
        self.event(rule=how, of=of, refused=refused)

    def connect(self):
        if self.trust:
            return http.client.HTTPSConnection(self.there.hostname, self.there.port, timeout=120, context=self.trust)
        return http.client.HTTPConnection(self.there.hostname, self.there.port, timeout=120)

    def goes_on(self, method, path, sender):
        """Holds an upload, if it holds: whether it is then to be sent (None: refused), and
        whether nobody waits for it any more, and its number if held."""
        with self.changed:
            methods, paths = OF[self.of]
            if self.how == "pass" or method not in methods or not paths.search(path):
                return True, False, None
            how = self.how
            if how == "refuse":
                self.refused += 1
                return None, False, None
            self.held, self.total = self.held + 1, self.total + 1
            number = self.total
        self.event(held=path, id=number)
        with self.changed:
            self.changed.wait_for(lambda: self.how == "pass")
            self.held -= 1
        gone = left(sender)
        sent = not gone or how == "late"
        self.event(let_go=path, sender="gone" if gone else "waits", sent=sent)
        return sent, gone, number

    def landed(self, number, path, status, gone):
        """Record the bucket's answer even if the sender still waits."""
        answer = {"id": number, "at": time.time(), "path": path, "status": status}
        with self.changed:
            self.answered.append(answer)
            if gone:
                self.late.append(answer)
        self.event(answered=answer, gone=gone)


class Relay(http.server.BaseHTTPRequestHandler):
    """One of the node's connections, with one of its own to the bucket."""
    protocol_version = "HTTP/1.1"
    uploads = there = None

    def body(self):
        if "chunked" not in self.headers.get("transfer-encoding", ""):
            return self.rfile.read(int(self.headers.get("content-length", 0)))
        whole = b""
        while size := int(self.rfile.readline().split(b";")[0], 16):
            whole += self.rfile.read(size)
            self.rfile.readline()
        self.rfile.readline()
        return whole

    def ask(self, body):
        """The bucket's answer. A connection that it had closed meanwhile is made
        again, once: nothing was read from it."""
        host = self.uploads.there.netloc
        headers = signed(self.command, self.path, dict(self.headers.items()), host, self.uploads.env)
        if body or self.command in ("PUT", "POST"):
            headers["content-length"] = str(len(body))
        for again in (self.there is not None, False):
            self.there = self.there or self.uploads.connect()
            try:
                self.there.request(self.command, self.path, body or None, headers)
                return self.there.getresponse()
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                self.there.close()
                self.there = None
                if not again:
                    raise

    def forward(self):
        body = self.body()
        path = self.path.partition("?")[0]
        sent, gone, number = self.uploads.goes_on(self.command, path, self.connection)
        if sent is None:
            self.send_response_only(503)
            self.send_header("content-type", "application/xml")
            self.send_header("content-length", str(len(TROUBLE)))
            self.end_headers()
            self.wfile.write(TROUBLE)
            return
        if not sent:
            self.close_connection = True
            return
        try:
            answer = self.ask(body)
            if number is not None:
                self.uploads.landed(number, path, answer.status, gone)
            length = answer.getheader("content-length")
            self.send_response_only(answer.status, answer.reason)
            for name, value in answer.getheaders():
                if name.lower() not in ("connection", "keep-alive", "transfer-encoding"):
                    self.send_header(name, value)
            pieces = length is None and self.command != "HEAD" and answer.status not in (204, 304)
            if pieces:
                self.send_header("transfer-encoding", "chunked")
            self.end_headers()
            while piece := answer.read(1 << 16):
                self.wfile.write(b"%x\r\n%s\r\n" % (len(piece), piece) if pieces else piece)
            if pieces:
                self.wfile.write(b"0\r\n\r\n")
        except (OSError, http.client.HTTPException) as error:
            # Nothing sensible is left to say on this connection.
            self.uploads.event(failed=path, why=f"{type(error).__name__}: {error}")
            self.close_connection = True

    do_GET = do_PUT = do_HEAD = do_POST = do_DELETE = forward

    def finish(self):
        if self.there:
            self.there.close()
        try:
            super().finish()
        except OSError:
            pass

    def log_message(self, *_):
        pass


class Control(http.server.BaseHTTPRequestHandler):
    uploads, allowed = None, ()

    def answer(self, status, text):
        self.send_response(status)
        self.send_header("content-length", str(len(text) + 1))
        self.end_headers()
        self.wfile.write((text + "\n").encode())

    def do_GET(self):
        if self.client_address[0] not in self.allowed:
            return self.answer(403, "not from here")
        with self.uploads.changed:
            seen = {"how": self.uploads.how, "held": self.uploads.held, "total": self.uploads.total, "refused": self.uploads.refused,
                    "late": list(self.uploads.late), "answered": list(self.uploads.answered)}
        return self.answer(200, json.dumps(seen))

    def do_POST(self):
        path, _, query = self.path.partition("?")
        asked = dict(urllib.parse.parse_qsl(query))
        how, of = "pass" if path == "/pass" else asked.get("how"), asked.get("of", "segments")
        if self.client_address[0] not in self.allowed:
            return self.answer(403, "not from here")
        if path not in ("/pass", "/hold") or how not in (("pass",) if path == "/pass" else ("lost", "late", "refuse")) or of not in OF:
            return self.answer(400, "POST /hold?how=lost, late or refuse, with &of=actors or not, or /pass")
        self.uploads.rule(how, of)
        return self.answer(200, how)

    def log_message(self, *_):
        pass


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 256

    def handle_error(self, *_):
        pass  # a node that is killed leaves its connections broken


def servers(uploads, listen, asked, allowed):
    """The relay's server and its control's, bound and not yet serving."""
    return (Server(listen, type("Of", (Relay,), {"uploads": uploads})),
            Server(asked, type("Of", (Control,), {"uploads": uploads, "allowed": allowed})))


def place(text):
    ip, port = text.rsplit(":", 1)
    return ip, int(port)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--listen", type=place, required=True)
    parser.add_argument("--control", type=place, required=True)
    parser.add_argument("--allow", required=True)
    parser.add_argument("--events", required=True)
    args = parser.parse_args()
    relay, asked = servers(Uploads(os.environ, args.events), args.listen, args.control, set(args.allow.split(",")))
    threading.Thread(target=asked.serve_forever, daemon=True).start()
    print("ready", flush=True)
    relay.serve_forever()


if __name__ == "__main__":
    sys.exit(main())
