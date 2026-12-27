"""A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the Python
SDK's `http.fetch` behind the same route as the Rust test-actor's.

GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout and a
4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0. It answers
`STATUS:BODY`, or `error: ...`.

GET /fetch-all?u=I&u=... (each I percent-encoded `N URL`) sends those
requests, GETs or POSTs of N bytes, with `http.fetch_all`, and answers one
line each, as /fetch words it; with seq=1, one `http.fetch` after the other
instead.

/sdk/... is the behaviour script of every SDK (script.py).
"""

from urllib.parse import parse_qs

import dbs
import files
import mysqls
import buckets
import natss
import pgs
import rediss
import rooms
import script
from wasmkeep import http_stream as streams
from wasmkeep import Actor, Response, http, storage

TIMEOUT_MS = 5000
LIMIT = 4096


def request(url, send):
    if send > 0:
        return http.FetchRequest(url, method="POST", body=b"x" * send, timeout_ms=TIMEOUT_MS, limit=LIMIT)
    return http.FetchRequest(url, timeout_ms=TIMEOUT_MS, limit=LIMIT)


def fetch_one(r):
    """`r` through `http.fetch`, as a result."""
    try:
        got = http.fetch(r.url, method=r.method, body=r.body, timeout_ms=r.timeout_ms, limit=r.limit)
    except http.FetchError as e:
        return http.FetchResult(error=e)
    return http.FetchResult(response=got)


def line(result):
    if not result.ok:
        return f"error: {result.error}"
    return f"{result.response.status}:{result.response.body.decode(errors='replace')}"


class Fetch(Actor):
    def init(self):
        storage.exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)")

    def alarm(self):
        storage.exec("INSERT OR REPLACE INTO t VALUES ('fired', 1)")

    def websocket_message(self, conn, data):
        script.fill(conn)

    def fetch(self, req):
        path, _, query = req.path.partition("?")
        if path.startswith("/sdk/"):
            return script.serve(req, path[len("/sdk/") :], query.removeprefix("url="))
        if path.startswith("/db/"):
            return dbs.answer(req.method, path[len("/db/") :], req.text())
        for route, connector in (("/pg/", pgs), ("/mysql/", mysqls), ("/redis/", rediss), ("/nats/", natss), ("/s3/", buckets), ("/room/", rooms)):
            if path.startswith(route):
                return connector.answer(path[len(route) :], query)
        filed = files.serve(req, path, query)
        if filed is not None:
            return filed
        q = parse_qs(query)
        if path == "/stream":
            url = q["url"][0]
            try:
                with streams.open(url, timeout_ms=350, limit=4096) as r:
                    if url.endswith("/events"):
                        return f"{r.status}:{r.headers.get('x-test')}:" + "".join(
                            f"{e.event}|{e.data}|{e.id}|{e.retry};" for e in r.events()
                        )
                    return str(sum(len(b) for b in iter(r.read, None)))
            except streams.StreamError as e:
                return f"{e.kind} {e.sent} {e.bytes_read}"
        if req.method == "GET" and path == "/fetch":
            result = fetch_one(request(q.get("url", [""])[0], int(q.get("send", ["0"])[0])))
            if "outcome" in q:
                if result.error:
                    return f"{result.error.kind} {result.error.sent}"
                return "cut" if result.response.truncated else "whole"
            return line(result)
        if req.method == "GET" and path == "/fetch-all":
            batch = []
            for item in q.get("u", []):
                n, _, url = item.partition(" ")
                batch.append(request(url, int(n)))
            if q.get("seq"):
                results = [fetch_one(r) for r in batch]
            else:
                results = http.fetch_all(batch)
            # An empty batch is a 200 with an empty body (None would be a 204).
            return "".join(line(r) + "\n" for r in results)
        return Response("GET /fetch?url=...\n", 404)


WitWorld, IncomingHandler = Fetch.exports()
