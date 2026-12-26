"""The behaviour script's routes (/sdk/...): what every SDK must answer
alike. crates/wasmkeep-server/tests/languages.rs holds the answers; the
guests of the other languages have the same routes."""

import random
import secrets
import time
import uuid

import wasmkeep
from wasmkeep import CallError, Response, SqlError, actors, alarms, env, http, kv, sockets, storage


def fill(conn):
    """Sends to a client that does not read, until a send fails: /sdk/why
    says why it did."""
    frame = bytes(65536)
    for _ in range(4096):
        sent = sockets.try_send(conn, frame)
        if sent != "ok":
            storage.exec("INSERT OR REPLACE INTO t VALUES ('why', ?)", sent)
            return


def kind(f, sql):
    try:
        f(sql)
        return "ran"
    except SqlError as e:
        return e.kind


def said(f, *args):
    """`ran`, or the error as `kind: message`."""
    try:
        f(*args)
        return "ran"
    except SqlError as e:
        return f"{e.kind}: {e.message}"


def count(sql):
    [row] = storage.query(sql)
    return row["n"]


def values(req, url):
    said = "déjà vu, plus long que vingt-trois octets"
    rows = storage.query(
        "SELECT ? AS a, ? AS b, ? AS c, ? AS d, ? AS e", None, -9007199254740993, 1.5, said, bytes([0, 255, 7])
    )
    r = rows[0]
    null = str(r["a"] is None).lower()
    return f"{len(rows)} {len(r)} {null} {r['b']} {r['c']} {r['d']} {len(r['e'])}:{r['e'][1]}"


def syntax(req, url):
    return kind(storage.exec, "NOT SQL")


def durable(req, url):
    n = storage.exec_durable("INSERT INTO t VALUES ('durable', ?)", 1)
    return f"{n} {'began' if kind(storage.exec_durable, 'BEGIN') == 'ran' else 'refused'}"


def tx(req, url):
    sql = "SELECT count(*) AS n FROM t WHERE k = 'tx'"
    storage.exec("BEGIN")
    storage.exec("INSERT INTO t VALUES ('tx', 1)")
    storage.exec("ROLLBACK")
    rolled_back = count(sql)
    storage.exec("BEGIN")
    storage.exec("INSERT INTO t VALUES ('tx', 1)")
    inside = kind(storage.exec_durable, "INSERT INTO t VALUES ('tx2', 1)")
    storage.exec_durable("COMMIT")
    return f"{rolled_back} {inside} {count(sql)}"


def keep(req, url):
    storage.exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')")
    return str(count("SELECT count(*) AS n FROM t WHERE v = 'kept'"))


def flush(req, url):
    """A flush after a write, one inside a transaction, then a write that no
    flush covers."""
    keep(req, url)
    flushed = said(storage.flush)
    storage.exec("BEGIN")
    inside = said(storage.flush)
    storage.exec("ROLLBACK")
    keep(req, url)
    return f"{flushed} | {inside}"


def delete_durable(req, url):
    """A durable delete inside a transaction, one outside, then a statement."""
    storage.exec("BEGIN")
    inside = said(storage.delete_self_durable)
    storage.exec("ROLLBACK")
    deleted = said(storage.delete_self_durable)
    return f"{inside} | {deleted} | {said(storage.query, 'SELECT 1')}"


def delete(req, url):
    storage.delete_self()
    return "deleted"


def who(req, url):
    a = actors.self_address()
    return f"{a.tenant}/{a.class_name}/{a.name}"


def many(req, url):
    kilobyte = bytes(1000)
    return str(sum(storage.query("SELECT length(?) AS n", kilobyte)[0]["n"] for _ in range(2000)))


def alarm(req, url):
    alarms.set(int(time.time() * 1000) + 50)
    return str(alarms.get() is not None).lower()


def fired(req, url):
    return str(count("SELECT count(*) AS n FROM t WHERE k = 'fired'"))


def fails(req, url):
    storage.exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)")


def many_calls(req, url):
    calls = [(a, {"path": "/sdk/twice"}) for a in ("counter/other", "nowhere/x", "counter/a")]
    return " ".join(r.kind if isinstance(r, CallError) else str(r.status) for r in actors.call_many(calls))


def ttl(req, url):
    store = kv.Client("kv", 1)
    store.put_with("at-once", "v", ttl_ms=0)
    store.put("kept", "v")
    found = [store.get("at-once"), store.get("kept")]
    return " ".join("none" if e is None else e.value.decode() for e in found)


def texts(req, url):
    store = kv.Client("kv", 1)
    store.put("taken", "v")
    said = []
    for fails_ in (
        lambda: store.compare_and_set("taken", None, "w"),
        lambda: store.get("k" * 1025),
        lambda: kv.Client("nowhere", 1).get("k"),
    ):
        try:
            fails_()
        except kv.KvError as e:
            said.append(str(e))
    return " | ".join(said)


def gone(req, url):
    return sockets.try_send(999999, "x")


def why(req, url):
    rows = storage.query("SELECT v FROM t WHERE k = 'why'")
    return rows[0]["v"] if rows else "nothing"


def called_by(req, url):
    who = wasmkeep.caller(req)
    a = who.address
    from_ = f"actor {a.tenant}/{a.class_name}/{a.name}" if a else who.kind
    return f"{from_} {wasmkeep.host(req)} {wasmkeep.scheme(req)}"


def called(req, url):
    """What another actor reads of this one, which gives itself out as the
    front."""
    return actors.call("counter/other", path="/sdk/caller", headers={"x-wasmkeep-caller": "default/_front/main"}).text()


def unavailable(req, url):
    try:
        return actors.call("nowhere/x").text()
    except CallError as e:
        return wasmkeep.unavailable(e)


def zero(req, url):
    try:
        r = http.fetch(url, timeout_ms=0, limit=0)
    except http.FetchError as e:
        return f"error: {e}"
    return f"{r.status}:{r.text()}"


def first(req, url):
    """The header x-twice of this request, of an actor's answer and of a
    server's: each has it twice."""
    found = [req.headers, actors.call("counter/other", path="/sdk/twice").headers, http.fetch(url).headers]
    return " ".join(h["x-twice"] for h in found)


def twice(req, url):
    return Response("ok", headers=[("x-twice", "one"), ("x-twice", "two")])


def typed(req, url):
    return Response("ok", headers={"content-type": "a/b"})


def bad_header(req, url):
    return Response("ok", headers={"x-good": "1", "bad name": "2", "x-bad": "a\nb", "x-after": "3"})


def echo(req, url):
    return Response(req.bytes(), 201, {"content-type": req.headers["content-type"], "x-method": req.method})


ROUTES = {
    "values": values,
    "syntax": syntax,
    "durable": durable,
    "tx": tx,
    "keep": keep,
    "delete": delete,
    "flush": flush,
    "delete-durable": delete_durable,
    "who": who,
    # What the language draws from, one a word: another instance draws others.
    "random": lambda req, url: f"{random.random()} {secrets.token_hex(8)} {uuid.uuid4()}",
    "env": lambda req, url: env.get("NOT_SET", "none"),
    "many": many,
    "alarm": alarm,
    "fired": fired,
    "fails": fails,
    "many-calls": many_calls,
    "ttl": ttl,
    "texts": texts,
    "gone": gone,
    "why": why,
    "caller": called_by,
    "called": called,
    "unavailable": unavailable,
    "zero": zero,
    "first": first,
    "twice": twice,
    "type": typed,
    "bad-header": bad_header,
    "echo": echo,
}


def serve(req, route, url):
    """Answers `route` (the path after /sdk/); `url` is the query's."""
    if route not in ROUTES:
        return Response("no such route\n", 404)
    return ROUTES[route](req, url)
