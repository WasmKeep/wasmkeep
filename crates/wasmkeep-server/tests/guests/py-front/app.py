"""A front written with the Python SDK, for the script that every SDK's front must
answer alike: crates/wasmkeep-server/tests/front_langs.rs says what each route is
asked, and holds the answers. Rust has the same routes (../sdk-front)."""

import random
from urllib.parse import unquote

from wasmkeep import (
    CallError,
    Front,
    Response,
    accept_channels,
    actors,
    caller,
    db,
    directory,
    env,
    hand_off,
    host,
    http,
    is_channel,
    is_websocket,
    kv,
    queue,
    room,
    scheme,
    shard,
    unavailable,
    workflow,
)


def param(query, name, default=""):
    return next((p[len(name) + 1 :] for p in query.split("&") if p.startswith(name + "=")), default)


def said(r):
    return r.kind if isinstance(r, CallError) else f"{r.status}:{r.text().rstrip()}"


def call(to, path):
    try:
        return actors.call(to, path=path)
    except CallError as e:
        return e


def failure(f):
    try:
        return f"ran: {f()}"
    except Exception as e:
        return str(e)


def stores():
    """A key-value store: a version, what was put, a condition that does not hold, the keys."""
    store = kv.Client("kv", 2)
    version = store.put("a", "one")
    got = store.get("a")
    stale = failure(lambda: store.compare_and_set("a", version + 7, "two"))
    return f"{version} {got.value.decode()} | {stale} | {len(store.list('', None, 10))}"


def database():
    """A database whose schema the client brings: an integer that a float does not hold, a
    blob, and a statement that fails."""
    main = db.Client("db/main", migrations=["CREATE TABLE front (n INTEGER UNIQUE, r REAL, b BLOB)"])
    add = "INSERT INTO front VALUES (?, ?, ?)"
    n = main.exec(add, [9007199254740993, 0.5, b"ab"])
    again = failure(lambda: main.exec(add, [9007199254740993, 0.5, None]))
    [row] = main.query("SELECT CAST(n AS TEXT), r * 2, length(b) FROM front").rows
    return f"{n} {row[0]} {row[1]:g} {row[2]} | {again}"


def no_map():
    """What a map's directory and its keeper say of a map that is not there."""
    d = failure(lambda: directory.Client("directory/none").entries())
    return f"{d} | {failure(lambda: shard.Admin('kv', 'none').summary())}"


def queues():
    inbox = queue.Client("queue/inbox")
    id = inbox.send("hello")
    [message] = inbox.lease(10, 5000)
    acks = [str(inbox.ack(message)).lower() for _ in range(2)]
    return f"{id} {message.body.decode()} {' '.join(acks)}"


def workflows():
    orders = workflow.Client("orders")
    none = failure(lambda: orders.status("nobody"))
    started = orders.start("o-1", "item=tea")
    finished = str(started.state not in ("running", "waiting")).lower()
    return f"{none} | {finished} | {orders.cancel('o-1').state}"


def fetched(url):
    try:
        r = http.fetch(url, timeout_ms=0, limit=0)
        return f"{r.status}:{r.text()} {r.fields.get('x-twice')}"
    except http.FetchError as e:
        return str(e)


def join(query):
    e, n, name = param(query, "e"), param(query, "n"), param(query, "room", "r")
    after = room.Position(int(e), int(n)) if e and n else None
    directory = param(query, "directory", f"directory/bg:{name}")
    try:
        return room.Client(f"room/{name}").join(directory, param(query, "c"), after)
    except (room.CallFailed, room.RoomError) as error:
        return Response(str(error), 503)


def who(of, req):
    """Who asks for a room of a page: `?name=`."""
    name = param(req.path.partition("?")[2], "name", None)
    if name == "fails":
        raise RuntimeError("sdk-test-secret")
    if name == "nothing":
        return None
    if name is None:
        return 401
    return {"name": name, "write": name == "ann"} if of == "new" and name in ("reader", "ann") else 403


def line(text, name, of):
    return None if text == "no" else f"{name}@{of}: {text}"


class Script(Front):
    def fetch(self, req):
        path, _, query = req.path.partition("?")
        page = room.serve(req, "/rooms/", who, message=line, origins=["https://app.example"])
        if page is not None:
            return page
        if path.startswith("/ws/"):
            if not is_websocket(req):
                return Response("no websocket", 404)
            name = unquote(path[len("/ws/") :])
            return hand_off(param(query, "class", "r"), name, param(query, "to", "/ws?from=front"))
        if path.startswith("/sub/"):
            if not is_channel(req):
                return Response("no channel", 404)
            if req.fields.get("cookie") != "session=1":
                return Response("who are you", 401)
            return hand_off("r", path[len("/sub/") :], "/ws?from=channel")
        if path == "/who":
            return f"{caller(req).kind} {host(req)} {scheme(req)}"
        if path == "/self":
            a = actors.self_address()
            return f"{a.tenant}/{a.class_name}/{a.name}"
        if path == "/random":
            return str(random.random())
        if path == "/env":
            return " ".join(env.get(name, "none") for name in ("GREETING", "NOT_SET"))
        if path == "/call":
            return said(call(unquote(param(query, "to")), param(query, "path", "/")))
        if path == "/calls":
            asked = [(a, {"path": "/opened"}) for a in ("t/one", "nowhere/x", "_front/main", "t/two")]
            return " | ".join(map(said, actors.call_many(asked)))
        if path == "/unavailable":
            r = call("nowhere/x", "/")
            return unavailable(r) if isinstance(r, CallError) else "ran"
        if path == "/fetch":
            return fetched(param(query, "url"))
        if path == "/kv":
            return stores()
        if path == "/kv-map":
            return failure(lambda: kv.MapClient("kv", "nowhere").get("a"))
        if path == "/db":
            return database()
        if path == "/no-map":
            return no_map()
        if path == "/queue":
            return queues()
        if path == "/workflow":
            return workflows()
        if path == "/twice":
            return req.fields.get("x-twice") or "none"
        if path == "/headers":
            headers = {"content-type": "a/b", "x-good": "1", "bad name": "2", "x-after": "3"}
            return Response("ok", 200, headers)
        if path == "/echo":
            return Response(req.bytes(), 201, {"content-type": req.fields.get("content-type") or ""})
        if path == "/fails":
            raise RuntimeError("sdk-test-secret")
        # Without a look at what the request is: the node says no.
        if path == "/hand-off-anything":
            return hand_off("r", "x", "/ws")
        if path == "/channels":
            return accept_channels(req, ["/sub/*", "/rooms/*"], ["cookie"])
        if path == "/disconnect":
            try:
                done = room.disconnect("new", param(query, "name"))
                return f"{done.closed},{done.moved}"
            except (room.CallFailed, room.RoomError) as e:
                return str(e)
        if path == "/join":
            return join(query)
        return Response("not found", 404)


IncomingHandler = Script.exports()
