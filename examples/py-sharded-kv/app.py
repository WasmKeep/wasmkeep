"""A sharded key-value store, with its app in Python: an HTTP API over the
Python SDK's mapped `kv` client and `shard.Admin`, against the Rust shard
and directory classes of examples/sharded-kv (`kv`, `directory`). Deployed as
class `app`; each name is its own actor (`app/main`, `app/w0`, ...).

The map `users`, routed by the shape `setup(2)` builds, then by the map as
the shards say:

- `PUT /kv/<key>`: stores the body; answers the version.
- `GET /kv/<key>`: the value; 404 if absent.
- `DELETE /kv/<key>`: `1` if it was there, else `0`.
- `GET /kv?prefix=P`: the keys, one per line.

Administration (open here: put the app's own access check in front of it
before exposing it):

- `POST /admin/setup?n=N`: sets the map up with N shards; answers the
  entry count.
- `POST /admin/split?lo=L&at=A`, `POST /admin/merge?lo=L&keep=left|right`:
  start a change; answer its op.
- `POST /admin/move?lo=L&at=A`: moves a boundary (a split, then a merge).
- `POST /admin/cancel?op=N`: cancels that change, if it is in progress.
- `GET /admin/status`: `idle <shards>` or `busy <op>`, then `<shard> <rows>`
  per shard.
- `POST /admin/check?highest=H`: after a restore, the report's lines and what to do
  next, then `clean` (200) or `not clean` (409).
- `POST /admin/repair?highest=H`: with the map held, repairs it, then answers as
  check does. The next repair takes what is after `accept: ` as its body, and what
  is after `again: ` as `&again=`.
"""

from wasmkeep import Actor, Response, kv, shard

users = kv.MapClient("kv", "users", route=shard.Shape(2))
admin = shard.Admin("kv", "users")
# Checks and repairs the map after a restore: map-operator.wasm of a release.
operator = shard.Operator("kv", "users")


def param(query, name):
    for pair in query.split("&"):
        k, _, v = pair.partition("=")
        if k == name:
            return v
    return None


def number(value):
    """A non-negative integer parameter, or None."""
    return int(value) if value is not None and value.isascii() and value.isdigit() else None


def text(status, body):
    return Response(body, status)


def kv_route(method, key, body):
    if method == "PUT":
        return text(200, f"{users.put(key, body)}\n")
    if method == "GET":
        entry = users.get(key)
        return text(404, "no such key\n") if entry is None else Response(entry.value, 200)
    if method == "DELETE":
        return text(200, "1\n" if users.delete(key) else "0\n")
    return text(405, "use GET, PUT or DELETE\n")


def admin_route(op, query, body):
    lo, at = number(param(query, "lo")), number(param(query, "at"))
    if op == "setup":
        return text(200, f"{admin.setup(number(param(query, 'n')) or 0)}\n")
    if op in ("split", "move") and (lo is None or at is None):
        return text(400, "lo and at are integers\n")
    if op == "split":
        return text(200, f"{admin.split(lo, at)}\n")
    if op == "merge":
        keep = param(query, "keep")
        if lo is None or keep not in ("left", "right"):
            return text(400, "lo is an integer, keep left or right\n")
        return text(200, f"{admin.merge(lo, keep)}\n")
    if op == "move":
        admin.move_boundary(lo, at)
        return text(200, "ok\n")
    if op == "cancel":
        return text(200, f"{str(admin.cancel(number(param(query, 'op')) or 0)).lower()}\n")
    if op == "status":
        s = admin.status()
        head = f"busy {s.keeper.current.op}" if s.keeper.current else f"idle {len(s.shards)}"
        lines = [head] + [f"{x.shard} {'-' if x.rows is None else x.rows}" for x in s.shards]
        return text(200, "".join(f"{line}\n" for line in lines))
    if op in ("check", "repair"):
        highest = number(param(query, "highest"))
        if op == "repair" and highest is None:
            return text(400, "repair needs highest\n")
        try:
            accept, again = bytes.fromhex(body.decode().strip()), bytes.fromhex(param(query, "again") or "")
        except ValueError:
            return text(400, "not what a repair gave\n")
        found = operator.repair(highest, accept, again) if op == "repair" else operator.check(highest)
        # `newer`: rows that the map would leave behind. Export and compare them first.
        lines = [x.text for x in found.lines] + found.newer + found.advice
        if found.accept:
            lines.append(f"accept: {found.accept.hex()}")
        if found.again:
            lines += [found.waits, f"again: {found.again.hex()}"]
        lines.append("clean" if found.clean else "not clean")
        return text(200 if found.clean else 409, "".join(f"{line}\n" for line in lines))
    return text(404, "see the README for routes\n")


class App(Actor):
    def fetch(self, req):
        route, _, query = req.path.partition("?")
        try:
            if route.startswith("/kv/") and len(route) > 4:
                return kv_route(req.method, route[4:], req.bytes())
            if route == "/kv" and req.method == "GET":
                keys = users.list(param(query, "prefix") or "", limit=1000)
                return text(200, "".join(f"{k.decode(errors='replace')}\n" for k in keys))
            if route.startswith("/admin/"):
                return admin_route(route[len("/admin/") :], query, req.bytes())
        except kv.KvError as e:
            if e.kind == "conflict":
                return text(409, "conflict\n")
            if e.kind == "closed":
                return text(503, "closed\n")
            return text(502, f"{e}\n")
        except shard.ShardError as e:
            return text(502, f"{e}\n")
        return text(404, "see the README for routes\n")


WitWorld, IncomingHandler = App.exports()
