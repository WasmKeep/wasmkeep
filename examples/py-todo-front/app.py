"""The todo-front example's front in Python: the JSON API of
examples/todo-front/front, over the same `todos` actor class (built from
examples/todo-front/todos), which it reaches as an inside caller.

- `GET /api`: where the API is, built from `scheme()` and `host()`
- `GET /api/todos`, `POST /api/todos`, `DELETE /api/todos/<id>`: the
  signed-in user's list, with `Authorization: Bearer <token>`
- `GET /api/team`: for a signed-in user, how many items each user of
  `TOKENS` has, as JSON `{"alice": 2, "bob": 0}` (`null` for a list that did
  not answer), from every user's actor with one `actors.call_many`
- WebSocket `/api/live`, with the same header: handed to the signed-in user's
  `todos` actor (ADR 0027), which sends the list's size on every change. A
  browser cannot set that header on a WebSocket, and would need a short-lived
  ticket (never the token itself in a URL).

Sign-in is a token per user, from the front's secret `TOKENS`
(`alice:<token>,bob:<token>`, each token at least 32 characters). With
`TOKENS` unset, empty or malformed, nobody is signed in. Tokens are compared in
constant time, and the user name, which becomes the actor's name, is checked
before any call.
"""

import hmac
import json
import re
import sys

from wasmkeep import CallError, Front, Response, actors, env, hand_off, host, is_websocket, scheme, unavailable

# The class the front calls; deploy it `--access todos=internal`.
CLASS = "todos"
MIN_TOKEN = 32
MAX_BODY = 1000


def tokens():
    """Who can sign in, and with what, as `TOKENS` says it."""
    for entry in re.split("[,\n]", env.get("TOKENS") or ""):
        user, _, token = (part.strip() for part in entry.partition(":"))
        if re.fullmatch("[a-z0-9-]{1,32}", user) and len(token) >= MIN_TOKEN:
            yield user, token


def signed_in(req):
    """The user whose token the request carries, or None. Every entry is
    compared, whatever matches."""
    auth = req.fields.get("authorization") or ""
    if not auth.startswith("Bearer "):
        return None
    token = auth[len("Bearer ") :].strip().encode()
    found = None
    for user, expected in tokens():
        if hmac.compare_digest(expected.encode(), token):
            found = user
    return found


def team():
    """How many items each user has: every list at once, one round trip."""
    # Each user once, in order, at most the 16 that one `call_many` takes.
    names = list(dict.fromkeys(user for user, _ in tokens()))[:16]
    counts = {}
    for name, r in zip(names, actors.call_many([(f"{CLASS}/{name}", {"path": "/count"}) for name in names])):
        if isinstance(r, CallError):
            print(f"count of {CLASS}/{name}: {r}", file=sys.stderr)
        answered = not isinstance(r, CallError) and r.status == 200
        counts[name] = int(r.text()) if answered else None
    return Response(json.dumps(counts, separators=(",", ":")) + "\n", headers={"content-type": "application/json"})


class Todo(Front):
    def fetch(self, req):
        path = req.path.split("?")[0]
        if (req.method, path) == ("GET", "/"):
            return "todo-front in Python: the API is at /api\n"
        if (req.method, path) == ("GET", "/api"):
            # The client chooses Host: JSON escapes it like any input.
            return {"todos": f"{scheme(req)}://{host(req) or 'localhost'}/api/todos"}
        live = (req.method, path) == ("GET", "/api/live")
        if live and not is_websocket(req):
            return Response("websocket upgrade required\n", 426)
        if not live and path not in ("/api/team", "/api/todos") and not path.startswith("/api/todos/"):
            return Response("not found\n", 404)
        user = signed_in(req)
        if user is None:
            headers = {"www-authenticate": "Bearer"}
            return Response("sign in with Authorization: Bearer <token>\n", 401, headers)
        if live:
            # The user's own list; the actor sees only `/live`.
            return hand_off(CLASS, user, "/live")
        if (req.method, path) == ("GET", "/api/team"):
            return team()
        return self.todos(req, user, path[len("/api/todos") :])

    def todos(self, req, user, rest):
        body = b""
        if (req.method, rest) == ("POST", ""):
            # At most MAX_BODY + 1 bytes are read, declared length or chunked.
            body = req.bytes(MAX_BODY)
            if body is None:
                return Response("at most 1000 bytes\n", 413)
        elif (req.method, rest) != ("GET", "") and not (
            req.method == "DELETE" and re.fullmatch("/[0-9]{1,19}", rest)
        ):
            return Response("not found\n", 404)
        headers = {"content-type": "text/plain; charset=utf-8"}
        try:
            r = actors.call(f"{CLASS}/{user}", method=req.method, path=rest or "/", headers=headers, body=body)
        except CallError as e:
            print(f"call to {CLASS}/{user}: {e}", file=sys.stderr)
            return unavailable(e)
        kind = r.fields.get("content-type")
        return Response(r.body, r.status, {"content-type": kind} if kind else {})


IncomingHandler = Todo.exports()
