"""The app's front: every request outside `/actor/` comes here. It holds no state;
it calls class `counter`, which it reaches as an inside caller, so the class stays
`internal` (no client reaches it directly).

- `GET /`: a page with the count of actor `counter/main`, and a button
- `POST /`: adds one to `counter/main`, then back to the page
- `GET /api/counter/<name>`, `POST /api/counter/<name>`: any counter, by name
  (1 to 32 of `a-z`, `0-9`, `-`)

Anyone may count: there is no sign-in. examples/py-todo-front in the WasmKeep
repository has one, with a token per user from a secret.
"""

import re
import sys

from wasmkeep import CallError, Front, Response, actors, unavailable

PAGE = """<!doctype html>
<meta charset="utf-8">
<title>{{app}}</title>
<h1>{{app}}</h1>
<p>Count: <strong>COUNT</strong></p>
<form method="post" action="/"><button>Add one</button></form>
"""
HEADERS = {
    "content-type": "text/html; charset=utf-8",
    "x-content-type-options": "nosniff",
    "content-security-policy": "default-src 'none'; form-action 'self'; frame-ancestors 'none'",
}


def count(name, method):
    """Calls actor `counter/<name>`: its value, or the answer to give instead."""
    try:
        r = actors.call(f"counter/{name}", method=method, path="/")
    except CallError as e:
        print(f"counter/{name}: {e}", file=sys.stderr)
        return unavailable(e)
    if r.status == 200:
        return r.text()
    print(f"counter/{name}: status {r.status}", file=sys.stderr)
    return Response("the counter did not answer\n", 502)


class App(Front):
    def fetch(self, req):
        path = req.path.split("?")[0]
        if req.method not in ("GET", "POST"):
            return Response("use GET or POST\n", 405)
        if path == "/":
            value = count("main", req.method)
            if isinstance(value, Response):
                return value
            if req.method == "POST":
                return Response("", 303, {"location": "/"})
            # The actor's answer, digits only, but take nothing else anyway.
            return Response(PAGE.replace("COUNT", re.sub("[^0-9]", "", value)), 200, HEADERS)
        name = path.removeprefix("/api/counter/")
        # Checked before any call: a name taken from a request would create one
        # actor, and one database, per guess.
        if name != path and re.fullmatch("[a-z0-9-]{1,32}", name):
            return count(name, req.method)
        return Response("not found\n", 404)


# What the component exports: keep it at module level.
IncomingHandler = App.exports()
