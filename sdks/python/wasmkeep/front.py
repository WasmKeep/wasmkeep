"""Writing a front (ADR 0023): the app's stateless component, which gets every
request outside `/actor/` and `/_wasmkeep/`, and calls the app's actors as an
inside caller, so that their classes can be `internal`.

```python
from wasmkeep import CallError, Front, actors, unavailable

class App(Front):
    def fetch(self, req):
        try:
            return actors.call("todos/alice", path="/").text()
        except CallError as e:
            return unavailable(e)

IncomingHandler = App.exports()
```

Build it for the front's world:

    python -m wasmkeep build app --world front -o front.wasm

Each request gets a new instance: a front has no storage, alarms or
WebSockets of its own. It hands a client's WebSocket to an actor:

```python
if req.path.startswith("/rooms/") and is_websocket(req):
    # Check the client's token first: the room trusts the path.
    return hand_off("room", name, "/ws?user=alice")
```
"""

import sys as _sys
from typing import Any, Sequence

from . import Request, Response, _exports, _respond
from ._request import encode_name

_UPGRADE = "x-wasmkeep-upgrade"


class Front:
    """Subclass it, and write `fetch`."""

    def fetch(self, req: Request) -> Any:
        """Handles an HTTP request. Return a str or bytes (status 200), a
        dict or list (JSON), or a `Response`. An error that it raises is a
        500 which says nothing of it, and is in the log."""
        return Response("not found\n", 404)

    @classmethod
    def exports(cls) -> type:
        """The component's export for this front:
        `IncomingHandler = MyFront.exports()` at module level."""

        class IncomingHandler(_exports.IncomingHandler):
            def handle(self, request, response_out) -> None:
                try:
                    try:
                        response = cls().fetch(Request(request))
                    except Exception as e:  # noqa: BLE001 - becomes a 500
                        print(f"{type(e).__name__}: {e}", file=_sys.stderr)
                        # The node's own words, as for a front that stopped.
                        response = Response("internal server error\n", 500)
                    _respond(response_out, response)
                finally:
                    request.__exit__(None, None, None)

        return IncomingHandler


def is_websocket(req: Request) -> bool:
    """Whether `req`, received by the front, is a client's WebSocket upgrade,
    which the front may `hand_off` to an actor (ADR 0027). The node says so; a
    client cannot send that header."""
    return req.fields.get(_UPGRADE) == "websocket"


def is_channel(req: Request) -> bool:
    """Whether `req`, received by the front, is a channel's `sub` (ADR 0050): a
    request that the node made for one channel of a channel socket, which the
    front decides on its own and may `hand_off` to an actor. `is_websocket` is
    False for it: hand a `sub` off only where you mean to."""
    return req.fields.get(_UPGRADE) == "channel"


def is_channel_handshake(req: Request) -> bool:
    """Whether `req` is a client's handshake for a channel socket (ADR 0050),
    which the front may accept with `accept_channels`."""
    return req.fields.get(_UPGRADE) == "channels"


def accept_channels(req: Request, paths: Sequence[str], keep: Sequence[str] = ()) -> Response:
    """The answer that accepts a channel socket (ADR 0050): its `sub`s may name
    `paths` (one to eight: exact, or a prefix ending in `/*`), and each `sub`
    shows the front again the handshake's headers named in `keep` (at most
    eight). Accepting authorizes no actor: each `sub` comes to the front, which
    decides it. Check the session and the `Origin` here, as for any socket that
    a browser opens with cookies; a kept cookie must be checked again at each
    `sub`. A request that is no channel handshake is refused (400); a list that
    is too long, or no path, raises ValueError."""
    if not is_channel_handshake(req):
        return Response("not a channel handshake\n", 400)
    if not 1 <= len(paths) <= 8 or len(keep) > 8:
        raise ValueError("one to eight paths and at most eight kept headers")
    headers = [("x-wasmkeep-channels", "v1")]
    headers += [("x-wasmkeep-channels-path", path) for path in paths]
    if keep:
        headers.append(("x-wasmkeep-channels-keep", ", ".join(keep)))
    return Response(b"", 200, headers)


def hand_off(class_name: str, name: str, path: str) -> Response:
    """The answer that hands the client's WebSocket to actor `class_name/name`
    (ADR 0027): the node opens the socket on that actor of the app as an inside
    caller, so the class can be `internal`, and its `websocket_open` gets `path`
    (starting with `/`, query included). Return it only when `is_websocket(req)`:
    to any other request the node passes it on as a plain 426. Check what you must
    (a token, the name) first: the actor trusts the path when its class is
    `internal`. If the actor refuses, the client gets a 403 with the actor's
    error."""
    return Response(
        "websocket upgrade required\n",
        426,
        [
            ("content-type", "text/plain; charset=utf-8"),
            ("x-wasmkeep-handoff-class", class_name),
            ("x-wasmkeep-handoff-name", encode_name(name)),
            ("x-wasmkeep-handoff-path", path),
        ],
    )
