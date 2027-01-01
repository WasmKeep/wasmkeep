"""The WasmKeep Python SDK: write actors as plain Python classes.

```python
from wasmkeep import Actor, storage

class Hits(Actor):
    def init(self):
        storage.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)")

    def fetch(self, req):
        storage.exec("INSERT INTO hits (at) VALUES (unixepoch())")
        [row] = storage.query("SELECT count(*) AS n FROM hits")
        return {"hits": row["n"], "path": req.path}

WitWorld, IncomingHandler = Hits.exports()
```

Build `app.py` into a component (componentize-py, with the WIT world this
package carries):

    python -m wasmkeep build app -o actor.wasm

Every hook runs one event at a time per actor: no locks needed. One
instance of the class handles events until the actor hibernates; keep state
that must survive in `storage`, not on `self`.
"""

import json as _json
import sys as _sys
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from ._request import ActorAddress, Caller, caller, host, scheme
from .headers import Headers, HeadersInit, first_values, pairs_of, response_pairs

# componentize-py generates these two modules into the component: they exist
# there and nowhere else. Under plain CPython (`python -m wasmkeep build`, an
# editor, a test runner) the package still imports, and whatever needs the
# host says so when it is used.
try:
    from componentize_py_types import Err, Ok
    from wit_world import exports as _exports
    from wit_world.imports import actors as _actors
    from wit_world.imports import calls as _calls
    from wit_world.imports import env as _env
    from wit_world.imports.streams import StreamError_Closed
    from wit_world.imports.wasi_http_types import (
        Fields,
        IncomingBody,
        Method_Other,
        OutgoingBody,
        OutgoingResponse,
        ResponseOutparam,
    )

    try:
        from wit_world.imports import alarms as _alarms
        from wit_world.imports import storage as _storage
        from wit_world.imports import websockets as _ws
        from wit_world.imports.wasmkeep_actor_types import (
            Value_Blob,
            Value_Integer,
            Value_Null,
            Value_Real,
            Value_Text,
        )
    except ImportError:  # The front's world has none of them.

        class _NotInAFront:
            def __call__(self, *args, **kwargs):
                raise RuntimeError(
                    "a front has no storage, alarms or WebSockets of its own, since each request gets a new one: "
                    "keep state in an actor, and call it"
                )

            def __getattr__(self, name):
                if name.startswith("__"):
                    raise AttributeError(name)
                self()

        _alarms = _storage = _ws = _NotInAFront()
        Value_Blob = Value_Integer = Value_Null = Value_Real = Value_Text = _NotInAFront()
except ModuleNotFoundError as _missing:
    if _missing.name not in ("componentize_py_types", "wit_world"):
        raise

    class _Outside:
        def __call__(self, *args, **kwargs):
            raise RuntimeError(
                "wasmkeep: the host's functions exist only inside a component; "
                "build one with `python -m wasmkeep build` and serve it with wasmkeep"
            )

        def __getattr__(self, name):
            if name.startswith("__"):
                raise AttributeError(name)
            self()

    class Err(Exception):  # type: ignore[no-redef]
        """Never raised out here: only the host fails a call."""

    Ok = _exports = _actors = _alarms = _calls = _env = _storage = _ws = _Outside()
    StreamError_Closed = Fields = IncomingBody = Method_Other = OutgoingBody = _Outside()
    OutgoingResponse = ResponseOutparam = _Outside()
    Value_Blob = Value_Integer = Value_Null = Value_Real = Value_Text = _Outside()

__all__ = [
    "Actor",
    "ActorAddress",
    "CallError",
    "CallResponse",
    "Caller",
    "Front",
    "Headers",
    "Request",
    "Response",
    "SqlError",
    "accept_channels",
    "actors",
    "aggregate",
    "alarms",
    "caller",
    "db",
    "directory",
    "env",
    "hand_off",
    "host",
    "http",
    "is_channel",
    "is_channel_handshake",
    "is_websocket",
    "json",
    "kv",
    "queue",
    "scheme",
    "shard",
    "sockets",
    "steps",
    "storage",
    "unavailable",
    "workflow",
]

# The package's version, as in pyproject.toml (test/test_package.py checks it).
__version__ = "0.31.1"
# The version of the `wasmkeep:actor` WIT package in wasmkeep/wit: the
# interface the SDK is written against, which changes less often.
WIT_VERSION = "0.2.0"

SqlValue = Union[None, int, float, str, bytes, bool]

# ---------------------------------------------------------------- storage


class SqlError(Exception):
    """A failed SQL statement. `kind` is one of: syntax, constraint, bind,
    multiple-statements, quota-exceeded, not-allowed, internal."""

    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind
        self.message = message


def _to_value(v: SqlValue):
    if v is None:
        return Value_Null()
    if isinstance(v, bool):
        return Value_Integer(1 if v else 0)
    if isinstance(v, int):
        return Value_Integer(v)
    if isinstance(v, float):
        return Value_Real(v)
    if isinstance(v, str):
        return Value_Text(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return Value_Blob(bytes(v))
    raise TypeError(f"cannot bind {type(v).__name__} to SQL")


def _from_value(v) -> SqlValue:
    return None if isinstance(v, Value_Null) else v.value


def _sql(f, *args):
    try:
        return f(*args)
    except Err as e:
        err = e.value
        raise SqlError(err.kind.name.lower().replace("_", "-"), err.message) from None


class _Storage:
    """The actor's private SQLite database."""

    def exec(self, sql: str, *params: SqlValue) -> int:
        """Runs a statement that returns no rows; returns the rows changed."""
        return _sql(_storage.exec, sql, [_to_value(p) for p in params])

    def exec_durable(self, sql: str, *params: SqlValue) -> int:
        """Like `exec`, but returns only once the write is durable
        (replicated to the cluster's bucket, or fsynced on a single node).
        Inside a transaction it takes only `COMMIT` (or `END`), which makes
        the whole transaction durable.
        In a class with gated writes it returns once the write is committed on
        this node: the host holds back what leaves the actor until the bucket
        has the write, and flush is the call that waits for the bucket."""
        return _sql(_storage.exec_durable, sql, [_to_value(p) for p in params])

    def query(self, sql: str, *params: SqlValue) -> List[Dict[str, SqlValue]]:
        """Runs a statement and returns its rows as dicts."""
        rows = _sql(_storage.query, sql, [_to_value(p) for p in params])
        return [
            {c: _from_value(v) for c, v in zip(rows.columns, values)}
            for values in rows.values
        ]

    def delete_self(self) -> None:
        """Deletes this actor once the current event ends."""
        _storage.delete_self()

    def delete_self_durable(self) -> None:
        """Deletes this actor now, and returns only once the delete is
        durable (recorded in the cluster's bucket, or the files removed and
        fsynced on a single node). Later storage calls in the same event
        raise `not-allowed`. Raises a `SqlError`: `not-allowed` inside a
        transaction (nothing changed), `internal` when the delete is not
        known to be durable (it may still land; calling it again is safe)."""
        _sql(_storage.delete_self_durable)

    def flush(self) -> None:
        """Returns once every write this actor committed before the call is
        durable (in the cluster's bucket, or fsynced on a single node),
        without running a statement. Raises a `SqlError`: `not-allowed`
        inside a transaction (use `exec_durable("COMMIT")`), `internal` when
        those writes are not known to be durable: fail the request. A message
        starting `not durable: still uploading` means that they stay
        committed here and usually become durable soon after."""
        _sql(_storage.flush)


storage = _Storage()

# ----------------------------------------------------------------- alarms


class _Alarms:
    """The actor's single alarm. It fires `alarm()` at least once, also after
    a crash or a move to another node."""

    def set(self, at_ms: int) -> None:
        """Sets (replaces) the alarm: a time in ms since the Unix epoch."""
        _alarms.set_alarm(int(at_ms))

    def get(self) -> Optional[int]:
        """The pending alarm (ms since the Unix epoch), if any."""
        return _alarms.get_alarm()

    def clear(self) -> None:
        """Cancels the alarm."""
        _alarms.clear_alarm()


alarms = _Alarms()

# ----------------------------------------------------------- actor calls


class CallError(Exception):
    """A call that did not get an answer. `kind`: invalid-address,
    reentrant, too-large, timeout, failed."""

    def __init__(self, kind: str, message: str, detail: str = ""):
        super().__init__(message)
        self.kind = kind
        # The host's text for invalid-address and failed ("" otherwise).
        self.detail = detail


class CallResponse:
    """Another actor's answer."""

    def __init__(self, status: int, headers: Dict[str, str], body: bytes, header_list: Optional[List[Tuple[str, str]]] = None):
        self.status = status
        # By name as sent; of a repeated header, the first value. Deprecated:
        # use `fields`, which finds a name in any case and has every value.
        self.headers = headers
        # Every header in the order received, repeats included.
        self.header_list: List[Tuple[str, str]] = list(header_list) if header_list is not None else list(headers.items())
        # The same, with `get`, `get_all` (every Set-Cookie), without case.
        self.fields = Headers(self.header_list)
        self.body = body

    def text(self) -> str:
        return self.body.decode()

    def json(self) -> Any:
        return _json.loads(self.body)


def _kebab(name: str) -> str:
    # "CallError_TooLarge" -> "too-large"
    tag = name.split("_", 1)[1]
    return "".join("-" + c.lower() if c.isupper() else c for c in tag).lstrip("-")


def _call_request(
    method: str = "GET", path: str = "/", headers: Optional[HeadersInit] = None, body: Union[str, bytes] = b""
):
    return _actors.Request(method, path, pairs_of(headers), body.encode() if isinstance(body, str) else body)


def _call_response(r) -> CallResponse:
    return CallResponse(r.status, first_values(r.headers), bytes(r.body), list(r.headers))


def _call_error(e) -> CallError:
    kind = _kebab(type(e).__name__)
    detail = getattr(e, "value", None) or ""
    return CallError(kind, detail or kind, detail)


class _Actors:
    def self_address(self) -> ActorAddress:
        """This actor's own address (requests arrive with
        `/actor/<class>/<name>` removed, so this is how an actor learns who
        it is)."""
        a = _actors.self_address()
        return ActorAddress(a.tenant, a.class_, a.name)

    def call(
        self,
        address: str,
        method: str = "GET",
        path: str = "/",
        headers: Optional[HeadersInit] = None,
        body: Union[str, bytes] = b"",
    ) -> CallResponse:
        """Calls actor `class/name` (same tenant) and waits for its
        response. Other events to this actor wait meanwhile. `headers` is a
        dict (a list value sends one header per value), a list of pairs or a
        `Headers`; repeats and order are sent as given."""
        try:
            r = _actors.call(address, _call_request(method, path, headers, body))
        except Err as e:
            raise _call_error(e.value) from None
        return _call_response(r)

    def call_many(self, calls: Sequence[Tuple[str, Mapping[str, Any]]]) -> List[Union[CallResponse, CallError]]:
        """Calls several actors at once: every call starts together, and this
        returns once all have answered or the event's deadline for calls
        passed, one entry per call in order: its response, or the `CallError`
        it failed with (returned, not raised). Each call is an address and the
        other arguments of `call`:

            cart, profile = actors.call_many([
                ("cart/alice", {"path": "/"}),
                ("profile/alice", {}),
            ])

        At most 16 calls: of a longer batch none starts, and every entry is an
        error. The bodies together, and the answers together, hold at most
        16 MB; no order between the calls is promised."""
        results = _calls.call_many([(address, _call_request(**request)) for address, request in calls])
        return [_call_response(r.value) if isinstance(r, Ok) else _call_error(r.value) for r in results]


actors = _Actors()

# ---------------------------------------------------------------- env


class _Env:
    """Configuration and secrets the operator gives this class
    (``wasmkeep serve --env CLASS=FILE``)."""

    def get(self, name: str, default: Optional[str] = None) -> Optional[str]:
        """The value of `name`, or `default` if it is not set."""
        value = _env.get(name)
        return default if value is None else value


env = _Env()

# ------------------------------------------------------------- websockets


class _Sockets:
    def try_send(self, conn: int, data: Union[str, bytes]) -> str:
        """Sends a text or binary message: "ok", or why it was not queued,
        "gone" (closed, or another actor's) or "backpressure" (the client is
        not reading fast enough, and this message was dropped)."""
        msg = _ws.Message_Text(data) if isinstance(data, str) else _ws.Message_Binary(bytes(data))
        try:
            _ws.send(conn, msg)
            return "ok"
        except Err as e:
            return "backpressure" if isinstance(e.value, _ws.SendError_Backpressure) else "gone"

    def send(self, conn: int, data: Union[str, bytes]) -> bool:
        """Sends a text or binary message. Returns False if the connection
        is gone or its buffer is full (`try_send` says which)."""
        return self.try_send(conn, data) == "ok"

    def broadcast(self, data: Union[str, bytes], except_conn: Optional[int] = None) -> None:
        """Sends to every open connection of this actor, except `except_conn`."""
        for conn in _ws.connections():
            if conn != except_conn:
                self.send(conn, data)

    def close(self, conn: int, code: int = 1000, reason: str = "") -> None:
        """Closes a connection."""
        _ws.close(conn, code, reason)

    def connections(self) -> List[int]:
        """This actor's open connections."""
        return list(_ws.connections())


sockets = _Sockets()

# ------------------------------------------------------------------- HTTP


class Request:
    """An incoming request. `path` includes the query, relative to the
    actor (`/actor/<class>/<name>` removed)."""

    def __init__(self, incoming):
        self._incoming = incoming
        self._body: Optional[bytes] = None
        # Set when a read stopped past this limit: the body is longer.
        self._longer_than: Optional[int] = None
        method = incoming.method()
        self.method: str = (
            method.value if isinstance(method, Method_Other) else type(method).__name__.split("_", 1)[1].upper()
        )
        self.path: str = incoming.path_with_query() or "/"
        # The client's `Host` (see `host`); None without one.
        self.authority: Optional[str] = incoming.authority()
        # Every header in the order received, repeats included.
        fields = incoming.headers()
        try:
            self.header_list: List[Tuple[str, str]] = [
                (k, v.decode(errors="replace")) for k, v in fields.entries()
            ]
        finally:
            fields.__exit__(None, None, None)
        # By name; of a repeated header, the first value. Deprecated: use
        # `fields`, which finds a name in any case and has every value.
        self.headers: Dict[str, str] = first_values(self.header_list)
        # The same list, with `get`, `get_all` (every Set-Cookie), without case.
        self.fields = Headers(self.header_list)

    def bytes(self, limit: Optional[int] = None) -> Optional[bytes]:
        """The body, read on first use. With `limit`, None when it is longer
        than `limit` bytes: at most `limit + 1` are read, whatever
        Content-Length says, so check a size this way rather than after
        reading it all. After that a read without a limit, or with a larger
        one, raises ValueError: the body is gone."""
        if self._body is None:
            if self._longer_than is None:
                self._body = _read_all(self._incoming, limit)
                if self._body is None:
                    self._longer_than = limit
            elif limit is None or limit > self._longer_than:
                raise ValueError(
                    f"the request body was too large (over {self._longer_than} bytes) and was not read"
                )
        if self._body is None or (limit is not None and len(self._body) > limit):
            return None
        return self._body

    def text(self, limit: Optional[int] = None) -> Optional[str]:
        """The body as UTF-8; with `limit` (in bytes), as `bytes(limit)`."""
        body = self.bytes(limit)
        return None if body is None else body.decode()

    def json(self) -> Any:
        return _json.loads(self.bytes())


class Response:
    """A full response; a handler may also return just a body (str, bytes),
    or a dict or list (sent as JSON)."""

    def __init__(
        self,
        body: Union[str, bytes] = b"",
        status: int = 200,
        headers: Optional[HeadersInit] = None,
        header_list: Optional[HeadersInit] = None,
    ):
        self.body = body
        self.status = status
        # A dict (a list value is one header per value), pairs or `Headers`.
        self.headers = headers or {}
        # More headers, sent after `headers`, repeats and order kept:
        # `header_list=[("set-cookie", "a=1"), ("set-cookie", "b=2")]`.
        self.header_list = header_list


def json(value: Any, status: int = 200) -> Response:
    """A JSON response."""
    return Response(_json.dumps(value), status, {"content-type": "application/json"})


def unavailable(error: BaseException) -> Response:
    """The answer for a call that failed: 503 with `Retry-After: 1` for a
    `CallError` of kind `failed` or `timeout` (busy, overloaded or unreachable,
    or out of time: trying again may work), 500 for anything else. The body says
    nothing of the cause: that is for your log, not for the client."""
    if isinstance(error, CallError) and error.kind in ("failed", "timeout"):
        return Response("unavailable, retry\n", 503, {"retry-after": "1"})
    return Response("internal error\n", 500)


class _IncompleteBody(Exception):
    """A request body whose completion the host reported as failed."""


def _read_all(incoming, limit: Optional[int] = None) -> Optional[bytes]:
    """The whole body. A broken stream raises its error; a stream that ended
    is the body's end only if its trailers report no error, else this
    raises too: never a part of the body. None if it is longer than `limit`."""
    body = incoming.consume()
    finished = False
    try:
        stream = body.stream()
        try:
            chunks = []
            total = 0
            while limit is None or total <= limit:
                most = 65536 if limit is None else min(65536, limit + 1 - total)
                try:
                    chunks.append(stream.blocking_read(most))
                except Err as e:
                    if isinstance(e.value, StreamError_Closed):
                        break
                    raise
                total += len(chunks[-1])
            else:
                return None
        finally:
            stream.__exit__(None, None, None)
        # Takes the body, so it is not released again below.
        finished = True
        trailers = IncomingBody.finish(body)
        try:
            got = trailers.get()
            if got is None:
                ready = trailers.subscribe()
                try:
                    ready.block()
                finally:
                    ready.__exit__(None, None, None)
                got = trailers.get()
            complete = isinstance(got, Ok) and isinstance(got.value, Ok)
            # Trailers received are the future's child: released first.
            if complete and got.value.value is not None:
                got.value.value.__exit__(None, None, None)
        finally:
            trailers.__exit__(None, None, None)
        if not complete:
            raise _IncompleteBody("the request body broke off before its end")
        return b"".join(chunks)
    finally:
        if not finished:
            body.__exit__(None, None, None)


def _response_fields(r: Response) -> List[Tuple[str, bytes]]:
    return [(k, v.encode()) for k, v in response_pairs(r.headers, getattr(r, "header_list", None))]


def _fields_of(pairs: List[Tuple[str, bytes]]):
    """The headers of a response. One the host refuses (its name or its value
    is not a header's) is left out, and logged without its value."""
    try:
        return Fields.from_list(pairs)
    except Err:
        pass  # Refused as a whole: again, one by one.
    fields = Fields()
    for name, value in pairs:
        try:
            fields.append(name, value)
        except Err:
            print(f"response header {_json.dumps(name)} left out: not a header's name or value", file=_sys.stderr)
    return fields


def _respond(out, response: Any) -> None:
    if isinstance(response, Response):
        r = response
    elif isinstance(response, (dict, list)):
        r = json(response)
    elif response is None:
        r = Response(b"", 204)
    else:
        r = Response(response)
    body = r.body.encode() if isinstance(r.body, str) else bytes(r.body)
    outgoing = OutgoingResponse(_fields_of(_response_fields(r)))
    sent = False
    try:
        outgoing.set_status_code(r.status)
        out_body = outgoing.body()
        finished = False
        try:
            # Both calls consume their owned resource, even on error.
            sent = True
            ResponseOutparam.set(out, Ok(outgoing))
            stream = out_body.write()
            try:
                for at in range(0, len(body), 4096):
                    stream.blocking_write_and_flush(body[at : at + 4096])
            finally:
                stream.__exit__(None, None, None)
            finished = True
            OutgoingBody.finish(out_body, None)
        finally:
            if not finished:
                out_body.__exit__(None, None, None)
    finally:
        if not sent:
            outgoing.__exit__(None, None, None)


# ------------------------------------------------------------------ actor


class Actor:
    """Subclass and override any hook; all are optional."""

    def init(self) -> None:
        """Runs once per component version, before any other event
        (create or migrate tables here)."""

    def fetch(self, req: Request) -> Any:
        """Handles an HTTP request. Return a str or bytes (status 200), a
        dict or list (JSON), or a `Response`."""
        return Response("no fetch handler\n", 404)

    def alarm(self) -> None:
        """The alarm fired. Raising retries it with backoff."""

    def websocket_open(self, conn: int, path: str) -> Optional[bool]:
        """A client connected. Return False (or raise) to refuse it.
        Without it, connections are accepted when `websocket_message` is
        overridden, and refused otherwise."""
        return True

    def websocket_message(self, conn: int, data: Union[str, bytes]) -> None:
        """A message arrived on one of this actor's connections."""

    def websocket_close(self, conn: int, code: int, reason: str) -> None:
        """A connection closed."""

    @classmethod
    def exports(cls) -> Tuple[type, type]:
        """The component exports for this actor:
        `WitWorld, IncomingHandler = MyActor.exports()` at module level."""
        holder: Dict[str, Actor] = {}

        def instance() -> Actor:
            if "actor" not in holder:
                holder["actor"] = cls()
            return holder["actor"]

        def guarded(f, *args):
            # An exception becomes the WIT `result` error (shown in the
            # host's logs).
            try:
                return f(*args)
            except Err:
                raise
            except Exception as e:  # noqa: BLE001 - reported to the host
                raise Err(f"{type(e).__name__}: {e}") from None

        class WitWorld:
            def on_init(self) -> None:
                guarded(instance().init)

            def on_alarm(self) -> None:
                guarded(instance().alarm)

            def on_websocket_open(self, conn: int, path: str) -> None:
                if (
                    cls.websocket_open is Actor.websocket_open
                    and cls.websocket_message is Actor.websocket_message
                ):
                    raise Err("this actor takes no WebSockets")
                if guarded(instance().websocket_open, conn, path) is False:
                    raise Err("refused")

            def on_websocket_message(self, conn: int, msg) -> None:
                instance().websocket_message(conn, msg.value)

            def on_websocket_close(self, conn: int, code: int, reason: str) -> None:
                instance().websocket_close(conn, code, reason)

        class IncomingHandler(_exports.IncomingHandler):
            def handle(self, request, response_out) -> None:
                try:
                    try:
                        response = instance().fetch(Request(request))
                    except Exception as e:  # noqa: BLE001 - becomes a 500
                        print(f"{type(e).__name__}: {e}", file=_sys.stderr)
                        response = Response("actor error\n", 500)
                    _respond(response_out, response)
                finally:
                    request.__exit__(None, None, None)

        return WitWorld, IncomingHandler


# The kv, queue and workflow clients (ADR 0015, ADR 0019) and the pattern
# callers (directory, aggregate, shard; ADR 0047, ADR 0049) use `actors`,
# `CallError` and `Response` above, so they are imported last; outbound
# HTTP (`http.fetch`, `http.fetch_all`) uses `_Outside` outside a component.
from . import aggregate, db, directory, http, kv, queue, shard, steps, workflow  # noqa: E402
from .front import Front, accept_channels, hand_off, is_channel, is_channel_handshake, is_websocket  # noqa: E402
