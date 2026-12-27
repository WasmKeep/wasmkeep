"""Outbound HTTP from an actor: `fetch` for one request, `fetch_all` for
several at once.

```python
from wasmkeep import Actor, http

class Prices(Actor):
    def fetch(self, req):
        r = http.fetch("https://api.example.com/price", timeout_ms=2000)
        return {"status": r.status, "price": r.json()["price"]}
```

Both send through `wasi:http/outgoing-handler` and block until the answers
come, as the Rust SDK's `http::fetch` and `http::fetch_all`, the TypeScript
SDK's `http.fetch` and `http.fetchAll` and the Go SDK's `Fetch` and
`FetchAll` do. The actor's event waits meanwhile (other events to it
queue); waiting does not count against its CPU budget, but does against the
event's wall-clock limit (30 s by default). The host's egress rules apply:
public addresses only unless the operator allows more, and not the ports
browsers block.
"""

import json as _json
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from .headers import Headers, HeadersInit, first_values, pairs_of

# The bindings componentize-py generates exist only inside a component; see
# the same guard in `wasmkeep/__init__.py`.
try:
    from componentize_py_types import Err, Ok
    from wit_world.imports import monotonic_clock as _clock
    from wit_world.imports import outgoing_handler as _outgoing
    from wit_world.imports import poll as _poll
    from wit_world.imports.streams import StreamError_Closed, StreamError_LastOperationFailed
    from wit_world.imports.wasi_http_types import (
        ErrorCode_ConnectionLimitReached,
        Fields,
        IncomingBody,
        Method_Delete,
        Method_Get,
        Method_Head,
        Method_Options,
        Method_Other,
        Method_Patch,
        Method_Post,
        Method_Put,
        OutgoingBody,
        OutgoingRequest,
        RequestOptions,
        Scheme_Http,
        Scheme_Https,
        http_error_code,
    )
except ModuleNotFoundError as _missing:
    if _missing.name not in ("componentize_py_types", "wit_world"):
        raise
    from . import _Outside

    class Err(Exception):  # type: ignore[no-redef]
        """Never raised out here: only the host fails a call."""

    Ok = _clock = _outgoing = _poll = _Outside()
    StreamError_Closed = StreamError_LastOperationFailed = ErrorCode_ConnectionLimitReached = _Outside()
    Fields = IncomingBody = OutgoingBody = OutgoingRequest = RequestOptions = _Outside()
    Method_Delete = Method_Get = Method_Head = Method_Options = Method_Other = _Outside()
    Method_Patch = Method_Post = Method_Put = Scheme_Http = Scheme_Https = http_error_code = _Outside()

__all__ = ["FetchError", "FetchRequest", "FetchResult", "Fetched", "fetch", "fetch_all"]

# The defaults of `timeout_ms` and `limit`, also for 0, as in the other SDKs.
DEFAULT_TIMEOUT_MS = 10_000
DEFAULT_LIMIT = 16 * 1024 * 1024

# Requests a batch keeps open at once: the host's limit per actor
# (PER_ACTOR_REQUESTS in the server's egress rules).
_MAX_OPEN = 16
# Times a request the host refused for having too many open is tried again,
# _RETRY_WAIT_NS apart: the host frees a finished request's place a moment
# after its body ends.
_RETRIES = 100
_RETRY_WAIT_NS = 1_000_000  # 1 ms


class FetchError(Exception):
    """A request that got no response, or whose body broke before its end
    (the message then says `incomplete body`). The status of a response,
    404 or 500 included, is not an error."""

    def __init__(self, message: str, kind: str = "invalid-request", sent: str = "no"):
        super().__init__(message)
        self.kind = kind
        self.sent = sent


def _outcome(code: str) -> Tuple[str, str]:
    """Only the response future can prove that no byte left."""
    if code in ("DNS-timeout", "connection-timeout"):
        return "timeout", "no"
    if code in (
        "DNS-error", "destination-not-found", "destination-unavailable", "destination-IP-unroutable",
        "connection-refused", "connection-terminated", "connection-limit-reached", "TLS-protocol-error",
        "TLS-certificate-error", "TLS-alert-received",
    ):
        return "unavailable", "no"
    if code in ("destination-IP-prohibited", "HTTP-request-denied"):
        return "not-allowed", "no"
    if code in ("connection-read-timeout", "connection-write-timeout", "HTTP-response-timeout"):
        return "timeout", "maybe"
    if code in (
        "HTTP-request-length-required", "HTTP-request-method-invalid", "HTTP-request-URI-invalid",
        "HTTP-request-URI-too-long",
    ):
        return "invalid-request", "no"
    if code in (
        "HTTP-request-body-size", "HTTP-request-header-section-size", "HTTP-request-header-size",
        "HTTP-request-trailer-section-size", "HTTP-request-trailer-size",
        "HTTP-response-header-section-size", "HTTP-response-header-size", "HTTP-response-body-size",
        "HTTP-response-trailer-section-size", "HTTP-response-trailer-size",
    ):
        return "too-large", "maybe"
    return "unknown-outcome", "maybe"


class Fetched:
    """A response. `truncated` means the limit stopped the read before a confirmed end."""

    def __init__(self, status: int, header_list: List[Tuple[str, str]], body: bytes, truncated: bool = False):
        self.truncated = truncated
        self.status = status
        # Every header in the order received, names in lower case.
        self.header_list = header_list
        # By name; of a repeated header, the first value. Deprecated: use
        # `fields`, which finds a name in any case and has every value.
        self.headers: Dict[str, str] = first_values(header_list)
        # The same list, with `get`, `get_all` (every Set-Cookie), without case.
        self.fields = Headers(header_list)
        # The whole body, or its first `limit` bytes.
        self.body = body

    def text(self) -> str:
        """The body as UTF-8 text."""
        return self.body.decode()

    def json(self) -> Any:
        """The body parsed as JSON."""
        return _json.loads(self.body)


class FetchRequest:
    """One request of a `fetch_all` batch: the arguments of `fetch`."""

    def __init__(
        self,
        url: str,
        method: str = "GET",
        headers: Optional[HeadersInit] = None,
        body: Union[str, bytes] = b"",
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        limit: int = DEFAULT_LIMIT,
    ):
        self.url = url
        self.method = method
        self.headers = headers
        self.body = body
        self.timeout_ms = timeout_ms
        self.limit = limit


class FetchResult:
    """What one request of a `fetch_all` batch gave: `response`, or `error`
    (a `FetchError`), as `fetch` returns or raises them."""

    def __init__(self, response: Optional[Fetched] = None, error: Optional[FetchError] = None):
        self.response = response
        self.error = error

    @property
    def ok(self) -> bool:
        return self.error is None

    def __repr__(self) -> str:
        if self.error is not None:
            return f"FetchResult(error={self.error!r})"
        return f"FetchResult(status={self.response.status if self.response else None})"


def fetch(
    url: str,
    method: str = "GET",
    headers: Optional[HeadersInit] = None,
    body: Union[str, bytes] = b"",
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
    limit: int = DEFAULT_LIMIT,
) -> Fetched:
    """Sends a request to `url` (`http://` or `https://`) and waits for its
    response.

    `headers` is a dict (a list value sends one header per value), a list
    of pairs or a `Headers`; a str body is sent as UTF-8. `timeout_ms`
    bounds connecting, the first byte of the response and each gap between
    bytes. Only the first `limit` bytes of the body are kept: the rest is
    dropped unread, and that is not an error. 0 is the default of either
    (10 s, 16 MiB).

    Raises `FetchError` when there is no response (refused, timed out, an
    egress rule, a bad URL), and when the body breaks before its end (a
    reset, a close short of its Content-Length or inside a chunk, a timeout
    between bytes): the message says `incomplete body`, and the bytes that
    came are not returned as a whole answer. For several requests at once,
    see `fetch_all`."""
    [result] = fetch_all([FetchRequest(url, method, headers, body, timeout_ms, limit)])
    if result.error is not None:
        raise result.error
    assert result.response is not None
    return result.response


def fetch_all(requests: Sequence[FetchRequest]) -> List[FetchResult]:
    """Sends every request at once and waits for all of them: one
    `FetchResult` per request, in the same order, each what `fetch` returns
    or raises. One failing does not fail the others.

    The requests are open together, their responses and bodies read as they
    come, so the batch takes about as long as its slowest request rather
    than the sum. Request bodies are written one after the other, once
    every request that fits has started. The host lets an actor have 16
    requests open at once: past 16, the rest start as earlier ones finish.
    The host's egress rules apply to each."""
    items = [_Item(r) for r in requests]
    # A refused request is started again only once a retry wait has passed.
    waited = False
    while True:
        # Start what fits: every `handle` first, then the bodies.
        open_ = sum(1 for it in items if it.is_open())
        started = []
        for it in items:
            if open_ >= _MAX_OPEN:
                break
            if it.phase != _QUEUED or (it.tries > 0 and not waited):
                continue
            if it.start():
                open_ += 1
                started.append(it)
        for it in started:
            it.send_body()

        # Advance each as far as it goes without waiting.
        retrying = False
        for it in items:
            it.advance()
            if it.phase == _QUEUED and it.tries > 0:
                retrying = True
        if all(it.phase == _DONE for it in items):
            break
        # Places freed and a request waiting that may start now: start it
        # before waiting, or it waits behind the slowest open one. (One the
        # host just refused waits for its retry instead.)
        still_open = sum(1 for it in items if it.is_open())
        if still_open < _MAX_OPEN and any(it.phase == _QUEUED and it.tries == 0 for it in items):
            waited = False
            continue
        # Wait for any of them, and for a moment when one is to be retried
        # (then something is always waited for: polling nothing traps).
        pollables = [p for p in (it.pollable() for it in items) if p is not None]
        if not pollables and not retrying:
            # Every request that was open is done, and others are still to
            # start: there is nothing to wait for, so start them.
            waited = False
            continue
        clock = -1
        if retrying:
            pollables.append(_clock.subscribe_duration(_RETRY_WAIT_NS))
            clock = len(pollables) - 1
        try:
            ready = _poll.poll(pollables)
        finally:
            # Pollables are their resources' children: released before any
            # of those changes.
            for p in pollables:
                p.__exit__(None, None, None)
        waited = clock >= 0 and clock in ready
    return [it.result for it in items]


_QUEUED, _HEAD, _BODY, _TRAILERS, _DONE = range(5)

_METHODS = {
    "GET": lambda: Method_Get(),
    "HEAD": lambda: Method_Head(),
    "POST": lambda: Method_Post(),
    "PUT": lambda: Method_Put(),
    "DELETE": lambda: Method_Delete(),
    "PATCH": lambda: Method_Patch(),
    "OPTIONS": lambda: Method_Options(),
}

# wasi:http's error-code cases as the WIT names them, by the generated
# class's name (`ErrorCode_DnsTimeout` -> `DNS-timeout`).
_ERROR_CODES = {
    name.replace("-", "").lower(): name
    for name in (
        "DNS-timeout DNS-error destination-not-found destination-unavailable destination-IP-prohibited "
        "destination-IP-unroutable connection-refused connection-terminated connection-timeout "
        "connection-read-timeout connection-write-timeout connection-limit-reached TLS-protocol-error "
        "TLS-certificate-error TLS-alert-received HTTP-request-denied HTTP-request-length-required "
        "HTTP-request-body-size HTTP-request-method-invalid HTTP-request-URI-invalid HTTP-request-URI-too-long "
        "HTTP-request-header-section-size HTTP-request-header-size HTTP-request-trailer-section-size "
        "HTTP-request-trailer-size HTTP-response-incomplete HTTP-response-header-section-size "
        "HTTP-response-header-size HTTP-response-body-size HTTP-response-trailer-section-size "
        "HTTP-response-trailer-size HTTP-response-transfer-coding HTTP-response-content-coding "
        "HTTP-response-timeout HTTP-upgrade-failed HTTP-protocol-error loop-detected configuration-error "
        "internal-error"
    ).split()
}


def _code_name(code: Any) -> str:
    """An `error-code` value as the WIT names its case."""
    tag = type(code).__name__.split("_", 1)[-1]
    return _ERROR_CODES.get(tag.lower(), tag)


def _describe(e: Any) -> str:
    """A failed call's error value: an `error-code`, or what the host gave."""
    value = e.value if isinstance(e, Err) else e
    if type(value).__name__.startswith("ErrorCode_"):
        return _code_name(value)
    return "invalid" if value is None else str(value)


def _describe_stream_error(e: Any) -> str:
    """A broken stream's cause: its HTTP error code when the host gives
    one, else its debug text. The error's resource is released."""
    value = e.value if isinstance(e, Err) else e
    if isinstance(value, StreamError_LastOperationFailed):
        error = value.value
        try:
            code = http_error_code(error)
            return _code_name(code) if code is not None else error.to_debug_string()
        finally:
            error.__exit__(None, None, None)
    return _describe(e)


def _split_url(url: str) -> Tuple[bool, str, str]:
    """`url` as (https, authority, path with query); raises `FetchError`."""
    scheme, sep, rest = url.partition("://")
    if not sep or not scheme:
        raise FetchError(f"{url}: not an absolute URL")
    lower = scheme.lower()
    if lower not in ("http", "https"):
        raise FetchError(f"{url}: unsupported scheme {scheme}")
    rest = rest.split("#", 1)[0]
    cut = len(rest)
    for mark in "/?":
        at = rest.find(mark)
        if 0 <= at < cut:
            cut = at
    authority, path = rest[:cut], rest[cut:]
    if not authority:
        raise FetchError(f"{url}: no host")
    if not path:
        path = "/"
    elif not path.startswith("/"):
        path = "/" + path
    return lower == "https", authority, path


class _Item:
    """One request of a batch, where it is, and the resources it holds."""

    def __init__(self, request: FetchRequest):
        self.request = request
        body = request.body
        self.body = body.encode() if isinstance(body, str) else bytes(body)
        self.phase = _QUEUED
        # How many times the host refused it for having too many open.
        self.tries = 0
        self.outgoing = None
        self.future = None
        # Why writing the request body failed, if it did.
        self.sending: Optional[str] = None
        self.response = None
        self.status = 0
        self.header_list: List[Tuple[str, str]] = []
        self.incoming = None
        self.stream = None
        self.trailers = None
        self.chunks: List[bytes] = []
        self.total = 0
        self.result: FetchResult = FetchResult()

    def is_open(self) -> bool:
        return self.phase in (_HEAD, _BODY, _TRAILERS)

    def end(
        self, response: Optional[Fetched] = None, error: Optional[str] = None,
        code: str = "", *, head: bool = False,
    ) -> None:
        """Ends the request, releasing what it holds, each resource before
        the one it came from."""
        for name in ("stream", "incoming", "trailers", "response", "future"):
            handle = getattr(self, name)
            if handle is not None:
                setattr(self, name, None)
                handle.__exit__(None, None, None)
        self.chunks = []
        failure = None
        if error is not None:
            kind, sent = _outcome(code)
            if self.phase == _QUEUED:
                sent = "no"
                if kind == "unknown-outcome":
                    kind = "invalid-request"
            elif not head:
                sent = "maybe"
                if code in ("connection read timeout", "HTTP response timeout"):
                    kind = "timeout"
                elif kind not in ("timeout", "too-large"):
                    kind = "unknown-outcome"
            failure = FetchError(error, kind, sent)
        self.phase = _DONE
        self.result = FetchResult(response, failure)

    def fetched(self, truncated: bool = False) -> Fetched:
        return Fetched(self.status, self.header_list, b"".join(self.chunks), truncated)

    def start(self) -> bool:
        """Builds the request and hands it to the host; False (and done) if
        it could not."""
        r = self.request
        url = r.url
        try:
            https, authority, path = _split_url(url)
        except FetchError as e:
            self.end(error=str(e))
            return False
        headers = [(k.lower(), v.encode()) for k, v in pairs_of(r.headers)]
        # A known length rather than a chunked body: some servers refuse
        # requests without one.
        if self.body and not any(k == "content-length" for k, _ in headers):
            headers.append(("content-length", str(len(self.body)).encode()))
        try:
            fields = Fields.from_list(headers)
        except Err as e:
            self.end(error=f"{url}: invalid headers ({_describe(e)})")
            return False
        # Takes `fields`.
        request = OutgoingRequest(fields)
        method = (r.method or "GET").upper()
        try:
            request.set_method(_METHODS[method]() if method in _METHODS else Method_Other(method))
            request.set_scheme(Scheme_Https() if https else Scheme_Http())
            request.set_authority(authority)
            request.set_path_with_query(path)
            outgoing = request.body()
        except Err as e:
            request.__exit__(None, None, None)
            self.end(error=f"{url}: invalid request ({_describe(e)})")
            return False
        timeout_ms = r.timeout_ms if r.timeout_ms and r.timeout_ms > 0 else DEFAULT_TIMEOUT_MS
        timeout = max(1, int(timeout_ms)) * 1_000_000
        options = RequestOptions()
        try:
            options.set_connect_timeout(timeout)
            options.set_first_byte_timeout(timeout)
            options.set_between_bytes_timeout(timeout)
        except Err:
            pass  # a host without one of them: its own default
        try:
            # Takes `request` and `options`.
            self.future = _outgoing.handle(request, options)
        except Err as e:
            outgoing.__exit__(None, None, None)
            self.end(error=f"{url}: {_describe(e)}", code=_code_name(e.value))
            return False
        self.outgoing = outgoing
        self.phase = _HEAD
        return True

    def send_body(self) -> None:
        """Writes the request body and finishes it."""
        outgoing, self.outgoing = self.outgoing, None
        if self.body:
            stream = outgoing.write()
            failure = None
            try:
                for at in range(0, len(self.body), 4096):
                    stream.blocking_write_and_flush(self.body[at : at + 4096])
            except Err as e:
                failure = e
            finally:
                stream.__exit__(None, None, None)
            if failure is not None:
                # The body's stream closes when the request ends before the
                # guest is done with it: either it failed (refused, no
                # connection), and the response says why where it can, or
                # the server already answered and closed, and that answer
                # is the result.
                outgoing.__exit__(None, None, None)
                self.sending = _describe_stream_error(failure)
                return
        try:
            # Takes `outgoing`.
            OutgoingBody.finish(outgoing, None)
        except Err as e:
            self.end(error=f"{self.request.url}: sending the body: {_describe(e)}", code=_code_name(e.value))

    def advance(self) -> None:
        """Moves the request on as far as it goes without waiting."""
        url = self.request.url
        limit = self.request.limit if self.request.limit and self.request.limit > 0 else DEFAULT_LIMIT
        while True:
            if self.phase == _HEAD:
                got = self.future.get()
                if got is None:
                    return
                if not isinstance(got, Ok):
                    if self.sending is not None:
                        self.end(error=f"{url}: sending the body: {self.sending}")
                    else:
                        self.end(error=f"{url}: response already taken")
                    continue
                inner = got.value
                if not isinstance(inner, Ok):
                    code = inner.value
                    if isinstance(code, ErrorCode_ConnectionLimitReached) and self.tries < _RETRIES:
                        future, self.future = self.future, None
                        future.__exit__(None, None, None)
                        self.sending = None
                        self.tries += 1
                        self.phase = _QUEUED
                        return
                    self.end(error=f"{url}: {_code_name(code)}", code=_code_name(code), head=True)
                    continue
                self.response = response = inner.value
                self.status = response.status()
                fields = response.headers()
                try:
                    self.header_list = [(k, v.decode(errors="replace")) for k, v in fields.entries()]
                finally:
                    fields.__exit__(None, None, None)
                try:
                    self.incoming = response.consume()
                    self.stream = self.incoming.stream()
                except Err:
                    self.end(error=f"{url}: response body already taken")
                    continue
                self.phase = _BODY
            elif self.phase == _BODY:
                ended = False
                while True:
                    try:
                        chunk = self.stream.read(max(1, min(65536, limit - self.total)))
                    except Err as e:
                        # `closed` is the body's own end; a failed operation
                        # is a broken one (a reset, a close short of the
                        # Content-Length or inside a chunk, a timeout
                        # between bytes).
                        if isinstance(e.value, StreamError_Closed):
                            ended = True
                            break
                        why = _describe_stream_error(e)
                        if self.total == limit:
                            break
                        self.end(error=f"{url}: incomplete body: {why}", code=why)
                        return
                    if self.total == limit:
                        break  # Nonblocking EOF probe.
                    if not chunk:
                        return  # nothing yet
                    self.chunks.append(chunk)
                    self.total += len(chunk)
                if not ended:
                    # At the limit: the rest is dropped unread (and not checked).
                    self.end(response=self.fetched(truncated=True))
                    return
                # Closed before the limit: the end, unless the trailers carry
                # an error.
                stream, self.stream = self.stream, None
                stream.__exit__(None, None, None)
                incoming, self.incoming = self.incoming, None
                # Takes `incoming`.
                self.trailers = IncomingBody.finish(incoming)
                self.phase = _TRAILERS
            elif self.phase == _TRAILERS:
                got = self.trailers.get()
                if got is None:
                    return
                if not isinstance(got, Ok):
                    self.end(error=f"{url}: incomplete body: its trailers were already taken")
                elif not isinstance(got.value, Ok):
                    why = _code_name(got.value.value)
                    self.end(error=f"{url}: incomplete body: {why}", code=why)
                else:
                    # Trailers received are the future's child: released first.
                    if got.value.value is not None:
                        got.value.value.__exit__(None, None, None)
                    self.end(response=self.fetched())
                return
            else:
                return

    def pollable(self):
        """What the request waits for, if anything."""
        if self.phase == _HEAD:
            return self.future.subscribe()
        if self.phase == _BODY:
            return self.stream.subscribe()
        if self.phase == _TRAILERS:
            return self.trailers.subscribe()
        return None
