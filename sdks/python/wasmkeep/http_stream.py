"""Import as http to read an answer in groups. Close it with a with statement."""
from typing import Iterator, List, Optional, Union

from . import Err
from .headers import Headers, HeadersInit, pairs_of
from .http import FetchError

try:
    from wit_world.imports import http_stream as _host
except ModuleNotFoundError as exc:
    if exc.name != "wit_world":
        raise
    from . import _Outside

    _host = _Outside()


class StreamError(FetchError):
    def __init__(self, kind: str, sent: str, bytes_read: int):
        super().__init__(f"{kind} after {bytes_read} bytes", kind, sent)
        self.bytes_read = bytes_read


def _call(func, *args):
    try:
        return func(*args)
    except Err as error:
        f = error.value
        raise StreamError(f.kind.name.lower().replace("_", "-"), f.sent.name.lower(), f.bytes_read) from None


class Answer:
    def __init__(self, head):
        self.status = head.status
        self.headers = Headers(head.headers)
        self._handle = head.handle

    def _next(self, func):
        handle = self._handle
        if handle is None:
            return None
        self._handle = None
        batch = _call(func, handle)
        if batch is not None:
            self._handle = handle
        return batch

    def read(self) -> Optional[bytes]:
        """Empty means idle. None means EOF."""
        return self._next(_host.read)

    def event_batch(self) -> Optional[List["_host.ServerEvent"]]:
        """One group of complete events. Empty means idle."""
        return self._next(_host.events)

    def events(self) -> Iterator["_host.ServerEvent"]:
        while True:
            batch = self.event_batch()
            if batch is None:
                return
            yield from batch

    def close(self) -> None:
        if self._handle is not None:
            _host.close(self._handle)
            self._handle = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def open(
    url: str,
    method: str = "GET",
    headers: Optional[HeadersInit] = None,
    body: Union[str, bytes] = b"",
    timeout_ms: int = 0,
    limit: int = 0,
) -> Answer:
    """Wait for the head. Exceeding limit fails the read."""
    if any(type(n) is not int or not 0 <= n <= 0xFFFFFFFF for n in (timeout_ms, limit)):
        raise StreamError("invalid-request", "no", 0)
    raw = body.encode() if isinstance(body, str) else body
    return Answer(_call(_host.open, method, url, pairs_of(headers), raw, timeout_ms, limit))
