"""Verify the raw body on the host. Deduplicate signed event IDs in the app."""

from dataclasses import dataclass
from typing import Literal, Optional, Sequence

from . import Err
from .headers import HeadersInit, pairs_of

try:
    from wit_world.imports import webhook as _host
except ModuleNotFoundError as exc:
    if exc.name != "wit_world":
        raise
    from . import _Outside

    _host = _Outside()


@dataclass(frozen=True)
class Verified:
    id: Optional[str]
    timestamp: Optional[int]


class WebhookError(Exception):
    """Log the kind. Answer 401 without it."""

    def __init__(self, kind: str):
        super().__init__(kind)
        self.kind = kind


def verify(
    body: bytes,
    headers: HeadersInit,
    secrets: Sequence[str],
    format: Literal["hex", "timestamped", "standard"],
    header: Optional[str] = None,
    tolerance: Optional[int] = None,
) -> Verified:
    """Pass request.fields to keep repeats. The default tolerance is 300 seconds."""
    if isinstance(secrets, (str, bytes)):
        raise WebhookError("bad-secret")
    if tolerance is not None and (type(tolerance) is not int or not 0 <= tolerance <= 0xFFFFFFFF):
        raise WebhookError("malformed")
    if format == "hex" and header:
        scheme = _host.Format_Hex(header)
    elif format == "timestamped" and header:
        scheme = _host.Format_Timestamped(header)
    elif format == "standard" and header is None:
        scheme = _host.Format_Standard()
    else:
        raise WebhookError("malformed")
    fields = [(k, v.encode()) for k, v in pairs_of(headers)]
    try:
        result = _host.verify(body, fields, list(secrets), scheme, tolerance)
    except Err as exc:
        raise WebhookError(exc.value.name.lower().replace("_", "-")) from None
    return Verified(result.id, result.timestamp)
