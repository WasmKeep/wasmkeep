"""NATS through a binding the app declares (ADR 0032): `publish` a message, into a
JetStream stream with `publish_to_stream`, or send a `request` and wait for its
first reply, on a connection the node keeps in a pool. The app names the binding
(`[connections.events]` with `kind = "nats"` in `wasmkeep.toml`); the node holds
the URL and its credentials, and never hands them over. There is no subscribe:
an actor cannot be woken by a message.

```python
from wasmkeep import nats

# Core NATS: returns once the server has the message.
nats.publish("events", "orders.created", b'{"id":42}')

# Into a stream, keyed by the caller's request: sent again after an unknown
# outcome, the stream keeps it once.
ack = nats.publish_to_stream("events", "orders.created", b'{"id":42}', headers={"Nats-Msg-Id": key})
ack.stream, ack.sequence

# A service's answer.
price = nats.request("events", "pricing.quote", "sku-1").text()
```

`safe_to_retry` covers `unavailable` and `no-responders`. For the latter, retry
only if your services never send a bare 503. `unknown_outcome` means the message may have
been delivered or kept (`timeout`, `unknown-outcome`, and `too-large` on a
reply). The host never sends a message twice: a retry is the caller's, and a
publish into a stream retried after an unknown outcome carries a `Nats-Msg-Id`
header, so that the stream keeps it once (within its duplicate window).

A module of its own, never imported by `wasmkeep`: `python -m wasmkeep build`
gives a component `wasmkeep:connect/nats` only when the app imports this module.
One that does is deployed only once every node of the app carries the NATS
connector.
"""

from dataclasses import dataclass
from typing import List, Mapping, Optional, Sequence, Tuple, Union

from ._connect import connect_error, describe, missing
from ._connect import host as _call

# As in wasmkeep/__init__.py: these exist only inside a component.
try:
    from wit_world.imports import nats as _nats
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _nats = _Outside()
except ImportError as _narrow:
    raise missing("nats", "NATS") from _narrow

__all__ = ["NATS_ERROR_KINDS", "Ack", "NatsError", "Reply", "publish", "publish_to_stream", "request"]

# A message's body: a str is sent as UTF-8.
Payload = Union[str, bytes, bytearray, memoryview]

# Headers by name, or as pairs (a name may come more than once).
Headers = Union[Mapping[str, str], Sequence[Tuple[str, str]]]


@dataclass(frozen=True)
class Ack:
    """A JetStream stream's acknowledgement: its name, the message's sequence,
    and whether the stream already held a message with this `Nats-Msg-Id`
    within its duplicate window (it then kept the earlier one)."""

    stream: str
    sequence: int
    duplicate: bool


@dataclass(frozen=True)
class Reply:
    """A reply: its headers, in order, and its body."""

    headers: List[Tuple[str, str]]
    payload: bytes

    def text(self) -> str:
        """The body as UTF-8 text."""
        return self.payload.decode()

    def header(self, name: str) -> Optional[str]:
        """The first value of the header `name` (compared without case)."""
        return next((v for n, v in self.headers if n.lower() == name.lower()), None)


# The kinds of `NatsError`.
NATS_ERROR_KINDS = (
    "server",
    "no-responders",
    "jetstream",
    "not-allowed",
    "unavailable",
    "timeout",
    "unknown-outcome",
    "too-large",
)


class NatsError(Exception):
    """Why a call failed (ADR 0032, section 10). `kind` is one of
    `NATS_ERROR_KINDS`:

    - `server`: the server's permissions refused the message (the node's text);
    - `no-responders` is a bare 503. A service can send the same status
      after acting on a request.
    - `jetstream`: the stream refused the message and did not keep it (`code`,
      and `err_code`: 10071 for a wrong last sequence);
    - `not-allowed`: the binding does not exist, this class is not listed, it
      has no URL, or the subject or a header was refused before anything was
      sent (`$SYS.`, `_INBOX.`, a wildcard);
    - `unavailable`: nothing was sent: safe to retry;
    - `timeout`: no answer in time after the message was sent: an unknown
      outcome;
    - `unknown-outcome`: the connection broke once the message may have left;
    - `too-large`: the message passed the server's largest payload or the
      request cap (nothing sent), or a request's reply passed the binding's caps
      (the request went).

    `unknown_outcome`: the message may have been delivered or kept: send it again
    only if it is keyed."""

    def __init__(
        self,
        kind: str,
        detail: str = "",
        unknown_outcome: bool = False,
        *,
        code: Optional[int] = None,
        err_code: Optional[int] = None,
    ):
        texts = {
            "no-responders": "no responders: retry only if your services never send a bare 503",
            "jetstream": f"jetstream {code} ({err_code}): {detail}",
            "timeout": "timeout: the message may have been delivered",
            "too-large": "too large: "
            + ("the request may have been delivered" if unknown_outcome else "nothing was sent"),
        }
        super().__init__(texts.get(kind) or describe(kind, detail))
        self.kind = kind
        self.detail = detail
        self.unknown_outcome = unknown_outcome
        self.code = code
        self.err_code = err_code

    @property
    def safe_to_retry(self) -> bool:
        """True for unavailable and no responders. For no responders, retry
        only if your services never send a bare 503 themselves."""
        return self.kind in ("unavailable", "no-responders")


def _lifted(e, call: str) -> NatsError:
    """The WIT `error` as a `NatsError`; `call`: publish or request."""
    case = type(e).__name__
    if case == "Error_Server":
        return NatsError("server", e.value)
    if case == "Error_NoResponders":
        return NatsError("no-responders")
    if case == "Error_Jetstream":
        j = e.value
        return NatsError("jetstream", j.description, code=j.code, err_code=j.err_code)
    kind, detail = connect_error(e.value)
    unknown = kind in ("timeout", "unknown-outcome") or (kind == "too-large" and call == "request")
    return NatsError(kind, detail, unknown)


def _headers(headers: Optional[Headers]):
    pairs = headers.items() if isinstance(headers, Mapping) else headers or ()
    return [_nats.Header(n, v) for n, v in pairs]


def _body(payload: Payload) -> bytes:
    return payload.encode() if isinstance(payload, str) else bytes(payload)


def publish(
    binding: str,
    subject: str,
    payload: Payload,
    *,
    headers: Optional[Headers] = None,
    timeout_ms: Optional[int] = None,
) -> None:
    """Publishes `payload` on `subject`: returns once the server has the message,
    which says nothing of a JetStream stream (see `publish_to_stream`).
    `timeout_ms`: 2,000 by default, never past the event's deadline. Raises a
    `NatsError`."""
    options = _nats.PublishOptions(timeout_ms, False)
    _call(_lifted, "publish", _nats.publish, binding, subject, _headers(headers), _body(payload), options)


def publish_to_stream(
    binding: str,
    subject: str,
    payload: Payload,
    *,
    headers: Optional[Headers] = None,
    timeout_ms: Optional[int] = None,
) -> Ack:
    """Publishes into the JetStream stream that holds `subject`, and returns its
    acknowledgement. No stream for the subject is `no-responders`. Raises a
    `NatsError`."""
    options = _nats.PublishOptions(timeout_ms, True)
    ack = _call(_lifted, "publish", _nats.publish, binding, subject, _headers(headers), _body(payload), options)
    if ack is None:
        raise NatsError("unknown-outcome", "the stream's acknowledgement is missing", True)
    return Ack(ack.stream, ack.sequence, ack.duplicate)


def request(
    binding: str,
    subject: str,
    payload: Payload,
    *,
    headers: Optional[Headers] = None,
    timeout_ms: Optional[int] = None,
) -> Reply:
    """Sends `payload` on `subject` with a reply subject the node owns, and
    returns the first reply. Nobody listening is `no-responders`; no reply in
    time is `timeout`. Raises a `NatsError`."""
    options = _nats.RequestOptions(timeout_ms)
    r = _call(_lifted, "request", _nats.request, binding, subject, _headers(headers), _body(payload), options)
    return Reply([(h.name, h.value) for h in r.headers], bytes(r.payload))
