"""One request to another actor for the `kv` and `queue` clients (the Rust
SDK's `wire::call`). A failed call becomes a message, worded as in Rust: the
call failing, not the callee's answer (that is in the status)."""

from typing import Dict, Iterable, Iterator, List, Sequence, Tuple

from . import CallError, actors
from .wire import lossy


class CallFailed(Exception):
    """The call got no answer; the text says why, as in Rust."""


def _failed(address: str, e: CallError) -> Exception:
    if e.kind == "invalid-address":
        return CallFailed(f"invalid address {address}: {e.detail}")
    if e.kind == "reentrant":
        return CallFailed(f"call to {address} would re-enter an actor already in this call chain")
    if e.kind == "too-large":
        return CallFailed(f"call to {address}: body too large")
    if e.kind == "timeout":
        return CallFailed(f"call to {address} timed out")
    if e.kind == "failed":
        return CallFailed(f"call to {address} failed: {e.detail}")
    return e


def outcome_unknown(headers: Iterable[Tuple[str, str]]) -> bool:
    """Whether an answer's headers mark its outcome unknown: any
    `x-wasmkeep-outcome` header (in any case) whose value is `unknown`. The
    host sets it on an answer it made itself for a request that may have run,
    and takes it from an actor's."""
    return any(k.lower() == "x-wasmkeep-outcome" and v == "unknown" for k, v in headers)


def call(address: str, method: str, path: str, headers: Dict[str, str], body: bytes) -> Tuple[int, bytes]:
    """`(status, body)`: the callee's own answer, or the host's for a request
    that did not run. `CallFailed` if the call failed, and for an answer of
    unknown outcome."""
    status, _, reply = call_known(address, method, path, headers, body)
    return status, reply


def call_known(address: str, method: str, path: str, headers: Dict[str, str], body: bytes) -> Tuple[int, List[Tuple[str, str]], bytes]:
    """`call`, with the answer's headers."""
    status, answered, reply = call_with_headers(address, method, path, headers, body)
    _known(address, status, answered, reply)
    return status, answered, reply


def _known(address: str, status: int, headers: List[Tuple[str, str]], body: bytes) -> None:
    if status != 200 and outcome_unknown(headers):
        raise CallFailed(f"call to {address} answered {status} of unknown outcome: {lossy(body)}")


def get_many(addresses: Sequence[str], path: str) -> Iterator[Tuple[int, bytes]]:
    """A GET of `path` from each actor, 16 at once: what `call` gives for
    each, in order; `CallFailed` at the first that failed."""
    for at in range(0, len(addresses), 16):
        some = addresses[at : at + 16]
        for address, r in zip(some, actors.call_many([(a, {"path": path}) for a in some])):
            yield one_of_many(address, r)


def one_of_many(address: str, r) -> Tuple[int, bytes]:
    """What `call` gives, for an answer of `actors.call_many`."""
    if isinstance(r, CallError):
        raise _failed(address, r)
    _known(address, r.status, r.header_list, r.body)
    return r.status, r.body


def call_with_headers(address: str, method: str, path: str, headers: Dict[str, str], body: bytes) -> Tuple[int, List[Tuple[str, str]], bytes]:
    """`(status, header pairs, body)` once the callee answered (the host's
    `x-wasmkeep-outcome` among the headers); `CallFailed` if the call
    failed."""
    try:
        r = actors.call(address, method=method, path=path, headers=headers, body=body)
    except CallError as e:
        raise _failed(address, e) from None
    return r.status, list(r.header_list), bytes(r.body)
