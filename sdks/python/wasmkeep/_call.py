"""One request to another actor for the `kv` and `queue` clients (the Rust
SDK's `wire::call`). A failed call becomes a message, worded as in Rust: the
call failing, not the callee's answer (that is in the status)."""

from typing import Dict, Iterable, List, Tuple

from . import CallError, actors
from .wire import lossy


class CallFailed(Exception):
    """The call got no answer; the text says why, as in Rust."""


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
    if status != 200 and outcome_unknown(answered):
        raise CallFailed(f"call to {address} answered {status} of unknown outcome: {lossy(reply)}")
    return status, answered, reply


def call_with_headers(address: str, method: str, path: str, headers: Dict[str, str], body: bytes) -> Tuple[int, List[Tuple[str, str]], bytes]:
    """`(status, header pairs, body)` once the callee answered (the host's
    `x-wasmkeep-outcome` among the headers); `CallFailed` if the call
    failed."""
    try:
        r = actors.call(address, method=method, path=path, headers=headers, body=body)
    except CallError as e:
        if e.kind == "invalid-address":
            text = f"invalid address {address}: {e.detail}"
        elif e.kind == "reentrant":
            text = f"call to {address} would re-enter an actor already in this call chain"
        elif e.kind == "too-large":
            text = f"call to {address}: body too large"
        elif e.kind == "timeout":
            text = f"call to {address} timed out"
        elif e.kind == "failed":
            text = f"call to {address} failed: {e.detail}"
        else:
            raise
        raise CallFailed(text) from None
    return r.status, list(r.header_list), bytes(r.body)
