"""Redis and Valkey through a binding the app declares (ADR 0032): one command
(`command`), several in one round trip (`pipeline`), or several run together as
`MULTI` ... `EXEC` (`atomic`), on a connection the node keeps in a pool. The app
names the binding (`[connections.cache]` with `kind = "redis"` in
`wasmkeep.toml`); the node holds the URL and its password, and never hands them
over.

```python
from wasmkeep import redis

# A write keyed by the caller's request: run again after an unknown outcome, it
# lands once.
redis.command("cache", ["SET", f"session:{id}", token, "NX", "EX", 3600])
name = redis.text(redis.command("cache", ["HGET", "user:1", "name"]))

visits, _ = redis.atomic("cache", [["INCR", "visits"], ["EXPIRE", "visits", 60]])
```

**What an error means** (`RedisError`): `safe_to_retry` when nothing of the call
reached the server (`unavailable`); `unknown_outcome` when what it changes may
have happened (`timeout`, `unknown-outcome`, `too-large`, and `server` only for
scripts and functions). The host never sends a command twice: a retry is the
caller's, and a write retried after an unknown outcome must be keyed (`SET key
value NX`).

A module of its own, never imported by `wasmkeep`: `python -m wasmkeep build`
gives a component `wasmkeep:connect/redis` only when the app imports this
module. One that does is deployed only once every node of the app carries the
Redis connector.
"""

from typing import Any, List, Optional, Sequence, Union

from ._connect import connect_error, describe, missing
from ._connect import host as _call

# As in wasmkeep/__init__.py: these exist only inside a component.
try:
    from wit_world.imports import redis as _redis
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _redis = _Outside()
except ImportError as _narrow:
    raise missing("redis", "Redis") from _narrow

__all__ = ["REDIS_ERROR_KINDS", "RedisError", "ReplyError", "atomic", "command", "pipeline", "text"]


class ReplyError(str):
    """An error in the place of a reply: what one command of a `pipeline` or an
    `atomic` answered, or an item of a script's table. Its text is the server's
    first word (when it is 1 to 16 letters `A-Z`, else `ERR`) and the node's own
    text: match on the first word, never on the rest."""


# A reply: None (a key that does not exist); a str for a simple string (`OK`);
# an int; a float or a bool (RESP3's, for a later release); bytes for a bulk
# string, as the server stored it (`text` decodes it); a list for an array; a
# list of pairs for a map, in the server's order; and a ReplyError.
Reply = Union[None, str, int, float, bool, bytes, List[Any], ReplyError]

# One argument: a str (sent as UTF-8), bytes, or a number (sent as its text:
# `["EXPIRE", "k", 60]`).
Arg = Union[str, bytes, bytearray, memoryview, int, float]

# The kinds of `RedisError`.
REDIS_ERROR_KINDS = ("server", "not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large")


class RedisError(Exception):
    """Why a call failed (ADR 0032, section 10). `kind` is one of
    `REDIS_ERROR_KINDS`:

    - `server`: the server answered an error to `command` (`WRONGTYPE ...`): a
      plain command did not run; a script or a function may have written.
      `detail` follows the rule of `ReplyError`;
    - `not-allowed`: the binding does not exist, is not a Redis binding, this
      class is not listed, it has no URL, or the command was refused before
      anything was sent (a blocking command, one that changes the connection).
      In `atomic`, the server refused the block or a command while queueing:
      none of it ran;
    - `unavailable`: nothing of the call ran: safe to retry (`safe_to_retry`);
    - `timeout`: the deadline passed after the call was sent: an unknown
      outcome;
    - `unknown-outcome`: the connection broke once a byte may have left. In
      `atomic`, the block ran whole or not at all;
    - `too-large`: the request or the answer passed a limit. A request over a
      limit is not sent; an answer over a limit is read after the commands ran:
      only the replies are lost.

    `unknown_outcome`: what the call changes may have happened: run it again
    only if it is keyed."""

    def __init__(self, kind: str, detail: str = "", unknown_outcome: bool = False):
        texts = {"timeout": "timeout: the call may have run", "too-large": "too large: the commands may have run"}
        super().__init__(texts.get(kind) or describe(kind, detail))
        self.kind = kind
        self.detail = detail
        self.unknown_outcome = unknown_outcome

    @property
    def safe_to_retry(self) -> bool:
        """Nothing of the call reached the server (`unavailable`): running it
        again cannot run it twice."""
        return self.kind == "unavailable"


_SCRIPTS = (b"EVAL", b"EVALSHA", b"EVAL_RO", b"EVALSHA_RO", b"FCALL", b"FCALL_RO")


def _lifted(e, name) -> RedisError:
    """The WIT `error` of a command called `name`, or the `connect-error` of
    several, as a `RedisError`."""
    if type(e).__name__ == "Error_Server":
        return RedisError("server", e.value, name.upper() in _SCRIPTS)
    kind, detail = connect_error(e.value if type(e).__name__ == "Error_Connect" else e)
    return RedisError(kind, detail, kind in ("timeout", "unknown-outcome", "too-large"))


def _arg(a: Arg) -> bytes:
    if isinstance(a, str):
        return a.encode()
    if isinstance(a, (int, float)) and not isinstance(a, bool):
        return str(a).encode()
    if isinstance(a, (bytes, bytearray, memoryview)):
        return bytes(a)
    raise TypeError(f"not a command argument: {type(a).__name__}")


def _tree(nodes) -> Reply:
    """The tree of a reply's nodes: an array or a map is followed by its
    children (two for each pair of a map). A list cut short reads as far as it
    goes. Iterative, so a deeply nested reply cannot exhaust the stack."""
    root: List[Any] = []
    # Open containers: where their values go, how many they still take.
    into = [[root, 1]]
    maps = []
    for n in nodes:
        while len(into) > 1 and into[-1][1] == 0:
            into.pop()
        if into[-1][1] == 0:
            break
        into[-1][1] -= 1
        case = type(n).__name__
        value: Any = None
        if case in ("Node_Array", "Node_Map"):
            value = []
            into[-1][0].append(value)
            into.append([value, n.value * (2 if case == "Node_Map" else 1)])
            if case == "Node_Map":
                maps.append(value)
            continue
        if case == "Node_Error":
            value = ReplyError(n.value)
        elif case != "Node_Nil":
            value = bytes(n.value) if case == "Node_Bulk" else n.value
        into[-1][0].append(value)
    for m in maps:
        m[:] = [(m[i], m[i + 1] if i + 1 < len(m) else None) for i in range(0, len(m), 2)]
    return root[0] if root else None


def command(binding: str, args: Sequence[Arg], *, timeout_ms: Optional[int] = None) -> Reply:
    """One command, its name first: `["SET", "k", "v", "NX"]`. `timeout_ms`:
    2,000 by default, never past the event's deadline. Raises a `RedisError`
    (`server` when the server answered an error)."""
    wire = [_arg(a) for a in args]
    name = wire[0] if wire else b""
    return _tree(_call(_lifted, name, _redis.command, binding, wire, _redis.Options(timeout_ms)).nodes)


def _several(f, binding, commands, timeout_ms) -> List[Reply]:
    wire = [[_arg(a) for a in c] for c in commands]
    replies = _call(_lifted, b"", f, binding, wire, _redis.Options(timeout_ms))
    return [ReplyError(r.value) if type(r).__name__ == "Err" else _tree(r.value.nodes) for r in replies]


def pipeline(binding: str, commands: Sequence[Sequence[Arg]], *, timeout_ms: Optional[int] = None) -> List[Reply]:
    """Several commands in one round trip, in order, not atomic: another
    client's command can run between two of them. One reply each, or the
    server's error as a `ReplyError`. A refused command refuses the whole call
    before anything is sent. At most 100 commands. Raises a `RedisError`."""
    return _several(_redis.pipeline, binding, commands, timeout_ms)


def atomic(binding: str, commands: Sequence[Sequence[Arg]], *, timeout_ms: Optional[int] = None) -> List[Reply]:
    """Several commands as `MULTI` ... `EXEC`: run together, with no other
    client's command between them. One reply each, or the server's error as a
    `ReplyError`. As in Redis, a command that fails at run time does not undo
    the others; one refused while queueing runs none of them (`not-allowed`). At
    most 100 commands. Raises a `RedisError`."""
    return _several(_redis.atomic, binding, commands, timeout_ms)


def text(reply: Reply) -> Optional[str]:
    """A bulk or a simple string as text; None for any other reply, or bytes
    that are not UTF-8."""
    if isinstance(reply, bytes):
        try:
            return reply.decode()
        except UnicodeDecodeError:
            return None
    return reply if isinstance(reply, str) and not isinstance(reply, ReplyError) else None
