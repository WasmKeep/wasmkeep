"""The front's half of a room in the browser: `room.serve`. What it decides is
pure (`decide`) and shared with every SDK
(crates/wasmkeep-sdk/src/broadcast/serve-vectors.txt)."""

import json
import re
import sys
from dataclasses import dataclass
from typing import Any, Callable, List, NamedTuple, Optional, Sequence, Tuple
from urllib.parse import unquote_to_bytes

# The rows of a page at most, and the bytes of a text.
_PAGE = 256
TEXT = 65536
_MOST = (1 << 53) - 1
_ROOM = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}")
_WHOLE = re.compile(r"[0-9]{1,16}")


class Facts(NamedTuple):
    """What the handler looks at in a request."""

    method: str
    # Path and query.
    target: str
    # What the host says that it opens (`x-wasmkeep-upgrade`).
    upgrade: Optional[str]
    origin: Optional[str]
    host: Optional[str]
    # The front's own scheme is https, as the proxy says.
    https: bool
    # The `Content-Type`.
    content: Optional[str]


@dataclass
class Ask:
    """What a room is asked."""

    room: str
    op: str
    name: str
    after: Optional[Tuple[int, int]]
    limit: int


@dataclass
class Decision:
    """`do`: "else" (not for a room), "status" (with `why`, and `fault`: what is
    wrong with what the app said), "preflight" (the browser's question before
    the page's request, of `method`) or "ask"."""

    do: str
    status: int = 0
    why: str = ""
    fault: Optional[str] = None
    method: str = ""
    ask: Optional[Ask] = None
    # A page of another, allowed site reads the answer.
    shared: bool = False


def decide(at: str, allowed: Sequence[str], facts: Facts, who: Callable[[str], Any]) -> Decision:
    """All that the handler decides, and in this order: whose request it is, the
    room's name (404), the method (405, or the answer to a preflight), the query
    (400), the page's site (403), who asks (401, 403, or 500 where the app says
    nothing usable), and what they may do (426, 403, 415). `who` is asked once at
    most, and never for a page of a site that is not allowed."""
    path = facts.target.split("?", 1)[0]
    name, _, op = path[len(at) :].partition("/")
    if not path.startswith(at) or op not in ("join", "history", "publish"):
        return Decision("else")
    listed = facts.origin is not None and facts.origin in allowed
    # A WebSocket is not subject to CORS.
    shared = listed and op != "join"

    def status(status: int, why: str = "", fault: Optional[str] = None) -> Decision:
        return Decision("status", status, why, fault, shared=shared)

    room = _decoded(name)
    if room is None or not _ROOM.fullmatch(room):
        return status(404)
    method = "POST" if op == "publish" else "GET"
    if facts.method != method:
        if facts.method == "OPTIONS" and shared:
            return Decision("preflight", method=method, shared=shared)
        return status(405)
    page = _page(op, facts.target)
    if page is None:
        return status(400)
    if facts.origin is not None and not listed and not _own(facts.origin, facts):
        return status(403, "another site\n")
    access = who(room)
    # Not a bool, which is a number here.
    if type(access) is int and access in (401, 403):
        return status(access)
    fault = _fault(access)
    if fault is not None:
        return status(500, fault=fault)
    if op == "join" and facts.upgrade not in ("websocket", "channel"):
        return status(426, "a WebSocket\n")
    if op == "publish" and access.get("write") is not True:
        return status(403)
    # A form of another site cannot send this without the browser's question.
    if op == "publish" and not _is_json(facts.content):
        return status(415, "content-type: application/json\n")
    return Decision("ask", ask=Ask(room, op, access["name"], *page), shared=shared)


def _fault(access: Any) -> Optional[str]:
    """What is wrong with what the app's `who` gave, or None."""
    if hasattr(access, "__await__"):
        close = getattr(access, "close", None)
        if close:
            # Never run: without this Python warns of it as well.
            close()
        return "`who` gave a coroutine: a front waits for none, so answer at once and without `async`"
    name = access.get("name") if isinstance(access, dict) else None
    if isinstance(name, str) and name:
        return None
    return '`who` gave none of 401, 403 and {"name": ...}'


def _decoded(s: str) -> Optional[str]:
    if re.search("%(?![0-9a-fA-F]{2})", s):
        return None
    try:
        return unquote_to_bytes(s).decode()
    except UnicodeDecodeError:
        return None


def _arg(target: str, name: str) -> Optional[str]:
    """The first `name` in the query, as it stands: nothing in it is decoded.
    Without a `=` it is there, and empty."""
    for pair in target.partition("?")[2].split("&"):
        key, _, value = pair.partition("=")
        if key == name:
            return value
    return None


def _whole(s: Optional[str]) -> Optional[int]:
    # `int` takes spaces, signs, `_` and the digits of every script.
    if s is None or not _WHOLE.fullmatch(s):
        return None
    n = int(s)
    return n if n <= _MOST else None


def _page(op: str, target: str) -> Optional[Tuple[Optional[Tuple[int, int]], int]]:
    """The position and the rows that the query asks for, or None."""
    e: Optional[str]
    n: Optional[str]
    if op == "join":
        e, n = _arg(target, "e"), _arg(target, "n")
    else:
        e, n = _arg(target, "after"), None
        if e is not None and "." in e:
            e, _, n = e.partition(".")
    asked = _arg(target, "limit")
    limit = _PAGE if asked is None else _whole(asked)
    if limit is None:
        return None
    after = None
    if e is not None or n is not None:
        epoch, number = _whole(e), _whole(n)
        if epoch is not None and n == "-1":
            # A browser client before 0.26 could come to hold `n = -1`, after a reset in a
            # room with no message. It is before every position: the join has none, and the
            # history is asked from 0.0, which the room answers with a reset that puts the
            # page right.
            return (None if op == "join" else (0, 0)), max(1, min(limit, _PAGE))
        if epoch is None or number is None:
            return None
        after = (epoch, number)
    return after, max(1, min(limit, _PAGE))


def _lower(s: str) -> str:
    """ASCII alone: `str.lower` makes a `k` of the Kelvin sign."""
    return re.sub("[A-Z]+", lambda m: m.group().lower(), s)


def _own(origin: str, facts: Facts) -> bool:
    """Whether `origin` is the front's own site. A page that came over http is
    not, where the front is behind https: anybody on the way can write it."""
    scheme, slashes, at = _lower(origin).partition("://")
    if not slashes or not at or facts.host is None:
        return False
    return (scheme == "https" or (scheme == "http" and not facts.https)) and at == _lower(facts.host)


def _is_json(content: Optional[str]) -> bool:
    return content is not None and _lower(content.split(";", 1)[0].strip(" \t")) == "application/json"


def message(sent: bytes) -> Optional[Tuple[str, str]]:
    """The id and the text of a publish, or None. As strict as the other SDKs: no
    key twice, no half character, not too deep, not too many members."""
    try:
        text = sent.decode()
        if _depth(text) > 16:
            return None
        # A number's value is nothing to us, and `int` refuses a long one.
        m = json.loads(text, object_pairs_hook=_members, parse_constant=_no, parse_int=len, parse_float=len)
        id, body = m.get("id"), m.get("body")
        if not isinstance(id, str) or not isinstance(body, str):
            return None
        return (id, body) if 1 <= len(id.encode()) <= 64 and 1 <= len(body.encode()) <= TEXT else None
    except (ValueError, AttributeError):
        # No UTF-8, no JSON, or no object.
        return None


def _depth(text: str) -> int:
    """How deep it nests: before it is read, since the reader goes down with it."""
    deepest = now = 0
    # A string that does not end goes to the end of the text, so each is read once.
    strings = r'"[^"\\]*(?:\\.[^"\\]*)*(?:"|\\?\Z)'
    for c in re.findall(r"[\[\]{}]", re.sub(strings, "", text, flags=re.DOTALL)):
        now += 1 if c in "[{" else -1
        deepest = max(deepest, now)
    return deepest


def _members(pairs: List[Tuple[str, Any]]) -> dict:
    out = dict(pairs)
    if len(out) != len(pairs) or len(out) > 64:
        raise ValueError("a key twice, or too many")
    # A lone surrogate has no UTF-8: also where nobody reads it.
    _utf8(list(out.items()))
    return out


def _utf8(value: Any) -> None:
    if isinstance(value, str):
        value.encode()
    elif isinstance(value, (list, tuple)):
        for v in value:
            _utf8(v)


def _no(word: str) -> None:
    raise ValueError(word)


def log(line: str) -> None:
    print(line, file=sys.stderr)
