"""The client of a big room (ADR 0040): one ordered stream for more sockets than
one actor holds. The room, its pusher, edges, relays and directory are classes in
Rust or TypeScript (docs/designing-for-hot-actors.md); this module publishes into
a room and reads its history over `actors.call`.

```python
from wasmkeep import room

lobby = room.Client("room/lobby")
# Keyed by the caller's request: published again after a failure, it is kept once.
[at] = lobby.publish([room.Publish("hello", id=key)])

page = lobby.history(after=at)
for m in page.messages:
    m.position.n, m.body
```

A browser joins through a front (wasmkeep.front), which hands its WebSocket to
the edge that has the client:

```python
if is_websocket(req):
    # Authorize the client first.
    return lobby.join("directory/bg:lobby", client)
```
"""

from dataclasses import dataclass
from typing import List, Optional, Sequence, Union

from . import Response, actors
from ._call import CallFailed, call, one_of_many
from ._request import encode_name
from .directory import DirectoryError, decode_lookup_reply, point
from .front import hand_off
from .wire import Reader, Writer

__all__ = ["CallFailed", "Client", "Disconnected", "Epoch", "History", "Message", "Position", "Publish", "RoomError", "joined", "pusher_of"]

PREFIX = "/wasmkeep-room/v1/"
POKE = "/wasmkeep-pusher/v1/poke"
DISCONNECT = "/wasmkeep-pusher/v1/disconnect"
LOOKUP = "/wasmkeep-directory/v1/lookup"
# The last whole number that every browser has.
_BROWSER_MAX = (1 << 53) - 1


@dataclass(frozen=True)
class Position:
    """A place in the ordered stream: its epoch and its number."""

    e: int
    n: int


@dataclass(frozen=True)
class Epoch:
    """An epoch and the number before its first."""

    e: int
    base: int


@dataclass(frozen=True)
class Publish:
    """A message to publish: at most 64 KiB, and an id of at most 64 bytes. A
    room that still holds a message with this id keeps that one, and answers its
    position."""

    body: str
    id: Optional[str] = None


@dataclass(frozen=True)
class Message:
    """A message of the room; `at` is when it was published (ms since the Unix
    epoch)."""

    position: Position
    at: int
    id: Optional[str]
    body: str


@dataclass(frozen=True)
class History:
    """A page of the room's messages.

    - `head`: the room's last position;
    - `lost`: numbers of the reader's epoch above `base` were lost;
    - `reset`: the room no longer holds all that came after the reader's
      position: the page starts here, at the oldest it holds;
    - `more`: there is more after this page."""

    head: Position
    lost: Optional[Epoch]
    reset: Optional[Position]
    more: bool
    messages: List[Message]


@dataclass(frozen=True)
class Disconnected:
    """What `Client.disconnect` did, as the edges count it.

    - `closed`: connections of this client that were closed for good (4403);
    - `moved`: connections closed because the edge had slept since and no longer
      knew whose they were (4801). They join again by themselves within 2 s and
      miss nothing; this client is refused."""

    closed: int
    moved: int


class RoomError(Exception):
    """The room refused (`status`: 400 an invalid request, 503 it could not), or
    its answer is not one this SDK can read (None), or a `join` that cannot be
    made. A call that got no answer is a `CallFailed`."""

    def __init__(self, status: Optional[int] = None, message: Optional[str] = None):
        super().__init__(message or ("invalid room protocol" if status is None else f"room answered {status}"))
        self.status = status


def _num(r: Reader, most: Optional[int] = None) -> int:
    v = r.u64()
    if v is None or (most is not None and v > most):
        raise RoomError()
    return v


def _text(r: Reader) -> str:
    b = r.bytes()
    try:
        if b is not None:
            return b.decode()
    except UnicodeDecodeError:
        pass
    raise RoomError()


def _position(r: Reader) -> Position:
    return Position(_num(r), _num(r))


def _end(r: Reader) -> None:
    if not r.is_empty():
        raise RoomError()


def _after(w: Writer, after: Optional[Position]) -> Writer:
    w.u64(int(after is not None))
    return w if after is None else w.u64(after.e).u64(after.n)


def pusher_of(room: str) -> str:
    """The pusher of a room address: `room/lobby` has `pusher/lobby` (the class
    swapped, the name kept)."""
    return "pusher/" + (room.split("/", 1)[1] if "/" in room else room)


def joined(client: str, target: str, after: Optional[Position] = None) -> Response:
    """The answer that hands `client`'s socket to `target`, the edge of its
    point. For `Client.join`."""
    _named(client)
    class_name, slash, name = target.partition("/")
    if not class_name or not slash:
        raise RoomError(message="invalid join target")
    path = f"/?c={encode_name(client)}&p={point(client):016x}"
    if after is not None:
        if not (0 <= after.e <= _BROWSER_MAX and 0 <= after.n <= _BROWSER_MAX):
            raise RoomError(message="invalid browser position")
        path += f"&e={after.e}&n={after.n}"
    return hand_off(class_name, name, path)


def _named(client: str) -> None:
    # An edge takes a client without a name for one that has moved, and it would
    # join again for ever.
    if not client:
        raise RoomError(message="a client needs a name to join")


class Client:
    """Reaches one room (`class/name`); `pusher` is its pusher's address, when it
    is not `pusher_of` the room. Authorize what you publish first: the room
    takes it as it is. Never call it from an edge or a relay."""

    def __init__(self, address: str, pusher: Optional[str] = None):
        self.address = address
        self.pusher = pusher or pusher_of(address)

    def _call(self, op: str, w: Writer) -> bytes:
        status, reply = call(self.address, "POST", PREFIX + op, {}, w.finish())
        if status != 200:
            raise RoomError(status)
        return reply

    def join(self, directory: str, client: str, after: Optional[Position] = None) -> Response:
        """The answer that hands `client`'s WebSocket to the edge of the room
        that has it: return it from a front, to a request that `is_websocket`.
        Authorize the client first, and give it a name. A room that nobody
        opened before is made on its pusher's alarm, so a first join can fail
        until that ran; the reconnecting client tries again. Raises `RoomError`
        or `CallFailed`."""
        _named(client)
        lookup = Writer().u64(point(client)).finish()
        # The poke goes to the pusher (ADR 0040, section 13), which creates the group.
        found, _ = actors.call_many(
            [(directory, {"method": "POST", "path": LOOKUP, "body": lookup}), (self.pusher, {"method": "POST", "path": POKE})]
        )
        status, reply = one_of_many(directory, found)
        if status == 404:
            status, reply = call(directory, "POST", LOOKUP, {}, lookup)
        if status != 200:
            raise RoomError(status, f"join lookup answered {status}")
        try:
            entry, _ = decode_lookup_reply(reply)
        except DirectoryError:
            raise RoomError() from None
        return joined(client, entry.target, after)

    def disconnect(self, client: str) -> Disconnected:
        """Closes every connection that `client` has to the room, for an app that
        takes its access away. **Let the front refuse the client first:** a client
        that is closed joins again. For 30 s more the edge refuses it too, for a
        join that the front allowed a moment before; an edge that moves or
        restarts forgets that, so call again after 30 s where it matters. Raises
        `RoomError` if an edge was not reached: ask again. Or `CallFailed`."""
        if not client:
            raise RoomError(message="a client needs a name to be disconnected")
        status, reply = call(self.pusher, "POST", DISCONNECT, {}, Writer().bytes(client.encode()).finish())
        if status == 200:
            r = Reader(reply)
            done = Disconnected(_num(r), _num(r))
            _end(r)
            return done
        if status == 404:
            raise RoomError(404, "the room's pusher is from an SDK before 0.22 and disconnects nobody")
        said = ""
        if status in (501, 503):
            # It says what went wrong, and at which edge.
            try:
                said = reply.decode()
            except UnicodeDecodeError:
                pass
        raise RoomError(status, said or f"pusher answered {status}")

    def publish(self, messages: Sequence[Union[str, Publish]]) -> List[Position]:
        """Publishes 1 to 64 messages (at most 256 KiB in all), in order and
        together, and answers the position of each. After a failure they may be
        published: only messages with an id can be published again and be kept
        once. Raises `RoomError` or `CallFailed`."""
        w = Writer().u64(len(messages))
        for m in messages:
            m = Publish(m) if isinstance(m, str) else m
            w.u64(int(m.id is not None))
            if m.id is not None:
                w.bytes(m.id.encode())
            w.bytes(m.body.encode())
        r = Reader(self._call("publish", w))
        out = [_position(r) for _ in range(_num(r, 64))]
        # A 0.6.0 room answers no poke field.
        poke = not r.is_empty() and _num(r, 1) == 1
        _end(r)
        # The pusher went idle and asks for a poke (ADR 0040, section 13). One
        # that fails is ignored: its own alarm (at most 60 s) covers it.
        for _ in range(3 if poke else 0):
            try:
                if call(self.pusher, "POST", POKE, {}, Writer().u64(1).finish())[0] == 200:
                    break
            except CallFailed:
                pass
        return out

    def history(self, after: Optional[Position] = None, limit: int = 2000, last: Optional[int] = None) -> History:
        """The messages after `after` (`Position(1, 0)`: from the first), or the
        `last` ones: at most `limit` (1 to 2,000) and 256 KiB. With neither, the
        room's head and no message. Raises `RoomError` or `CallFailed`."""
        w = _after(Writer(), after).u64(limit).u64(int(last is not None))
        if last is not None:
            w.u64(last)
        r = Reader(self._call("history", w))
        head = _position(r)
        lost = Epoch(_num(r), _num(r)) if _num(r, 1) else None
        reset = _position(r) if _num(r, 1) else None
        more = _num(r, 1) == 1
        messages = []
        for _ in range(_num(r, 2000)):
            at, when = _position(r), _num(r)
            messages.append(Message(at, when, _text(r) if _num(r, 1) else None, _text(r)))
        _end(r)
        return History(head, lost, reset, more, messages)

    def history_json(self, after: Optional[Position] = None, limit: int = 256) -> bytes:
        """The page as the JSON that `@wasmkeep/sdk/room-client` reads in a
        browser, to answer unread: the room renders it, at most 256 messages and
        about 64 KiB of bodies. Raises `RoomError` or `CallFailed`."""
        return self._call("history-json", _after(Writer(), after).u64(limit))
