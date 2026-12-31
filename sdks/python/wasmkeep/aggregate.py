"""The client of an aggregation tree (ADR 0047): adds spread over leaf actors
that pass their sums up to a root.

The node classes (leaf, sum, directory) are Rust or TypeScript
(docs/build/languages.md); this client speaks their `wasmkeep-aggregate/v1/` wire,
which every SDK writes the same, over `actors.call`.

```python
from wasmkeep import aggregate

views = aggregate.Client("views", route=aggregate.Leaves(8))
views.add(client_ip, [("total", 1), ("page:home", 1)])
[total] = views.read(["total"])        # Total(count, sum), or None
```

An add that the leaf provably never ran (its queue was full, or it refused
the add before writing it) goes to the next leaf, once: any leaf is the right
leaf. An add that may have run (a timeout, a failed call, an answer the host
marks as of unknown outcome) is never sent again, since it would count twice.
"""

import re
from dataclasses import dataclass
from typing import List, Optional, Sequence, Tuple, Union

from . import directory
from ._call import CallFailed, call_with_headers, outcome_unknown
from .wire import U64_MAX, Data, Reader, Writer, lossy

__all__ = ["AggregateError", "Client", "Directory", "Leaves", "Page", "Snapshot", "Stats", "Total", "leaf_for"]

PREFIX = "/wasmkeep-aggregate/v1/"
MAX_LEAVES = 4096
_I64_MIN, _I64_MAX = -(1 << 63), (1 << 63) - 1
_NAME = re.compile(r"[a-z0-9_-]{1,48}", re.ASCII)
_CONTROL = re.compile("[\x00-\x1f\x7f-\x9f]")
_INDEX = re.compile(r"(0|[1-9][0-9]{0,5})", re.ASCII)


class AggregateError(Exception):
    """Why a call to the tree failed, as `kind`: "invalid" (a bad name,
    series or count; a reply that does not decode), "forbidden", "conflict"
    (a setup to fewer leaves than the tree has), "full" (the leaf's series
    are full, and the next leaf's for an add), or "call" (the call failed,
    or the node answered another status: an add's outcome is then unknown,
    it may have been counted)."""

    def __init__(self, kind: str, message: Optional[str] = None):
        super().__init__(message or kind)
        self.kind = kind


def _invalid() -> AggregateError:
    return AggregateError("invalid", "invalid aggregation request or reply")


@dataclass
class Total:
    """A series' add count and signed sum, each saturating."""

    count: int
    sum: int


@dataclass
class Page:
    """A page of series in byte order; `more`: ask again after the last."""

    entries: List[Tuple[str, Total]]
    more: bool


@dataclass
class Stats:
    """A node's own counters (the root's, from `Client.stats`)."""

    children: int
    batches_applied: int
    repeats_skipped: int
    gaps: int
    batches_missed: int
    saturations: int
    unconfirmed: int
    series: int
    wanted: int
    reached: int


class Leaves:
    """Picks leaf `(point * n) >> 64` of `n` leaves, with no call. A power of
    two spreads best."""

    def __init__(self, n: int):
        self.n = n


class Snapshot:
    """Picks the leaf a copy of the tree's map names, with no call."""

    def __init__(self, m: directory.Map):
        self.map = directory.Map(m.version, list(m.entries))


class Directory:
    """Asks the tree's directory for each add's leaf: one more call per add."""


Route = Union[Leaves, Snapshot, Directory]


def leaf_for(point: int, n: int) -> int:
    """The leaf `Leaves(n)` picks for a point."""
    if isinstance(n, bool) or not isinstance(n, int) or n < 1 or n > MAX_LEAVES:
        raise _invalid()
    return (point * n) >> 64


def _name_ok(s: str) -> bool:
    return isinstance(s, str) and _NAME.fullmatch(s) is not None


def _text_ok(s: str, most: int) -> bool:
    return isinstance(s, str) and len(s.encode("utf-8", "surrogatepass")) <= most and not _CONTROL.search(s) and _utf8(s)


def _utf8(s: str) -> bool:
    try:
        s.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _series_ok(s: str) -> bool:
    return isinstance(s, str) and s != "" and _text_ok(s, 128)


def outcome(address: str, result) -> Tuple[Optional[bytes], Optional[AggregateError], bool]:
    """A call's answer, `(status, header pairs, body)`, or its failure (a
    `CallFailed`) as the client reports it: the body or the error, and
    whether an add tries the next leaf after it. Only when the leaf never
    ran the add: its queue was full (the host's `callee overloaded` on this
    node, or 429 from another node) or it refused the add before writing it
    (503: the leaf's series are full, or the host refused before the event
    ran). An answer the host marks `x-wasmkeep-outcome: unknown`, a call that
    failed otherwise or timed out may have been applied: never retried."""
    if isinstance(result, CallFailed):
        text = str(result)
        # The host's words for a full queue on this node (`actors.call`).
        return None, AggregateError("call", text), text == f"call to {address} failed: callee overloaded"
    status, headers, body = result
    unknown = outcome_unknown(headers)
    if status in (200, 204):
        return body, None, False
    if status == 503:
        if unknown:
            return None, AggregateError("call", f"aggregate answered 503 of unknown outcome: {lossy(body)}"), False
        return None, AggregateError("full", lossy(body)), True
    if status == 400:
        return None, (AggregateError("invalid", lossy(body)) if lossy(body) else _invalid()), False
    if status == 403:
        return None, AggregateError("forbidden", lossy(body)), False
    if status == 409:
        return None, AggregateError("conflict", lossy(body)), False
    # 429: the queue of a leaf on another node was full; never when the host
    # says the outcome is unknown.
    return None, AggregateError("call", f"aggregate answered {status}: {lossy(body)}"), status == 429 and not unknown


def encode_add(amounts: Sequence[Tuple[str, int]]) -> bytes:
    """An add's body: the count, then each series and its amount's
    two's-complement bits."""
    w = Writer().u64(len(amounts))
    for s, v in amounts:
        w.bytes(s.encode()).u64(v & U64_MAX)
    return w.finish()


def _num(r: Reader) -> int:
    v = r.u64()
    if v is None:
        raise _invalid()
    return v


def _signed(v: int) -> int:
    return v - (1 << 64) if v >= 1 << 63 else v


def _total(r: Reader) -> Total:
    count = _num(r)
    return Total(count, _signed(_num(r)))


# A v1 decoder reads the fields it knows, in order, and ignores every byte
# after them (a later version's optional fields); a body that ends inside a
# field is invalid.


def decode_read_reply(body: bytes, asked: int) -> List[Optional[Total]]:
    """`read`'s answer for `asked` series: each present (1, then its total)
    or absent (0)."""
    r = Reader(body)
    out: List[Optional[Total]] = []
    for _ in range(asked):
        present = _num(r)
        if present > 1:
            raise _invalid()
        out.append(_total(r) if present == 1 else None)
    return out


def decode_list_reply(body: bytes, limit: int) -> Page:
    """`list`'s answer for a `limit`: whether more follow, then the series."""
    r = Reader(body)
    more, n = _num(r), _num(r)
    if more > 1 or n > limit:
        raise _invalid()
    entries = []
    for _ in range(n):
        name = r.bytes()
        if name is None:
            raise _invalid()
        try:
            s = name.decode("utf-8")
        except UnicodeDecodeError:
            raise _invalid() from None
        entries.append((s, _total(r)))
    return Page(entries, more == 1)


def decode_stats(body: bytes) -> Stats:
    """`stats`' answer: its ten counters in order."""
    r = Reader(body)
    return Stats(*[_num(r) for _ in range(10)])


class Client:
    """Reaches one tree. Usable from a front and from an actor."""

    def __init__(
        self,
        tree: str,
        route: Optional[Route] = None,
        leaf_class: str = "leaf",
        sum_class: str = "sum",
        directory_class: str = "directory",
    ):
        """`tree`: `a-z`, `0-9`, `_`, `-`, at most 48. `route`: `Leaves(1)` by
        default. The classes must be the nodes'."""
        classes = (leaf_class, sum_class, directory_class)
        if not _name_ok(tree) or not all(_name_ok(c) for c in classes) or len(set(classes)) != 3:
            raise _invalid()
        if not isinstance(route, (Leaves, Snapshot, Directory, type(None))):
            raise _invalid()
        self.tree = tree
        self.route = route if route is not None else Leaves(1)
        self._leaf, self._sum, self._dir = classes

    def _leaf_address(self, n: int) -> str:
        return f"{self._leaf}/{self.tree}.{n}"

    def _root(self) -> str:
        return f"{self._sum}/{self.tree}"

    def _attempt(self, address: str, op: str, body: bytes):
        try:
            result = call_with_headers(address, "POST", PREFIX + op, {}, body)
        except CallFailed as e:
            result = e
        return outcome(address, result)

    def _call(self, address: str, op: str, body: bytes = b"") -> bytes:
        reply, error, _ = self._attempt(address, op, body)
        if error is not None:
            raise error
        return reply  # type: ignore[return-value]

    def _leaf_at(self, p: int) -> Tuple[str, int]:
        """The leaf `p` routes to, and where the next leaf's range starts in
        the map the route reads (0 after the last entry)."""
        route = self.route
        if isinstance(route, Leaves):
            return self._leaf_address(leaf_for(p, route.n)), 0
        if isinstance(route, Snapshot):
            try:
                e = route.map.lookup(p)
            except directory.DirectoryError:
                raise _invalid() from None
        else:
            # Any failure of the directory's lookup is a failed call.
            try:
                e, _ = directory.Client(f"{self._dir}/agg:{self.tree}").lookup(p)
            except (directory.DirectoryError, CallFailed) as err:
                raise AggregateError("call", str(err)) from None
        # A map must still name a leaf of this tree and these classes.
        prefix = f"{self._leaf}/{self.tree}."
        if not e.target.startswith(prefix):
            raise _invalid()
        index = e.target[len(prefix) :]
        if not _INDEX.fullmatch(index) or int(index) >= MAX_LEAVES:
            raise _invalid()
        return e.target, e.hi if e.hi is not None else 0

    def _next_leaf(self, p: int, first: str, next_point: int) -> Optional[str]:
        """The leaf an add tries once after `first` did not run it: the next
        leaf in the order of points, wrapping after the last; None when the
        tree has one leaf, or when that leaf cannot be found."""
        try:
            if isinstance(self.route, Leaves):
                n = self.route.n
                nxt = self._leaf_address((leaf_for(p, n) + 1) % n)
            else:
                nxt, _ = self._leaf_at(next_point)
        except AggregateError:
            return None
        return None if nxt == first else nxt

    def _add(self, key: Data, amounts: Sequence[Tuple[str, int]], durable: bool) -> None:
        amounts = list(amounts)
        if not 1 <= len(amounts) <= 64:
            raise _invalid()
        for s, v in amounts:
            if not _series_ok(s) or isinstance(v, bool) or not isinstance(v, int) or not _I64_MIN <= v <= _I64_MAX:
                raise _invalid()
        p = directory.point(key)
        address, next_point = self._leaf_at(p)
        op = "add-durable" if durable else "add"
        body = encode_add(amounts)
        _, first, retry = self._attempt(address, op, body)
        if first is None:
            return
        if retry:
            # The leaf never ran the add: the next one gets it, once, and its
            # answer is the add's. A failure to find that leaf leaves the
            # first answer.
            nxt = self._next_leaf(p, address, next_point)
            if nxt is not None:
                self._call(nxt, op, body)
                return
        raise first

    def add(self, key: Data, amounts: Sequence[Tuple[str, int]]) -> None:
        """Adds each `(series, amount)` once to the leaf `key` routes to
        (1 to 64 amounts; amounts are signed 64-bit)."""
        self._add(key, amounts, False)

    def add_durable(self, key: Data, amounts: Sequence[Tuple[str, int]]) -> None:
        """Like `add`, answered once the bucket holds the add (and every
        earlier add of that leaf)."""
        self._add(key, amounts, True)

    def setup(self, leaves: int) -> None:
        """Grows the tree to `leaves` leaves (once, or to grow); a smaller
        count is a "conflict"."""
        leaf_for(0, leaves)
        self._call(self._root(), "setup", Writer().u64(leaves).finish())

    def read(self, series: Sequence[str]) -> List[Optional[Total]]:
        """The root's totals, late by a flush or two; None for a series never
        seen. At most 1,024 series."""
        series = list(series)
        if len(series) > 1024 or not all(_series_ok(s) for s in series):
            raise _invalid()
        w = Writer().u64(len(series))
        for s in series:
            w.bytes(s.encode())
        return decode_read_reply(self._call(self._root(), "read", w.finish()), len(series))

    def list(self, prefix: str = "", after: Optional[str] = None, limit: int = 100) -> Page:
        """Series starting with `prefix`, in byte order, after `after`; at
        most `limit` (1 to 1,024)."""
        if (
            not _text_ok(prefix, 128)
            or (after is not None and not _series_ok(after))
            or isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= 1024
        ):
            raise _invalid()
        w = Writer().bytes(prefix.encode()).bytes((after or "").encode()).u64(limit)
        return decode_list_reply(self._call(self._root(), "list", w.finish()), limit)

    def stats(self) -> Stats:
        """The root's own counters (not collected from descendants)."""
        return decode_stats(self._call(self._root(), "stats"))
