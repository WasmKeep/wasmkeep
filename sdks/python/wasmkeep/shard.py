"""The caller's side of a sharded map (ADR 0049): the names of a map's actors,
the refusals its shards send, the routes, and `Admin`, the operator's calls
that set a map up, split and merge it, move a boundary, report its status and
check it after a restore.

The shard, keeper and directory classes are Rust or TypeScript
(docs/languages.md); the key-value API on a map is `kv.MapClient`, which
routes with this module. Both speak the `wasmkeep-shard/v1/` wire over
`actors.call`.

```python
from wasmkeep import shard

admin = shard.Admin("kv", "users")
admin.setup(4)                     # repeat on ShardError "not-built"
op = admin.split(0, 1 << 59)       # behind the app's own access check
```
"""

import random
import re
import time
from dataclasses import dataclass, field
from typing import Callable, List, Optional, Sequence, Tuple, Union

from . import directory
from ._call import CallFailed, call
from .wire import U64_MAX, Reader, Writer, check_u64, lossy

__all__ = [
    "HINT_HEADER",
    "VERSION_HEADER",
    "MAX_CHECKED",
    "MAX_SHAPE",
    "RETRY_FOR_MS",
    "Admin",
    "Directory",
    "Io",
    "Line",
    "Names",
    "Refusal",
    "Report",
    "Shape",
    "ShardError",
    "Snapshot",
    "Step",
    "analyze",
    "encode_step",
    "repair_plan",
    "follows_hint",
    "parse_refusal",
    "shape_shard",
    "widest_cut",
]

PREFIX = "/wasmkeep-shard/v1/"
HINT_HEADER = "x-wasmkeep-shard-hint"
VERSION_HEADER = "wasmkeep-shard-version"
"""The response header with which a shard names, on every key request it
served (never on a refusal), the map version of the range that served it. A
response header: a caller of any release ignores it; a shard before 0.16.1
sends none."""
"""The request header with which a caller asks a shard to name, in a `409
moved`, the shard the range went to. Without it a shard never writes the
hint (a caller of an SDK before 0.16 reads any byte after the version as a
malformed refusal)."""
MAX_SHAPE = directory.MAX_ENTRIES
RETRY_FOR_MS = 10_000
MAX_CHECKED = 65535
# How a keeper of 0.19 begins the answer with which it asks `setup` for more.
_ASK_FIRST_SHARD = "ask the first shard whether the map has lived"
_SETUP_FOR_MS = 20_000
_I64_MAX = (1 << 63) - 1
_MAP = re.compile(r"[a-z0-9_-]{1,48}", re.ASCII)
_CLASS_BAD = re.compile("[/\x00-\x1f\x7f-\x9f]")
_NUMBER = re.compile(r"0|[1-9][0-9]*", re.ASCII)


class ShardError(Exception):
    """Why a call to a map failed, as `kind`: "closed" (a key's range stayed
    closed for the whole retry time), "not-built" (setup or a boundary move
    did not finish in its time: run it again), "busy" (a change is in
    progress), "refused", "forbidden", "conflict" (asked before with other
    arguments), "invalid", "storage" or "call"."""

    def __init__(self, kind: str, message: Optional[str] = None):
        super().__init__(message or kind)
        self.kind = kind


def _invalid() -> ShardError:
    return ShardError("invalid", "invalid shard request or reply")


def answer_error(status: int, body: bytes) -> ShardError:
    """The error of an admin call's answer other than 200."""
    text = lossy(body)
    if status == 400:
        return ShardError("invalid", text)
    if status == 403:
        return ShardError("forbidden", text)
    if status == 409:
        if text.startswith("busy"):
            return ShardError("busy", text)
        if text.startswith("conflict"):
            return ShardError("conflict", text)
        return ShardError("refused", text)
    return ShardError("call", text)


# ------------------------------------------------------------------- names


def _class_ok(s: str) -> bool:
    return isinstance(s, str) and s != "" and len(s.encode("utf-8", "surrogatepass")) <= 256 and not _CLASS_BAD.search(s)


@dataclass(frozen=True)
class Names:
    """A map's actors: the keeper `<class>/<map>`, the shards
    `<class>/<map>.<n>`, its directory `<directory class>/shard:<map>`."""

    class_name: str
    map: str
    directory_class: str = "directory"

    def validate(self) -> None:
        if not isinstance(self.map, str) or not _MAP.fullmatch(self.map) or not _class_ok(self.class_name) or not _class_ok(self.directory_class):
            raise _invalid()

    def shard(self, n: int) -> str:
        return f"{self.class_name}/{self.map}.{n}"

    def keeper(self) -> str:
        return f"{self.class_name}/{self.map}"

    def directory(self) -> str:
        return f"{self.directory_class}/shard:{self.map}"

    def shard_number(self, address: str) -> Optional[int]:
        """The number of the shard of this map at `address`, or None (a
        number in canonical decimal, at most 2^63 - 1)."""
        prefix = self.keeper() + "."
        if not address.startswith(prefix):
            return None
        s = address[len(prefix) :]
        if not _NUMBER.fullmatch(s):
            return None
        n = int(s)
        return n if n <= _I64_MAX else None


# ---------------------------------------------------------------- refusals


@dataclass
class Refusal:
    """A shard's refusal of a key: "moved" (the key is not its: read the map;
    `version` is its map version, `hint` the shard the range went to when it
    names one, as advice) or "closed" (its range is moving: wait
    `delay_ms`)."""

    kind: str
    version: int = 0
    hint: Optional[str] = None
    delay_ms: int = 0


def parse_refusal(status: int, body: bytes) -> Optional[Refusal]:
    """A refusal from a shard's answer, with the hint of a `409 moved` when
    it carries one; None when the answer is not one (a key-value conflict,
    the host's own 503): it is the request's answer. Bytes after the fields
    this version knows are ignored, and a hint that is empty, cut off or not
    text is no hint."""
    r = Reader(body)
    tag, n = r.bytes(), r.u64()
    if tag is None or n is None:
        return None
    if status == 409 and tag == b"moved":
        h = r.bytes()
        hint = None
        if h:
            try:
                hint = h.decode("utf-8")
            except UnicodeDecodeError:
                hint = None
        return Refusal("moved", version=n, hint=hint)
    if status == 503 and tag == b"closed":
        return Refusal("closed", delay_ms=n)
    return None


def follows_hint(names: Names, refused_by: str, hint: str) -> bool:
    """Whether a caller goes to the shard a `409 moved` from `refused_by`
    names: another shard of the same map. The hint is advice; that shard
    checks its own rows as for any request."""
    return hint != refused_by and names.shard_number(hint) is not None


# ------------------------------------------------------------------- shape


def check_shape(n: int) -> int:
    if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= MAX_SHAPE:
        raise _invalid()
    return n


def shape_shard(n: int, p: int) -> int:
    """The shard the route `Shape(n)` picks for a point: the shard `setup(n)`
    gives the point to."""
    count = check_shape(n)
    check_u64(p, "point")
    owner = 0
    for j in range(63):
        i = 0 if j == 0 else p >> (64 - j)
        cut = (1 << j) + i
        if cut >= count:
            break
        if (p >> (63 - j)) & 1:
            owner = cut
    return owner


def widest_cut(m: directory.Map) -> Optional[Tuple[int, int]]:
    """The split setup makes next: the widest entry of at least two points
    (the lowest of equals), cut in its middle; None when none can be cut."""
    best = None
    for e in m.entries:
        width = (e.hi if e.hi is not None else 1 << 64) - e.lo
        if width >= 2 and (best is None or width > best[0]):
            best = (width, e)
    if best is None:
        return None
    e = best[1]
    return e.lo, (e.lo + (e.hi if e.hi is not None else 1 << 64)) // 2


# ------------------------------------------------------------------ routes


class Shape:
    """Guesses the shard `setup(n)` gave the key, with no call: right until
    the map is split or merged."""

    def __init__(self, n: int):
        self.n = n


class Snapshot:
    """Routes by a copy of the map, replaced from the directory when a shard
    says the map moved past it."""

    def __init__(self, m: directory.Map):
        self.map = directory.Map(m.version, list(m.entries))


class Directory:
    """Asks the directory for each key's shard: one more call per request
    (the default)."""


Route = Union[Shape, Snapshot, Directory]


@dataclass
class Io:
    """What the refusal loop reads and waits with: the clock, a sleep,
    randomness for the jitter, and the directory."""

    now_ms: Callable[[], int]
    sleep_ms: Callable[[int], None]
    random: Callable[[], int]
    lookup: Callable[[int], Tuple[directory.Entry, int]]
    entries: Callable[[], directory.Map]


def _directory_call(f):
    try:
        return f()
    except (directory.DirectoryError, CallFailed) as e:
        raise ShardError("call", f"directory: {e}") from None


def live_io(names: Names) -> Io:
    """The runtime's clock, sleep and randomness, and the map's directory."""
    d = directory.Client(names.directory())
    return Io(
        now_ms=lambda: int(time.time() * 1000),
        sleep_ms=lambda ms: time.sleep(ms / 1000),
        random=lambda: random.getrandbits(64),
        lookup=lambda p: _directory_call(lambda: d.lookup(p)),
        entries=lambda: _directory_call(d.entries),
    )


def target_of(names: Names, target: str) -> str:
    """Checks that the map names a shard of this map."""
    if names.shard_number(target) is None:
        raise ShardError("invalid", f"the map names {target}, not a shard of it")
    return target


class Served:
    """An attempt's result: the request's own answer."""

    def __init__(self, value):
        self.value = value


def routed(names: Names, route: Route, p: int, retry_for_ms: int, io: Io, attempt: Callable[[str], Union[Served, Refusal]]):
    """Sends a key request at point `p` by `route`, and follows the map
    through the shards' refusals for at most `retry_for_ms`. Only a refusal
    (the shard proves it did not run the request) is retried; an exception
    from `attempt` ends the request: a failed call is never sent again. A
    `moved` naming another shard of the map is followed once per request
    (advice). A moved past the map version this route knows reads the map
    again at once; otherwise the loop waits (a closed range's delay, capped,
    with jitter and a backoff to 800 ms), reads the map and tries again,
    until the time is up: then "closed". A `Snapshot` route's map is
    replaced when the loop reads it."""
    names.validate()
    deadline = io.now_ms() + retry_for_ms

    def read() -> Tuple[str, Optional[int]]:
        if isinstance(route, Snapshot):
            m = io.entries()
            route.map = m
            return target_of(names, m.lookup(p).target), m.version
        e, version = io.lookup(p)
        return target_of(names, e.target), version

    known: Optional[int] = None
    if isinstance(route, Shape):
        target = names.shard(shape_shard(route.n, p))
    elif isinstance(route, Snapshot):
        try:
            target = target_of(names, route.map.lookup(p).target)
        except directory.DirectoryError:
            raise _invalid() from None
        known = route.map.version
    else:
        target, known = read()
    wait, just_read, hinted, first = 50, False, False, True
    while True:
        # The retry time bounds every attempt after the first, whatever led
        # to it (a hint, a read of the map, a wait).
        if not first and io.now_ms() >= deadline:
            raise ShardError("closed")
        first = False
        reply = attempt(target)
        if isinstance(reply, Served):
            return reply.value
        a = reply
        # The hint, once per request: the shard it names checks its own rows.
        if a.kind == "moved" and a.hint is not None and not hinted and follows_hint(names, target, a.hint):
            hinted = True
            target = a.hint
            continue
        if a.kind == "moved" and not just_read and not isinstance(route, Directory) and (known is None or known < a.version):
            target, known = read()
            just_read = True
            continue
        now = io.now_ms()
        if now >= deadline:
            raise ShardError("closed")
        jitter = io.random() % (wait // 2 + 1)
        delay = min(a.delay_ms, 800) if a.kind == "closed" else 0
        io.sleep_ms(min(max(wait // 2 + jitter, delay), deadline - now))
        wait = min(wait * 2, 800)
        target, known = read()
        just_read = False


# ------------------------------------------------------------------ codecs
# A v1 decoder reads the fields it knows, in order, and ignores every byte
# after them; a body that ends inside a field is invalid.


class _R:
    def __init__(self, body: bytes):
        self.r = Reader(body)

    def num(self) -> int:
        v = self.r.u64()
        if v is None:
            raise _invalid()
        return v

    def bytes(self) -> bytes:
        v = self.r.bytes()
        if v is None:
            raise _invalid()
        return v

    def text(self) -> str:
        try:
            return self.bytes().decode("utf-8")
        except UnicodeDecodeError:
            raise _invalid() from None

    def opt(self) -> Optional[int]:
        n = self.num()
        return None if n == 0 else n - 1

    def hi(self, lo: int) -> Optional[int]:
        has, hi = self.num(), self.num()
        if has == 0 and hi == 0:
            return None
        if has == 1 and hi > lo:
            return hi
        raise _invalid()


def _put_hi(w: Writer, hi: Optional[int]) -> Writer:
    return w.u64(0).u64(0) if hi is None else w.u64(1).u64(hi)


def span(lo: int, hi: Optional[int]) -> str:
    """"lo-hi" in hex, "max" for 2^64."""
    return f"{lo:x}-{'max' if hi is None else format(hi, 'x')}"


def encode_ask(lo: int, hi: Optional[int], at: Optional[int] = None, keep: Optional[str] = None) -> bytes:
    """`start`'s body: split `[lo, hi)` at `at`, or merge it (`keep`: "left"
    or "right")."""
    w = _put_hi(Writer().u64(lo), hi)
    if at is not None:
        return w.u64(0).u64(at).finish()
    return w.u64(1).u64(1 if keep == "right" else 0).finish()


@dataclass
class Granted:
    """A change the keeper granted."""

    op: int
    source: str
    target: str
    state: str
    begun: int
    ended: Optional[int]


@dataclass
class KeeperStatus:
    """The keeper's view: the change in progress, the last op it ended, and
    the last 64 changes."""

    current: Optional[Granted]
    last_ended: int
    changes: List[Granted]
    # A keeper of 0.19 was put back, or its directory was, and begins no change
    # until a repair confirms it (ADR 0058).
    unconfirmed: bool = False


def _granted(r: _R) -> Granted:
    return Granted(r.num(), r.text(), r.text(), r.text(), r.num(), r.opt())


def decode_keeper_status(body: bytes) -> KeeperStatus:
    r = _R(body)
    current = _granted(r) if r.num() != 0 else None
    last_ended, n = r.num(), r.num()
    # At most the 64 a keeper lists are read; any after them are trailing bytes.
    changes = [_granted(r) for _ in range(min(n, 64))]
    # A keeper before 0.19 ends here.
    return KeeperStatus(current, last_ended, changes, r.r.u64() == 1)


@dataclass
class ChangeStatus:
    """A shard's change in progress, as `status` shows it."""

    source: bool
    op: Optional[int]
    request: bytes
    step: str
    round: int
    lo: int
    hi: Optional[int]
    peer: str
    delta: int
    stalled: bool
    closed_ms: int
    reopenings: int
    pages: int


@dataclass
class ShardStatus:
    """A shard's change, and the outcomes `(request, op, result)` of its last
    16 requests."""

    change: Optional[ChangeStatus]
    outcomes: List[Tuple[bytes, Optional[int], str]]


def decode_shard_status(body: bytes) -> ShardStatus:
    r = _R(body)
    has = r.num()
    change = None
    if has == 1:
        source, op, request, step, rnd, lo = r.num() == 1, r.opt(), r.bytes(), r.text(), r.num(), r.num()
        hi = r.hi(lo)
        change = ChangeStatus(source, op, request, step, rnd, lo, hi, r.text(), r.num(), r.num() == 1, r.num(), r.num(), r.num())
    elif has != 0:
        raise _invalid()
    n = r.num()
    # At most the 16 a shard lists are read; any after them are trailing bytes.
    return ShardStatus(change, [(r.bytes(), r.opt(), r.text()) for _ in range(min(n, 16))])


@dataclass
class RangeView:
    """One of a shard's ranges, as `inspect` shows it."""

    lo: int
    hi: Optional[int]
    state: str
    held: bool = False
    version: int = 0
    rows: Optional[int] = None
    bytes: Optional[int] = None


@dataclass
class ChangeView:
    """A shard's change row, as `inspect` shows it."""

    source: bool
    op: Optional[int]
    step: str
    kind: str
    lo: int
    hi: Optional[int]
    peer: str
    round: int = 0
    sealed: int = 0


@dataclass
class ShardView:
    """What a shard shows of itself to `inspect`."""

    held: bool
    version: int
    seen: int
    ended: int
    ranges: List[RangeView] = field(default_factory=list)
    change: Optional[ChangeView] = None

    def size(self) -> Optional[Tuple[int, int]]:
        """The store's rows and bytes over every range; None if it does not
        count them."""
        rows = size = 0
        for g in self.ranges:
            if g.rows is None or g.bytes is None:
                return None
            rows, size = min(rows + g.rows, U64_MAX), min(size + g.bytes, U64_MAX)
        return rows, size


def decode_shard_view(body: bytes) -> ShardView:
    r = _R(body)
    v = ShardView(r.num() == 1, r.num(), r.num(), r.num())
    n = r.num()
    for _ in range(min(n, 4096)):
        lo = r.num()
        hi = r.hi(lo)
        state = r.text()
        if state not in ("serving", "closed", "incoming", "aside"):
            raise _invalid()
        v.ranges.append(RangeView(lo, hi, state, r.num() == 1, r.num(), r.opt(), r.opt()))
    has = r.num()
    if has == 1:
        source, op, step, kind, lo = r.num() == 1, r.opt(), r.text(), r.text(), r.num()
        hi = r.hi(lo)
        v.change = ChangeView(source, op, step, kind, lo, hi, r.text(), r.num(), r.num())
    elif has != 0:
        raise _invalid()
    return v


# ------------------------------------------------------------------- check


@dataclass
class Line:
    """One line of a check's report: `kind` is no-number, no-map, no-keeper,
    silent, beyond, two, none, lost, incoming, unnamed, grant, ungranted,
    orphan, behind, aside, change or not-held; the fields it names are set.
    `stale`: a range a change past its seal moves, that its target serves
    from a history before the change (no row of it, not ended): the source
    `shard` holds the newer rows.
    `lost` (#786): a range a change past its commit moved, that no shard
    serves; the source `shard` has cleaned it or is cleaning it, and its
    target, put back by a restore to before it opened, holds no copy sealed
    in the source's round. str() is the
    line as report-vectors.txt writes it."""

    kind: str
    shard: int = 0
    lo: int = 0
    hi: Optional[int] = None
    shards: List[int] = field(default_factory=list)
    target: str = ""
    named: str = ""
    op: int = 0
    step: str = ""
    sealed: int = 0
    rows: Optional[int] = None

    def blocks(self) -> bool:
        """Whether the line makes the report unclean."""
        return self.kind not in ("aside", "change", "not-held")

    def __str__(self) -> str:
        k, sp = self.kind, span(self.lo, self.hi)
        if k in ("no-number", "no-map", "no-keeper", "unconfirmed"):
            return k
        if k in ("silent", "not-held"):
            return f"{k} {self.shard}"
        if k == "beyond":
            return f"beyond {self.target}"
        if k == "two":
            return f"two {sp} {','.join(str(n) for n in self.shards)}"
        if k == "none":
            return f"none {sp}"
        if k in ("lost", "stale"):
            return f"{k} {self.shard} {self.op} {sp}"
        if k == "incoming":
            return f"incoming {self.shard} {sp} sealed={self.sealed}"
        if k == "unnamed":
            return f"unnamed {self.shard} {sp} {self.named or '-'}"
        if k == "grant":
            return f"grant {self.op} {self.target}"
        if k in ("ungranted", "orphan", "behind"):
            return f"{k} {self.shard} {self.op}"
        if k == "aside":
            return f"aside {self.shard} {sp}"
        return f"change {self.shard} {self.op} {self.step}"


def report_clean(highest: Optional[int], lines: Sequence[Line]) -> bool:
    """Clean only when the highest shard number was given and no line makes
    it unclean; a silent shard, keeper or directory is such a line."""
    return highest is not None and not any(line.blocks() for line in lines)


def _overlaps(a: Tuple[int, Optional[int]], b: Tuple[int, Optional[int]]) -> bool:
    return (a[1] is None or b[0] < a[1]) and (b[1] is None or a[0] < b[1])


def _meet(a: Tuple[int, Optional[int]], b: Tuple[int, Optional[int]]) -> Optional[Tuple[int, Optional[int]]]:
    """The part two ranges share, if any."""
    if not _overlaps(a, b):
        return None
    his = [h for h in (a[1], b[1]) if h is not None]
    return max(a[0], b[0]), min(his) if his else None


def _contains(lo: int, hi: Optional[int], p: int) -> bool:
    return lo <= p and (hi is None or p < hi)


def _extend(lines: List[Line], line: Line) -> None:
    """Adds a segment's line, merged into the last one when they are the same
    finding on adjacent segments."""
    if lines:
        last = lines[-1]
        if last.kind == line.kind and last.hi == line.lo:
            same = True
            if line.kind == "two":
                same = last.shards == line.shards
            elif line.kind == "unnamed":
                same = last.shard == line.shard and last.named == line.named
            elif line.kind in ("lost", "stale"):
                same = last.shard == line.shard and last.op == line.op
            if same:
                # A range's count is the range's, not the segment's.
                last.hi = line.hi
                return
    lines.append(line)


def analyze(
    names: Names,
    highest: Optional[int],
    shards: Sequence[Optional[ShardView]],
    keeper: Optional[KeeperStatus],
    m: Optional[directory.Map],
) -> List[Line]:
    """`check`'s analysis (ADR 0049, section 9), a pure function of what it
    read, the same in every SDK (report-vectors.txt). `shards[n]` is shard
    `n`'s view, None if it did not answer; `highest` is the number the
    listing gave (None: no inventory)."""
    lines: List[Line] = []
    if highest is None:
        lines.append(Line("no-number"))
    if m is None:
        lines.append(Line("no-map"))
    if keeper is None:
        lines.append(Line("no-keeper"))
    elif keeper.unconfirmed:
        # No change begins until the repair of the Rust or the TypeScript SDK
        # has confirmed it: this one does not.
        lines.append(Line("unconfirmed"))
    count = len(shards) if highest is None else min(highest + 1, U64_MAX)

    def seen(n: int) -> Optional[ShardView]:
        return shards[n] if n < len(shards) else None

    for n in range(min(count, len(shards))):
        if seen(n) is None:
            lines.append(Line("silent", shard=n))
    for n in range(len(shards), count):
        lines.append(Line("silent", shard=n))

    def number(t: str) -> bool:
        n = names.shard_number(t)
        return n is not None and n < count

    if m is not None:
        beyond: List[str] = []
        for e in m.entries:
            if not number(e.target) and e.target not in beyond:
                beyond.append(e.target)
        lines.extend(Line("beyond", target=t) for t in beyond)
    visible = range(min(count, len(shards)))
    # Changes in progress: a source's row with its op and the range it moves.
    moving = [(n, v.change) for n in visible if (v := seen(n)) and v.change and v.change.source and v.change.step != "asked"]

    def in_change(p: int) -> bool:
        return any(_contains(c.lo, c.hi, p) for _, c in moving)

    def reopens(c: ChangeView) -> bool:
        """The target holds the copy sealed in the source's round, which the
        source opens again."""
        t = names.shard_number(c.peer)
        tc = seen(t).change if t is not None and seen(t) else None
        return bool(tc and not tc.source and tc.op == c.op and tc.step == "incoming" and tc.sealed != 0 and tc.sealed == c.round)

    def stale_at(p: int, server: int) -> Optional[Tuple[int, ChangeView]]:
        """Past its seal, a change's target holds its row or has ended it.
        One serving the range with neither was put back to before the
        change."""
        found = None
        for n, c in moving:
            if not _contains(c.lo, c.hi, p) or c.step not in ("sealed", "committed", "cleaning", "finishing") or names.shard_number(c.peer) != server:
                continue
            tv = seen(server)
            if tv and tv.ended < (c.op or 0) and not (tv.change and not tv.change.source and tv.change.op == c.op):
                if found is None or (c.op or 0) > (found[1].op or 0):
                    found = (n, c)
        return found

    def lost_at(p: int) -> Optional[Tuple[int, ChangeView]]:
        """Past its commit, a change's range is the target's (#786): the
        source is cleaning it or has cleaned it. Served by none, it is lost,
        unless the target holds the sealed copy."""
        # The newest change over the point: an older one is a row a restore
        # brought back with its shard.
        found = [(n, c) for n, c in moving if _contains(c.lo, c.hi, p) and c.step in ("cleaning", "finishing") and not reopens(c)]
        return max(found, key=lambda m: m[1].op or 0) if found else None

    # The elementary segments: every boundary any shard or the map holds.
    cuts = {0}
    for n in visible:
        for r in (v.ranges if (v := seen(n)) else []):
            cuts.add(r.lo)
            if r.hi is not None:
                cuts.add(r.hi)
    for e in m.entries if m else []:
        cuts.add(e.lo)
        if e.hi is not None:
            cuts.add(e.hi)
    # A source at its last step has no range left, and a merge leaves no
    # boundary in the map: the change alone says where its range began.
    for _, c in moving:
        cuts.add(c.lo)
        if c.hi is not None:
            cuts.add(c.hi)
    ordered = sorted(cuts)

    def asked_again(op: Optional[int], me: str) -> bool:
        """The keeper's grant of `op` to `me`, whose source asks again (put
        back before it learnt the op): its change goes on."""
        g = keeper.current if keeper else None
        if g is None or op is None or g.op != op or g.target != me:
            return False
        sn = names.shard_number(g.source)
        c = seen(sn).change if sn is not None and seen(sn) else None
        return bool(c and c.source and c.step == "asked" and c.op is None)

    def range_at(n: int, p: int) -> Optional[RangeView]:
        v = seen(n)
        return next((r for r in v.ranges if _contains(r.lo, r.hi, p)), None) if v else None

    two: List[Line] = []
    none: List[Line] = []
    lost: List[Line] = []
    stale: List[Line] = []
    unnamed: List[Line] = []
    for i, lo in enumerate(ordered):
        hi = ordered[i + 1] if i + 1 < len(ordered) else None
        serving = [n for n in visible if (r := range_at(n, lo)) and r.state == "serving"]
        named = ""
        if m is not None:
            named = next((e.target for e in m.entries if _contains(e.lo, e.hi, lo)), "")
        if len(serving) > 1:
            _extend(two, Line("two", lo=lo, hi=hi, shards=list(serving)))
        elif not serving:
            at = lost_at(lo)
            if at:
                _extend(lost, Line("lost", shard=at[0], op=at[1].op or 0, lo=lo, hi=hi))
            elif not in_change(lo):
                _extend(none, Line("none", lo=lo, hi=hi))
        elif (st := stale_at(lo, serving[0])):
            _extend(stale, Line("stale", shard=st[0], op=st[1].op or 0, lo=lo, hi=hi))
        if m is not None:
            for n in serving:
                if names.shard(n) != named:
                    _extend(unnamed, Line("unnamed", shard=n, lo=lo, hi=hi, named=named, rows=range_at(n, lo).rows))  # type: ignore[union-attr]
    lines += two + none + lost + stale + unnamed
    for n in visible:
        v = seen(n)
        if v is None:
            continue
        for r in v.ranges:
            if r.state == "incoming":
                me, c = names.shard(n), v.change
                target_op = c.op if c and not c.source and c.lo == r.lo and c.hi == r.hi else None
                # Brought by a source's change of that op, or by the keeper's
                # grant of it to this shard while its source asks again.
                brought = target_op is not None and (any(s.op == target_op and s.peer == me for _, s in moving) or asked_again(target_op, me))
                if not brought:
                    sealed = c.sealed if target_op is not None and c else 0
                    lines.append(Line("incoming", shard=n, lo=r.lo, hi=r.hi, sealed=sealed, rows=r.rows))
            elif r.state == "aside":
                lines.append(Line("aside", shard=n, lo=r.lo, hi=r.hi, rows=r.rows))
    for n in visible:
        v = seen(n)
        if not v or not v.change or v.change.source:
            continue
        me, c = names.shard(n), v.change
        if not any(s.op == c.op and s.peer == me for _, s in moving) and not asked_again(c.op if c.op is not None else 0, me):
            lines.append(Line("orphan", shard=n, op=c.op if c.op is not None else 0))
    def activated_or_named(c: ChangeView, op: int) -> bool:
        """A change's target activated (an open change of that op, or the
        range served there), or named by the map for all of the range."""
        t = names.shard_number(c.peer)
        tv = seen(t) if t is not None else None
        activated = bool(tv) and (
            bool(tv.change and not tv.change.source and tv.change.op == op and tv.change.step == "open")
            or any(r.state == "serving" and _overlaps((r.lo, r.hi), (c.lo, c.hi)) for r in tv.ranges)
        )
        named = m is not None and all(e.target == c.peer for e in m.entries if _overlaps((e.lo, e.hi), (c.lo, c.hi)))
        return activated or named

    grant = keeper.current if keeper else None
    last_ended = keeper.last_ended if keeper else 0
    for n, c in moving:
        if c.op is None:
            continue
        # Ending: the keeper has released the grant, the source finishes.
        ending = c.step in ("finishing", "cancelling") and c.op <= last_ended
        granted = grant is not None and grant.op == c.op and grant.source == names.shard(n)
        if c.step == "closed" and c.sealed != c.round and activated_or_named(c, c.op):
            lines.append(Line("behind", shard=n, op=c.op))
        elif keeper is not None and not granted and not ending:
            lines.append(Line("ungranted", shard=n, op=c.op))
        else:
            lines.append(Line("change", shard=n, op=c.op, step=c.step))
    if grant is not None:
        sn = names.shard_number(grant.source)
        source = seen(sn) if sn is not None else None
        held = bool(source and source.change and source.change.source and (source.change.op is None or source.change.op == grant.op))
        # A silent source is reported as silent, not as an orphan.
        silent = sn is not None and sn < count and seen(sn) is None
        if not held and not silent:
            lines.append(Line("grant", op=grant.op, target=grant.source))
    for n in visible:
        v = seen(n)
        if v and not v.held:
            lines.append(Line("not-held", shard=n))
    return lines


@dataclass
class Report:
    """What `Admin.check` found: `clean` is computed, never true without
    `highest`, or with a shard, the keeper or the directory silent."""

    highest: Optional[int]
    lines: List[Line]
    shards: List[Optional[ShardView]]
    keeper: Optional[KeeperStatus]
    map: Optional[directory.Map]

    @property
    def clean(self) -> bool:
        return report_clean(self.highest, self.lines)


def boundary_step(m: directory.Map, last: Optional[Tuple[str, str]], lo: int, at: int):
    """The next step of moving the boundary at the end of the entry at `lo`
    to `at`: ("done",), ("split", lo, at) or ("merge", lo, keep). Moving it
    left is a split of the entry at `lo` at `at`, then a merge of the new
    entry into its right neighbour; moving it right is a split of the next
    entry at `at`, then a merge of its lower part into the entry at `lo`.
    After the first half of a left move the map looks like a plain split; it
    is told apart by the keeper's last change (`last`: its source and
    target) and by a right neighbour of the entry at `at`."""
    i = next((j for j, e in enumerate(m.entries) if e.lo == lo), None)
    if i is None:
        raise ShardError("refused", "the map has no entry at that lo")
    e = m.entries[i]
    b = e.hi
    if b is None:
        raise ShardError("invalid", "the last entry has no boundary after it")
    if i + 1 >= len(m.entries):
        raise _invalid()
    nxt = m.entries[i + 1]
    if at <= lo or (nxt.hi is not None and at > nxt.hi):
        raise ShardError("invalid", "at must lie above lo and at most at the next entry's end")
    if at == b:
        pending = last is not None and last[0] == e.target and last[1] == nxt.target and i + 2 < len(m.entries)
        return ("merge", at, "right") if pending else ("done",)
    if at < b:
        return ("split", lo, at)
    return ("merge", b, "left") if nxt.hi == at else ("split", b, at)


@dataclass
class ShardSize:
    """A shard's rows and bytes, as `status` reports them (None: the shard
    did not answer, or its store does not count)."""

    shard: str
    rows: Optional[int]
    bytes: Optional[int]


@dataclass
class Status:
    keeper: KeeperStatus
    source: Optional[ShardStatus]
    shards: List[ShardSize]


# ------------------------------------------------------------- the policy
# A map that reshards itself, by size (ADR 0049, amendment of 2026-12-18).
# The keeper that runs the policy is the Rust SDK's; these are the
# operator's calls on it.

MIN_INTERVAL_MS = 60_000
MAX_INTERVAL_MS = 3_600_000
MIN_SPLIT_ABOVE = 1 << 20


@dataclass
class Policy:
    """When the keeper splits or merges a shard. `min_shards` and
    `max_numbers` 0 ask for the keeper's defaults: the map's entry count, and
    four times `max_shards`."""

    interval_ms: int = 300_000
    split_above: int = 64 << 20
    merge_below: int = 16 << 20
    merge_after: int = 6
    gap_ms: int = 600_000
    max_shards: int = 64
    min_shards: int = 0
    reopen_limit: int = 3
    max_numbers: int = 0

    def _fields(self) -> List[int]:
        return [self.interval_ms, self.split_above, self.merge_below, self.merge_after, self.gap_ms,
                self.max_shards, self.min_shards, self.reopen_limit, self.max_numbers]

    def shape(self) -> Optional[str]:
        """Why the policy could flap or is out of shape, or None: none flaps
        when `merge_below` is at most half of `split_above`."""
        if self.split_above == 0 or self.merge_below > self.split_above // 2:
            return "merge_below must be at most half of split_above"
        if self.merge_after == 0 or self.reopen_limit == 0 or self.interval_ms == 0:
            return "merge_after, reopen_limit and interval must be above 0"
        if self.gap_ms < self.interval_ms:
            return "gap must be at least one interval"
        if self.max_shards == 0 or self.max_shards > directory.MAX_ENTRIES:
            return "max_shards must be 1 to %d" % directory.MAX_ENTRIES
        if self.min_shards > self.max_shards:
            return "min_shards must be at most max_shards"
        if self.max_numbers != 0 and self.max_numbers < self.max_shards:
            return "max_numbers must be at least max_shards"
        return None

    def check(self) -> Optional[str]:
        """`shape` and the floors `Admin.auto` asks for."""
        why = self.shape()
        if why:
            return why
        if not MIN_INTERVAL_MS <= self.interval_ms <= MAX_INTERVAL_MS:
            return "interval must be 1 min to 1 h"
        if self.split_above < MIN_SPLIT_ABOVE:
            return "split_above must be at least 1 MiB"
        return None


def encode_auto(policy: Optional[Policy]) -> bytes:
    """`auto`'s request: a policy, or off (None)."""
    w = Writer()
    if policy is None:
        return w.u64(0).finish()
    w.u64(1)
    for f in policy._fields():
        check_u64(f)
        w.u64(f)
    return w.finish()


@dataclass
class AutoStatus:
    """The keeper's policy: `state` "off", "on" or "stopped" (with the
    `reason`, the check `line` that stopped it, and when), the policy, when
    the last reading ran (0: never) and what it found."""

    state: str = "off"
    reason: str = ""
    line: str = ""
    stopped_at: int = 0
    policy: Optional[Policy] = None
    last_at: int = 0
    found: str = ""


def decode_auto_status(body: bytes) -> AutoStatus:
    r = _R(body)
    state = r.num()
    reason, line, at = r.text(), r.text(), r.num()
    if state not in (0, 1, 2):
        raise _invalid()
    has = r.num()
    if has not in (0, 1):
        raise _invalid()
    policy = Policy(*[r.num() for _ in range(9)]) if has == 1 else None
    return AutoStatus(("off", "on", "stopped")[state], reason, line, at, policy, r.num(), r.text())



@dataclass
class Summary:
    """What the keeper and the directory hold: the change in progress, the
    last 64 changes, the published map, and the keeper's policy (off, on with
    what its last reading found, or stopped with the reason; a keeper before
    0.17 reads as off)."""

    keeper: KeeperStatus
    map: directory.Map
    auto: AutoStatus = field(default_factory=AutoStatus)


@dataclass
class SourceSummary:
    """`Summary` and the source's view of the change in progress."""

    keeper: KeeperStatus
    map: directory.Map
    source: Optional[ShardStatus]


class Admin:
    """The operator's and the app's calls on a map. Expose them only behind
    the application's access rule."""

    def __init__(self, class_name: str, map_name: str, directory_class: str = "directory", io: Optional[Io] = None):
        self.names = Names(class_name, map_name, directory_class)
        self.io = io or live_io(self.names)

    def _call(self, address: str, op: str, body: bytes = b"") -> bytes:
        try:
            status, reply = call(address, "POST", PREFIX + op, {}, body)
        except CallFailed as e:
            raise ShardError("call", str(e)) from None
        if status != 200:
            raise answer_error(status, reply)
        return reply

    def entries(self) -> directory.Map:
        """The map, from its directory."""
        self.names.validate()
        return self.io.entries()

    def _keeper_status(self) -> KeeperStatus:
        # The body asks a keeper of 0.19 for all that it says; one before it
        # reads none.
        return decode_keeper_status(self._call(self.names.keeper(), "status", Writer().u64(19).finish()))

    def _shard_status(self, address: str) -> ShardStatus:
        return decode_shard_status(self._call(address, "status"))

    def _inspect(self, address: str) -> ShardView:
        return decode_shard_view(self._call(address, "inspect"))

    def summary(self) -> Summary:
        """The keeper's status and the map: two calls, neither to a shard, so
        it stays cheap to poll while the shards are loaded or one of them is
        copying a range. The two are read one after the other, so around a
        commit they can each be on either side of it. `source` adds the
        source's view, `status` that and every shard's size."""
        self.names.validate()
        keeper, m = self._keeper_status(), self.entries()
        return Summary(keeper, m, self._send_auto("policy", b""))

    def policy(self) -> AutoStatus:
        """The keeper's policy alone: one call, to the keeper. A keeper
        before 0.17 has no `policy` route and is read as off."""
        self.names.validate()
        return self._send_auto("policy", b"")

    def auto(self, policy: Policy) -> AutoStatus:
        """Gives the map a policy: its keeper then reads every shard's size
        at each interval and splits a shard above `split_above`, or merges two
        small neighbours, one change at a time, as an operator would. It
        stops, and `summary` says why, rather than insist; only this call
        starts it again. "invalid" out of its bounds; "refused" when a shard
        reports no size or the keeper has no policy (a class on an SDK
        without one)."""
        self.names.validate()
        why = policy.check()
        if why:
            raise ShardError("invalid", why)
        m = self.entries()
        if m.entries:
            first = m.entries[0].target
            if self._inspect(first).size() is None:
                raise ShardError("refused", f"{first} reports no size: a map whose store counts no bytes cannot have a policy")
            # And names where to cut: a shard before 0.17 has no `middle`.
            e = m.entries[0]
            w = Writer().u64(e.lo)
            w = w.u64(0).u64(0) if e.hi is None else w.u64(1).u64(e.hi)
            try:
                status, _ = call(first, "POST", PREFIX + "middle", {}, w.finish())
            except CallFailed as err:
                raise ShardError("call", str(err)) from None
            if status in (404, 501):
                raise ShardError("refused", f"{first} names no middle: its class runs an SDK before 0.17, or its store cannot split")
        return self._send_auto("auto", encode_auto(policy))

    def auto_off(self) -> AutoStatus:
        """Turns the policy off. A change it started finishes, unless
        cancelled."""
        self.names.validate()
        return self._send_auto("auto", encode_auto(None))

    def _send_auto(self, op: str, body: bytes) -> AutoStatus:
        try:
            status, reply = call(self.names.keeper(), "POST", PREFIX + op, {}, body)
        except CallFailed as e:
            raise ShardError("call", str(e)) from None
        if status == 404:
            if op == "policy":
                return AutoStatus()
            raise ShardError("refused", "the keeper has no policy: its class runs an SDK without one")
        if status != 200:
            raise answer_error(status, reply)
        return decode_auto_status(reply)

    def source(self) -> SourceSummary:
        """`summary` and the source's view of the change in progress: one
        call more, to the source, which answers between two events of the
        change (so it can wait for one page). No size is counted."""
        self.names.validate()
        keeper = self._keeper_status()
        source = self._shard_status(keeper.current.source) if keeper.current else None
        return SourceSummary(keeper, self.entries(), source)

    def sizes(self) -> List[ShardSize]:
        """Each shard's rows and bytes (in the map's order): one call per
        shard, each of which counts its rows (a scan of its store). For an
        operator, not for a poller under load."""
        self.names.validate()
        return self._sizes_of(self.entries())

    def _sizes_of(self, m: directory.Map) -> List[ShardSize]:
        shards: List[ShardSize] = []
        for e in m.entries:
            if any(s.shard == e.target for s in shards):
                continue
            # A shard of an SDK before 0.16 has no inspect: no size.
            try:
                size = self._inspect(e.target).size()
            except ShardError:
                size = None
            shards.append(ShardSize(e.target, size[0] if size else None, size[1] if size else None))
        return shards

    def status(self) -> Status:
        """The keeper's view, the source's, and each shard's rows and bytes
        (in the map's order): `source` and `sizes`. Every shard is asked, so
        a poller under load should call `summary` or `source`."""
        s = self.source()
        return Status(s.keeper, s.source, self._sizes_of(s.map))

    def check(self, highest: Optional[int] = None) -> Report:
        """After a restore (ADR 0049, section 9): reads shards 0 to `highest`
        (the highest shard number the bucket holds, from `wasmkeep actor
        list`; None: the shards the map names), the keeper and the
        directory, and reports each range served by two shards, by none,
        held incoming, or held by a shard the directory does not name. Reads
        only; a shard number above the real highest is created as an empty
        actor."""
        self.names.validate()
        if highest is not None and highest > MAX_CHECKED:
            raise ShardError("invalid", f"check visits at most {MAX_CHECKED} shards")

        def quiet(f):
            try:
                return f()
            except ShardError:
                return None

        keeper = quiet(self._keeper_status)
        m = quiet(self.entries)
        visit = highest
        if visit is None and m is not None:
            numbers = [n for e in m.entries if (n := self.names.shard_number(e.target)) is not None]
            most = max(numbers) if numbers else None
            visit = most if most is not None and most <= MAX_CHECKED else None
        shards: List[Optional[ShardView]] = []
        if visit is not None:
            for n in range(visit + 1):
                shards.append(quiet(lambda n=n: self._inspect(self.names.shard(n))))
        lines = analyze(self.names, highest, shards, keeper, m)
        return Report(highest, lines, shards, keeper, m)

    def _wait_while(self, op: int, deadline: int) -> None:
        while True:
            current = self._keeper_status().current
            if current is None or current.op != op or self.io.now_ms() >= deadline:
                return
            self.io.sleep_ms(20)

    def repair(self, highest: int) -> Report:
        """After a restore, with the map held, once `check` reads every shard
        up to `highest`: applies the record's one rule until the report is
        clean, with no change left to end (#835), or nothing more can be done
        by it. The directory decides who serves, rows travel only by the protocol (a move), and nothing is
        deleted outside it. Returns the last report: what is left in it is
        the operator's. "refused" without a complete report or with a shard
        not held; "not-built" when a move outlasts this call's time (run it
        again)."""
        self.names.validate()
        deadline = self.io.now_ms() + _SETUP_FOR_MS

        def wait() -> bool:
            if self.io.now_ms() >= deadline:
                return False
            self.io.sleep_ms(50)
            return True

        def apply(step: "Step") -> None:
            if step.kind == "raise":
                self._call(self.names.keeper(), "raise", Writer().u64(step.op).u64(step.shard).finish())
            elif step.kind == "abandon":
                self._call(self.names.keeper(), "abandon", Writer().u64(step.op).finish())
            else:
                self._call(self.names.shard(step.shard), "repair", encode_step(step))

        return _repair_run(self.names, lambda: self.check(highest), apply, wait)

    def move_boundary(self, lo: int, at: int) -> None:
        """Moves the boundary at the end of the entry at `lo` to `at`: a split
        and a merge, one after the other (`lo < at`, and `at` at most the
        next entry's end). Waits for each; returns once the entry at `lo`
        ends at `at`. Run again, it reads the map and the keeper's last
        change and goes on; "not-built" if it did not finish in time."""
        self.names.validate()
        deadline = self.io.now_ms() + _SETUP_FOR_MS
        while True:
            k = self._keeper_status()
            if k.current:
                self._wait_while(k.current.op, deadline)
            else:
                last = max(k.changes, key=lambda g: g.op, default=None)
                step = boundary_step(self.entries(), (last.source, last.target) if last else None, lo, at)
                if step[0] == "done":
                    return
                op = self.split(step[1], step[2]) if step[0] == "split" else self.merge(step[1], step[2])
                self._wait_while(op, deadline)
            if self.io.now_ms() >= deadline:
                raise ShardError("not-built", "the boundary is still moving; run move_boundary again")

    def cancel(self) -> bool:
        """Asks the source of the change in progress to cancel it; False if
        none is in progress. After an error it is not known whether the change
        is cancelled: read `status` before you call it again. The second call
        is for the change that is in progress then, which can be another."""
        g = self._keeper_status().current
        if g is None:
            return False
        self._call(g.source, "cancel", Writer().u64(g.op).bytes(b"").finish())
        return True

    def _entry_at(self, lo: int) -> directory.Entry:
        e = next((e for e in self.entries().entries if e.lo == lo), None)
        if e is None:
            raise ShardError("refused", "the map has no entry at that lo")
        return e

    def split(self, lo: int, at: int) -> int:
        """Starts splitting the entry at `lo` at `at`; returns the change's op
        once the keeper granted it."""
        e = self._entry_at(lo)
        if at <= lo or (e.hi is not None and at >= e.hi):
            raise _invalid()
        return self._start(e, encode_ask(lo, e.hi, at=at))

    def merge(self, lo: int, keep: str) -> int:
        """Starts merging the entry at `lo` into its left neighbour (`keep`:
        "left" or "right", whose shard the merged entry is); returns the
        change's op once the keeper granted it."""
        if keep not in ("left", "right"):
            raise _invalid()
        e = self._entry_at(lo)
        return self._start(e, encode_ask(lo, e.hi, keep=keep))

    def _start(self, e: directory.Entry, ask: bytes) -> int:
        target_of(self.names, e.target)
        request = _R(self._call(e.target, "start", ask)).bytes()
        deadline = self.io.now_ms() + RETRY_FOR_MS
        while True:
            s = self._shard_status(e.target)
            c = s.change
            if c and c.request == request and c.op is not None:
                return c.op
            for req, op, result in s.outcomes:
                if req == request:
                    if op is not None and result == "done":
                        return op
                    raise ShardError("busy" if result.startswith("refused: busy") else "refused", result)
            if self.io.now_ms() >= deadline:
                raise ShardError("call", "the change was not granted in time")
            self.io.sleep_ms(20)

    def _set_up(self, n: int) -> bytes:
        """The keeper's answer to `setup`. A keeper of 0.19 that has no map
        yet, over one that looks new, stores nothing and wants to know first
        whether the map has lived, which the first shard says (ADR 0058,
        section 4). It is asked from here: the keeper and that shard would
        wait for each other."""
        keeper = self.names.keeper()

        def body() -> Writer:
            return Writer().u64(n).bytes(self.names.directory_class.encode())

        try:
            return self._call(keeper, "setup", body().finish())
        except ShardError as e:
            if e.kind != "refused" or not str(e).startswith(_ASK_FIRST_SHARD):
                raise
        try:
            status, reply = call(self.names.shard(0), "POST", PREFIX + "lived", {}, b"")
        except CallFailed as e:
            raise ShardError("call", str(e)) from None
        # One of code from before the question: not known, so it has.
        if status not in (200, 404):
            raise answer_error(status, reply)
        lived = status == 404 or _R(reply).num() != 0
        return self._call(keeper, "setup", body().u64(int(lived)).finish())

    def setup(self, n: int) -> int:
        """Sets the map up with `n` shards (1 to 4,096): the keeper writes the
        first entry, then setup splits the widest entry until the map has
        `n`. Waits for each split; "not-built" if it did not finish in this
        call's time (run it again, it goes on). Returns the entry count."""
        self.names.validate()
        count = check_shape(n)
        have = _R(self._set_up(count)).num()
        deadline = self.io.now_ms() + _SETUP_FOR_MS
        while have < count:
            g = self._keeper_status().current
            if g is not None:
                op = g.op
            else:
                cut = widest_cut(self.entries())
                if cut is None:
                    raise _invalid()
                op = self.split(*cut)
            self._wait_while(op, deadline)
            have = len(self.entries().entries)
            if self.io.now_ms() >= deadline and have < count:
                break
        if have < count:
            raise ShardError("not-built", f"the map has {have} of {count} entries; run setup again")
        return have


# ------------------------------------------------------------------ repair


@dataclass
class Step:
    """One step of a repair, in the order `repair_plan` gives them. `kind`:
    "raise" (the keeper's counters past `op` and shard number `shard`),
    "abandon" (the keeper's grant `op` with no source), "end-target" (shard
    `shard`'s open target change `op`, no source naming it), "adopt" (shard
    `shard`'s change `op` the keeper does not hold, taken over `how`:
    "cancel", "commit", "forget" or "forget-aside"), "aside" (the range set
    aside on `shard`, and the orphan target change `op` ended), "open"
    (`shard`'s sealed incoming range opened at `version`, its change `op`
    ended) or "move" (`shard` gives the range to the shard the map names).
    str() is the step as repair-vectors.txt writes it."""

    kind: str
    shard: int = 0
    op: int = 0
    lo: int = 0
    hi: Optional[int] = None
    how: str = ""
    version: int = 0

    def __str__(self) -> str:
        k, sp = self.kind, span(self.lo, self.hi)
        if k == "raise":
            return f"raise op={self.op} shard={self.shard}"
        if k == "abandon":
            return f"abandon {self.op}"
        if k == "end-target":
            return f"end-target {self.shard} {self.op}"
        if k == "adopt":
            how = f"committed {self.version}" if self.how == "commit" else self.how
            return f"adopt {self.shard} {self.op} {how}"
        if k == "aside":
            return f"aside {self.shard} {sp}" + (f" end {self.op}" if self.op > 0 else "")
        if k == "open":
            return f"open {self.shard} {sp} end {self.op} v{self.version}"
        return f"move {self.shard} {sp}"


def _push_aside(steps: List[Step], shard: int, lo: int, hi: Optional[int]) -> None:
    if not any(s.kind == "aside" and s.shard == shard and s.lo == lo and s.hi == hi and s.op == 0 for s in steps):
        steps.append(Step("aside", shard=shard, lo=lo, hi=hi))


def repair_plan(names: Names, report: Report) -> List[Step]:
    """The plan of a repair (ADR 0049, section 9) from a complete report of
    `check` with every shard held: a pure function, the same in every SDK
    (repair-vectors.txt). Raises ShardError "refused" when the report is
    incomplete or a shard is not held. Without a step the rule can take, it
    holds only the keeper's raise (what is left is the operator's)."""
    for line in report.lines:
        if line.kind in ("no-number", "no-map", "no-keeper", "silent", "beyond"):
            raise ShardError("refused", f"check is not complete ({line}): repair needs every shard, the keeper and the map")
        if line.kind == "unconfirmed":
            raise ShardError("refused", "the keeper or its directory was put back (unconfirmed), and this SDK's repair does not confirm it: run the repair of the Rust or the TypeScript SDK")
    for line in report.lines:
        if line.kind == "not-held":
            raise ShardError("refused", f"shard {line.shard} is not held: repair runs only while the hold names the map")
    # A range lost or stale (#786) is the operator's: no rule brings its
    # writes back, and finishing its change would hide it.
    for line in report.lines:
        if line.kind in ("lost", "stale"):
            raise ShardError("refused", f"{line}: the range's writes are on no shard that serves it; restore its shards first (the target to after it opened the range, or the source to before its cleaning), then check again")
    m, keeper, highest = report.map, report.keeper, report.highest
    if highest is None or m is None or keeper is None:
        raise ShardError("refused", "check is not complete")
    views = [v for v in report.shards if v is not None]
    if len(views) != highest + 1:
        raise ShardError("refused", "check is not complete")

    def shard_view(address: str) -> Optional[ShardView]:
        t = names.shard_number(address)
        return views[t] if t is not None and t < len(views) else None

    steps: List[Step] = []
    # The keeper's counters, past what any shard or the keeper knows.
    op = max([keeper.last_ended] + [g.op for g in keeper.changes] + ([keeper.current.op] if keeper.current else []))
    for v in views:
        op = max(op, v.seen, v.ended, (v.change.op or 0) if v.change else 0)
    steps.append(Step("raise", op=op, shard=highest + 1))
    steps += [Step("abandon", op=line.op) for line in report.lines if line.kind == "grant"]

    def activated_at(peer: str, op: int, s) -> bool:
        tv = shard_view(peer)
        return bool(tv) and (
            bool(tv.change and not tv.change.source and tv.change.op == op and tv.change.step == "open")
            or any(r.state == "serving" and _overlaps((r.lo, r.hi), s) for r in tv.ranges)
        )

    # A change still asking for its grant (no op yet), which the keeper does
    # not hold, or whose grant's target was already activated: forgotten.
    for n, v in enumerate(views):
        c = v.change
        asking = bool(c and c.source and c.step == "asked" and c.op is None)
        grant = keeper.current if keeper.current and keeper.current.source == names.shard(n) else None
        activated = grant is not None and activated_at(grant.target, grant.op, (c.lo, c.hi) if c else (0, None))
        # The grant's target holding a copy of the grant's op (#835): the
        # source, put back to before it learnt the op, would find that copy
        # ahead of it once the hold is lifted, and the guard would empty it.
        # The ask is forgotten, then the copy set aside, its change ended.
        gv = shard_view(grant.target) if grant is not None else None
        gc = gv.change if gv else None
        copied = bool(gc and not gc.source and gc.op == grant.op and gc.step == "incoming")
        if asking and (grant is None or activated or copied):
            steps.append(Step("adopt", shard=n, op=0, how="forget", version=m.version))
        if asking and copied:
            steps.append(Step("aside", shard=names.shard_number(grant.target), lo=gc.lo, hi=gc.hi, op=grant.op))

    def moving(n: int, s) -> bool:
        c = views[n].change
        return bool(c) and _overlaps((c.lo, c.hi), s)

    def all_named(s, shard: str) -> bool:
        return all(e.target == shard for e in m.entries if _overlaps((e.lo, e.hi), s))

    for line in report.lines:
        if line.kind == "orphan":
            c = views[line.shard].change
            if c and not c.source and c.step == "open":
                steps.append(Step("end-target", shard=line.shard, op=line.op))
    # Every source's change with an op: the keeper may not hold it, it may
    # be behind its target, its target may be activated.
    for n, v in enumerate(views):
        c = v.change
        if not c or not c.source or c.op is None:
            continue
        op, s = c.op, (c.lo, c.hi)
        ungranted = any(x.kind == "ungranted" and x.shard == n and x.op == op for x in report.lines)
        behind = any(x.kind == "behind" and x.shard == n and x.op == op for x in report.lines)
        tv = shard_view(c.peer)
        tc = tv.change if tv and tv.change and not tv.change.source and tv.change.op == op else None
        ended = bool(tv) and tv.ended >= op
        knows = tc is not None
        serves = bool(tv) and any(r.state == "serving" and _overlaps((r.lo, r.hi), s) for r in tv.ranges)
        holds = bool(tv) and any(_overlaps((r.lo, r.hi), s) for r in tv.ranges)
        # Ended there is a watermark (a drop sets it too): it shows the target
        # opened this op only while it serves the range.
        opened = (tc is not None and tc.step == "open") or (ended and serves)
        named = all_named(s, c.peer)
        # Set aside only when the map names this shard for none of the range
        # (#686); a range it names in part serves again.
        named_here = any(e.target == names.shard(n) for e in m.entries if _overlaps((e.lo, e.hi), s))
        forget = "forget" if named_here else "forget-aside"
        # The target holds a copy of this op it has not opened (#835).
        copied = tc is not None and tc.step == "incoming"
        how = None
        if c.step in ("committed", "cleaning", "finishing"):
            how = "commit" if ungranted or not named else None
        elif c.step == "cancelling":
            how = "cancel" if ungranted else None
        elif c.step in ("closed", "sealed"):
            # Its target's copy of a later round (#835): the source was put
            # back past a reopening, and the copy holds rows of the round it
            # lost. Taken on from its commit, the target would refuse its
            # open as not sealed and the guard would empty the copy:
            # cancelled instead, the copy set aside first.
            if copied and tc.round > c.round:
                how = "cancel"
            elif opened or (named and not ended and (knows or not holds)):
                how = "commit"
            elif serves:
                how = forget
            elif ungranted or behind:
                how = "cancel"
            elif ended and not knows:
                # Its target has ended the change and keeps rows aside: a
                # repair was cut off between the two. Left so, a shard before
                # 0.19 would commit once the hold is lifted, take "ended" for
                # opened, and delete the only rows that anybody serves.
                how = "cancel" if named_here else "forget-aside"
        elif c.step == "copying":
            # Ungranted, or its target holding a copy (#835): a source put
            # back inside its copy, the keeper still granting, would find
            # that copy ahead of it once the hold is lifted, and the guard
            # would empty it. Cancelled under the hold, the copy set aside
            # first. One whose target holds nothing is left alone. One whose
            # target has ended the change copies to nobody: a repair was cut
            # off between the two.
            if opened or serves:
                how = forget
            elif ungranted or copied or (ended and not knows):
                how = "cancel"
        # The source first, with forget: it asks the target nothing, so the copy
        # stays, which may hold rows newer than what the source serves (#830; no
        # line of check tells a source put back from a keeper put back). A cancel
        # would drop it. Then the copy goes aside, its change ended with it: kept,
        # reported, the operator's. The next round ends the grant that nobody is in.
        # The target first, and a repair cut off between the two, a source of an SDK
        # before 0.19 took "ended" for opened, and deleted its rows. One cancelling
        # already sent its target nothing past what it holds.
        parted = how == "cancel" and copied and c.step != "cancelling"
        # A range that serves again after a reopening is held until the bucket has
        # it. A shard before 0.18.6 that forgets its change there never releases it,
        # if its store is the app's own. So that one is cancelled, after its target's
        # copy is aside: it still copies, so nothing is committed if a repair stops
        # between the two.
        held = parted and named_here and any(r.held and _overlaps((r.lo, r.hi), s) for r in v.ranges)
        if parted and not held:
            how = forget
        own = [Step("adopt", shard=n, op=op, how=how, version=m.version)] if how else []
        copy = [Step("aside", shard=names.shard_number(c.peer), lo=tc.lo, hi=tc.hi, op=op)] if parted else []
        steps += copy + own if held else own + copy
    # Incoming ranges no change brings: opened when sealed and the map names
    # their shard for all of them (any other shard serving some of them set
    # aside first); otherwise kept aside.
    for line in report.lines:
        if line.kind != "incoming":
            continue
        s, me = (line.lo, line.hi), names.shard(line.shard)
        c = views[line.shard].change
        row = c if c and not c.source and c.lo == line.lo and c.hi == line.hi else None
        op = (row.op or 0) if row else 0
        others = []
        for i, v in enumerate(views):
            if i == line.shard:
                continue
            for r in v.ranges:
                if r.state == "serving":
                    x = _meet((r.lo, r.hi), s)
                    if x:
                        others.append((i, x))
        # Nothing opens while another shard holds part of the range in a change.
        if any(moving(i, x) for i, x in others) or any(i != line.shard and moving(i, s) for i in range(len(views))):
            continue
        if line.sealed > 0 and op > 0 and all_named(s, me):
            for i, x in others:
                _push_aside(steps, i, x[0], x[1])
            steps.append(Step("open", shard=line.shard, lo=line.lo, hi=line.hi, op=op, version=m.version))
        else:
            steps.append(Step("aside", shard=line.shard, lo=line.lo, hi=line.hi, op=op))
    # Served by two: every shard the map does not name is set aside.
    for line in report.lines:
        if line.kind != "two":
            continue
        for n in line.shards:
            for e in m.entries:
                if e.target == names.shard(n):
                    continue
                x = _meet((e.lo, e.hi), (line.lo, line.hi))
                if x and not moving(n, x):
                    _push_aside(steps, n, x[0], x[1])
    # Served by one shard the map does not name: moved to the shard it names
    # when that shard holds nothing of the range; set aside when it holds
    # some; left for later while that shard is in a change.
    for n, v in enumerate(views):
        for r in v.ranges:
            if r.state != "serving":
                continue
            for e in m.entries:
                if e.target == names.shard(n):
                    continue
                x = _meet((e.lo, e.hi), (r.lo, r.hi))
                if not x:
                    continue
                aside = any(st.kind == "aside" and st.shard == n and _overlaps((st.lo, st.hi), x) for st in steps)
                two = any(line.kind == "two" and _overlaps((line.lo, line.hi), x) for line in report.lines)
                tv = shard_view(e.target)
                if aside or two or moving(n, x) or tv is None:
                    continue
                if any(_overlaps((y.lo, y.hi), x) for y in tv.ranges):
                    _push_aside(steps, n, x[0], x[1])
                elif not tv.change and not v.change:
                    steps.append(Step("move", shard=n, lo=x[0], hi=x[1]))
    return steps


def _left_behind(names: Names, report: Report, steps: List[Step]) -> Optional[Tuple[int, Tuple[int, Optional[int]], int]]:
    """The first shard and range of this kind, and whose the map says it is.
    Rows of a shard in a range that the map gives another can be newer than what is
    served. The Rust and the TypeScript SDK compare them, and stop with a list. This
    one cannot, and would leave them aside without a word: it refuses instead
    (repair-behind-vectors.txt).
    """
    if report.map is None:
        return None
    for e in report.map.entries:
        to = names.shard_number(e.target)
        if to is None or to >= len(report.shards) or report.shards[to] is None:
            continue
        sender = report.shards[to].change
        for n, v in enumerate(report.shards):
            if v is None or n == to:
                continue
            c = v.change
            mine = [s for s in steps if s.kind in ("aside", "adopt") and s.shard == n]
            kept = any(s.kind == "aside" for s in mine)
            stops = kept or any(s.how != "commit" for s in mine)
            # The map's shard sends them this very copy, and goes on with it.
            sent = bool(sender and sender.source and c and sender.op == c.op and sender.peer == names.shard(n))
            if c and not c.source and c.step == "incoming" and sent and not kept:
                continue
            # On their way there, unless the plan stops them.
            brings = bool(c and c.source and c.peer == e.target and not stops) and (
                c.step in ("closed", "sealed", "committed", "cleaning") or (c.kind == "move" and c.step == "copying")
            )
            for r in v.ranges:
                part = _meet((r.lo, r.hi), (e.lo, e.hi))
                if part is None or r.rows == 0 or (brings and _overlaps((c.lo, c.hi), part)):
                    continue
                if not any(s.kind == "move" and s.shard == n and _overlaps((s.lo, s.hi), part) for s in steps):
                    return n, part, to
    return None


def _repair_run(
    names: Names,
    check: Callable[[], Report],
    apply: Callable[[Step], None],
    wait: Callable[[], bool],
    plan: Optional[Callable[[Names, Report], List[Step]]] = None,
) -> Report:
    """The repair's loop (ADR 0049, section 9): `check`, the plan, its steps
    (one move at a time, waited for), then `check` again, until the report
    is clean with nothing to end (#835) or a plan repeats. `wait` waits a
    little, False once the repair's time is out; `plan` is `repair_plan`
    unless a test replaces it."""
    plan = plan or repair_plan
    last = None
    while True:
        report = check()
        if any(v and v.change and v.change.source and v.change.kind == "move" for v in report.shards):
            if not wait():
                raise ShardError("not-built", "repair is moving a range: keep the map held, and run repair again")
            continue
        # A clean report may still hold a change the hold must end (#835: a
        # source put back inside its copy, the keeper still granting, its
        # target holding a copy the guard would empty once the hold is
        # lifted). Its plan runs when it has a step past the counters. A
        # refused plan (a shard not held) leaves it as it is; any other
        # error is raised (#850).
        try:
            steps = plan(names, report)
        except ShardError as e:
            if e.kind != "refused" or not report.clean:
                raise
            return report
        behind = _left_behind(names, report, steps)
        if behind is not None:
            n, (lo, hi), to = behind
            raise ShardError("refused", f"shard {n} has rows in {lo:x}-{'max' if hi is None else format(hi, 'x')}, which the map gives to shard {to}, and this SDK's repair does not compare them: run the repair of the Rust or the TypeScript SDK")
        if report.clean:
            if all(s.kind == "raise" for s in steps):
                # Nothing else to do, but for the keeper's counters: one of an SDK before
                # 0.19, or in TypeScript, does not notice that it was put back, and would give
                # a number a second time. The counters alone, which change nothing if they
                # are high enough.
                # Then the report is read again: a part can be put back
                # meanwhile, and the answer is from after the last step.
                if last is not None:
                    return report
                for step in steps:
                    apply(step)
                last = "raised"
                continue
        key = ";".join(str(s) for s in steps)
        if key == last:
            return report
        busy = report.keeper is not None and report.keeper.current is not None and not any(s.kind == "abandon" for s in steps)
        for step in steps:
            if step.kind == "move" and busy:
                continue
            apply(step)
            if step.kind == "move":
                break
        last = key


def encode_step(s: Step) -> Optional[bytes]:
    """The body of a shard's `repair` call for a step; None for the keeper's
    (raise, abandon)."""
    w = Writer()
    if s.kind == "aside":
        _put_hi(w.u64(0).u64(s.lo), s.hi).u64(s.op)
    elif s.kind == "open":
        _put_hi(w.u64(1).u64(s.lo), s.hi).u64(s.op).u64(s.version)
    elif s.kind == "end-target":
        w.u64(2).u64(s.op)
    elif s.kind == "move":
        _put_hi(w.u64(3).u64(s.lo), s.hi)
    elif s.kind == "adopt":
        w.u64(4).u64(s.op).u64(("cancel", "commit", "forget", "forget-aside").index(s.how)).u64(s.version)
    else:
        return None
    return w.finish()
