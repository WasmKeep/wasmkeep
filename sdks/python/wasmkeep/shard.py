"""The caller's side of a sharded map (ADR 0049): the names of a map's actors,
the refusals its shards send, the routes, and `Admin`, the operator's calls
that set a map up, split and merge it, move a boundary, report its status and
check it after a restore.

The shard, keeper and directory classes are Rust or TypeScript
(docs/build/languages.md); the key-value API on a map is `kv.MapClient`, which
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
from typing import Callable, List, Optional, Tuple, Union

from . import directory
from ._call import CallFailed, call
from .wire import U64_MAX, Reader, Writer, check_u64, lossy

__all__ = [
    "HINT_HEADER",
    "VERSION_HEADER",
    "MAX_SHAPE",
    "RETRY_FOR_MS",
    "Admin",
    "Answer",
    "Directory",
    "Finding",
    "Io",
    "Names",
    "Operator",
    "Refusal",
    "Shape",
    "ShardError",
    "Snapshot",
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
    return ShardError("call", f"answered {status}: {text}")


# ------------------------------------------------------------------- names


def _class_ok(s: str) -> bool:
    return isinstance(s, str) and s != "" and len(s.encode("utf-8", "surrogatepass")) <= 256 and not _CLASS_BAD.search(s)


@dataclass(frozen=True)
class Names:
    """A map's actors: the keeper `<class>/<map>`, the shards
    `<class>/<map>.<n>`, its directory `<directory class>/shard:<map>`, and
    the one actor that checks and repairs it, `operator/<map>`."""

    class_name: str
    map: str
    directory_class: str = "directory"

    def validate(self) -> None:
        if not isinstance(self.map, str) or not _MAP.fullmatch(self.map) or not all(_class_ok(c) for c in (self.class_name, self.directory_class)):
            raise _invalid()

    def shard(self, n: int) -> str:
        return f"{self.class_name}/{self.map}.{n}"

    def keeper(self) -> str:
        return f"{self.class_name}/{self.map}"

    def directory(self) -> str:
        return f"{self.directory_class}/shard:{self.map}"

    def operator(self) -> str:
        return f"operator/{self.map}"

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

    def _wait_while(self, op: int, deadline: int) -> None:
        while True:
            current = self._keeper_status().current
            if current is None or current.op != op or self.io.now_ms() >= deadline:
                return
            self.io.sleep_ms(20)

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

    def cancel(self, op: int) -> bool:
        """Asks the source of the change `op` (what `split` or `merge`
        answered, or `status` says) to cancel it; False if it is not in
        progress. After an error it is not known whether the change is
        cancelled: call it again."""
        g = self._keeper_status().current
        if g is None or g.op != op:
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
        """Asks the shard serving the entry at `lo` to give all of it to its
        neighbour on `keep`'s side ("left" or "right"); returns the change's op
        once the keeper granted it."""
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


# ---------------------------------------------------------------- operator
# The operator of a map: `map-operator.wasm` of a release, which checks and
# repairs it after a restore (operator-vectors.txt).

_OPERATOR_PREFIX = "/wasmkeep-map-operator/v1/"


@dataclass(frozen=True)
class Finding:
    """A line of a report: its first word says of which kind it is; `blocks`:
    the map is not clean because of it."""

    text: str
    blocks: bool


@dataclass(frozen=True)
class Answer:
    """What the operator answers.

    `clean`: nothing is left to do, but to lift the hold; never with rows in
    `newer`. `advice`: what to do next, in words (the calls that it names are
    Rust's: `Admin::repair(5)` is `operator.repair(5)`). `newer`: `repair`
    stopped, and did nothing more: rows that the map leaves behind, one text
    for a range; export and compare them, then call it with `accept`. `again`,
    if it is not empty: `repair` has more to do than one call has time for, and
    `waits` says what for."""

    clean: bool
    lines: List[Finding] = field(default_factory=list)
    advice: List[str] = field(default_factory=list)
    newer: List[str] = field(default_factory=list)
    accept: bytes = b""
    again: bytes = b""
    waits: str = ""


def _ask(names: Names) -> Writer:
    w = Writer()
    for name in (names.class_name, names.map, names.directory_class):
        w.bytes(name.encode())
    return w


def encode_check(names: Names, highest: Optional[int]) -> bytes:
    return _ask(names).u64(0 if highest is None else highest + 1).finish()


def encode_repair(names: Names, highest: int, accept: bytes = b"", again: bytes = b"") -> bytes:
    return _ask(names).u64(highest).bytes(accept).bytes(again).finish()


def encode_clear(names: Names, highest: int, shard: int, lo: int, drop: Optional[Tuple[int, str]] = None) -> bytes:
    w = _ask(names).u64(highest).u64(shard).u64(lo)
    if drop is None:
        return w.u64(0).finish()
    return w.u64(1).u64(drop[0]).bytes(drop[1].encode()).finish()


def decode_answer(body: bytes) -> Answer:
    r = _R(body)
    clean = r.num() == 1
    lines = []
    for _ in range(r.num()):
        blocks = r.num() == 1
        lines.append(Finding(r.text(), blocks))
    advice = [r.text() for _ in range(r.num())]
    newer = [r.text() for _ in range(r.num())]
    return Answer(clean, lines, advice, newer, r.bytes(), r.bytes(), r.text())


def no_operator(names: Names) -> str:
    """What a call to an operator that is not there says."""
    return f"the map {names.map} has no operator, which checks and repairs it after a restore: deploy map-operator.wasm of the release as class operator"


class Operator:
    """Calls the operator of a map. Expose it only behind the application's
    access rule."""

    def __init__(self, class_name: str, map_name: str, directory_class: str = "directory"):
        self.names = Names(class_name, map_name, directory_class)

    def _send(self, op: str, body: bytes) -> Answer:
        try:
            status, reply = call(self.names.operator(), "POST", _OPERATOR_PREFIX + op, {}, body)
        except CallFailed as e:
            if str(e).startswith("invalid address"):
                raise ShardError("refused", no_operator(self.names)) from None
            raise ShardError("call", str(e)) from None
        if status == 503:
            raise ShardError("not-built", lossy(reply))
        if status != 200:
            raise answer_error(status, reply)
        return decode_answer(reply)

    def check(self, highest: Optional[int] = None) -> Answer:
        """Reads every part of the map, and says what is wrong and what to do
        about it: after a restore, with the map held. `highest` is the highest
        shard number that `wasmkeep actor list --map` prints; without it the
        answer is never clean. Changes nothing."""
        self.names.validate()
        return self._send("check", encode_check(self.names, None if highest is None else check_u64(highest, "highest")))

    def repair(self, highest: int, accept: bytes = b"", again: bytes = b"") -> Answer:
        """Repairs a held map, until it is clean or what is left is yours.

        If it stops with rows in `newer`, it has changed nothing more: export
        those shards, compare, and call it with `accept`. It goes on only if
        they are still exactly those rows. A call takes up to 20 s: if `again`
        is not empty, call it with that, and with the same `accept`, in another
        event. After an error, keep the map held and call it again."""
        self.names.validate()
        return self._send("repair", encode_repair(self.names, check_u64(highest, "highest"), accept, again))

    def clear_aside(self, highest: int, shard: int, lo: int, drop: Optional[Tuple[int, str]] = None) -> Answer:
        """Clears a range that a repair set aside, as the advice writes it out:
        served again by its shard, or (`drop`: the count of rows, and the
        incarnation that they were read from) its rows deleted. Answers what a
        check says then."""
        self.names.validate()
        return self._send("clear-aside", encode_clear(self.names, check_u64(highest, "highest"), check_u64(shard, "shard"), check_u64(lo, "lo"), drop))
