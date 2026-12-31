"""A directory map (ADR 0040): the client side.

A directory actor holds a map of the 64-bit points, `[lo, hi)` ranges each
naming a target actor. The aggregation tree and the sharded map route by it:
a key's `point` falls in one entry, and the entry names the actor that takes
the key. The directory class itself is Rust or TypeScript (docs/build/languages.md);
this module reads its map over `actors.call`.

```python
from wasmkeep import directory

d = directory.Client("directory/shard:users")
entry, version = d.lookup(directory.point("user:42"))
```
"""

import re
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from ._call import CallFailed, call
from .wire import U64_MAX, Data, Reader, Writer, check_u64, lossy, to_bytes

__all__ = ["MAX_ENTRIES", "MAX_META", "Client", "DirectoryError", "Entry", "Map", "point", "decode_map", "encode_map"]

PREFIX = "/wasmkeep-directory/v1/"
MAX_ENTRIES = 4096
"""The most entries a map holds."""
MAX_META = 1024
"""The most bytes of an entry's metadata."""

_I64_MAX = (1 << 63) - 1
_CONTROL = re.compile("[\x00-\x1f\x7f-\x9f]")


def point(key: Data) -> int:
    """The key's point: FNV-1a 64 of its bytes (`str` is UTF-8), then a
    64-bit finalizer, the same in every SDK."""
    h = 0xCBF29CE484222325
    for b in to_bytes(key):
        h = ((h ^ b) * 0x100000001B3) & U64_MAX
    h ^= h >> 33
    h = (h * 0xFF51AFD7ED558CCD) & U64_MAX
    h ^= h >> 33
    h = (h * 0xC4CEB9FE1A85EC53) & U64_MAX
    return h ^ (h >> 33)


class DirectoryError(Exception):
    """A directory's refusal (`status`: 403 not the owner, 404 no map, 409 a
    version conflict, with the map's `version`), or an answer this SDK cannot
    read (400)."""

    def __init__(self, status: int, message: str, version: Optional[int] = None):
        super().__init__(f"directory {status}: {message}")
        self.status = status
        self.version = version


def _invalid() -> DirectoryError:
    return DirectoryError(400, "invalid directory request or reply")


@dataclass
class Entry:
    """One range of a map: the points from `lo` up to `hi` (exclusive; None
    is 2^64), served by `target` (`class/name`)."""

    lo: int
    hi: Optional[int]
    target: str
    version: int
    meta: bytes = field(default=b"")

    def contains(self, p: int) -> bool:
        return self.lo <= p and (self.hi is None or p < self.hi)


@dataclass
class Map:
    """A directory's map: its version and its entries in lo order, which
    cover every point once."""

    version: int
    entries: List[Entry]

    def lookup(self, p: int) -> Entry:
        """The entry `p` falls in (`DirectoryError` 400 if none does)."""
        check_u64(p, "point")
        for e in self.entries:
            if e.contains(p):
                return e
        raise _invalid()


def _target_ok(target: str, meta: bytes) -> bool:
    slash = target.find("/")
    return (
        slash >= 1
        and slash != len(target) - 1
        and len(target.encode()) <= 1024
        and not _CONTROL.search(target)
        and len(meta) <= MAX_META
    )


def _text(b: Optional[bytes]) -> str:
    if b is None:
        raise _invalid()
    try:
        return b.decode("utf-8")
    except UnicodeDecodeError:
        raise _invalid() from None


def _num(r: Reader) -> int:
    v = r.u64()
    if v is None:
        raise _invalid()
    return v


def _read_entry(r: Reader) -> Entry:
    lo, has, upper = _num(r), _num(r), _num(r)
    if not ((has == 0 and upper == 0) or (has == 1 and upper > lo)):
        raise _invalid()
    target = _text(r.bytes())
    version = _num(r)
    meta = r.bytes()
    if meta is None or not _target_ok(target, meta):
        raise _invalid()
    return Entry(lo, upper if has == 1 else None, target, version, meta)


def decode_map(body: bytes) -> Map:
    """Reads a map as a directory answers it."""
    r = Reader(body)
    version, count = _num(r), _num(r)
    if count == 0 or count > MAX_ENTRIES or version == 0 or version > _I64_MAX:
        raise _invalid()
    entries = [_read_entry(r) for _ in range(count)]
    if not r.is_empty() or entries[0].lo != 0 or entries[-1].hi is not None:
        raise _invalid()
    for i, e in enumerate(entries):
        if e.version == 0 or e.version > version or (i > 0 and entries[i - 1].hi != e.lo):
            raise _invalid()
    return Map(version, entries)


def _write_entry(w: Writer, e: Entry) -> Writer:
    return w.u64(e.lo).u64(0 if e.hi is None else 1).u64(e.hi or 0).bytes(e.target.encode()).u64(e.version).bytes(e.meta)


def encode_map(m: Map) -> bytes:
    """Writes a map as a directory answers it (for tests and fakes)."""
    w = Writer().u64(m.version).u64(len(m.entries))
    for e in m.entries:
        _write_entry(w, e)
    return w.finish()


def encode_lookup_reply(version: int, e: Entry) -> bytes:
    """A lookup's answer (for tests and fakes)."""
    return _write_entry(Writer().u64(version), e).finish()


def decode_lookup_reply(body: bytes) -> Tuple[Entry, int]:
    """The entry of a lookup's answer, and the map's version."""
    r = Reader(body)
    version = _num(r)
    e = _read_entry(r)
    if not r.is_empty():
        raise _invalid()
    return e, version


class Client:
    """Reaches one directory actor. No lookup cache."""

    def __init__(self, address: str):
        self.address = address

    def _call(self, op: str, body: bytes = b"") -> bytes:
        status, reply = call(self.address, "POST", PREFIX + op, {}, body)
        if status != 200:
            version = Reader(reply).u64() if status == 409 else None
            said = "" if status == 409 else lossy(reply)
            raise DirectoryError(status, said or "directory refused request", version)
        return reply

    def entries(self) -> Map:
        """The whole map. A failed call raises `CallFailed`."""
        return decode_map(self._call("entries"))

    def lookup(self, p: int) -> Tuple[Entry, int]:
        """The entry `p` falls in, and the map's version."""
        return decode_lookup_reply(self._call("lookup", Writer().u64(check_u64(p, "point")).finish()))


__all__ += ["CallFailed"]
