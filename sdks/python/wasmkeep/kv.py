"""Key-value storage built from actors (ADR 0015): the client side.

Keys are spread over a fixed number of shard actors of one class
(`<class>/shard-0` .. `shard-<n-1>`), chosen by FNV-1a 64 of the key modulo
`n`. Each shard keeps its keys in its own SQLite database, so every
operation on a key is strongly consistent. The shard class is the Rust SDK's
ready-made shard, deployed from `examples/jobs/kv`; this client speaks its
protocol (`/wasmkeep-kv/v1`) over `actors.call`.

```python
from wasmkeep import kv

store = kv.Client("kv", 8)
version = store.put("user:42", "Ada")
entry = store.get("user:42")                    # Entry(value, version, expires_at) or None
store.compare_and_set("user:42", version, "Ada L.")  # KvError kind "conflict" if it moved
```
"""

import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from . import shard
from .directory import point
from ._call import CallFailed, call, call_known, get_many
from .wire import (
    MAX_KEY_LEN,
    READ_CACHE_BYTES,
    READ_CACHE_ENTRIES,
    Data,
    Entry,
    Expect,
    ReadCache,
    Reader,
    allows,
    check_u32,
    check_u64,
    decode_entry,
    decode_keys,
    encode_expect,
    hex,
    lossy,
    merge_pages,
    shard_for,
    shard_name,
    to_bytes,
)

__all__ = [
    "MAX_KEY_LEN",
    "READ_CACHE_BYTES",
    "READ_CACHE_ENTRIES",
    "Answered",
    "Client",
    "Entry",
    "Expect",
    "KvError",
    "MapClient",
    "allows",
    "shard_for",
    "shard_name",
]

_PREFIX = "/wasmkeep-kv/v1"
_EXPECT = "x-wasmkeep-kv-expect"
_TTL = "x-wasmkeep-kv-ttl-ms"
_DURABLE = "x-wasmkeep-kv-durable"


class KvError(Exception):
    """Why a KV operation failed, as `kind`:

    - "conflict": a conditional write found another version (or a key where
      it expected none);
    - "key-too-long": the key is longer than `MAX_KEY_LEN` bytes;
    - "storage": the shard's database refused the operation;
    - "call": the call to the shard failed, or the host answered that the
      request may have run. The outcome of a write is then
      not known (it may have applied): re-read before retrying a conditional
      write;
    - "refused": the shard answered with an unexpected `status`;
    - "closed": a mapped key's range stayed closed (moving) for the whole
      retry time (`MapClient` only). The request was never served.
    """

    def __init__(self, kind: str, detail: str = "", status: Optional[int] = None):
        if kind == "conflict":
            message = "conflict: the key changed"
        elif kind == "key-too-long":
            message = f"key longer than {MAX_KEY_LEN} bytes"
        elif kind == "storage":
            message = f"storage: {detail}"
        elif kind == "call":
            message = detail
        elif kind == "closed":
            message = "closed: the key's range is moving; try again"
        else:
            message = f"shard answered {status}: {detail}"
        super().__init__(message)
        self.kind = kind
        self.detail = detail
        """The detail: the call's error, or the shard's answer."""
        self.status = status
        """The shard's status, for "refused"."""


def _bad_reply() -> KvError:
    return KvError("refused", "malformed reply from shard", 200)


def _refused(status: int, body: bytes) -> KvError:
    return KvError("refused", lossy(body), status)


def _check_key(key: bytes) -> None:
    if len(key) > MAX_KEY_LEN:
        raise KvError("key-too-long")


def _now_ms() -> int:
    return int(time.time() * 1000)


# One per instance: lost with it (hibernation, a failed event, a deploy).
_CACHE = ReadCache(READ_CACHE_ENTRIES, READ_CACHE_BYTES)


class Client:
    """Reaches the shards of one class. Cheap to create; keep one per
    class."""

    def __init__(self, class_name: str, shards: int):
        """Keys spread over `shards` actors of `class_name` (at least one).
        Every caller must use the same count."""
        self.class_name = class_name
        self.shards = max(1, check_u32(shards, "shards"))
        self._cache_ms = 0

    def with_read_cache(self, max_age_ms: int) -> "Client":
        """Serve `get` from an in-memory cache in this actor's instance when
        the entry was read less than `max_age_ms` ago. After a TTL write,
        the next get asks the shard for the expiry. Other actors' writes
        show up within `max_age_ms`. The cache
        is shared by the instance's clients of a class: a write through any
        of them, cached or not, drops the key's cached entry first. It holds
        at most `READ_CACHE_ENTRIES` entries and `READ_CACHE_BYTES` bytes; a
        larger value is not cached. The cache is lost with the instance
        (hibernation, a failed event, a deploy).
        Returns this client."""
        self._cache_ms = check_u64(max_age_ms, "max_age_ms")
        return self

    def _address(self, key: bytes) -> str:
        return f"{self.class_name}/{shard_name(shard_for(key, self.shards))}"

    def _cache_key(self, key: bytes) -> bytes:
        return self.class_name.encode() + b"\0" + key

    def _remember(self, key: bytes, sent: int, entry: Optional[Entry]) -> None:
        if self._cache_ms > 0:
            _CACHE.insert(self._cache_key(key), sent, entry)

    def _invalidate(self, key: bytes) -> None:
        # Whether or not this client caches: the cache is shared by the
        # instance's clients of the class. Every write calls it before it is
        # sent, so no outcome (a failed call, a refusal, a malformed reply)
        # leaves an older value cached.
        _CACHE.remove(self._cache_key(key))

    def _call(self, key: bytes, method: str, headers: Dict[str, str], body: bytes):
        if method != "GET":
            self._invalidate(key)
        try:
            return call(self._address(key), method, f"{_PREFIX}/k/{hex(key)}", headers, body)
        except CallFailed as e:
            raise KvError("call", str(e)) from None

    def get(self, key: Data) -> Optional[Entry]:
        """The entry at `key` (None if absent or expired), from the read
        cache if one is set and fresh."""
        k = to_bytes(key)
        if self._cache_ms > 0:
            hit, entry = _CACHE.get(self._cache_key(k), _now_ms(), self._cache_ms)
            if hit:
                return entry
        return self.get_fresh(k)

    def get_fresh(self, key: Data) -> Optional[Entry]:
        """The entry at `key`, always asking the shard."""
        k = to_bytes(key)
        _check_key(k)
        sent = _now_ms() if self._cache_ms else 0
        status, body = self._call(k, "GET", {}, b"")
        entry: Optional[Entry] = None
        if status in (200, 206):
            entry = decode_entry(body)
            if entry is None:
                raise _bad_reply()
            if status == 206:
                # A legacy value fits only without its frame.
                size = int.from_bytes(entry.value, "big")
                if len(entry.value) != 8 or not (16 << 20) - 20 < size <= (16 << 20):
                    raise _bad_reply()
                status, raw = self._call(k, "GET", {_EXPECT: str(entry.version)}, b"")
                if status != 206:
                    raise _refused(status, raw)
                if len(raw) != size:
                    raise _bad_reply()
                entry = Entry(raw, entry.version, entry.expires_at)
        elif status != 404:
            raise _refused(status, body)
        self._remember(k, sent, entry)
        return entry

    def put(self, key: Data, value: Data) -> int:
        """Stores `value` at `key` (durably); returns the new version."""
        return self.put_with(key, value)

    def compare_and_set(self, key: Data, expected: Optional[int], value: Data) -> int:
        """Stores `value` only if `key` is at version `expected` (None:
        absent); `KvError` "conflict" otherwise."""
        return self.put_with(key, value, expect="absent" if expected is None else expected)

    def put_with(
        self,
        key: Data,
        value: Data,
        expect: Expect = "any",
        ttl_ms: Optional[int] = None,
        durable: bool = True,
    ) -> int:
        """Stores `value` at `key`; returns the new version.

        - `expect`: the condition the write needs: "any" (none, the
          default), "absent", or a version;
        - `ttl_ms`: expire the key this many milliseconds after the write;
        - `durable`: return only once the write is durable (in the bucket in
          a cluster, fsynced on one node). False acknowledges once committed
          on the shard's node: faster, but a node lost in that window loses
          it.
        """
        k = to_bytes(key)
        v = to_bytes(value)
        _check_key(k)
        headers = {_EXPECT: encode_expect(expect), _DURABLE: "1" if durable else "0"}
        if ttl_ms is not None:
            headers[_TTL] = str(check_u64(ttl_ms, "ttl_ms"))
        sent = _now_ms() if self._cache_ms else 0
        status, body = self._call(k, "PUT", headers, v)
        version = _written(status, body, mapped=False)
        if ttl_ms is None:
            self._remember(k, sent, Entry(v, version))
        return version

    def delete(self, key: Data) -> bool:
        """Removes `key`; True if it was there."""
        return self._delete_with(key, "any")

    def delete_if(self, key: Data, version: int) -> bool:
        """Removes `key` only if it holds `version`; `KvError` "conflict"
        otherwise."""
        return self._delete_with(key, check_u64(version, "version"))

    def _delete_with(self, key: Data, expect: Expect) -> bool:
        k = to_bytes(key)
        _check_key(k)
        sent = _now_ms() if self._cache_ms else 0
        status, body = self._call(k, "DELETE", {_EXPECT: encode_expect(expect)}, b"")
        removed = _written(status, body, delete=True, mapped=False)
        self._remember(k, sent, None)
        return removed == 1

    def list(self, prefix: Data = b"", after: Optional[Data] = None, limit: int = 100) -> List[bytes]:
        """Up to `limit` keys starting with `prefix`, in byte order, after
        `after` (exclusive) if given: pass the last key of a page to get the
        next one. Asks every shard (one call each), so it costs more than a
        read; keep it for listings, not hot paths."""
        check_u32(limit, "limit")
        path = f"{_PREFIX}/list?prefix={hex(to_bytes(prefix))}&limit={limit}"
        if after is not None:
            path += f"&after={hex(to_bytes(after))}"
        pages = []
        for index in range(self.shards):
            address = f"{self.class_name}/{shard_name(index)}"
            try:
                status, body = call(address, "GET", path, {}, b"")
            except CallFailed as e:
                raise KvError("call", str(e)) from None
            if status != 200:
                raise _refused(status, body)
            keys = decode_keys(body)
            if keys is None:
                raise _bad_reply()
            pages.append(keys)
        return merge_pages(pages, limit)


# ------------------------------------------------------------------ mapped


def decode_mapped_entry(body: bytes) -> Optional[Entry]:
    """A mapped shard's entry: its version, its expiry (0: none) and the
    value. Bytes after them are ignored (the `v1` rule)."""
    r = Reader(body)
    version, expiry, value = r.u64(), r.u64(), r.bytes()
    if version is None or expiry is None or value is None:
        return None
    return Entry(value, version, None if expiry == 0 else expiry)


def decode_listing(body: bytes) -> Optional[Tuple[List[Tuple[int, Optional[int]]], List[bytes]]]:
    """A mapped shard's listing: the ranges it serves, then its keys as a
    nested body. Bytes after the fields, in either, are ignored."""
    r = Reader(body)
    n = r.u64()
    if n is None or n > 4096:
        return None
    ranges: List[Tuple[int, Optional[int]]] = []
    for _ in range(n):
        lo, has, hi = r.u64(), r.u64(), r.u64()
        if lo is None or has is None or hi is None:
            return None
        if has == 0 and hi == 0:
            ranges.append((lo, None))
        elif has == 1 and hi > lo:
            ranges.append((lo, hi))
        else:
            return None
    nested = r.bytes()
    if nested is None:
        return None
    k = Reader(nested)
    count = k.u64()
    if count is None:
        return None
    keys = []
    for _ in range(count):
        key = k.bytes()
        if key is None:
            return None
        keys.append(key)
    return ranges, keys


def _covers_once(ranges: List[Tuple[int, Optional[int]]]) -> bool:
    nxt: Optional[int] = 0
    for lo, hi in sorted(ranges, key=lambda r: r[0]):
        if nxt is None or lo != nxt:
            return False
        nxt = hi
    return nxt is None


def _convert(e: shard.ShardError) -> KvError:
    if e.kind == "closed":
        return KvError("closed")
    if e.kind == "storage":
        return KvError("storage", str(e))
    return KvError("call", str(e))


@dataclass
class Answered:
    """Which shard answered a `MapClient`'s last key request (`class/name`,
    the one called last), and the map version of the range that served it,
    as the shard's own rows hold it (None from a shard before 0.16.1)."""

    shard: str
    version: Optional[int]


class MapClient:
    """The key-value API on a sharded map (ADR 0049): keys spread over the
    shards of a map that `shard.Admin` splits and merges while the app
    writes. The shard and directory classes are Rust or TypeScript; this
    client speaks their `wasmkeep-shard/v1/` wire.

    ```python
    users = kv.MapClient("kv", "users", route=shard.Shape(4))
    version = users.put("user:42", "Ada")
    ```

    A shard checks every key against its own ranges. When the key is not its
    (a `moved` refusal) or its range is moving (a `closed` refusal), the
    request was not run: the client reads the map and sends it again, for at
    most `retry_for_ms` (10 s by default), then raises `KvError` "closed".
    Only those refusals are retried: a failed call or any other answer is
    the request's, and a write that may have run is never sent again. No
    read cache."""

    def __init__(
        self,
        class_name: str,
        map_name: str,
        route: Optional["shard.Route"] = None,
        directory_class: str = "directory",
        retry_for_ms: int = shard.RETRY_FOR_MS,
        io: Optional["shard.Io"] = None,
    ):
        self.names = shard.Names(class_name, map_name, directory_class)
        self.route = route if route is not None else shard.Directory()
        self.retry_for_ms = check_u64(retry_for_ms, "retry_for_ms")
        self._io = io
        self._answered: Optional[Answered] = None

    def last_answered(self) -> Optional[Answered]:
        """Which shard answered the last key request (`get`, a write or a
        delete), and under which map version: None if it got no shard's
        answer (a refusal for the whole retry time, a failed call). Set on a
        conflict too, which is that shard's answer."""
        return self._answered

    def _io_now(self) -> "shard.Io":
        return self._io or shard.live_io(self.names)

    def _send(self, key: Data, method: str, headers: Dict[str, str], body: bytes, served):
        k = to_bytes(key)
        _check_key(k)
        # This client reads the hint of a `409 moved` (ADR 0049).
        headers = dict(headers, **{shard.HINT_HEADER: "1"})
        path = f"{shard.PREFIX}kv/k/{hex(k)}"

        def attempt(target: str):
            try:
                status, answer_headers, reply = call_known(target, method, path, headers, body)
            except CallFailed as e:
                # The request may have run: never sent again.
                raise KvError("call", str(e)) from None
            refusal = shard.parse_refusal(status, reply)
            if refusal is not None:
                return refusal
            v = next((value for name, value in answer_headers if name.lower() == shard.VERSION_HEADER), None)
            self._answered = Answered(target, int(v) if v is not None and v.isascii() and v.isdigit() else None)
            return shard.Served(served(status, reply))

        self._answered = None

        try:
            return shard.routed(self.names, self.route, point(k), self.retry_for_ms, self._io_now(), attempt)
        except shard.ShardError as e:
            raise _convert(e) from None

    def get(self, key: Data) -> Optional[Entry]:
        """The entry at `key` (None if absent or expired)."""

        def served(status: int, body: bytes) -> Optional[Entry]:
            if status == 200:
                entry = decode_mapped_entry(body)
                if entry is None:
                    raise _bad_reply()
                return entry
            if status == 404:
                return None
            raise _refused(status, body)

        return self._send(key, "GET", {}, b"", served)

    def put(self, key: Data, value: Data) -> int:
        """Stores `value` at `key` (durably); returns the new version."""
        return self.put_with(key, value)

    def compare_and_set(self, key: Data, expected: Optional[int], value: Data) -> int:
        """Stores `value` only if `key` is at version `expected` (None:
        absent); `KvError` "conflict" otherwise."""
        return self.put_with(key, value, expect="absent" if expected is None else expected)

    def put_with(self, key: Data, value: Data, expect: Expect = "any", ttl_ms: Optional[int] = None, durable: bool = True) -> int:
        """Stores `value` at `key`, with the options of `Client.put_with`;
        returns the new version."""
        headers = {_EXPECT: encode_expect(expect), _DURABLE: "1" if durable else "0"}
        if ttl_ms is not None:
            headers[_TTL] = str(check_u64(ttl_ms, "ttl_ms"))
        return self._send(key, "PUT", headers, to_bytes(value), _written)

    def delete(self, key: Data) -> bool:
        """Removes `key`; True if it was there."""
        return self._send(key, "DELETE", {_EXPECT: encode_expect("any")}, b"", lambda s, b: _written(s, b, delete=True) == 1)

    def delete_if(self, key: Data, version: int) -> bool:
        """Removes `key` only if it holds `version`; `KvError` "conflict"
        otherwise."""
        expect = encode_expect(check_u64(version, "version"))
        return self._send(key, "DELETE", {_EXPECT: expect}, b"", lambda s, b: _written(s, b, delete=True) == 1)

    def list(self, prefix: Data = b"", after: Optional[Data] = None, limit: int = 100) -> List[bytes]:
        """Up to `limit` keys starting with `prefix`, in byte order, after
        `after`. Asks every shard the map names, and is accepted only when
        their served ranges cover the whole map exactly once: while a range
        moves it waits and asks again, up to `retry_for_ms`, then "closed".
        Not a snapshot across shards."""
        check_u32(limit, "limit")
        try:
            self.names.validate()
        except shard.ShardError as e:
            raise _convert(e) from None
        io = self._io_now()
        deadline = io.now_ms() + self.retry_for_ms
        path = f"{shard.PREFIX}kv/list?prefix={hex(to_bytes(prefix))}&limit={limit}"
        if after is not None:
            path += f"&after={hex(to_bytes(after))}"
        wait = 50
        try:
            while True:
                targets: List[str] = []
                for e in io.entries().entries:
                    t = shard.target_of(self.names, e.target)
                    if t not in targets:
                        targets.append(t)
                ranges: List[Tuple[int, Optional[int]]] = []
                pages = []
                complete = True
                try:
                    answers = list(get_many(targets, path))
                except CallFailed as e:
                    raise KvError("call", f"listing a shard: {e}") from None
                for status, body in answers:
                    if shard.parse_refusal(status, body) is not None:
                        complete = False
                        continue
                    if status != 200:
                        raise _refused(status, body)
                    listing = decode_listing(body)
                    if listing is None:
                        raise _bad_reply()
                    ranges += listing[0]
                    pages.append(listing[1])
                if complete and _covers_once(ranges):
                    return merge_pages(pages, limit)
                now = io.now_ms()
                if now >= deadline:
                    raise KvError("closed")
                io.sleep_ms(min(wait, deadline - now))
                wait = min(wait * 2, 800)
        except shard.ShardError as e:
            raise _convert(e) from None


def _written(status: int, body: bytes, *, delete: bool = False, mapped: bool = True) -> int:
    """A mapped shard's answer to a write that is not a refusal: the new
    version (a put) or whether the key was there (a delete)."""
    if status == 409:
        raise KvError("conflict")
    if status != 200:
        error = _refused(status, body)
        if status in (400, 403, 404, 405, 413, 501, 503):
            raise error
        raise KvError("call", str(error), status)
    v = Reader(body).u64()
    if v is None or (not mapped and len(body) != 8) or (v > 1 if delete else v == 0):
        raise KvError("call", str(_bad_reply()), 200)
    return v
