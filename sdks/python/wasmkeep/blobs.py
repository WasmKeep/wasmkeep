"""Files (ADR 0030): kept in the app's part of the bucket, or on the node's
disk without one, in the actor's own namespace. No call names another's.

```python
from wasmkeep import blobs

blobs.put("photos/1.jpg", data, content_type="image/jpeg", if_absent=True)
file = blobs.get("photos/1.jpg")  # None if there is none
for info in blobs.list_all("photos/"):
    print(info.key, info.size)
```

A module of its own, never imported by `wasmkeep`: `python -m wasmkeep build`
gives a component `wasmkeep:actor/blobs` only when the app imports this
module, so the others link on a node of any release. The calls are buffered
(a whole file, up to 16 MiB); streams are not in this SDK yet. A key is 1 to
512 bytes of `[A-Za-z0-9._~-]` and `/`, in segments that are not empty, `.`
or `..`.

Every call raises a `BlobError` when the host refuses or fails it.
"""

from dataclasses import dataclass
from typing import Iterator, List, Optional, Tuple, Union

from . import Err

# As in wasmkeep/__init__.py: these exist only inside a component.
try:
    from wit_world.imports import blobs as _blobs
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _blobs = _Outside()
except ImportError as _narrow:
    raise ImportError(
        "wasmkeep: this component was built without files: import wasmkeep.blobs "
        "by its name in the app's own modules, where `python -m wasmkeep build` sees it"
    ) from _narrow

__all__ = [
    "BLOB_ERROR_KINDS",
    "BlobError",
    "BlobFile",
    "BlobInfo",
    "Listing",
    "UploadLink",
    "delete",
    "get",
    "head",
    "link_download",
    "link_upload",
    "list",
    "list_all",
    "put",
]

# The kinds of `BlobError` (the WIT `blob-error` cases).
BLOB_ERROR_KINDS = (
    "invalid-key",
    "too-large",
    "quota-exceeded",
    "conflict",
    "not-allowed",
    "unavailable",
)


class BlobError(Exception):
    """A call the host refused or failed. `kind` is one of
    `BLOB_ERROR_KINDS`. `conflict`: a write's condition did not hold.
    `unavailable`: the bucket or disk failed or did not answer in time, and it
    is not known whether a write landed: read the file before writing again.
    `detail` is the host's text, for some kinds."""

    def __init__(self, kind: str, detail: str = ""):
        super().__init__(f"{kind}: {detail}" if detail else kind)
        self.kind = kind
        self.detail = detail


@dataclass(frozen=True)
class BlobInfo:
    """A file's information."""

    key: str
    size: int
    # As given when written; `application/octet-stream` if none was.
    content_type: str
    # Opaque: compare, never parse.
    etag: str
    # Milliseconds since the epoch, by the bucket's clock.
    modified_ms: int


@dataclass(frozen=True)
class BlobFile:
    """A whole file: its information and its bytes."""

    info: BlobInfo
    body: bytes

    def text(self) -> str:
        """The body as UTF-8 text."""
        return self.body.decode()


@dataclass(frozen=True)
class Listing:
    """One page of files, in key order."""

    entries: List[BlobInfo]
    # Pass as `after` for the next page; None at the end.
    next: Optional[str]


@dataclass(frozen=True)
class UploadLink:
    """What the browser must send: `method` to `url`, with exactly these
    headers, and a body of exactly the size given."""

    url: str
    method: str
    headers: List[Tuple[str, str]]
    expires_at_ms: int


_KINDS = {
    "BlobError_InvalidKey": "invalid-key",
    "BlobError_TooLarge": "too-large",
    "BlobError_QuotaExceeded": "quota-exceeded",
    "BlobError_Conflict": "conflict",
    "BlobError_NotAllowed": "not-allowed",
}


def _host(f, *args):
    try:
        return f(*args)
    except Err as e:
        kind = _KINDS.get(type(e.value).__name__, "unavailable")
        raise BlobError(kind, getattr(e.value, "value", "")) from None


def _info(i) -> BlobInfo:
    return BlobInfo(i.key, i.size, i.content_type, i.etag, i.modified_ms)


def head(key: str) -> Optional[BlobInfo]:
    """The file's information, or None if there is none."""
    found = _host(_blobs.head, key)
    return None if found is None else _info(found)


def get(key: str) -> Optional[BlobFile]:
    """The whole file, up to 16 MiB (`too-large` past it), or None."""
    found = _host(_blobs.get, key)
    return None if found is None else BlobFile(_info(found[0]), bytes(found[1]))


def put(
    key: str,
    body: Union[str, bytes, bytearray, memoryview],
    *,
    content_type: Optional[str] = None,
    if_absent: bool = False,
    if_match: Optional[str] = None,
) -> BlobInfo:
    """Writes the whole file, up to 16 MiB; returns once it is durable.

    `content_type` is `type/subtype` with optional parameters
    (`application/octet-stream` by default). With `if_absent`, writes only if
    no file has this key; with `if_match`, only if the file's ETag is this
    one: `conflict` otherwise."""
    if if_absent and if_match is not None:
        raise ValueError("put: if_absent and if_match are exclusive")
    if if_match is not None:
        condition = _blobs.Condition_Etag(if_match)
    elif if_absent:
        condition = _blobs.Condition_Absent()
    else:
        condition = _blobs.Condition_Any()
    data = body.encode() if isinstance(body, str) else bytes(body)
    return _info(_host(_blobs.put, key, data, _blobs.WriteOptions(content_type, condition)))


def delete(key: str) -> None:
    """Removes the file if it exists; durable when it returns."""
    _host(_blobs.delete, key)


def list(prefix: str = "", *, after: Optional[str] = None, limit: int = 1_000) -> Listing:
    """One page of the files whose key starts with `prefix` (as a string: `up`
    finds `uploads/a`), after the key `after`, at most `limit` (1 to
    1,000)."""
    page = _host(_blobs.list, prefix, after, limit)
    return Listing([_info(i) for i in page.entries], page.next)


def list_all(prefix: str = "", page_size: int = 1_000) -> Iterator[BlobInfo]:
    """Every file whose key starts with `prefix`, page after page. A page may
    be short, or empty, with more after it: this follows `next`, not the
    page's length."""
    after = None
    while True:
        page = list(prefix, after=after, limit=page_size)
        yield from page.entries
        if page.next is None:
            return
        after = page.next


def link_download(
    key: str, *, expires_in_secs: Optional[int] = None, inline: bool = False, filename: Optional[str] = None
) -> str:
    """A link a browser downloads the file from, without this code. It works
    for `expires_in_secs` (300 by default, at most 3,600). `inline` shows it
    instead: only images, audio, video and plain text (`not-allowed`
    otherwise). `filename` is the download's (by default the key's last
    segment)."""
    disposition = _blobs.Disposition_Inline() if inline else _blobs.Disposition_Attachment(filename)
    return _host(_blobs.link_download, key, _blobs.DownloadOptions(expires_in_secs, disposition))


def link_upload(key: str, *, size: int, content_type: str, expires_in_secs: Optional[int] = None) -> UploadLink:
    """A link a browser uploads one new file to, without this code: exactly
    `size` bytes of `content_type`, within `expires_in_secs` (900 by default,
    at most 3,600)."""
    link = _host(_blobs.link_upload, key, _blobs.UploadOptions(size, content_type, expires_in_secs))
    return UploadLink(link.url, link.method, [(h[0], h[1]) for h in link.headers], link.expires_at_ms)
