"""Objects in an app's own S3 bucket. Keys are relative to the binding."""

from ._connect import connect_error, describe, host, missing

try:
    from wit_world.imports import s3 as _s3
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _s3 = _Outside()
except ImportError as _narrow:
    raise missing("s3", "S3") from _narrow


class S3Error(Exception):
    """Check unknown_outcome before repeating a write."""

    def __init__(self, kind, detail="", status=None, code=None):
        super().__init__(describe(kind, detail))
        self.kind = kind
        self.detail = detail
        self.status = status
        self.code = code
        self.safe_to_retry = kind == "unavailable"
        self.unknown_outcome = kind in ("unknown-outcome", "timeout")


def _lift(error, _call):
    if type(error).__name__ == "Error_Conflict":
        return S3Error("conflict")
    if type(error).__name__ == "Error_Bucket":
        b = error.value
        return S3Error("bucket", b.code, b.status, b.code)
    return S3Error(*connect_error(error.value))


def head(binding, key, *, timeout_ms=None):
    """Metadata or None for a missing key."""
    return host(_lift, None, _s3.head, binding, key, _s3.Options(timeout_ms))


def get(binding, key, *, byte_range=None, timeout_ms=None):
    """An object with info and body, or None. byte_range is (offset, length)."""
    part = _s3.ByteRange(*byte_range) if byte_range is not None else None
    return host(_lift, None, _s3.get, binding, key, _s3.GetOptions(part, timeout_ms))


def put(binding, key, body, *, content_type=None, if_absent=False, if_match=None, timeout_ms=None):
    """Store bytes and return the ETag if available."""
    options = _s3.PutOptions(content_type, if_absent, if_match, timeout_ms)
    return host(_lift, None, _s3.put, binding, key, bytes(body), options)


def delete(binding, key, *, timeout_ms=None):
    return host(_lift, None, _s3.delete, binding, key, _s3.Options(timeout_ms))


def list(binding, prefix="", *, after=None, limit=None, timeout_ms=None):
    """Use page.next as after for another page."""
    options = _s3.ListOptions(after, limit, timeout_ms)
    return host(_lift, None, _s3.list, binding, prefix, options)


def link_download(binding, key, *, content_type=None, content_disposition=None, seconds=None, timeout_ms=None):
    options = _s3.DownloadOptions(content_type, content_disposition, seconds, timeout_ms)
    return host(_lift, None, _s3.link_download, binding, key, options)


def link_upload(binding, key, *, size, content_type, seconds=None, timeout_ms=None):
    options = _s3.UploadOptions(size, content_type, seconds, timeout_ms)
    return host(_lift, None, _s3.link_upload, binding, key, options)
