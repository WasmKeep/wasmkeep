"""The S3 questions in connect_langs.rs."""
from wasmkeep import s3

KEY = "a//b +.jpg"


def answer(q, _name):
    try:
        if q in ("put", "conflict", "lost"):
            return s3.put("main", KEY if q == "put" else q, b"abc", content_type="image/jpeg", if_absent=True)
        if q == "head":
            i = s3.head("main", KEY)
            return f"{i.size} {i.content_type}" if i else "none"
        if q in ("get", "broken"):
            o = s3.get("main", KEY if q == "get" else q, byte_range=(1, 2))
            return f"{o.info.size} {o.body.decode()}" if o else "none"
        if q == "list":
            p = s3.list("main", "a/", limit=1)
            return f"{p.entries[0].key} {p.next}"
        if q == "download":
            return str("X-Amz-Expires=300&" in s3.link_download("main", KEY)).lower()
        if q == "upload":
            link = s3.link_upload("main", KEY, size=3, content_type="image/jpeg")
            return str("content-length%3Bcontent-type%3Bhost" in link).lower()
        s3.delete("main", KEY)
        return "ok"
    except s3.S3Error as e:
        return f"{e.kind} {e.unknown_outcome} {e.safe_to_retry}".lower()
