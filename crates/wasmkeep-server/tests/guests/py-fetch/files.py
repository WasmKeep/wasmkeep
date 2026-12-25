"""The files routes (../files-rust says what each does): what every SDK's files
must do alike. crates/wasmkeep-server/tests/cluster/blobs.rs asks."""

from wasmkeep import Response, blobs

STATUS = {"invalid-key": 400, "not-allowed": 403, "conflict": 409, "too-large": 413, "quota-exceeded": 507}
MISSING = Response("none", 404)


def serve(req, path, query):
    """The answer of a files route, or None for another path."""
    q = dict(pair.partition("=")[::2] for pair in query.split("&"))
    route, _, key = path[1:].partition("/")
    try:
        return _serve(req, route, key, q)
    except blobs.BlobError as e:
        return Response(f"err:{e}", STATUS.get(e.kind, 503))


def _serve(req, route, key, q):
    if route == "files" and req.method == "PUT":
        i = blobs.put(
            key,
            req.bytes(),
            content_type=q.get("type"),
            if_absent=req.fields.get("if-none-match") == "*",
            if_match=req.fields.get("if-match"),
        )
        return f"ok {i.etag} {i.size} {i.content_type}"
    if route == "files" and req.method == "DELETE":
        blobs.delete(key)
        return "ok"
    if route == "files":
        file = blobs.get(key)
        return MISSING if file is None else file.text()
    if route == "info":
        i = blobs.head(key)
        return MISSING if i is None else f"{i.size} {i.content_type}"
    if route == "all":
        found = blobs.list_all(q.get("prefix", ""), int(q.get("page", "1000")))
        return "\n".join(i.key for i in found)
    if route == "page":
        page = blobs.list(q.get("prefix", ""), after=q.get("after"), limit=int(q.get("limit", "1000")))
        return "\n".join([i.key for i in page.entries] + [f"next={page.next or '-'}"])
    if route == "link":
        return blobs.link_download(key, inline="inline" in q)
    if route == "upload-link":
        return blobs.link_upload(key, size=10, content_type="image/png").url
    return None
