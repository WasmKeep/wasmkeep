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


# What an event left open, for a later one.
left = {}


def _read_parts(r, part, at):
    """Reads `r` to its end in parts of `part`: how much, and whether each part
    of it is the pattern's from `at`."""
    read, good = 0, True
    while p := r.read(part):
        good = good and p[0] == at % 251 and p[-1] == (at + len(p) - 1) % 251
        read += len(p)
        at += len(p)
    return f"{read} {'good' if good else 'bad'}"


def _parts(req, route, key, q):
    """The streams' routes."""
    part, then = int(q.get("part", "65536")), q.get("then")
    if route == "left" and key == "read":
        return "read " + _read_parts(left["reader"], part, part)
    if route == "left":
        left["writer"].write("more")
        return f"ok {left['writer'].finish().size}"
    if route == "many":
        opened = []
        try:
            while r := blobs.open_read(key):
                opened.append(r)
            return MISSING
        except blobs.BlobError as e:
            for r in opened:
                r.close()
            with blobs.open_read(key):
                return f"{len(opened)} err:{e} 1"
    if req.method == "POST":
        w = blobs.open_write(key, if_absent=req.fields.get("if-none-match") == "*")
        pattern, n = bytes(range(251)) * (part // 251 + 2), int(q.get("n", "0"))
        for at in range(0, n, part):
            w.write(memoryview(pattern)[at % 251 : at % 251 + min(part, n - at)])
        if then == "leave":
            left["writer"] = w
            return "left"
        if then == "abandon":
            w.abandon()
            return "abandoned"
        return f"ok {w.finish().size}"
    start, length = int(q.get("start", "0")), q.get("len")
    r = blobs.open_read(key, start=start, length=None if length is None else int(length))
    if r is None:
        return MISSING
    if then == "leave":
        r.read(part)
        left["reader"] = r
        return "left"
    return f"{r.info.size} {_read_parts(r, part, start)}"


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
    if route in ("parts", "left", "many"):
        return _parts(req, route, key, q)
    if route == "link":
        return blobs.link_download(key, inline="inline" in q)
    if route == "upload-link":
        return blobs.link_upload(key, size=10, content_type="image/png").url
    return None
