/++
The app class of the jobs example, in D: an HTTP API over the D SDK's kv,
queue and workflow clients, and the consumer the `jobs` queue pushes to.
It talks to the Rust shard and queue classes of examples/jobs (`kv` and
`queue`) and must be deployed as class `app`: `queue/jobs` delivers to
`app/worker`. The routes and bodies are examples/ts-jobs's.

Key-value (keys spread over 4 shards of class `kv`):

- `GET /kv/<key>`: the value, with its version in `etag`; 404 if absent.
  `?cached=1` reads through this actor's 60 s read cache.
- `PUT /kv/<key>`: stores the body and answers the new version.
  `if-match: <version>` or `if-none-match: *` make it a compare-and-set
  (409 when it does not hold); `?ttl_ms=N` expires it.
- `DELETE /kv/<key>`: 200 if it was there, 404 otherwise; with
  `if-match: <version>`, only if it holds that version (409 otherwise).
- `GET /kv?prefix=P`: the keys starting with `P`, one per line.

Queues (actors of class `queue`):

- `POST /jobs`: queues the body on `queue/jobs`, which pushes it to
  `app/worker`. The worker stores the body in upper case at key
  `job:<id>`; a body starting with `fail` asks for a retry every time, so
  it ends in the dead-letter table after three attempts.
- `GET /jobs/stats`, `GET /jobs/dead`: counts and dead letters.
- `POST /inbox`: queues the body on `queue/inbox`, a pull queue.
- `POST /inbox/batch`: queues each line of the body, in one write;
  answers their ids, one per line.
- `POST /inbox/lease?visibility_ms=N&max=M`: leases up to `M` (default
  one) messages, answered as `<id> <attempt> <body>` lines.
- `POST /inbox/ack?id=I&attempt=A`: 200 if that lease was current, 409
  if it ran out (the message was leased again) or was settled.

Workflows (instances of the Rust `orders` workflow class of
examples/workflows, which calls its `ledger` class), as
examples/workflows/app:

- `POST /orders/<id>`: starts order `<id>` with the body as its input;
  answers its status. Starting an id again answers the existing order's.
- `GET /orders/<id>`: its status, one `key: value` per line; 404 if there
  is none.
- `POST /orders/<id>/approve`: delivers the `approved` event, then
  answers the status (409 if the order has finished).
- `POST /orders/<id>/cancel`: cancels it; answers its status.
+/
module jobs;

import core.stdc.stdio : snprintf;
import core.stdc.string : memcpy;
import wasmkeep;
import wasmkeep_clients;

/// Keys over 4 shards, with a 60 s read cache: `get` may use it, writes
/// through this client update it, `getFresh` skips it.
__gshared store = kvClient("kv", 4).withReadCache(60_000);
__gshared jobs = queueClient("queue/jobs");
__gshared inbox = queueClient("queue/inbox");
__gshared orders = workflowClient("orders");

/// Text built up in the event arena.
struct Text {
    char* ptr;
    size_t len, cap;

    void add(const(char)[] s) {
        if (cap - len < s.length) {
            size_t want = cap ? cap * 2 : 256;
            while (want - len < s.length) want *= 2;
            auto grown = cast(char*) eventAlloc(want);
            if (len) memcpy(grown, ptr, len);
            ptr = grown;
            cap = want;
        }
        if (s.length) memcpy(ptr + len, s.ptr, s.length);
        len += s.length;
    }

    void add(ulong v) {
        char[20] buf;
        const n = snprintf(buf.ptr, buf.length, "%llu", v);
        add(buf[0 .. n]);
    }

    const(char)[] text() => ptr ? ptr[0 .. len] : "";
}

/// The value of name in the path's query (`?a=1&b=2`), or null.
const(char)[] param(const(char)[] path, const(char)[] name) {
    size_t q = 0;
    while (q < path.length && path[q] != '?') q++;
    if (q == path.length) return null;
    auto rest = path[q + 1 .. $];
    while (rest.length) {
        size_t amp = 0;
        while (amp < rest.length && rest[amp] != '&') amp++;
        auto pair = rest[0 .. amp];
        size_t eq = 0;
        while (eq < pair.length && pair[eq] != '=') eq++;
        if (pair[0 .. eq] == name) {
            // As the TypeScript app's split("="): up to the next '='.
            auto value = eq < pair.length ? pair[eq + 1 .. $] : "";
            size_t end = 0;
            while (end < value.length && value[end] != '=') end++;
            return value[0 .. end];
        }
        rest = amp < rest.length ? rest[amp + 1 .. $] : null;
    }
    return null;
}

/// A non-negative integer into v (left alone when s is not one).
bool number(const(char)[] s, ref ulong v) {
    if (!s.length) return false;
    ulong r = 0;
    foreach (c; s) {
        if (c < '0' || c > '9') return false;
        if (r > (ulong.max - (c - '0')) / 10) return false;
        r = r * 10 + (c - '0');
    }
    v = r;
    return true;
}

bool startsWith(const(char)[] s, const(char)[] prefix) => s.length >= prefix.length && s[0 .. prefix.length] == prefix;

Response failure() => reply(502, "%.*s\n", cast(int) lastError.length, lastError.ptr);

Response kvFailure() {
    if (lastErrorKind == "conflict") return replyText(409, "the key changed\n");
    return failure();
}

Response withEtag(Response r, ulong version_) {
    char[20] buf;
    const n = snprintf(buf.ptr, buf.length, "%llu", version_);
    return withHeader(r, "etag", eventCopy(buf[0 .. n]));
}

Response kvRoute(ref Request req, const(char)[] key) {
    bool hasVersion = false;
    ulong version_;
    if (auto match = req.header("if-match")) {
        Text digits;
        foreach (c; match) if (c != '"') digits.add((&c)[0 .. 1]);
        if (!number(digits.text, version_)) return replyText(400, "if-match is not a version\n");
        hasVersion = true;
    }
    if (req.method == "GET") {
        KvEntry e;
        const found = param(req.path, "cached") == "1" ? store.get(key, e) : store.getFresh(key, e);
        if (found < 0) return kvFailure();
        if (found == 0) return replyText(404, "no such key\n");
        auto r = replyText(200, cast(const(char)[]) e.value, "application/octet-stream");
        return withEtag(r, e.version_);
    }
    if (req.method == "PUT") {
        PutOptions o;
        if (hasVersion) o.expect = Expect.at(version_);
        else if (req.header("if-none-match") == "*") o.expect = Expect.absent;
        number(param(req.path, "ttl_ms"), o.ttlMs);
        const(ubyte)[] body;
        if (!req.readBody(body)) return failure();
        ulong v;
        if (!store.put(key, body, v, o)) return kvFailure();
        return withEtag(reply(200, "%llu\n", v), v);
    }
    if (req.method == "DELETE") {
        const removed = hasVersion ? store.removeIf(key, version_) : store.remove(key);
        if (removed < 0) return kvFailure();
        return removed ? replyText(200, "deleted\n") : replyText(404, "no such key\n");
    }
    return replyText(405, "use GET, PUT or DELETE\n");
}

Response list(const(char)[] path) {
    auto prefix = param(path, "prefix");
    const(ubyte)[][] keys;
    if (!store.list(prefix ? prefix : "", 1000, keys)) return kvFailure();
    Text out_;
    foreach (k; keys) {
        out_.add(cast(const(char)[]) k);
        out_.add("\n");
    }
    return replyText(200, out_.text);
}

Response send(ref const QueueClient q, ref Request req) {
    const(ubyte)[] body;
    if (!req.readBody(body)) return failure();
    ulong id;
    if (!q.send(body, id)) return failure();
    return reply(200, "%llu\n", id);
}

Response sendBatch(ref Request req) {
    const(ubyte)[] body;
    if (!req.readBody(body)) return failure();
    auto text = cast(const(char)[]) body;
    size_t count = 0;
    foreach (line; Lines(text)) if (line.length) count++;
    auto lines = (cast(const(char)[]*) eventAlloc(count * (const(char)[]).sizeof))[0 .. count];
    count = 0;
    foreach (line; Lines(text)) if (line.length) lines[count++] = line;
    const(ulong)[] ids;
    if (!inbox.sendBatch(lines, ids)) return failure();
    Text out_;
    foreach (id; ids) {
        out_.add(id);
        out_.add("\n");
    }
    return replyText(200, out_.text);
}

/// The lines of a text, split at '\n'.
struct Lines {
    const(char)[] rest;

    int opApply(scope int delegate(const(char)[]) dg) {
        auto s = rest;
        while (true) {
            size_t nl = 0;
            while (nl < s.length && s[nl] != '\n') nl++;
            if (auto r = dg(s[0 .. nl])) return r;
            if (nl == s.length) return 0;
            s = s[nl + 1 .. $];
        }
    }
}

Response lease(const(char)[] path) {
    ulong max = 1, visibility = 30_000;
    number(param(path, "max"), max);
    number(param(path, "visibility_ms"), visibility);
    const(QueueMessage)[] messages;
    if (!inbox.lease(max > uint.max ? uint.max : cast(uint) max, visibility, messages)) return failure();
    Text out_;
    foreach (ref m; messages) {
        out_.add(m.id);
        out_.add(" ");
        out_.add(m.attempt);
        out_.add(" ");
        out_.add(cast(const(char)[]) m.body);
        out_.add("\n");
    }
    return replyText(200, out_.text);
}

Response ack(const(char)[] path) {
    ulong id, attempt;
    if (!number(param(path, "id"), id) || !number(param(path, "attempt"), attempt) || attempt > uint.max)
        return replyText(400, "give id and attempt\n");
    const current = inbox.ack(id, cast(uint) attempt);
    if (current < 0) return failure();
    return current ? replyText(200, "acked\n") : replyText(409, "that lease is no longer current\n");
}

Response stats(ref const QueueClient q) {
    QueueStats s;
    if (!q.stats(s)) return failure();
    return reply(200, "ready=%llu delayed=%llu in_flight=%llu dead=%llu\n", s.ready, s.delayed, s.inFlight, s.dead);
}

Response dead(ref const QueueClient q) {
    const(DeadLetter)[] items;
    if (!q.deadLetters(100, items)) return failure();
    Text out_;
    foreach (ref d; items) {
        out_.add(d.message.id);
        out_.add(" ");
        out_.add(d.message.attempt);
        out_.add(" ");
        out_.add(d.reason);
        out_.add("\n");
    }
    return replyText(200, out_.text);
}

/// The worker: one outcome per pushed job. Writing `job:<id>` is
/// idempotent, so a duplicate delivery does no harm. (Upper case is ASCII
/// here; the TypeScript app's toUpperCase covers all of Unicode.)
Outcome work(const(char)[] queue, ref const QueueMessage m) {
    auto body = cast(const(char)[]) m.body;
    if (startsWith(body, "fail")) return Outcome.retry;
    char[32] key;
    const n = snprintf(key.ptr, key.length, "job:%llu", m.id);
    auto upper = cast(char*) eventAlloc(body.length);
    foreach (i, c; body) upper[i] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
    ulong v;
    if (!store.put(key[0 .. n], upper[0 .. body.length], v)) return Outcome.retry;
    return Outcome.ack;
}

/// A status as examples/workflows/app shows it: `key: value` lines.
Response show(ref const WorkflowStatus s) {
    Text out_;
    out_.add("state: ");
    out_.add(stateName(s.state));
    out_.add("\npositions: ");
    out_.add(s.positions);
    out_.add("\n");
    if (s.wakeAt) {
        out_.add("wake_at: ");
        out_.add(s.wakeAt);
        out_.add("\n");
    }
    if (s.waitingFor.length) {
        out_.add("waiting_for: ");
        foreach (i, name; s.waitingFor) {
            if (i) out_.add(",");
            out_.add(name);
        }
        out_.add("\n");
    }
    if (s.hasOutput) {
        out_.add("output: ");
        out_.add(cast(const(char)[]) s.output);
        out_.add("\n");
    }
    if (s.error.length) {
        out_.add("error: ");
        out_.add(s.error);
        out_.add("\n");
    }
    return replyText(200, out_.text);
}

Response orderFailure() {
    if (lastErrorKind == "unknown") return replyText(404, "no such order\n");
    if (lastErrorKind == "finished") return replyText(409, "the order has finished\n");
    return failure();
}

/// rest is what follows `/orders/`: `<id>` or `<id>/<action>`.
Response orderRoute(ref Request req, const(char)[] rest) {
    size_t slash = 0;
    while (slash < rest.length && rest[slash] != '/') slash++;
    auto id = rest[0 .. slash];
    auto action = slash < rest.length ? rest[slash + 1 .. $] : null;
    if (!id.length) return replyText(404, "see the README for routes\n");
    const get = req.method == "GET", post = req.method == "POST";
    WorkflowStatus s;
    bool ok;
    if (action is null && post) {
        const(ubyte)[] body;
        if (!req.readBody(body)) return failure();
        ok = orders.start(id, body, s);
    } else if (action is null && get) {
        ok = orders.status(id, s);
    } else if (action == "approve" && post) {
        ok = orders.sendEvent(id, "approved") && orders.status(id, s);
    } else if (action == "cancel" && post) {
        ok = orders.cancel(id, s);
    } else {
        return replyText(404, "see the README for routes\n");
    }
    return ok ? show(s) : orderFailure();
}

struct Jobs {
    static Response fetch(ref Request req) {
        if (isDelivery(req)) return handleDelivery!work(req);
        size_t q = 0;
        while (q < req.path.length && req.path[q] != '?') q++;
        auto route = req.path[0 .. q];
        const get = req.method == "GET", post = req.method == "POST";
        if (route == "/kv" && get) return list(req.path);
        if (startsWith(route, "/kv/") && route.length > 4) return kvRoute(req, route[4 .. $]);
        if (route == "/jobs" && post) return send(jobs, req);
        if (route == "/jobs/stats" && get) return stats(jobs);
        if (route == "/jobs/dead" && get) return dead(jobs);
        if (route == "/inbox" && post) return send(inbox, req);
        if (route == "/inbox/batch" && post) return sendBatch(req);
        if (route == "/inbox/stats" && get) return stats(inbox);
        if (route == "/inbox/lease" && post) return lease(req.path);
        if (route == "/inbox/ack" && post) return ack(req.path);
        if (startsWith(route, "/orders/")) return orderRoute(req, route[8 .. $]);
        return replyText(404, "see the README for routes\n");
    }
}

mixin Actor!Jobs;
