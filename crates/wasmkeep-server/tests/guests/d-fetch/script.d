/++
The behaviour script's routes (/sdk/...): what every SDK must answer alike.
crates/wasmkeep-server/tests/languages.rs holds the answers; the guests of
the other languages have the same routes.
+/
module script;

import wasmkeep;
import wasmkeep_clients;

extern (C) uint arc4random() nothrow @nogc;

/// Ends the event when what must work did not.
private void must(bool ok) {
    if (!ok) assert(0, "failed");
}

private Response say(const(char)[] s) => replyText(200, eventCopy(s));

private const(char)[] why() => lastErrorKind() == "unknown-connection" ? "gone" : lastErrorKind();

void createTable() {
    must(exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)") >= 0);
}

void fired() {
    must(exec("INSERT OR REPLACE INTO t VALUES ('fired', 1)") >= 0);
}

private __gshared ubyte[65536] frame;

/// Sends to a client that does not read, until a send fails: /sdk/why says
/// why it did.
void fill(ulong conn) @trusted {
    foreach (i; 0 .. 4096) {
        if (!sendBinary(conn, frame[])) {
            must(exec("INSERT OR REPLACE INTO t VALUES ('why', ?)", why()) >= 0);
            return;
        }
    }
}

private Response values() @trusted {
    const(char)[] said = "déjà vu, plus long que vingt-trois octets";
    static immutable ubyte[3] raw = [0, 255, 7];
    auto r = query("SELECT ?, ?, ?, ?, ?", null, -9007199254740993L, 1.5, said, cast(const(ubyte)[]) raw[]);
    must(r.ok);
    auto text = r.getText(0, 3);
    auto blob = r.getBlob(0, 4);
    return reply(200, "%u %u %s %lld %g %.*s %u:%u", cast(uint) r.count, cast(uint) r.width,
        r.isNull(0, 0) ? "true".ptr : "false".ptr, r.getInt(0, 1), r.getReal(0, 2),
        cast(int) text.length, text.ptr, cast(uint) blob.length, cast(uint) blob[1]);
}

/// `ran`, or the last error as `kind: message`.
private const(char)[] said(bool ran) @trusted {
    if (ran) return "ran";
    const kind = lastErrorKind(), message = lastError();
    const length = kind.length + 2 + message.length;
    auto all = (cast(char*) eventAlloc(length))[0 .. length];
    all[0 .. kind.length] = kind[];
    all[kind.length] = ':';
    all[kind.length + 1] = ' ';
    all[kind.length + 2 .. $] = message[];
    return all;
}

private void keep() {
    must(exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')") >= 0);
}

/// A flush after a write, one inside a transaction, then a write that no
/// flush covers.
private Response flushes() @trusted {
    keep();
    const flushed = said(flush());
    must(exec("BEGIN") >= 0);
    const inside = said(flush());
    must(exec("ROLLBACK") >= 0);
    keep();
    return reply(200, "%.*s | %.*s", cast(int) flushed.length, flushed.ptr, cast(int) inside.length, inside.ptr);
}

/// A durable delete inside a transaction, one outside, then a statement.
private Response deleteDurable() @trusted {
    must(exec("BEGIN") >= 0);
    const inside = said(deleteSelfDurable());
    must(exec("ROLLBACK") >= 0);
    const deleted = said(deleteSelfDurable());
    auto rows = query("SELECT 1");
    const after = said(rows.ok);
    return reply(200, "%.*s | %.*s | %.*s", cast(int) inside.length, inside.ptr, cast(int) deleted.length,
        deleted.ptr, cast(int) after.length, after.ptr);
}

private Response tx() @trusted {
    enum count = "SELECT count(*) FROM t WHERE k = 'tx'";
    must(exec("BEGIN") >= 0);
    must(exec("INSERT INTO t VALUES ('tx', 1)") >= 0);
    must(exec("ROLLBACK") >= 0);
    const rolledBack = queryInt(count);
    must(exec("BEGIN") >= 0);
    must(exec("INSERT INTO t VALUES ('tx', 1)") >= 0);
    const(char)[] inside = execDurable("INSERT INTO t VALUES ('tx2', 1)") >= 0 ? "taken" : lastErrorKind();
    must(execDurable("COMMIT") >= 0);
    return reply(200, "%lld %.*s %lld", rolledBack, cast(int) inside.length, inside.ptr, queryInt(count));
}

private Response ints() @trusted {
    long one, other;
    must(tryQueryInt(one, "SELECT 7"));
    const failed = tryQueryInt(other, "NOT SQL"), none = tryQueryInt(other, "SELECT 1 WHERE 0");
    return reply(200, "%lld %s %s", one, failed ? "0".ptr : "error".ptr, none ? "0".ptr : "error".ptr);
}

private const(char)[] valueOf(ref const KvClient store, const(char)[] key) @trusted {
    KvEntry e;
    const got = store.get(key, e);
    must(got >= 0);
    return got == 1 ? cast(const(char)[]) e.value : "none";
}

private Response ttl() @trusted {
    const store = kvClient("kv", 1);
    ulong version_;
    PutOptions atOnce;
    atOnce.ttlMs = 0;
    must(store.put("at-once", "v", version_, atOnce));
    must(store.put("kept", "v", version_));
    const a = valueOf(store, "at-once"), b = valueOf(store, "kept");
    return reply(200, "%.*s %.*s", cast(int) a.length, a.ptr, cast(int) b.length, b.ptr);
}

private Response texts() @trusted {
    const store = kvClient("kv", 1), nowhere = kvClient("nowhere", 1);
    ulong version_;
    KvEntry e;
    char[1025] key = 'k';
    must(store.put("taken", "v", version_));
    must(!store.compareAndSet("taken", Expect.absent, "w", version_));
    const taken = eventCopy(lastError());
    must(store.get(key[], e) < 0);
    const tooLong = eventCopy(lastError());
    must(nowhere.get("k", e) < 0);
    const noClass = lastError();
    return reply(200, "%.*s | %.*s | %.*s", cast(int) taken.length, taken.ptr, cast(int) tooLong.length,
        tooLong.ptr, cast(int) noClass.length, noClass.ptr);
}

/// The header x-twice of this request, of an actor's answer and of a
/// server's: each has it twice.
private Response first(ref Request req, const(char)[] url) @trusted {
    auto called = call("counter/other", "GET", "/sdk/twice");
    auto got = fetchUrl(url);
    must(called.ok && got.ok);
    Fetched answer;
    answer.headers = called.headers;
    const a = req.header("x-twice"), b = answer.header("x-twice"), c = got.header("x-twice");
    return reply(200, "%.*s %.*s %.*s", cast(int) a.length, a.ptr, cast(int) b.length, b.ptr,
        cast(int) c.length, c.ptr);
}

private Response zero(const(char)[] url) @trusted {
    FetchOptions o;
    o.timeoutMs = 0;
    o.limit = 0;
    auto r = fetchUrl(url, o);
    if (!r.ok) return reply(200, "error: %.*s", cast(int) lastError.length, lastError.ptr);
    return reply(200, "%u:%.*s", cast(uint) r.status, cast(int) r.body.length, r.body.ptr);
}

private Response many() @trusted {
    static immutable ubyte[1000] kilobyte;
    long sum = 0;
    foreach (i; 0 .. 2000) sum += queryInt("SELECT length(?)", cast(const(ubyte)[]) kilobyte[]);
    return reply(200, "%lld", sum);
}

/// Answers route (the path after /sdk/); url is the query's.
Response serve(ref Request req, const(char)[] route, const(char)[] url) @trusted {
    switch (route) {
        case "values": return values();
        case "syntax": return say(exec("NOT SQL") < 0 ? lastErrorKind() : "ran");
        case "durable":
            const n = execDurable("INSERT INTO t VALUES ('durable', ?)", 1);
            return reply(200, "%lld %s", n, execDurable("BEGIN") >= 0 ? "began".ptr : "refused".ptr);
        case "tx": return tx();
        case "int": return ints();
        case "keep":
            keep();
            return reply(200, "%lld", queryInt("SELECT count(*) FROM t WHERE v = 'kept'"));
        case "delete":
            deleteSelf();
            return say("deleted");
        case "flush": return flushes();
        case "delete-durable": return deleteDurable();
        case "who":
            const a = self();
            return reply(200, "%.*s/%.*s/%.*s", cast(int) a.tenant.length, a.tenant.ptr, cast(int) a.class_.length,
                a.class_.ptr, cast(int) a.name.length, a.name.ptr);
        // Another instance draws others (`rand` of C is the same everywhere).
        case "random": return reply(200, "%u-%u", arc4random(), arc4random());
        case "env": return say(env("NOT_SET") is null ? "none" : env("NOT_SET"));
        case "many": return many();
        case "alarm":
            setAlarm(nowMs() + 50);
            long at;
            return say(getAlarm(at) ? "true" : "false");
        case "fired": return reply(200, "%lld", queryInt("SELECT count(*) FROM t WHERE k = 'fired'"));
        case "fails":
            must(exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)") >= 0);
            return say("ran");
        case "ttl": return ttl();
        case "texts": return texts();
        case "gone": return say(send(999_999, "x") ? "sent" : why());
        case "why":
            auto r = query("SELECT v FROM t WHERE k = 'why'");
            must(r.ok);
            return say(r.count ? r.getText(0, 0) : "nothing");
        case "zero": return zero(url);
        case "first": return first(req, url);
        case "twice": return say("ok").withHeader("x-twice", "one").withHeader("x-twice", "two");
        case "type": return say("ok").withHeader("content-type", "a/b");
        case "bad-header":
            return say("ok").withHeader("x-good", "1").withHeader("bad name", "2").withHeader("x-bad", "a\nb")
                .withHeader("x-after", "3");
        case "echo":
            return Response(201, req.header("content-type"), req.body()).withHeader("x-method", req.method);
        default: return replyText(404, "no such route\n");
    }
}
