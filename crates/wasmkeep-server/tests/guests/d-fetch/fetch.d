/++
A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the D SDK's
fetchUrl behind the same route as the Rust test-actor's.

GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout and
a 4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0. It
answers `STATUS:BODY`, or `error: ...`.

/sdk/... is the behaviour script of every SDK (script.d).
+/
module fetch;

import core.stdc.string : memcpy, memset;
import script;
import wasmkeep;

/// The percent-decoded value of name in the query, or null.
const(char)[] param(const(char)[] query, const(char)[] name) {
    while (query.length) {
        size_t amp = 0;
        while (amp < query.length && query[amp] != '&') amp++;
        auto pair = query[0 .. amp];
        size_t eq = 0;
        while (eq < pair.length && pair[eq] != '=') eq++;
        if (pair[0 .. eq] == name) return decode(eq < pair.length ? pair[eq + 1 .. $] : "");
        query = amp < query.length ? query[amp + 1 .. $] : null;
    }
    return null;
}

int hexDigit(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

const(char)[] decode(const(char)[] s) {
    auto out_ = cast(char*) eventAlloc(s.length);
    size_t n = 0;
    for (size_t i = 0; i < s.length; i++) {
        if (s[i] == '%' && i + 2 < s.length && hexDigit(s[i + 1]) >= 0 && hexDigit(s[i + 2]) >= 0) {
            out_[n++] = cast(char)(hexDigit(s[i + 1]) * 16 + hexDigit(s[i + 2]));
            i += 2;
        } else {
            out_[n++] = s[i] == '+' ? ' ' : s[i];
        }
    }
    return out_[0 .. n];
}

struct Guest {
    static void init() => createTable();
    static void alarm() => fired();
    static void message(ulong conn, const(ubyte)[] data, bool binary) => fill(conn);

    static Response fetch(ref Request req) {
        size_t q = 0;
        while (q < req.path.length && req.path[q] != '?') q++;
        if (q > 5 && req.path[0 .. 5] == "/sdk/")
            return serve(req, req.path[5 .. q], q < req.path.length ? param(req.path[q + 1 .. $], "url") : "");
        if (req.method != "GET" || req.path[0 .. q] != "/fetch") return replyText(404, "GET /fetch?url=...\n");
        auto query = q < req.path.length ? req.path[q + 1 .. $] : "";
        FetchOptions o;
        o.timeoutMs = 5000;
        o.limit = 4096;
        size_t send = 0;
        foreach (c; param(query, "send")) {
            if (c < '0' || c > '9') break;
            send = send * 10 + (c - '0');
        }
        if (send) {
            auto body = cast(ubyte*) eventAlloc(send);
            memset(body, 'x', send);
            o.method = "POST";
            o.body = body[0 .. send];
        }
        auto r = fetchUrl(param(query, "url"), o);
        if (!r.ok) return reply(200, "error: %.*s", cast(int) lastError.length, lastError.ptr);
        return reply(200, "%u:%.*s", cast(uint) r.status, cast(int) r.body.length, r.body.ptr);
    }
}

mixin Actor!Guest;
