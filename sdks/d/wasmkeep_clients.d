/++
Key-value storage, queues (ADR 0015) and workflows (ADR 0019) built from
actors: the client side, for D.

---
import wasmkeep;
import wasmkeep_clients;

__gshared store = kvClient("kv", 8);        // 8 shards: kv/shard-0 .. kv/shard-7
__gshared jobs = queueClient("queue/jobs");
__gshared orders = workflowClient("orders");

ulong v;
if (!store.put("user:42", "Ada", v)) return reply(502, "%.*s\n", cast(int) lastError.length, lastError.ptr);
KvEntry e;
if (store.get("user:42", e) == 1) { ... e.value, e.version_ ... }
---

The shard, queue and workflow classes are the Rust SDK's (deploy the
components in examples/jobs, `kv` and `queue`, and a workflow class such as
examples/workflows/orders); these clients speak their protocols
(`/wasmkeep-kv/v1`, `/wasmkeep-queue/v1`, `/wasmkeep-workflow/v1`) over
`call`, byte for byte as the Rust clients do, so they share the same data.

Conventions, as in the rest of the SDK:
- A failed operation returns false (or -1) and sets `lastError()` (worded
  as in the Rust SDK) and `lastErrorKind()`: "conflict" (a conditional
  write found another version), "key-too-long" (over `maxKeyLen` bytes),
  "unknown" (no such workflow instance), "finished" (the instance takes no
  more events), "call" (the call itself failed, or the host answered that
  the request may have run: the outcome of a write is then not known) or "refused" (a rejected write or an unexpected read reply).
- Keys are bytes (`const(char)[]`, any bytes); values and bodies take
  `const(char)[]` or `const(ubyte)[]`.
- What an operation returns lives until the current event ends, like the
  rest of the SDK's results; the read cache is the instance's own memory.
- Every operation is one `call` (a list is one per shard), which holds this
  actor's event while it runs.

Build: compile this module and `wasmkeep_wire.d` beside `wasmkeep.d`.
+/
module wasmkeep_clients;

import core.stdc.stdarg : va_list, va_start, va_end;
import core.stdc.stdio : vsnprintf;
import core.stdc.string : memcpy;

import wasmkeep;
import wasmkeep_wire;

public import wasmkeep_wire : KvEntry, Expect, QueueMessage, Outcome, Settlement, DeadLetter, WorkflowState,
    WorkflowStatus, isFinished, stateName, shardFor, maxKeyLen, readCacheEntries, readCacheBytes;

private void* arena(size_t n) => eventAlloc(n);

// ----------------------------------------------------------------- helpers

/// Sets lastError (printf-formatted) with kind.
pragma(printf)
private extern (C) void failWith(const(char)* kind, const(char)* fmt, ...) {
    char[512] buf;
    va_list args;
    va_start(args, fmt);
    int n = vsnprintf(buf.ptr, buf.length, fmt, args);
    va_end(args);
    if (n < 0) n = 0;
    if (n >= buf.length) n = buf.length - 1;
    size_t k = 0;
    while (kind[k]) k++;
    __setError(kind[0 .. k], buf[0 .. n]);
}

/// The parts joined, in the event arena.
private const(char)[] join(Args...)(Args parts) {
    size_t n = 0;
    foreach (p; parts) n += p.length;
    auto out_ = cast(char*) arena(n);
    size_t at = 0;
    foreach (p; parts) {
        if (p.length) memcpy(out_ + at, p.ptr, p.length);
        at += p.length;
    }
    return out_[0 .. n];
}

/// Calls address; on a failed call sets lastError (kind "call") worded as
/// the Rust SDK's wire::call and returns false. An answer of unknown outcome
/// is a failed call too, not the callee's refusal.
private bool callActor(const(char)[] address, const(char)[] method, const(char)[] path,
        const(Header)[] headers, const(void)[] body, out CallResponse r) {
    r = call(address, method, path, cast(const(ubyte)[]) body, headers);
    const a = cast(int) address.length;
    if (r.ok) {
        if (r.status != 200) foreach (h; r.headers) {
            if (!marksUnknown(h.name, h.value)) continue;
            auto said = trimmed(r.body);
            failWith("call", "call to %.*s answered %u of unknown outcome: %.*s", a, address.ptr, cast(uint) r.status,
                cast(int) said.length, said.ptr);
            return false;
        }
        return true;
    }
    const kind = lastErrorKind(), detail = lastError();
    if (kind == "invalid-address")
        failWith("call", "invalid address %.*s: %.*s", a, address.ptr, cast(int) detail.length, detail.ptr);
    else if (kind == "reentrant")
        failWith("call", "call to %.*s would re-enter an actor already in this call chain", a, address.ptr);
    else if (kind == "too-large")
        failWith("call", "call to %.*s: body too large", a, address.ptr);
    else if (kind == "timeout")
        failWith("call", "call to %.*s timed out", a, address.ptr);
    else
        failWith("call", "call to %.*s failed: %.*s", a, address.ptr, cast(int) detail.length, detail.ptr);
    return false;
}

/// `who answered <status>: <body, trimmed>`.
private void refused(const(char)* who, ushort status, const(ubyte)[] body, bool mutation = false) {
    const rejected = status == 400 || status == 403 || status == 404 || status == 405 || status == 413 || status == 501
        || status == 503;
    auto text = trimmed(body);
    failWith(mutation && !rejected ? "call" : "refused", "%s answered %u: %.*s", who, cast(uint) status, cast(int) text.length, text.ptr);
}

private const(char)[] number(ulong v) {
    char[20] buf;
    return join(decimal(v, buf));
}

// ---------------------------------------------------------------------- kv

private enum kvPrefix = "/wasmkeep-kv/v1";

/// The `PutOptions.ttlMs` of a key that does not expire.
enum ulong never = ulong.max;

/// The options of `KvClient.put`. The default is a plain durable write.
struct PutOptions {
    /// The condition the write needs (default: none).
    Expect expect;
    /// Expires the key this many milliseconds after the write, at once for
    /// 0; `never` unless given.
    ulong ttlMs = never;
    /// Acknowledges the write once committed on the shard's node, without
    /// waiting for it to be durable: faster, but a node lost in that window
    /// loses it. The default waits.
    bool local;
}

// One per instance: lost with it (hibernation, a failed event, a deploy).
private __gshared ReadCache* readCache;

private ref ReadCache cache() {
    if (!readCache) {
        readCache = cast(ReadCache*) mallocOrDie(ReadCache.sizeof);
        *readCache = ReadCache(readCacheEntries, readCacheBytes);
    }
    return *readCache;
}

/// Keys spread over `shards` actors of `class_` (at least one). Every
/// caller must use the same count.
KvClient kvClient(const(char)[] class_, uint shards) => KvClient(class_, shards ? shards : 1);

/// Reaches the shards of one class (`<class>/shard-0` .. `shard-<n-1>`),
/// chosen by FNV-1a 64 of the key modulo n. Cheap to copy.
struct KvClient {
    const(char)[] class_;
    uint shards = 1;
    /// The read cache's age limit (ms); 0: no cache.
    ulong cacheMs;

    /// The client, serving `get` from an in-memory cache in this actor's
    /// instance when the entry was read less than maxAgeMs ago. This
    /// client asks the shard for the expiry after a TTL write.
    /// Other actors' writes show up within
    /// maxAgeMs. It holds at most `readCacheEntries` entries and
    /// `readCacheBytes` bytes, and is lost with the instance.
    KvClient withReadCache(ulong maxAgeMs) const {
        KvClient c = this;
        c.cacheMs = maxAgeMs;
        return c;
    }

    private const(char)[] address(const(char)[] key) const => shardAddress(shardFor(key, shards));

    private const(char)[] shardAddress(uint index) const => join(class_, "/shard-", number(index));

    private const(char)[] cacheKey(const(char)[] key) const => join(class_, "\0", key);

    private void remember(const(char)[] key, ulong sent, const(KvEntry)* entry) const {
        if (cacheMs) cache.insert(cacheKey(key), sent, entry);
    }

    // Drops the key's cached entry, whether or not this client caches: the
    // cache is shared by the instance's clients of the class. Every write
    // calls it before it is sent, so no outcome leaves an older value cached.
    private void invalidate(const(char)[] key) const {
        if (readCache) cache.remove(cacheKey(key));
    }

    private static bool tooLong(const(char)[] key) {
        if (key.length <= maxKeyLen) return false;
        failWith("key-too-long", "key longer than %d bytes", maxKeyLen);
        return true;
    }

    private static void badReply(bool mutation = false) {
        failWith(mutation ? "call" : "refused", "shard answered 200: malformed reply from shard");
    }

    /// The entry at key, from the read cache if one is set and fresh: 1
    /// (into e), 0 if absent or expired, -1 on failure.
    int get(const(char)[] key, out KvEntry e) const {
        if (cacheMs && readCache) {
            const hit = cache.get(cacheKey(key), cast(ulong) nowMs(), cacheMs, &arena, e);
            if (hit >= 0) return hit;
        }
        return getFresh(key, e);
    }

    /// The entry at key, always asking the shard: 1, 0 or -1, as `get`.
    int getFresh(const(char)[] key, out KvEntry e) const {
        if (tooLong(key)) return -1;
        CallResponse r;
        const sent = cacheMs ? cast(ulong) nowMs() : 0;
        auto path = join(kvPrefix, "/k/", hex(key, &arena));
        if (!callActor(address(key), "GET", path, null, null, r)) return -1;
        if (r.status == 404) {
            remember(key, sent, null);
            return 0;
        }
        if (r.status != 200 && r.status != 206) {
            refused("shard", r.status, r.body);
            return -1;
        }
        KvEntry got;
        if (!decodeEntry(r.body, got)) {
            badReply();
            return -1;
        }
        if (r.status == 206) {
            // A legacy value fits only without its frame.
            auto reader = Reader(got.value);
            ulong size;
            enum limit = 16 << 20;
            if (!reader.u64(size) || !reader.empty || size <= limit - 20 || size > limit) {
                badReply();
                return -1;
            }
            Header[1] headers = [Header("x-wasmkeep-kv-expect", number(got.version_))];
            if (!callActor(address(key), "GET", path, headers[], null, r)) return -1;
            if (r.status != 206) {
                refused("shard", r.status, r.body);
                return -1;
            }
            if (r.body.length != size) {
                badReply();
                return -1;
            }
            got.value = r.body;
        }
        remember(key, sent, &got);
        e = got;
        return 1;
    }

    /// Stores value at key (durably, unless options say otherwise); the new
    /// version into version_.
    bool put(const(char)[] key, const(void)[] value, out ulong version_, PutOptions options = PutOptions.init) const {
        if (tooLong(key)) return false;
        char[20] expect;
        Header[3] headers = [
            Header("x-wasmkeep-kv-expect", options.expect.encode(expect)),
            Header("x-wasmkeep-kv-durable", options.local ? "0" : "1"),
            Header("x-wasmkeep-kv-ttl-ms", options.ttlMs != never ? number(options.ttlMs) : null),
        ];
        invalidate(key);
        CallResponse r;
        const sent = cacheMs ? cast(ulong) nowMs() : 0;
        if (!callActor(address(key), "PUT", join(kvPrefix, "/k/", hex(key, &arena)), headers[0 .. options.ttlMs != never ? 3 : 2],
                value, r))
            return false;
        if (r.status == 409) {
            failWith("conflict", "conflict: the key changed");
            return false;
        }
        if (r.status != 200) {
            refused("shard", r.status, r.body, true);
            return false;
        }
        auto reader = Reader(r.body);
        ulong v;
        if (r.body.length != 8 || !reader.u64(v) || !v) {
            badReply(true);
            return false;
        }
        if (options.ttlMs == never) {
            auto entry = KvEntry(cast(const(ubyte)[]) value, v, 0);
            remember(key, sent, &entry);
        }
        version_ = v;
        return true;
    }

    /// Stores value only if key meets expected (`Expect.absent` or
    /// `Expect.at(version)`); lastErrorKind "conflict" otherwise.
    bool compareAndSet(const(char)[] key, Expect expected, const(void)[] value, out ulong version_) const {
        PutOptions o;
        o.expect = expected;
        return put(key, value, version_, o);
    }

    /// Removes key: 1 if it was there, 0 if not, -1 on failure.
    int remove(const(char)[] key) const => removeWith(key, Expect.any);

    /// Removes key only if it holds version_: 1, 0 or -1 ("conflict" if it
    /// holds another).
    int removeIf(const(char)[] key, ulong version_) const => removeWith(key, Expect.at(version_));

    private int removeWith(const(char)[] key, Expect expect) const {
        if (tooLong(key)) return -1;
        char[20] buf;
        Header[1] headers = [Header("x-wasmkeep-kv-expect", expect.encode(buf))];
        invalidate(key);
        CallResponse r;
        const sent = cacheMs ? cast(ulong) nowMs() : 0;
        if (!callActor(address(key), "DELETE", join(kvPrefix, "/k/", hex(key, &arena)), headers[], null, r))
            return -1;
        if (r.status == 409) {
            failWith("conflict", "conflict: the key changed");
            return -1;
        }
        if (r.status != 200) {
            refused("shard", r.status, r.body, true);
            return -1;
        }
        auto reader = Reader(r.body);
        ulong removed;
        if (r.body.length != 8 || !reader.u64(removed) || removed > 1) {
            badReply(true);
            return -1;
        }
        remember(key, sent, null);
        return removed == 1 ? 1 : 0;
    }

    /// Up to limit keys starting with prefix, in byte order. It asks every
    /// shard (one call each): keep it for listings, not hot paths.
    bool list(const(char)[] prefix, uint limit, out const(ubyte)[][] keys) const =>
        listFrom(prefix, null, false, limit, keys);

    /// `list` from after (exclusive): pass the last key of a page to get
    /// the next one.
    bool listAfter(const(char)[] prefix, const(char)[] after, uint limit, out const(ubyte)[][] keys) const =>
        listFrom(prefix, after, true, limit, keys);

    private bool listFrom(const(char)[] prefix, const(char)[] after, bool hasAfter, uint limit,
            out const(ubyte)[][] keys) const {
        auto path = join(kvPrefix, "/list?prefix=", hex(prefix, &arena), "&limit=", number(limit));
        if (hasAfter) path = join(path, "&after=", hex(after, &arena));
        auto pages = (cast(const(ubyte)[][]*) arena(shards * (const(ubyte)[][]).sizeof))[0 .. shards];
        size_t total = 0;
        foreach (index; 0 .. shards) {
            CallResponse r;
            if (!callActor(shardAddress(index), "GET", path, null, null, r)) return false;
            if (r.status != 200) {
                refused("shard", r.status, r.body);
                return false;
            }
            if (!decodeKeys(r.body, &arena, pages[index])) {
                badReply();
                return false;
            }
            total += pages[index].length;
        }
        auto all = (cast(const(ubyte)[]*) arena(total * (const(ubyte)[]).sizeof))[0 .. total];
        size_t at = 0;
        foreach (p; pages) {
            all[at .. at + p.length] = p[];
            at += p.length;
        }
        keys = mergeKeys(all, limit);
        return true;
    }
}

// ------------------------------------------------------------------- queue

private enum queuePrefix = "/wasmkeep-queue/v1";

/// The path a push delivery arrives on, at the consumer.
enum deliverPath = "/wasmkeep-queue/v1/deliver";

/// The header the host sets on calls between actors: the caller's address.
/// A delivery without it came from outside.
enum callerHeader = "x-wasmkeep-caller";

/// How many messages one send may carry.
enum maxBatch = 1000;

/// A queue's counts by state.
struct QueueStats {
    /// Visible now; the next lease or delivery takes them.
    ulong ready;
    /// Sent with a delay that has not passed.
    ulong delayed;
    /// Leased and not yet acked, or waiting for a retry.
    ulong inFlight;
    /// In the dead-letter table.
    ulong dead;
}

private enum before027 = "the queue's class is built with an SDK before 0.27, which cannot do this: "
    ~ "build it again and deploy it";

/// The queue at address (`class/name`).
QueueClient queueClient(const(char)[] address) => QueueClient(address);

/// Reaches one queue actor: the Rust SDK's queue, deployed from
/// examples/jobs/queue. A message may be delivered more than once (a lost
/// ack, a lease that ran out, a failover), with the same id: record the
/// ids you handled when a duplicate would matter.
struct QueueClient {
    const(char)[] address;

    private bool exchange(const(char)[] method, const(char)[] path, const(Header)[] headers, const(void)[] body,
            out const(ubyte)[] reply) const {
        CallResponse r;
        if (!callActor(address, method, path, headers, body, r)) return false;
        if (r.status != 200) {
            // What 0.27 added is under /dead/: this is an older class's answer to it.
            enum added = queuePrefix ~ "/dead/";
            const old = r.status == 404 && path.length > added.length && path[0 .. added.length] == added
                && cast(const(char)[]) r.body == "not a queue operation\n";
            refused("queue", r.status, old ? cast(const(ubyte)[]) before027 : r.body, method == "POST");
            return false;
        }
        reply = r.body;
        return true;
    }

    private static bool badReply(bool mutation = false) {
        failWith(mutation ? "call" : "refused", "queue answered 200: malformed reply from queue");
        return false;
    }

    /// Queues body; its id into id once it is durable.
    bool send(const(void)[] body, out ulong id) const => sendDelayed(body, 0, id);

    /// Queues body, visible after delayMs.
    bool sendDelayed(const(void)[] body, ulong delayMs, out ulong id) const {
        const(void)[][1] one = [body];
        const(ulong)[] ids;
        if (!sendWith(one[], delayMs, ids)) return false;
        id = ids[0];
        return true;
    }

    /// Queues several messages (at most `maxBatch`: the queue refuses more)
    /// in one durable write; their ids, in order. All or none are queued.
    bool sendBatch(B)(const(B)[] bodies, out const(ulong)[] ids) const => sendWith(bodies, 0, ids);

    private bool sendWith(B)(const(B)[] bodies, ulong delayMs, out const(ulong)[] ids) const {
        Writer w;
        encodeBodies(w, bodies);
        Header[1] headers = [Header("x-wasmkeep-queue-delay-ms", number(delayMs))];
        const(ubyte)[] reply;
        const ok = exchange("POST", join(queuePrefix, "/send"), headers[], w.data, reply);
        w.release();
        if (!ok) return false;
        ulong[] got;
        if (!decodeCounts(reply, &arena, got) || got.length != bodies.length) return badReply(true);
        foreach (id; got) if (!id) return badReply(true);
        ids = got;
        return true;
    }

    /// Leases up to max visible messages for visibilityMs.
    bool lease(uint max, ulong visibilityMs, out const(QueueMessage)[] messages) const {
        const(ubyte)[] reply;
        auto path = join(queuePrefix, "/lease?max=", number(max), "&visibility_ms=", number(visibilityMs));
        if (!exchange("POST", path, null, null, reply)) return false;
        QueueMessage[] got;
        if (!decodeMessages(reply, &arena, got) || got.length > max) return badReply(true);
        foreach (m; got) if (!m.id || !m.attempt) return badReply(true);
        messages = got;
        return true;
    }

    /// Settles several leased messages in one call; one flag per item into
    /// current, true where the lease was current.
    bool settle(const(Settlement)[] items, out const(bool)[] current) const {
        Writer w;
        encodeSettlements(w, items);
        const(ubyte)[] reply;
        const ok = exchange("POST", join(queuePrefix, "/settle"), null, w.data, reply);
        w.release();
        return ok && flagsOf(reply, items.length, current);
    }

    private int settleOne(ulong id, uint attempt, Outcome o) const {
        Settlement[1] one = [Settlement(id, attempt, o)];
        const(bool)[] current;
        if (!settle(one[], current)) return -1;
        return current.length && current[0] ? 1 : 0;
    }

    /// Deletes a leased message: 1, 0 if this lease is no longer current
    /// (it expired or was already settled), -1 on
    /// failure.
    int ack(ulong id, uint attempt) const => settleOne(id, attempt, Outcome.ack);

    /// Makes a leased message visible again after the queue's backoff: 1,
    /// 0 or -1, as `ack`.
    int retry(ulong id, uint attempt) const => settleOne(id, attempt, Outcome.retry);

    /// Makes a leased message visible again after delayMs: 1, 0 or -1.
    int retryAfter(ulong id, uint attempt, ulong delayMs) const =>
        settleOne(id, attempt, Outcome.retryAfter(delayMs));

    /// The queue's counts: ready, delayed, in flight and dead.
    bool stats(out QueueStats s) const {
        const(ubyte)[] reply;
        if (!exchange("GET", join(queuePrefix, "/stats"), null, null, reply)) return false;
        ulong[] counts;
        if (!decodeCounts(reply, &arena, counts) || counts.length != 4) return badReply();
        s = QueueStats(counts[0], counts[1], counts[2], counts[3]);
        return true;
    }

    /// The oldest limit dead-lettered messages.
    bool deadLetters(uint limit, out const(DeadLetter)[] dead) const {
        const(ubyte)[] reply;
        if (!exchange("GET", join(queuePrefix, "/dead?limit=", number(limit)), null, null, reply)) return false;
        DeadLetter[] got;
        if (!decodeDead(reply, &arena, got)) return badReply();
        dead = got;
        return true;
    }

    /// The dead letters after the one of (failedAt, id), oldest first: at
    /// most limit (1 or more), and fewer when their bodies fill a call. From
    /// 0, 0 they are all there; an empty page is the end. One that comes
    /// meanwhile can be before the place: to follow new ones, start again from
    /// 0, 0. A queue whose class is built with an SDK before 0.27 refuses this.
    bool deadLettersAfter(ulong failedAt, ulong id, uint limit, out const(DeadLetter)[] dead) const {
        if (limit == 0) { // A page of none would look like the end.
            failWith("refused", "queue answered 400: a page of dead letters has a limit of at least 1");
            return false;
        }
        const(ubyte)[] reply;
        auto path = join(queuePrefix, "/dead/page?failed_at=", number(failedAt), "&id=", number(id), "&limit=", number(limit));
        if (!exchange("GET", path, null, null, reply)) return false;
        DeadLetter[] got;
        if (!decodeDead(reply, &arena, got, true)) return badReply();
        dead = got;
        return true;
    }

    /// Deletes dead letters (at most `maxBatch`) in one durable write; one
    /// flag per id into deleted, true where it was there. A queue whose class
    /// is built with an SDK before 0.27 refuses this.
    bool deleteDeadLetters(const(ulong)[] ids, out const(bool)[] deleted) const {
        Writer w;
        encodeCounts(w, ids);
        const(ubyte)[] reply;
        const ok = exchange("POST", join(queuePrefix, "/dead/delete"), null, w.data, reply);
        w.release();
        return ok && flagsOf(reply, ids.length, deleted);
    }

    // One flag for each of the n items of a call.
    private static bool flagsOf(const(ubyte)[] reply, size_t n, out const(bool)[] into) {
        ulong[] counts;
        if (!decodeCounts(reply, &arena, counts) || counts.length != n) return badReply(true);
        foreach (c; counts) if (c > 1) return badReply(true);
        auto flags = (cast(bool*) arena(counts.length))[0 .. counts.length];
        foreach (i, c; counts) flags[i] = c == 1;
        into = flags;
        return true;
    }
}

/// Whether req is a push delivery from a queue: answer it with
/// `handleDelivery`.
bool isDelivery(ref const Request req) => req.method == "POST" && req.path == deliverPath;

/// Answers a push delivery. `handle(queue, message)` gets the sending
/// queue's address (`tenant/class/name`) and each message, and returns its
/// `Outcome`. Deliveries from outside clients (without the caller header)
/// get 403, a malformed body 400; otherwise 200 with one settlement per
/// message. Record handled ids in this actor's database, in the same event,
/// when a duplicate delivery would matter.
Response handleDelivery(alias handle)(ref Request req) {
    auto caller = req.header(callerHeader);
    if (caller.length == 0) return replyText(403, "deliveries come from queue actors\n");
    const(ubyte)[] body;
    QueueMessage[] messages;
    if (!req.readBody(body) || !decodeMessages(body, &arena, messages))
        return replyText(400, "malformed delivery\n");
    auto outcomes = (cast(Settlement*) arena(messages.length * Settlement.sizeof))[0 .. messages.length];
    foreach (i, ref m; messages) outcomes[i] = Settlement(m.id, m.attempt, handle(caller, m));
    Writer w;
    encodeSettlements(w, outcomes);
    auto bytes = cast(const(ubyte)[]) join(cast(const(char)[]) w.data);
    w.release();
    Response r;
    r.status = 200;
    r.contentType = "application/octet-stream";
    r.body = bytes;
    return r;
}

// ---------------------------------------------------------------- workflow

private enum workflowPrefix = "/wasmkeep-workflow/v1";

/// Instances of the workflow class class_.
WorkflowClient workflowClient(const(char)[] class_) => WorkflowClient(class_);

/// Starts and follows instances (`<class>/<id>`) of one workflow class: the
/// Rust SDK's runner, deployed from a class such as
/// examples/workflows/orders. A start only records: the instance runs in
/// its own event right after, never inside the caller's call.
struct WorkflowClient {
    const(char)[] class_;

    private bool exchange(const(char)[] id, const(char)[] method, const(char)[] path, const(void)[] body,
            out const(ubyte)[] reply) const {
        CallResponse r;
        if (!callActor(join(class_, "/", id), method, path, null, body, r)) return false;
        switch (r.status) {
            case 200:
                reply = r.body;
                return true;
            case 404:
                failWith("unknown", "no such workflow instance");
                return false;
            case 409:
                failWith("finished", "the workflow instance has finished");
                return false;
            default:
                auto text = trimmed(r.body);
                failWith("refused", "refused (%u): %.*s", cast(uint) r.status, cast(int) text.length, text.ptr);
                return false;
        }
    }

    private bool withStatus(const(char)[] id, const(char)[] method, const(char)[] path, const(void)[] body,
            out WorkflowStatus s) const {
        const(ubyte)[] reply;
        if (!exchange(id, method, path, body, reply)) return false;
        if (!decodeStatus(reply, &arena, s)) {
            // The 200 of a start or a cancel says that it was carried out: no refusal.
            if (method == "GET") failWith("refused", "refused (200): malformed status");
            else failWith("call", "workflow answered 200: malformed status");
            return false;
        }
        return true;
    }

    /// Starts instance id with input, or gives its status if it exists (a
    /// start is idempotent while the instance is kept).
    bool start(const(char)[] id, const(void)[] input, out WorkflowStatus s) const =>
        withStatus(id, "POST", join(workflowPrefix, "/start"), input, s);

    /// The instance's status; lastErrorKind "unknown" if there is none.
    bool status(const(char)[] id, out WorkflowStatus s) const =>
        withStatus(id, "GET", join(workflowPrefix, "/status"), null, s);

    /// Delivers event name with payload: recorded durably, then the
    /// instance runs. "unknown" if it was never started, "finished" if it
    /// has finished.
    bool sendEvent(const(char)[] id, const(char)[] name, const(void)[] payload = null) const {
        const(ubyte)[] reply;
        return exchange(id, "POST", join(workflowPrefix, "/event?name=", hex(name, &arena)), payload, reply);
    }

    /// Cancels the instance: it runs no further step (one running now
    /// finishes first). Gives its status; a finished one is unchanged.
    bool cancel(const(char)[] id, out WorkflowStatus s) const =>
        withStatus(id, "POST", join(workflowPrefix, "/cancel"), null, s);
}
