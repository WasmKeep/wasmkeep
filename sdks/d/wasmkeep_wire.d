/++
Internal to the D SDK: the small binary framing the key-value, queue and
workflow clients speak with the actors that hold the data (the Rust SDK's
wire.rs, byte for byte): unsigned integers as 8 bytes big-endian, byte
strings as a 4-byte big-endian length then the bytes. Also the codec of
each message, the FNV-1a shard hash, the read cache and the workflow
status codec. The shapes follow the protocols in ADR 0015 and ADR 0019.

Pure: the C library only, no host imports, so `test/wire_test.d` runs it
natively. Decoders take an allocator for what they return (the clients
pass the event arena); decoded byte strings point into the input buffer.
Out of memory stops the actor, as elsewhere in the SDK.
+/
module wasmkeep_wire;

import core.stdc.stdlib : malloc, realloc, free, calloc, qsort;
import core.stdc.string : memcpy, memcmp;

/// Where decoders put what they return.
alias Alloc = void* function(size_t);

/// malloc that stops on failure (the tests' allocator).
void* mallocOrDie(size_t n) {
    auto p = malloc(n ? n : 1);
    if (!p) assert(0, "out of memory");
    return p;
}

private T[] allocArray(T)(Alloc alloc, size_t n) {
    if (n > size_t.max / T.sizeof) assert(0, "out of memory");
    auto p = cast(T*) alloc(n * T.sizeof);
    return p[0 .. n];
}

// ------------------------------------------------------------------ framing

/// Appends to a growing malloc'd buffer: `release` it when done.
struct Writer {
    private ubyte* ptr;
    private size_t len, cap;

    /// v as 8 bytes, big-endian.
    ref Writer u64(ulong v) return {
        reserve(8);
        foreach (i; 0 .. 8) ptr[len + i] = cast(ubyte)(v >> (56 - 8 * i));
        len += 8;
        return this;
    }

    /// v's length as 4 bytes, big-endian, then v. Bodies are capped at
    /// 16 MB by `actors.call`, so a length always fits.
    ref Writer bytes(const(void)[] v) return {
        const n = v.length > uint.max ? uint.max : cast(uint) v.length;
        reserve(4 + cast(size_t) n);
        foreach (i; 0 .. 4) ptr[len + i] = cast(ubyte)(n >> (24 - 8 * i));
        if (n) memcpy(ptr + len + 4, v.ptr, n);
        len += 4 + cast(size_t) n;
        return this;
    }

    /// What was written (valid until the next write or `release`).
    const(ubyte)[] data() const => ptr ? ptr[0 .. len] : (cast(const(ubyte)*) "".ptr)[0 .. 0];

    /// Frees the buffer.
    void release() {
        free(ptr);
        ptr = null;
        len = cap = 0;
    }

    private void reserve(size_t n) {
        if (cap - len >= n) return;
        size_t want = cap ? cap : 64;
        while (want - len < n) {
            if (want > size_t.max / 2) assert(0, "out of memory");
            want *= 2;
        }
        auto grown = cast(ubyte*) realloc(ptr, want);
        if (!grown) assert(0, "out of memory");
        ptr = grown;
        cap = want;
    }
}

/// Reads what Writer wrote. Every read fails (false) past the end.
struct Reader {
    const(ubyte)[] buf;

    /// 8 bytes, big-endian.
    bool u64(out ulong v) {
        if (buf.length < 8) return false;
        foreach (i; 0 .. 8) v = (v << 8) | buf[i];
        buf = buf[8 .. $];
        return true;
    }

    /// A length-prefixed byte string, pointing into the buffer. A length
    /// past the end fails rather than truncating.
    bool bytes(out const(ubyte)[] v) {
        if (buf.length < 4) return false;
        size_t n = 0;
        foreach (i; 0 .. 4) n = (n << 8) | buf[i];
        if (buf.length - 4 < n) return false;
        v = buf[4 .. 4 + n];
        buf = buf[4 + n .. $];
        return true;
    }

    /// Whether everything was read.
    bool empty() const => buf.length == 0;
}

/// Lowercase hex, two digits per byte, so any key fits in a path segment.
const(char)[] hex(const(void)[] data, Alloc alloc) {
    static immutable digits = "0123456789abcdef";
    auto b = cast(const(ubyte)[]) data;
    auto out_ = allocArray!char(alloc, 2 * b.length);
    foreach (i, c; b) {
        out_[2 * i] = digits[c >> 4];
        out_[2 * i + 1] = digits[c & 0x0f];
    }
    return out_;
}

/// Whether s is valid UTF-8 (Rust's `String::from_utf8`): no overlong
/// forms, surrogates or code points past U+10FFFF.
bool utf8Valid(const(void)[] data) {
    auto s = cast(const(ubyte)[]) data;
    size_t i = 0;
    while (i < s.length) {
        const c = s[i];
        if (c < 0x80) {
            i++;
            continue;
        }
        size_t n;
        uint lo = 0x80, hi = 0xbf;
        if (c >= 0xc2 && c <= 0xdf) n = 1;
        else if (c == 0xe0) { n = 2; lo = 0xa0; }
        else if (c >= 0xe1 && c <= 0xec) n = 2;
        else if (c == 0xed) { n = 2; hi = 0x9f; }
        else if (c >= 0xee && c <= 0xef) n = 2;
        else if (c == 0xf0) { n = 3; lo = 0x90; }
        else if (c >= 0xf1 && c <= 0xf3) n = 3;
        else if (c == 0xf4) { n = 3; hi = 0x8f; }
        else return false;
        if (s.length - i - 1 < n) return false;
        if (s[i + 1] < lo || s[i + 1] > hi) return false;
        foreach (k; 2 .. n + 1) if (s[i + k] < 0x80 || s[i + k] > 0xbf) return false;
        i += n + 1;
    }
    return true;
}

/// Whether an answer's header marks its outcome unknown: `x-wasmkeep-outcome`
/// (in any case) whose value is `unknown`. The host sets it on an answer it
/// made itself for a request that may have run, and takes it from an actor's.
bool marksUnknown(const(char)[] name, const(char)[] value) {
    enum want = "x-wasmkeep-outcome";
    if (value != "unknown" || name.length != want.length) return false;
    foreach (i, c; name) if ((c >= 'A' && c <= 'Z' ? c + 32 : c) != want[i]) return false;
    return true;
}

/// A refusal's text: the body trimmed of ASCII white space, cut to 400
/// bytes (the C SDK's cap; Rust keeps it whole).
const(char)[] trimmed(const(ubyte)[] body) {
    static bool space(ubyte c) => c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
    size_t a = 0, b = body.length;
    while (a < b && space(body[a])) a++;
    while (b > a && space(body[b - 1])) b--;
    if (b - a > 400) b = a + 400;
    return cast(const(char)[]) body[a .. b];
}

/// Byte-wise order, as Rust sorts `Vec<u8>`.
int compareBytes(const(void)[] a, const(void)[] b) {
    const n = a.length < b.length ? a.length : b.length;
    const c = n ? memcmp(a.ptr, b.ptr, n) : 0;
    if (c) return c;
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

/// `v` in decimal into buf (room for 20); returns the digits.
const(char)[] decimal(ulong v, return ref char[20] buf) {
    size_t at = buf.length;
    do {
        buf[--at] = cast(char)('0' + v % 10);
        v /= 10;
    } while (v);
    return buf[at .. $];
}

/// A decimal u64 (Rust's `u64::from_str`: digits, an optional leading
/// '+'); false if malformed or out of range.
bool parseU64(const(char)[] s, out ulong v) {
    if (s.length && s[0] == '+') s = s[1 .. $];
    if (!s.length) return false;
    ulong r = 0;
    foreach (c; s) {
        if (c < '0' || c > '9') return false;
        const d = c - '0';
        if (r > (ulong.max - d) / 10) return false;
        r = r * 10 + d;
    }
    v = r;
    return true;
}

// ---------------------------------------------------------------------- kv

/// Keys are at most this long (bytes).
enum maxKeyLen = 1024;

/// A stored value.
struct KvEntry {
    /// The bytes stored.
    const(ubyte)[] value;
    /// Changes on every write of the key, and is never reused within a
    /// shard (not even after a delete), so a compare-and-set on an old
    /// version always loses.
    ulong version_;
    /// When the key expires (ms since the Unix epoch), or 0 if it does not.
    ulong expiresAt;
}

/// What a conditional write expects to find.
struct Expect {
    enum Kind : ubyte { any, absent, version_ }
    Kind kind;
    ulong version_;

    /// Nothing: the write is unconditional.
    static Expect any() => Expect(Kind.any);
    /// No key (or an expired one).
    static Expect absent() => Expect(Kind.absent);
    /// The key at version v.
    static Expect at(ulong v) => Expect(Kind.version_, v);

    /// Whether a key at version current (present false: absent) meets it.
    bool allows(bool present, ulong current) const {
        final switch (kind) {
            case Kind.any: return true;
            case Kind.absent: return !present;
            case Kind.version_: return present && current == version_;
        }
    }

    /// "any", "absent" or the version in decimal (pointing into buf).
    const(char)[] encode(return ref char[20] buf) const {
        final switch (kind) {
            case Kind.any: return "any";
            case Kind.absent: return "absent";
            case Kind.version_: return decimal(version_, buf);
        }
    }

    /// The inverse; false if malformed.
    static bool decode(const(char)[] s, out Expect e) {
        if (s == "any") return true;
        if (s == "absent") {
            e = absent();
            return true;
        }
        ulong v;
        if (!parseU64(s, v)) return false;
        e = at(v);
        return true;
    }
}

/// The shard (0-based) that holds key when there are `shards` of them:
/// FNV-1a (64 bits) of the key's bytes, modulo the count (zero counts as
/// one). Part of the data layout: it never changes, and matches every
/// other SDK.
uint shardFor(const(void)[] key, uint shards) {
    ulong hash = 0xcbf2_9ce4_8422_2325;
    foreach (b; cast(const(ubyte)[]) key) {
        hash ^= b;
        hash *= 0x0000_0100_0000_01b3;
    }
    return cast(uint)(hash % (shards ? shards : 1));
}

void encodeEntry(ref Writer w, in KvEntry e) {
    w.u64(e.version_).u64(e.expiresAt).bytes(e.value);
}

/// False if malformed or bytes are left over.
bool decodeEntry(const(ubyte)[] buf, out KvEntry e) {
    auto r = Reader(buf);
    KvEntry got;
    if (!r.u64(got.version_) || !r.u64(got.expiresAt) || !r.bytes(got.value) || !r.empty) return false;
    e = got;
    return true;
}

void encodeKeys(K)(ref Writer w, const(K)[] keys) {
    w.u64(keys.length);
    foreach (k; keys) w.bytes(k);
}

/// A list's count, then that many items read by `item`; false if one is
/// malformed, the count promises more than the buffer holds (each item
/// takes at least `least` bytes) or bytes are left over.
private bool items(T, alias item)(const(ubyte)[] buf, size_t least, Alloc alloc, out T[] out_) {
    auto r = Reader(buf);
    ulong n;
    if (!r.u64(n)) return false;
    if (n > r.buf.length / least) return false;
    auto got = allocArray!T(alloc, cast(size_t) n);
    foreach (ref x; got) if (!item(r, x)) return false;
    if (!r.empty) return false;
    out_ = got;
    return true;
}

private bool readBytes(ref Reader r, ref const(ubyte)[] v) => r.bytes(v);
private bool readU64(ref Reader r, ref ulong v) => r.u64(v);

/// The keys, pointing into buf.
bool decodeKeys(const(ubyte)[] buf, Alloc alloc, out const(ubyte)[][] keys) =>
    items!(const(ubyte)[], readBytes)(buf, 4, alloc, keys);

private extern (C) int compareSlices(const(void)* a, const(void)* b) {
    return compareBytes(*cast(const(ubyte)[]*) a, *cast(const(ubyte)[]*) b);
}

/// Sorts keys in byte order and keeps the first `limit`: the merge of
/// every shard's page.
const(ubyte)[][] mergeKeys(const(ubyte)[][] keys, uint limit) {
    if (keys.length > 1) qsort(keys.ptr, keys.length, keys[0].sizeof, &compareSlices);
    return keys.length > limit ? keys[0 .. limit] : keys;
}

// -------------------------------------------------------------- read cache

/// The most entries an instance's read cache holds (absences included).
enum readCacheEntries = 4096;
/// The most bytes it holds: each entry counts its cache key (the class, one
/// byte, the key) plus its value. A larger value is not cached.
enum readCacheBytes = 4 * 1024 * 1024;

/// A bounded map of recent reads, keyed by bytes: at most `capacity`
/// entries and `budget` bytes. When an insert would pass either bound,
/// expired entries go first, then everything: simple, and a full cache is
/// refilled by the next reads. Its memory is malloc'd (it outlives events).
struct ReadCache {
    private enum buckets = 1024;
    private static struct Node {
        Node* next;
        ubyte[] key;
        ulong at;
        bool present;
        KvEntry entry; // value malloc'd
    }

    private Node*[buckets] table;
    private size_t size_, capacity, budget, bytes_;

    this(size_t capacity, size_t budget) {
        this.capacity = capacity;
        this.budget = budget;
    }

    @disable this(this);

    /// Entries held.
    size_t size() const => size_;
    /// The bytes they count against the budget.
    size_t bytes() const => bytes_;

    private static size_t cost(size_t keyLen, const(KvEntry)* e) => keyLen + (e ? e.value.length : 0);

    private Node** find(const(void)[] key) {
        auto at = &table[shardFor(key, buckets)];
        for (; *at; at = &(*at).next)
            if (compareBytes((*at).key, key) == 0) return at;
        return at;
    }

    private void drop(Node** at) {
        auto n = *at;
        *at = n.next;
        bytes_ -= cost(n.key.length, n.present ? &n.entry : null);
        free(n.key.ptr);
        free(cast(void*) n.entry.value.ptr);
        free(n);
        size_--;
    }

    private static bool expired(const(Node)* n, ulong now) =>
        n.present && n.entry.expiresAt != 0 && n.entry.expiresAt <= now;

    /// -1 on a miss (absent, or read `maxAge` ago or more), 0 for a cached
    /// absence (or an entry that expired since), 1 with a copy in e
    /// (allocated with alloc).
    int get(const(void)[] key, ulong now, ulong maxAge, Alloc alloc, out KvEntry e) {
        auto n = *find(key);
        if (!n) return -1;
        const age = now > n.at ? now - n.at : 0;
        if (age >= maxAge) return -1;
        if (!n.present || expired(n, now)) return 0;
        auto copy = allocArray!ubyte(alloc, n.entry.value.length);
        if (copy.length) memcpy(copy.ptr, n.entry.value.ptr, copy.length);
        e = KvEntry(copy, n.entry.version_, n.entry.expiresAt);
        return 1;
    }

    private bool full(size_t size) const => size_ >= capacity || bytes_ + size > budget;

    /// Remembers entry (null: the key is absent) as read at now. An entry
    /// larger than the whole budget is not kept, and the key's older entry
    /// is dropped.
    void insert(const(void)[] key, ulong now, const(KvEntry)* entry) {
        remove(key);
        const size = cost(key.length, entry);
        if (size > budget) return;
        if (full(size)) {
            foreach (i; 0 .. buckets) {
                auto p = &table[i];
                while (*p) {
                    if (expired(*p, now)) drop(p);
                    else p = &(*p).next;
                }
            }
            if (full(size)) clear();
        }
        auto at = find(key);
        auto n = cast(Node*) calloc(1, Node.sizeof);
        if (!n) assert(0, "out of memory");
        n.key = (cast(ubyte*) mallocOrDie(key.length))[0 .. key.length];
        if (key.length) memcpy(n.key.ptr, key.ptr, key.length);
        n.at = now;
        n.present = entry !is null;
        if (entry) {
            auto v = (cast(ubyte*) mallocOrDie(entry.value.length))[0 .. entry.value.length];
            if (v.length) memcpy(v.ptr, entry.value.ptr, v.length);
            n.entry = KvEntry(v, entry.version_, entry.expiresAt);
        }
        *at = n;
        size_++;
        bytes_ += size;
    }

    /// Forgets key.
    void remove(const(void)[] key) {
        auto at = find(key);
        if (*at) drop(at);
    }

    /// Forgets everything.
    void clear() {
        foreach (i; 0 .. buckets) while (table[i]) drop(&table[i]);
    }
}

// ------------------------------------------------------------------- queue

/// A leased or delivered message.
struct QueueMessage {
    /// Unique within the queue, never reused, the same on every delivery.
    ulong id;
    /// Which delivery this is, from 1. Acks and retries name it, so one for
    /// an earlier lease of a message leased again is ignored.
    uint attempt;
    /// When it was sent (ms since the Unix epoch).
    ulong enqueuedAt;
    /// What was sent.
    const(ubyte)[] body;
}

/// What a consumer did with a message: `ack` (handled: delete it),
/// `retry` (deliver it again after the queue's backoff) or `retryAfter`
/// (after a delay). A retry of a message that had all its attempts
/// dead-letters it.
struct Outcome {
    enum Kind : ubyte { ack, retry, retryAfter }
    Kind kind;
    ulong delayMs;

    static Outcome ack() => Outcome(Kind.ack);
    static Outcome retry() => Outcome(Kind.retry);
    static Outcome retryAfter(ulong delayMs) => Outcome(Kind.retryAfter, delayMs);
}

/// A lease (id, attempt) and its outcome.
struct Settlement {
    ulong id;
    uint attempt;
    Outcome outcome;
}

/// A dead-lettered message.
struct DeadLetter {
    /// The message as it was last delivered.
    QueueMessage message;
    /// When it was dead-lettered (ms since the Unix epoch).
    ulong failedAt;
    /// Why: attempts exhausted, or the last delivery error.
    const(char)[] reason;
    /// The body does not fit in a call, and message.body is empty in its
    /// place: do not send that one again. The queue has it still, and its own
    /// class reads it.
    bool bodyOmitted;
}

private bool readMessage(ref Reader r, ref QueueMessage m) {
    ulong attempt;
    // Rust's `u32::try_from` on the attempt.
    if (!r.u64(m.id) || !r.u64(attempt) || !r.u64(m.enqueuedAt) || !r.bytes(m.body) || attempt > uint.max)
        return false;
    m.attempt = cast(uint) attempt;
    return true;
}

private void writeMessage(ref Writer w, in QueueMessage m) {
    w.u64(m.id).u64(m.attempt).u64(m.enqueuedAt).bytes(m.body);
}

void encodeMessages(ref Writer w, const(QueueMessage)[] messages) {
    w.u64(messages.length);
    foreach (ref m; messages) writeMessage(w, m);
}

bool decodeMessages(const(ubyte)[] buf, Alloc alloc, out QueueMessage[] messages) =>
    items!(QueueMessage, readMessage)(buf, 28, alloc, messages);

/// Kind 0 for an ack, 1 for a retry, with `ulong.max` in the delay slot
/// meaning "the queue's backoff".
void encodeSettlements(ref Writer w, const(Settlement)[] settlements) {
    w.u64(settlements.length);
    foreach (ref s; settlements) {
        ulong kind = 0, delay = 0;
        final switch (s.outcome.kind) {
            case Outcome.Kind.ack: break;
            case Outcome.Kind.retry: kind = 1; delay = ulong.max; break;
            case Outcome.Kind.retryAfter: kind = 1; delay = s.outcome.delayMs; break;
        }
        w.u64(s.id).u64(s.attempt).u64(kind).u64(delay);
    }
}

private bool readSettlement(ref Reader r, ref Settlement s) {
    ulong attempt, kind, delay;
    if (!r.u64(s.id) || !r.u64(attempt) || !r.u64(kind) || !r.u64(delay) || attempt > uint.max) return false;
    s.attempt = cast(uint) attempt;
    if (kind == 0) s.outcome = Outcome.ack();
    else if (kind == 1 && delay == ulong.max) s.outcome = Outcome.retry();
    else if (kind == 1) s.outcome = Outcome.retryAfter(delay);
    else return false;
    return true;
}

bool decodeSettlements(const(ubyte)[] buf, Alloc alloc, out Settlement[] settlements) =>
    items!(Settlement, readSettlement)(buf, 32, alloc, settlements);

void encodeCounts(ref Writer w, const(ulong)[] counts) {
    w.u64(counts.length);
    foreach (c; counts) w.u64(c);
}

bool decodeCounts(const(ubyte)[] buf, Alloc alloc, out ulong[] counts) =>
    items!(ulong, readU64)(buf, 8, alloc, counts);

void encodeBodies(K)(ref Writer w, const(K)[] bodies) => encodeKeys(w, bodies);

bool decodeBodies(const(ubyte)[] buf, Alloc alloc, out const(ubyte)[][] bodies) => decodeKeys(buf, alloc, bodies);

/// The dead letters of a listing, or of a page, which also says of each
/// whether its body was left out.
void encodeDead(ref Writer w, const(DeadLetter)[] dead, bool page = false) {
    w.u64(dead.length);
    foreach (ref d; dead) {
        writeMessage(w, d.message);
        w.u64(d.failedAt).bytes(d.reason);
        if (page) w.u64(d.bodyOmitted);
    }
}

private bool readDead(bool page)(ref Reader r, ref DeadLetter d) {
    const(ubyte)[] reason;
    // Rust's `String::from_utf8`: invalid UTF-8 is malformed.
    if (!readMessage(r, d.message) || !r.u64(d.failedAt) || !r.bytes(reason) || !utf8Valid(reason)) return false;
    d.reason = cast(const(char)[]) reason;
    static if (page) {
        ulong omitted;
        if (!r.u64(omitted) || omitted > 1) return false;
        d.bodyOmitted = omitted == 1;
    } else {
        // The listing of before has no place for it but the reason.
        enum leftOut = "too large: ";
        d.bodyOmitted = d.message.body.length == 0 && d.reason.length >= leftOut.length && d.reason[0 .. leftOut.length] == leftOut;
    }
    return true;
}

bool decodeDead(const(ubyte)[] buf, Alloc alloc, out DeadLetter[] dead, bool page = false) => page
    ? items!(DeadLetter, readDead!true)(buf, 48, alloc, dead) : items!(DeadLetter, readDead!false)(buf, 40, alloc, dead);

// ---------------------------------------------------------------- workflow

/// Where a workflow instance stands.
enum WorkflowState : ubyte {
    /// It has work to do now.
    running,
    /// For a sleep, a retry's backoff or events.
    waiting,
    /// The workflow returned; the status's output holds its output.
    completed,
    /// A step ran out of attempts, or the workflow failed; the status's
    /// error says why.
    failed,
    /// `cancel` stopped it.
    cancelled,
}

private immutable string[5] stateNames = ["running", "waiting", "completed", "failed", "cancelled"];

/// The state's name, as the workflow class writes it.
string stateName(WorkflowState s) => stateNames[s];

/// Whether the instance will run no further step.
bool isFinished(WorkflowState s) => s >= WorkflowState.completed;

/// An instance's status.
struct WorkflowStatus {
    WorkflowState state;
    /// When waiting, until when at the latest (ms since the Unix epoch); 0
    /// if none.
    ulong wakeAt;
    /// When waiting for events, their names.
    const(char)[][] waitingFor;
    /// Whether it completed with an output (which may be empty).
    bool hasOutput;
    /// The workflow's output, when completed.
    const(ubyte)[] output;
    /// When failed, why; empty otherwise.
    const(char)[] error;
    /// How many positions are recorded so far (steps, sleeps and waits).
    ulong positions;
}

/// The Rust SDK's encode_status, byte for byte: the state, the wake time (0:
/// none), the event names joined with '\n', 1 or 0 for an output, the
/// output, the error (empty: none), the positions.
void encodeStatus(ref Writer w, in WorkflowStatus s) {
    w.bytes(stateName(s.state)).u64(s.wakeAt);
    // The names joined with '\n', as one byte string.
    size_t n = 0;
    foreach (i, name; s.waitingFor) n += name.length + (i ? 1 : 0);
    auto joined = (cast(char*) mallocOrDie(n))[0 .. n];
    size_t at = 0;
    foreach (i, name; s.waitingFor) {
        if (i) joined[at++] = '\n';
        if (name.length) memcpy(joined.ptr + at, name.ptr, name.length);
        at += name.length;
    }
    w.bytes(joined);
    free(joined.ptr);
    w.u64(s.hasOutput ? 1 : 0).bytes(s.output).bytes(s.error).u64(s.positions);
}

/// What encodeStatus wrote. As in Rust, an unknown state or text that is
/// not UTF-8 is malformed; bytes after the positions are ignored.
bool decodeStatus(const(ubyte)[] buf, Alloc alloc, out WorkflowStatus s) {
    auto r = Reader(buf);
    const(ubyte)[] state, names, output, error;
    ulong wakeAt, hasOutput, positions;
    if (!r.bytes(state) || !r.u64(wakeAt) || !r.bytes(names) || !r.u64(hasOutput) || !r.bytes(output)
            || !r.bytes(error) || !r.u64(positions))
        return false;
    if (!utf8Valid(names) || !utf8Valid(error)) return false;
    WorkflowStatus got;
    bool known = false;
    foreach (i, name; stateNames) {
        if (cast(const(char)[]) state == name) {
            got.state = cast(WorkflowState) i;
            known = true;
        }
    }
    if (!known) return false;
    got.wakeAt = wakeAt;
    // The non-empty names between the '\n's.
    size_t count = 0, start = 0;
    foreach (i; 0 .. names.length + 1) {
        if (i == names.length || names[i] == '\n') {
            if (i > start) count++;
            start = i + 1;
        }
    }
    auto list = allocArray!(const(char)[])(alloc, count);
    count = start = 0;
    foreach (i; 0 .. names.length + 1) {
        if (i == names.length || names[i] == '\n') {
            if (i > start) list[count++] = cast(const(char)[]) names[start .. i];
            start = i + 1;
        }
    }
    got.waitingFor = list;
    got.hasOutput = hasOutput == 1;
    if (got.hasOutput) got.output = output;
    got.error = cast(const(char)[]) error;
    got.positions = positions;
    s = got;
    return true;
}
