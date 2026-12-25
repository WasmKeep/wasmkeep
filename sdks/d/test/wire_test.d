/++
Native unit tests of the D SDK's framing, codecs, shard hash and read cache
(wasmkeep_wire.d), with the golden bytes and shard choices the other SDKs'
tests check (computed from the Rust code). Run by run.sh, compiled for the
host with -betterC.
+/
module wire_test;

import core.stdc.stdio : printf, snprintf;
import core.stdc.string : strlen;
import wasmkeep_wire;

__gshared int failures, checks;

void check(bool cond, int line = __LINE__) {
    checks++;
    if (!cond) {
        failures++;
        printf("wire_test.d:%d: check failed\n", line);
    }
}

void checkHex(ref Writer w, const(char)[] want, int line = __LINE__) {
    auto got = hex(w.data, &mallocOrDie);
    checks++;
    if (got != want) {
        failures++;
        printf("wire_test.d:%d: got %.*s\n  want %.*s\n", line, cast(int) got.length, got.ptr,
            cast(int) want.length, want.ptr);
    }
}

const(ubyte)[] b(const(char)[] s) => cast(const(ubyte)[]) s;

void framing() {
    Writer w;
    w.u64(7).bytes("abc").bytes("").u64(ulong.max);
    auto r = Reader(w.data);
    ulong v;
    const(ubyte)[] p;
    check(r.u64(v) && v == 7);
    check(r.bytes(p) && p == b("abc"));
    check(r.bytes(p) && p.length == 0);
    check(r.u64(v) && v == ulong.max);
    check(r.empty);
    check(!r.u64(v));
    // A length that runs past the end is refused, not truncated.
    auto cut = Reader(w.data[8 .. 12]);
    check(!cut.bytes(p));
    w.release();

    Writer be;
    be.u64(7).bytes("abc").u64(0x0102030405060708);
    checkHex(be, "0000000000000007" ~ "00000003616263" ~ "0102030405060708");
    be.release();

    ubyte[256] all;
    foreach (i, ref x; all) x = cast(ubyte) i;
    auto h = hex(all[], &mallocOrDie);
    check(h.length == 512 && h[0 .. 6] == "000102" && h[506 .. $] == "fdfeff");
    check(hex("\x00\xff\x41", &mallocOrDie) == "00ff41");
    check(hex("", &mallocOrDie) == "");
}

void shardHash() {
    // Known FNV-1a 64 values: "" and "a".
    check(shardFor("", uint.max) == cast(uint)(0xcbf29ce484222325 % uint.max));
    check(shardFor("a", 1 << 16) == cast(uint)(0xaf63dc4c8601ec8c % (1 << 16)));
    check(shardFor("anything", 1) == 0);
    check(shardFor("anything", 0) == 0); // zero shards means one
    // Computed with the Rust shard_for: key, n=4, n=8, n=1000, n=u32::MAX.
    static struct V { string key; uint n4, n8, n1000, max; }
    static immutable V[] vectors = [
        V("", 1, 5, 37, 1343537162),
        V("a", 0, 4, 996, 895863001),
        V("user:42", 2, 2, 410, 1223114855),
        V("user:0", 0, 0, 736, 1829090531),
        V("user:1", 3, 3, 947, 1829091222),
        V("user:2", 2, 6, 158, 1829091913),
        V("job:1", 1, 1, 481, 310798266),
        V("greeting", 2, 6, 198, 2089897798),
        V("cl\xc3\xa9 \xc3\xa9", 2, 6, 550, 819157025),
        V("\x00\xff\x80", 0, 0, 392, 1085081017),
    ];
    foreach (ref v; vectors) {
        check(shardFor(v.key, 4) == v.n4);
        check(shardFor(v.key, 8) == v.n8);
        check(shardFor(v.key, 1000) == v.n1000);
        check(shardFor(v.key, uint.max) == v.max);
    }
    // Spread: 1,000 keys over 8 shards, the exact counts Rust gets.
    int[8] seen;
    foreach (i; 0 .. 1000) {
        char[24] key;
        const n = snprintf(key.ptr, key.length, "user:%d", i);
        seen[shardFor(key[0 .. n], 8)]++;
    }
    check(seen == [126, 125, 125, 126, 124, 125, 125, 124]);
}

void expectations() {
    check(Expect.any.allows(false, 0) && Expect.any.allows(true, 3));
    check(Expect.absent.allows(false, 0) && !Expect.absent.allows(true, 3));
    check(Expect.at(3).allows(true, 3) && !Expect.at(3).allows(true, 4) && !Expect.at(3).allows(false, 0));
    foreach (e; [Expect.any, Expect.absent, Expect.at(0), Expect.at(ulong.max)]) {
        char[20] buf;
        Expect back;
        check(Expect.decode(e.encode(buf), back) && back == e);
    }
    char[20] buf;
    check(Expect.at(42).encode(buf) == "42");
    check(Expect.at(ulong.max).encode(buf) == "18446744073709551615");
    Expect e;
    check(!Expect.decode("nope", e) && !Expect.decode("-1", e) && !Expect.decode("18446744073709551616", e));
    check(Expect.decode("+7", e) && e == Expect.at(7));
}

void entriesAndKeys() {
    Writer w;
    encodeEntry(w, KvEntry(b("v"), 9, 1234));
    checkHex(w, "0000000000000009" ~ "00000000000004d2" ~ "0000000176");
    KvEntry back;
    check(decodeEntry(w.data, back) && back.version_ == 9 && back.expiresAt == 1234 && back.value == b("v"));
    // Trailing bytes are refused.
    w.bytes("");
    check(!decodeEntry(w.data[0 .. $ - 3], back));
    w.release();

    const(ubyte)[][3] keys = [b("a"), b(""), b("\x00\xff")];
    Writer kw;
    encodeKeys(kw, keys[]);
    const(ubyte)[][] got;
    check(decodeKeys(kw.data, &mallocOrDie, got) && got.length == 3 && got[0] == keys[0] && got[1] == keys[1]
        && got[2] == keys[2]);
    kw.release();
    static immutable ubyte[8] promise = [0, 0, 0, 0, 0, 0, 0, 1];
    check(!decodeKeys(promise[], &mallocOrDie, got));
    // A count far past the buffer fails without allocating it.
    static immutable ubyte[8] huge = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    check(!decodeKeys(huge[], &mallocOrDie, got));
}

void merge() {
    const(ubyte)[][5] page = [b("a"), b("d"), b("b"), b("c"), b("e")];
    auto merged = mergeKeys(page[], 4);
    check(merged.length == 4 && merged[0] == b("a") && merged[1] == b("b") && merged[2] == b("c")
        && merged[3] == b("d"));
    // Byte order: "é" (c3 a9) sorts after "z" (7a), a prefix before its
    // extensions.
    const(ubyte)[][4] mixed = [b("\xc3\xa9"), b("z"), b("za"), b("")];
    merged = mergeKeys(mixed[], 10);
    check(merged.length == 4 && merged[0] == b("") && merged[1] == b("z") && merged[2] == b("za")
        && merged[3] == b("\xc3\xa9"));
}

void cache() {
    auto c = ReadCache(2, 1 << 20);
    auto e1 = KvEntry(b(""), 1, 0);
    KvEntry got;
    c.insert("k", 100, &e1);
    check(c.get("k", 150, 100, &mallocOrDie, got) == 1 && got.version_ == 1);
    check(c.get("k", 200, 100, &mallocOrDie, got) == -1); // too old
    c.insert("gone", 100, null);
    check(c.get("gone", 120, 100, &mallocOrDie, got) == 0); // absence is cached
    check(c.get("other", 120, 100, &mallocOrDie, got) == -1); // a miss is not an absence

    // An entry that expired while cached reads as absent.
    auto e2 = KvEntry(b("x"), 2, 130);
    c.insert("k", 100, &e2);
    check(c.get("k", 129, 100, &mallocOrDie, got) == 1 && got.version_ == 2 && got.expiresAt == 130
        && got.value == b("x"));
    check(c.get("k", 130, 100, &mallocOrDie, got) == 0);

    // Full: expired entries are dropped first, then everything.
    auto e3 = KvEntry(b(""), 3, 0);
    c.insert("third", 140, &e3);
    check(c.size <= 2);
    check(c.get("third", 141, 100, &mallocOrDie, got) == 1 && got.version_ == 3);
    c.remove("third");
    check(c.get("third", 141, 100, &mallocOrDie, got) == -1);
    // A clock that went back counts as no age (Rust: saturating_sub).
    c.insert("k", 500, &e1);
    check(c.get("k", 400, 100, &mallocOrDie, got) == 1);
    c.clear();

    static immutable ubyte[100] zeros;
    auto e39 = KvEntry(zeros[0 .. 39], 1, 0), e39x = KvEntry(zeros[0 .. 39], 1, 50);
    auto e19 = KvEntry(zeros[0 .. 19], 1, 0), e49 = KvEntry(zeros[0 .. 49], 1, 0);
    auto e100 = KvEntry(zeros[], 1, 0);
    // 100 bytes: each entry counts its key (1 byte) and its value.
    auto d = ReadCache(100, 100);
    d.insert("a", 0, &e39);
    d.insert("b", 0, &e39x);
    check(d.bytes == 80);
    // Replacing an entry counts only the new one.
    d.insert("a", 0, &e19);
    check(d.bytes == 60);
    // Over the budget: the expired entry goes first.
    d.insert("c", 60, &e49);
    check(d.bytes == 70);
    check(d.get("a", 60, 100, &mallocOrDie, got) == 1); // a live entry stays
    check(d.get("b", 60, 100, &mallocOrDie, got) == -1);
    // Still over once the expired ones are gone: everything goes.
    d.insert("d", 60, &e39);
    check(d.bytes == 40 && d.size == 1);
    // A value larger than the budget is not cached, and the key's older
    // entry is dropped rather than served.
    d.insert("d", 60, &e100);
    check(d.get("d", 61, 100, &mallocOrDie, got) == -1);
    check(d.bytes == 0 && d.size == 0);
    // Removing gives the bytes back; an absence counts its key.
    d.insert("gone", 60, null);
    check(d.bytes == 4);
    d.remove("gone");
    check(d.bytes == 0);
    check(readCacheEntries == 4096 && readCacheBytes == 4 * 1024 * 1024);
}

void queueFrames() {
    QueueMessage[2] messages = [QueueMessage(1, 2, 3, b("x")), QueueMessage(ulong.max, uint.max, 0, b(""))];
    Writer w;
    encodeMessages(w, messages[]);
    QueueMessage[] got;
    check(decodeMessages(w.data, &mallocOrDie, got) && got.length == 2 && got[0] == messages[0]
        && got[1].id == ulong.max && got[1].attempt == uint.max && got[1].body.length == 0);
    w.release();

    Settlement[3] items = [Settlement(1, 1, Outcome.ack), Settlement(2, 3, Outcome.retry),
        Settlement(3, 1, Outcome.retryAfter(50))];
    Writer sw;
    encodeSettlements(sw, items[]);
    Settlement[] back;
    check(decodeSettlements(sw.data, &mallocOrDie, back) && back == items[]);
    sw.release();

    ulong[2] counts = [4, 5];
    Writer cw;
    encodeCounts(cw, counts[]);
    ulong[] cs;
    check(decodeCounts(cw.data, &mallocOrDie, cs) && cs == counts[]);
    cw.release();

    const(ubyte)[][2] bodies = [b("a"), b("")];
    Writer bw;
    encodeBodies(bw, bodies[]);
    const(ubyte)[][] bs;
    check(decodeBodies(bw.data, &mallocOrDie, bs) && bs.length == 2 && bs[0] == b("a") && bs[1].length == 0);
    bw.release();

    DeadLetter[1] dead = [DeadLetter(messages[0], 9, "attempts exhausted")];
    Writer dw;
    encodeDead(dw, dead[]);
    DeadLetter[] ds;
    check(decodeDead(dw.data, &mallocOrDie, ds) && ds.length == 1 && ds[0].message == messages[0]
        && ds[0].failedAt == 9 && ds[0].reason == "attempts exhausted");
    dw.release();

    // The settlement bytes, as Rust writes them.
    immutable head = "0000000000000001" ~ "0000000000000005" ~ "0000000000000002";
    Outcome[3] outcomes = [Outcome.ack, Outcome.retry, Outcome.retryAfter(50)];
    immutable string[3] tails = ["0000000000000000" ~ "0000000000000000",
        "0000000000000001" ~ "ffffffffffffffff", "0000000000000001" ~ "0000000000000032"];
    foreach (i; 0 .. 3) {
        Settlement[1] one = [Settlement(5, 2, outcomes[i])];
        Writer ow;
        encodeSettlements(ow, one[]);
        char[256] want;
        const n = snprintf(want.ptr, want.length, "%s%s", head.ptr, tails[i].ptr);
        checkHex(ow, want[0 .. n]);
        ow.release();
    }
}

void malformed() {
    QueueMessage[] m;
    check(!decodeMessages(null, &mallocOrDie, m));
    // A count promising more than the buffer holds; trailing bytes.
    Writer w;
    w.u64(2).u64(7);
    ulong[] cs;
    check(!decodeCounts(w.data, &mallocOrDie, cs));
    w.release();
    w.u64(1).u64(7).bytes("");
    check(!decodeCounts(w.data[0 .. $ - 3], &mallocOrDie, cs));
    w.release();
    // An unknown outcome kind.
    Writer k;
    k.u64(1).u64(1).u64(1).u64(9).u64(0);
    Settlement[] s;
    check(!decodeSettlements(k.data, &mallocOrDie, s));
    k.release();
    // An attempt past u32::MAX (Rust: u32::try_from fails).
    Writer a;
    a.u64(1).u64(1).u64(0x1_0000_0000).u64(0).bytes("x");
    check(!decodeMessages(a.data, &mallocOrDie, m));
    a.release();
    // A dead letter's reason must be UTF-8 (Rust: String::from_utf8).
    Writer d;
    d.u64(1).u64(1).u64(1).u64(0).bytes("x").u64(9).bytes("\xff");
    DeadLetter[] dl;
    check(!decodeDead(d.data, &mallocOrDie, dl));
    d.release();
    // A huge message count fails at the end of the buffer.
    static immutable ubyte[8] huge = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    check(!decodeMessages(huge[], &mallocOrDie, m) && !decodeCounts(huge[], &mallocOrDie, cs));
}

void utf8() {
    check(utf8Valid(""));
    check(utf8Valid("cl\xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80"));
    check(!utf8Valid("\xc3")); // truncated
    check(!utf8Valid("\xc0\xaf")); // overlong
    check(!utf8Valid("\xed\xa0\x80")); // a surrogate
    check(!utf8Valid("\xf4\x90\x80\x80")); // past U+10FFFF
    check(!utf8Valid("\x80"));
    check(trimmed(b(" \n no such key\r\n")) == "no such key");
}

void workflowStatus() {
    // From the Rust encode_status: waiting, wake_at 42, waiting for
    // "approved" and "paid", no output, no error, 3 positions.
    immutable golden = "0000000777616974696e67" ~ "000000000000002a" ~ "0000000d617070726f7665640a70616964"
        ~ "0000000000000000" ~ "00000000" ~ "00000000" ~ "0000000000000003";
    const(char)[][2] names = ["approved", "paid"];
    auto s = WorkflowStatus(WorkflowState.waiting, 42, names[]);
    s.positions = 3;
    Writer w;
    encodeStatus(w, s);
    checkHex(w, golden);
    WorkflowStatus back;
    check(decodeStatus(w.data, &mallocOrDie, back) && back.state == WorkflowState.waiting && back.wakeAt == 42
        && back.waitingFor.length == 2 && back.waitingFor[0] == "approved" && back.waitingFor[1] == "paid"
        && !back.hasOutput && back.error == "" && back.positions == 3);
    // Bytes after the positions are ignored.
    w.u64(1);
    check(decodeStatus(w.data, &mallocOrDie, back));
    w.release();

    // A completed one with an empty output is not one without.
    auto done = WorkflowStatus(WorkflowState.completed);
    done.hasOutput = true;
    Writer dw;
    encodeStatus(dw, done);
    check(decodeStatus(dw.data, &mallocOrDie, back) && back.hasOutput && back.output.length == 0
        && back.waitingFor.length == 0 && isFinished(back.state));
    dw.release();

    // An unknown state is malformed.
    Writer bad;
    bad.bytes("sleeping").u64(0).bytes("").u64(0).bytes("").bytes("").u64(0);
    check(!decodeStatus(bad.data, &mallocOrDie, back));
    bad.release();
}

/// The host's mark on an answer whose request may have run, in any case.
void testUnknownOutcome() {
    check(marksUnknown("x-wasmkeep-outcome", "unknown"));
    check(marksUnknown("X-WasmKeep-Outcome", "unknown"));
    check(!marksUnknown("x-wasmkeep-outcome", "known"));
    check(!marksUnknown("x-wasmkeep-outcomes", "unknown"));
}

extern (C) int main() {
    testUnknownOutcome();
    framing();
    shardHash();
    expectations();
    entriesAndKeys();
    merge();
    cache();
    queueFrames();
    malformed();
    utf8();
    workflowStatus();
    printf("wire_test: %d checks, %d failed\n", checks, failures);
    return failures ? 1 : 0;
}
