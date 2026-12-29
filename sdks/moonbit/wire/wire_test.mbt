// The framing, codecs, shard hash and read cache of the MoonBit SDK's
// clients, with the golden bytes and shard choices the other SDKs' tests
// check (computed from the Rust code). Run by ../test/run.sh.

///|
fn bytes_of(s : String) -> Bytes {
  @utf8.encode(s)
}

///|
fn unhex(s : String) -> Bytes {
  let out = []
  let digit = fn(c : Char) -> Int {
    if c >= 'a' { c.to_int() - 'a'.to_int() + 10 } else { c.to_int() - '0'.to_int() }
  }
  let chars = s.to_array()
  for i = 0; i < chars.length(); i = i + 2 {
    out.push((digit(chars[i]) * 16 + digit(chars[i + 1])).to_byte())
  }
  Bytes::from_array(out[:])
}

///|
test "framing" {
  let w = @wire.Writer::new().u64(7).bytes(b"abc").bytes(b"").u64(0xffff_ffff_ffff_ffff)
  let data = w.finish()
  let r = @wire.Reader::new(data)
  assert_eq(r.u64(), Some(7))
  assert_eq(r.bytes(), Some(b"abc"))
  assert_eq(r.bytes(), Some(b""))
  assert_eq(r.u64(), Some(0xffff_ffff_ffff_ffff))
  assert_true(r.is_empty())
  assert_eq(r.u64(), None)
  // A length that runs past the end is refused, not truncated.
  let cut = @wire.Reader::new(data[8:12].to_owned())
  assert_eq(cut.bytes(), None)
  // Big-endian, as Rust writes them.
  let be = @wire.Writer::new().u64(7).bytes(b"abc").u64(0x0102030405060708).finish()
  assert_eq(@wire.hex(be), "0000000000000007" + "00000003616263" + "0102030405060708")
  assert_eq(@wire.hex(b"\x00\xff\x41"), "00ff41")
  assert_eq(@wire.hex(b""), "")
}

///|
test "shard hash" {
  let max : UInt = 0xffff_ffff
  assert_eq(@wire.shard_for(b"", max), (0xcbf29ce484222325UL % max.to_uint64()).to_uint())
  assert_eq(@wire.shard_for(b"a", 1 << 16), (0xaf63dc4c8601ec8cUL % (1UL << 16)).to_uint())
  assert_eq(@wire.shard_for(b"anything", 1), 0)
  assert_eq(@wire.shard_for(b"anything", 0), 0) // zero shards means one
  // Computed with the Rust shard_for: key, n=4, n=8, n=1000, n=u32::MAX.
  let vectors : Array[(Bytes, UInt, UInt, UInt, UInt)] = [
    (b"", 1, 5, 37, 1343537162),
    (b"a", 0, 4, 996, 895863001),
    (b"user:42", 2, 2, 410, 1223114855),
    (b"user:0", 0, 0, 736, 1829090531),
    (b"user:1", 3, 3, 947, 1829091222),
    (b"user:2", 2, 6, 158, 1829091913),
    (b"job:1", 1, 1, 481, 310798266),
    (b"greeting", 2, 6, 198, 2089897798),
    (bytes_of("clé é"), 2, 6, 550, 819157025),
    (b"\x00\xff\x80", 0, 0, 392, 1085081017),
  ]
  for v in vectors {
    assert_eq(@wire.shard_for(v.0, 4), v.1)
    assert_eq(@wire.shard_for(v.0, 8), v.2)
    assert_eq(@wire.shard_for(v.0, 1000), v.3)
    assert_eq(@wire.shard_for(v.0, max), v.4)
  }
  // Spread: 1,000 keys over 8 shards, the exact counts Rust gets.
  let seen = Array::make(8, 0)
  for i in 0..<1000 {
    let s = @wire.shard_for(bytes_of("user:\{i}"), 8).reinterpret_as_int()
    seen[s] = seen[s] + 1
  }
  assert_eq(seen, [126, 125, 125, 126, 124, 125, 125, 124])
}

///|
test "expectations" {
  assert_true(@wire.Expect::Any.allows(None))
  assert_true(@wire.Expect::Any.allows(Some(3)))
  assert_true(@wire.Expect::Absent.allows(None))
  assert_false(@wire.Expect::Absent.allows(Some(3)))
  assert_true(@wire.Expect::Version(3).allows(Some(3)))
  assert_false(@wire.Expect::Version(3).allows(Some(4)))
  assert_false(@wire.Expect::Version(3).allows(None))
  for e in [@wire.Expect::Any, Absent, Version(0), Version(0xffff_ffff_ffff_ffff)] {
    assert_eq(@wire.Expect::decode(e.encode()), Some(e))
  }
  assert_eq(@wire.Expect::Version(42).encode(), "42")
  assert_eq(@wire.Expect::Version(0xffff_ffff_ffff_ffff).encode(), "18446744073709551615")
  assert_eq(@wire.Expect::decode("nope"), None)
  assert_eq(@wire.Expect::decode("-1"), None)
  assert_eq(@wire.Expect::decode("18446744073709551616"), None)
  assert_eq(@wire.Expect::decode("+7"), Some(Version(7)))
}

///|
test "entries and keys" {
  let e : @wire.KvEntry = { value: b"v", version: 9, expires_at: 1234 }
  let data = @wire.encode_entry(e)
  assert_eq(@wire.hex(data), "0000000000000009" + "00000000000004d2" + "0000000176")
  assert_eq(@wire.decode_entry(data), Some(e))
  // Trailing bytes are refused.
  let longer = @wire.Writer::new().u64(9).u64(1234).bytes(b"v").u64(0).finish()
  assert_eq(@wire.decode_entry(longer), None)

  let keys = [b"a", b"", b"\x00\xff"]
  assert_eq(@wire.decode_keys(@wire.encode_keys(keys)), Some(keys))
  assert_eq(@wire.decode_keys(b"\x00\x00\x00\x00\x00\x00\x00\x01"), None)
  // A count far past the buffer fails without allocating it.
  assert_eq(@wire.decode_keys(b"\xff\xff\xff\xff\xff\xff\xff\xff"), None)
}

///|
test "merge" {
  assert_eq(@wire.merge_keys([b"a", b"d", b"b", b"c", b"e"], 4), [b"a", b"b", b"c", b"d"])
  // Byte order: "é" (c3 a9) sorts after "z" (7a), a prefix before its
  // extensions.
  assert_eq(@wire.merge_keys([bytes_of("é"), b"z", b"za", b""], 10), [b"", b"z", b"za", bytes_of("é")])
}

///|
test "read cache" {
  let c = @wire.ReadCache::new(2, 1 << 20)
  let e1 : @wire.KvEntry = { value: b"", version: 1, expires_at: 0 }
  c.insert(b"k", 100, Some(e1))
  assert_eq(c.get(b"k", 150, 100), Some(Some(e1)))
  assert_eq(c.get(b"k", 200, 100), None) // too old
  c.insert(b"gone", 100, None)
  assert_eq(c.get(b"gone", 120, 100), Some(None)) // absence is cached
  assert_eq(c.get(b"other", 120, 100), None) // a miss is not an absence
  // An entry that expired while cached reads as absent.
  let e2 : @wire.KvEntry = { value: b"x", version: 2, expires_at: 130 }
  c.insert(b"k", 100, Some(e2))
  assert_eq(c.get(b"k", 129, 100), Some(Some(e2)))
  assert_eq(c.get(b"k", 130, 100), Some(None))
  // Full: expired entries are dropped first, then everything.
  let e3 : @wire.KvEntry = { value: b"", version: 3, expires_at: 0 }
  c.insert(b"third", 140, Some(e3))
  assert_true(c.size() <= 2)
  assert_eq(c.get(b"third", 141, 100), Some(Some(e3)))
  c.remove(b"third")
  assert_eq(c.get(b"third", 141, 100), None)
  // A clock that went back counts as no age (Rust: saturating_sub).
  c.insert(b"k", 500, Some(e1))
  assert_eq(c.get(b"k", 400, 100), Some(Some(e1)))
}

///|
test "read cache bytes" {
  let zeros = fn(n : Int) { Bytes::make(n, b'\x00') }
  let entry = fn(n : Int, expires_at : UInt64) -> @wire.KvEntry { { value: zeros(n), version: 1, expires_at } }
  // 100 bytes: each entry counts its key (1 byte) and its value.
  let c = @wire.ReadCache::new(100, 100)
  c.insert(b"a", 0, Some(entry(39, 0)))
  c.insert(b"b", 0, Some(entry(39, 50)))
  assert_eq(c.used(), 80)
  // Replacing an entry counts only the new one.
  c.insert(b"a", 0, Some(entry(19, 0)))
  assert_eq(c.used(), 60)
  // Over the budget: the expired entry goes first.
  c.insert(b"c", 60, Some(entry(49, 0)))
  assert_eq(c.used(), 70)
  assert_true(c.get(b"a", 60, 100) is Some(Some(_))) // a live entry stays
  assert_eq(c.get(b"b", 60, 100), None)
  // Still over once the expired ones are gone: everything goes.
  c.insert(b"d", 60, Some(entry(39, 0)))
  assert_eq((c.used(), c.size()), (40, 1))
  // A value larger than the budget is not cached, and the key's older
  // entry is dropped rather than served.
  c.insert(b"d", 60, Some(entry(100, 0)))
  assert_eq(c.get(b"d", 61, 100), None)
  assert_eq((c.used(), c.size()), (0, 0))
  // Removing gives the bytes back; an absence counts its key.
  c.insert(b"gone", 60, None)
  assert_eq(c.used(), 4)
  c.remove(b"gone")
  assert_eq(c.used(), 0)
  assert_eq((@wire.read_cache_entries, @wire.read_cache_bytes), (4096, 4 * 1024 * 1024))
}

///|
test "queue frames" {
  let messages : Array[@wire.QueueMessage] = [
    { id: 1, attempt: 2, enqueued_at: 3, body: b"x" },
    { id: 0xffff_ffff_ffff_ffff, attempt: 0xffff_ffff, enqueued_at: 0, body: b"" },
  ]
  assert_eq(@wire.decode_messages(@wire.encode_messages(messages)), Some(messages))
  let items : Array[@wire.Settlement] = [
    { id: 1, attempt: 1, outcome: Ack },
    { id: 2, attempt: 3, outcome: Retry },
    { id: 3, attempt: 1, outcome: RetryAfter(50) },
  ]
  assert_eq(@wire.decode_settlements(@wire.encode_settlements(items)), Some(items))
  assert_eq(@wire.decode_counts(@wire.encode_counts([4, 5])), Some([4, 5]))
  assert_eq(@wire.decode_bodies(@wire.encode_bodies([b"a", b""])), Some([b"a", b""]))
  let dead : Array[@wire.DeadLetter] = [{ message: messages[0], failed_at: 9, reason: "attempts exhausted", body_omitted: false }]
  assert_eq(@wire.decode_dead(@wire.encode_dead(dead)), Some(dead))
  // The settlement bytes, as Rust writes them.
  let head = "0000000000000001" + "0000000000000005" + "0000000000000002"
  let cases : Array[(@wire.Outcome, String)] = [
    (Ack, "0000000000000000" + "0000000000000000"),
    (Retry, "0000000000000001" + "ffffffffffffffff"),
    (RetryAfter(50), "0000000000000001" + "0000000000000032"),
  ]
  for c in cases {
    let one : Array[@wire.Settlement] = [{ id: 5, attempt: 2, outcome: c.0 }]
    assert_eq(@wire.hex(@wire.encode_settlements(one)), head + c.1)
  }
}

///|
test "malformed" {
  assert_eq(@wire.decode_messages(b""), None)
  // A count promising more than the buffer holds; trailing bytes.
  assert_eq(@wire.decode_counts(@wire.Writer::new().u64(2).u64(7).finish()), None)
  assert_eq(@wire.decode_counts(@wire.Writer::new().u64(1).u64(7).u64(0).finish()), None)
  // An unknown outcome kind.
  assert_eq(@wire.decode_settlements(@wire.Writer::new().u64(1).u64(1).u64(1).u64(9).u64(0).finish()), None)
  // An attempt past u32::MAX (Rust: u32::try_from fails).
  let attempt = @wire.Writer::new().u64(1).u64(1).u64(0x1_0000_0000).u64(0).bytes(b"x").finish()
  assert_eq(@wire.decode_messages(attempt), None)
  // A dead letter's reason must be UTF-8 (Rust: String::from_utf8).
  let reason = @wire.Writer::new().u64(1).u64(1).u64(1).u64(0).bytes(b"x").u64(9).bytes(b"\xff").finish()
  assert_eq(@wire.decode_dead(reason), None)
  // A huge message count fails at the end of the buffer.
  assert_eq(@wire.decode_messages(b"\xff\xff\xff\xff\xff\xff\xff\xff"), None)
}

///|
test "unknown outcome" {
  assert_eq(@wire.outcome_unknown([("a", "b"), ("X-WasmKeep-Outcome", "unknown")]), true)
  assert_eq(@wire.outcome_unknown([("x-wasmkeep-outcome", "known")]), false)
  assert_eq(@wire.outcome_unknown([]), false)
}

///|
test "utf8" {
  assert_true(@wire.utf8_valid(b""))
  assert_true(@wire.utf8_valid(bytes_of("clé € 😀")))
  assert_false(@wire.utf8_valid(b"\xc3")) // truncated
  assert_false(@wire.utf8_valid(b"\xc0\xaf")) // overlong
  assert_false(@wire.utf8_valid(b"\xed\xa0\x80")) // a surrogate
  assert_false(@wire.utf8_valid(b"\xf4\x90\x80\x80")) // past U+10FFFF
  assert_false(@wire.utf8_valid(b"\x80"))
  assert_eq(@wire.lossy(b" \n no such key\r\n"), "no such key")
}

///|
test "workflow status" {
  // From the Rust encode_status: waiting, wake_at 42, waiting for
  // "approved" and "paid", no output, no error, 3 positions.
  let golden = "0000000777616974696e67" +
    "000000000000002a" +
    "0000000d617070726f7665640a70616964" +
    "0000000000000000" +
    "00000000" +
    "00000000" +
    "0000000000000003"
  let s : @wire.WorkflowStatus = {
    state: Waiting,
    wake_at: Some(42),
    waiting_for: ["approved", "paid"],
    output: None,
    error: None,
    positions: 3,
  }
  assert_eq(@wire.hex(@wire.encode_status(s)), golden)
  assert_eq(@wire.decode_status(unhex(golden)), Some(s))
  // Bytes after the positions are ignored.
  assert_eq(@wire.decode_status(unhex(golden + "0000000000000001")), Some(s))
  // A completed one with an empty output is not one without.
  let done : @wire.WorkflowStatus = { ..s, state: Completed, wake_at: None, waiting_for: [], output: Some(b"") }
  assert_eq(@wire.decode_status(@wire.encode_status(done)), Some(done))
  assert_true(done.state.is_finished())
  // An unknown state is malformed.
  let bad = @wire.Writer::new().bytes(b"sleeping").u64(0).bytes(b"").u64(0).bytes(b"").bytes(b"").u64(0).finish()
  assert_eq(@wire.decode_status(bad), None)
}
