use super::*;

#[test]
fn shard_hash_is_fnv1a_and_stable() {
    // Known FNV-1a 64 values: "" and "a".
    assert_eq!(
        shard_for(b"", u32::MAX),
        (0xcbf2_9ce4_8422_2325_u64 % u64::from(u32::MAX)) as u32
    );
    assert_eq!(
        shard_for(b"a", 1 << 16),
        (0xaf63_dc4c_8601_ec8c_u64 % (1 << 16)) as u32
    );
    assert_eq!(shard_for(b"anything", 1), 0);
    assert_eq!(shard_for(b"anything", 0), 0, "zero shards means one");
    // Spread: 1,000 keys over 8 shards touch every shard.
    let mut seen = [0_u32; 8];
    for i in 0..1000 {
        seen[shard_for(format!("user:{i}").as_bytes(), 8) as usize] += 1;
    }
    assert!(seen.iter().all(|n| *n > 60), "{seen:?}");
}

#[test]
fn expectations() {
    assert!(Expect::Any.allows(None));
    assert!(Expect::Any.allows(Some(3)));
    assert!(Expect::Absent.allows(None));
    assert!(!Expect::Absent.allows(Some(3)));
    assert!(Expect::Version(3).allows(Some(3)));
    assert!(!Expect::Version(3).allows(Some(4)));
    assert!(!Expect::Version(3).allows(None));
    for e in [
        Expect::Any,
        Expect::Absent,
        Expect::Version(0),
        Expect::Version(u64::MAX),
    ] {
        assert_eq!(Expect::decode(&e.encode()), Some(e));
    }
    assert_eq!(Expect::decode("nope"), None);
}

#[test]
fn entries_and_key_lists_round_trip() {
    let e = Entry {
        value: b"v".to_vec(),
        version: 9,
        expires_at: Some(1234),
    };
    assert_eq!(decode_entry(&encode_entry(&e)), Some(e.clone()));
    let forever = Entry {
        expires_at: None,
        ..e
    };
    assert_eq!(decode_entry(&encode_entry(&forever)), Some(forever));
    let keys = vec![b"a".to_vec(), Vec::new(), vec![0, 255]];
    assert_eq!(decode_keys(&encode_keys(&keys)), Some(keys));
    assert_eq!(decode_keys(&[0, 0, 0, 0, 0, 0, 0, 1]), None);
}

#[test]
fn listings_round_trip_and_refuse_bad_ranges() {
    let ranges = vec![(0, Some(1 << 63)), (1 << 63, None)];
    let keys = vec![b"a".to_vec(), b"b".to_vec()];
    assert_eq!(
        decode_listing(&encode_listing(&ranges, &keys)),
        Some((ranges, keys))
    );
    assert_eq!(
        decode_listing(&encode_listing(&[], &[])),
        Some((vec![], vec![]))
    );
    let mut w = Writer::default();
    w.u64(1).u64(5).u64(1).u64(5).bytes(&encode_keys(&[]));
    assert_eq!(decode_listing(&w.finish()), None, "an empty range");
}

#[test]
fn range_filters_number_their_parameters() {
    let (sql, params) = shard::in_ranges(&[], 3);
    assert_eq!(sql, "0");
    assert!(params.is_empty());
    let (sql, params) = shard::in_ranges(&[(0, Some(10)), (20, None)], 6);
    assert_eq!(sql, "((point >= ?6 AND point < ?7) OR (point >= ?8))");
    assert_eq!(params.len(), 3);
    assert_eq!(params[2], Value::from(20u64.to_be_bytes().to_vec()));
}

#[test]
fn a_map_client_starts_on_the_directory_route() {
    let c = Client::on_map("kv", "users");
    assert_eq!(c.route, Route::Directory);
    let map = Map {
        version: 1,
        entries: vec![directory::Entry {
            lo: 0,
            hi: None,
            target: "kv/users.0".into(),
            version: 1,
            meta: vec![],
        }],
    };
    let c = c.route(Route::Snapshot(map.clone())).retry_for(5);
    assert_eq!(*c.snapshot.borrow(), Some(map));
    assert_eq!(c.retry_for_ms, 5);
    assert_eq!(from_shard(crate::shard::Error::Closed), Error::Closed);
}

#[test]
fn pages_from_shards_merge_in_order() {
    let pages = vec![
        vec![b"a".to_vec(), b"d".to_vec()],
        vec![b"b".to_vec(), b"c".to_vec(), b"e".to_vec()],
        vec![],
    ];
    assert_eq!(
        merge_pages(pages, 4),
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
    );
}

#[test]
fn read_cache_ages_expires_and_stays_bounded() {
    let mut c = ReadCache::new(2, 1 << 20);
    let e = |v: u64, exp: Option<u64>| Entry {
        value: vec![],
        version: v,
        expires_at: exp,
    };
    c.insert(b"k".to_vec(), 100, Some(e(1, None)));
    assert_eq!(c.get(b"k", 150, 100), Some(Some(e(1, None))));
    assert_eq!(c.get(b"k", 200, 100), None, "too old");
    c.insert(b"gone".to_vec(), 100, None);
    assert_eq!(c.get(b"gone", 120, 100), Some(None), "absence is cached");
    assert_eq!(c.get(b"other", 120, 100), None, "a miss is not an absence");

    // An entry that expired while cached reads as absent.
    c.insert(b"k".to_vec(), 100, Some(e(2, Some(130))));
    assert_eq!(c.get(b"k", 129, 100), Some(Some(e(2, Some(130)))));
    assert_eq!(c.get(b"k", 130, 100), Some(None));

    // Full: expired entries are dropped first, then everything.
    c.insert(b"third".to_vec(), 140, Some(e(3, None)));
    assert!(c.entries.len() <= 2);
    assert_eq!(c.get(b"third", 141, 100), Some(Some(e(3, None))));
    c.remove(b"third");
    assert_eq!(c.get(b"third", 141, 100), None);
}

#[test]
fn read_cache_is_bounded_by_bytes() {
    let e = |len: usize, exp: Option<u64>| Entry {
        value: vec![7; len],
        version: 1,
        expires_at: exp,
    };
    // 100 bytes: each entry counts its key (1 byte) and its value.
    let mut c = ReadCache::new(100, 100);
    c.insert(b"a".to_vec(), 0, Some(e(39, None)));
    c.insert(b"b".to_vec(), 0, Some(e(39, Some(50))));
    assert_eq!(c.bytes, 80);
    // Replacing an entry counts only the new one.
    c.insert(b"a".to_vec(), 0, Some(e(19, None)));
    assert_eq!(c.bytes, 60);
    // Over the budget: the expired entry goes first.
    c.insert(b"c".to_vec(), 60, Some(e(49, None)));
    assert_eq!(c.bytes, 70);
    assert!(c.get(b"a", 60, 100).is_some(), "a live entry stays");
    assert!(c.get(b"b", 60, 100).is_none());
    // Still over once the expired ones are gone: everything goes.
    c.insert(b"d".to_vec(), 60, Some(e(39, None)));
    assert_eq!(c.entries.len(), 1);
    assert_eq!(c.bytes, 40);
    // A value larger than the budget is not cached, and the key's older
    // entry is dropped rather than served.
    c.insert(b"d".to_vec(), 60, Some(e(100, None)));
    assert_eq!(c.get(b"d", 61, 100), None);
    assert_eq!(c.bytes, 0);
    // Removing gives the bytes back; an absence counts its key.
    c.insert(b"gone".to_vec(), 60, None);
    assert_eq!(c.bytes, 4);
    c.remove(b"gone");
    assert_eq!(c.bytes, 0);
}

/// A shard stand-in: answers from a queue, at a fixed time.
struct FakeIo(std::collections::VecDeque<Result<crate::actors::Response, String>>);

impl FakeIo {
    fn reply(&mut self, status: u16, body: Vec<u8>) -> &mut Self {
        self.0.push_back(Ok(crate::actors::Response {
            status,
            headers: Vec::new(),
            body,
        }));
        self
    }
    fn entry(&mut self, value: &[u8], version: u64) -> &mut Self {
        self.reply(
            200,
            encode_entry(&Entry {
                value: value.to_vec(),
                version,
                expires_at: None,
            }),
        )
    }
    fn version(&mut self, v: u64) -> &mut Self {
        let mut w = Writer::default();
        w.u64(v);
        self.reply(200, w.finish())
    }
}

impl ClientIo for FakeIo {
    fn call(
        &mut self,
        _: &str,
        _: &str,
        _: String,
        _: Vec<(String, String)>,
        _: Vec<u8>,
    ) -> Result<crate::actors::Response, String> {
        test_store::NOW.set(test_store::NOW.get() + DELAY.get());
        self.0.pop_front().expect("an unexpected call")
    }
    fn now_ms(&mut self) -> u64 {
        test_store::NOW.get()
    }
}

impl Client {
    /// What a put says of this answer (`client_error_tests`).
    pub(crate) fn put_answered(
        &self,
        r: Result<crate::actors::Response, String>,
    ) -> Result<u64, Error> {
        let mut io = FakeIo([r].into());
        self.put_on(&mut io, b"k", b"v", PutOptions::default())
    }
}

#[test]
fn every_write_drops_the_shared_cached_entry() {
    let mut io = FakeIo(Default::default());
    let cached = Client::new("invalidate-test", 1).with_read_cache(60_000);
    let plain = Client::new("invalidate-test", 1);
    let value = |io: &mut FakeIo| cached.get_on(io, b"k").unwrap().unwrap().value;

    io.entry(b"one", 1);
    assert_eq!(value(&mut io), b"one");
    assert_eq!(value(&mut io), b"one", "served from the cache");

    // A client without a cache writes: the shared entry is dropped.
    io.version(2);
    assert_eq!(
        plain.put_on(&mut io, b"k", b"two", PutOptions::default()),
        Ok(2)
    );
    io.entry(b"two", 2);
    assert_eq!(value(&mut io), b"two");
    io.version(1);
    assert_eq!(plain.delete_on(&mut io, b"k", Expect::Any), Ok(true));
    io.entry(b"three", 3);
    assert_eq!(value(&mut io), b"three");

    // A malformed acknowledgement, a refusal and a failed call drop it too.
    io.reply(200, Vec::new());
    assert!(
        cached
            .put_on(&mut io, b"k", b"x", PutOptions::default())
            .is_err()
    );
    io.entry(b"four", 4);
    assert_eq!(value(&mut io), b"four");
    io.reply(200, Vec::new());
    assert!(plain.delete_on(&mut io, b"k", Expect::Any).is_err());
    io.entry(b"five", 5);
    assert_eq!(value(&mut io), b"five");
    io.reply(500, b"boom".to_vec());
    assert!(
        plain
            .put_on(&mut io, b"k", b"x", PutOptions::default())
            .is_err()
    );
    io.entry(b"six", 6);
    assert_eq!(value(&mut io), b"six");
    io.0.push_back(Err("timed out".into()));
    assert!(
        plain
            .put_on(&mut io, b"k", b"x", PutOptions::default())
            .is_err()
    );
    io.entry(b"seven", 7);
    assert_eq!(value(&mut io), b"seven");

    // This client's own writes still go through the cache.
    io.version(8);
    assert_eq!(
        cached.put_on(&mut io, b"k", b"mine", PutOptions::default()),
        Ok(8)
    );
    assert_eq!(value(&mut io), b"mine");
    assert!(io.0.is_empty());
}

#[test]
fn a_present_ttl_must_be_a_u64() {
    let h = |v: &str| vec![(TTL.to_owned(), v.to_owned())];
    assert_eq!(ttl_header(&[]), Ok(None));
    assert_eq!(ttl_header(&h("60000")), Ok(Some(60_000)));
    assert_eq!(ttl_header(&h("0")), Ok(Some(0)));
    assert_eq!(ttl_header(&h("18446744073709551615")), Ok(Some(u64::MAX)));
    for bad in ["18446744073709551616", "abc", "", "-1", "1.5", " 5"] {
        assert_eq!(ttl_header(&h(bad)).map_err(|e| e.0), Err(400), "{bad:?}");
    }
    // A far expiry is still an expiry once stored.
    assert_eq!(stored_expiry(None), None);
    assert_eq!(stored_expiry(Some(5)), Some(5));
    assert_eq!(stored_expiry(Some(u64::MAX)), Some(i64::MAX));
}

fn fixed_shard() {
    for table in shard::PATTERN.tables {
        test_store::exec(table.ddl, &[]).unwrap();
    }
    test_store::exec("INSERT INTO wasmkeep_kv_meta VALUES (1, 7)", &[]).unwrap();
}

fn legacy_value() {
    fixed_shard();
    let mut value = vec![42u8; MAX_BODY - 128];
    *value.last_mut().unwrap() = 13;
    test_store::exec(
        "INSERT INTO wasmkeep_kv VALUES (?1, ?2, 7, 2000)",
        &params![b"k".as_slice(), value],
    )
    .unwrap();
}

#[test]
fn fixed_shard_reserves_result_and_reply_space() {
    fixed_shard();
    let mut value = vec![0; MAX_BODY - 64 * 1024 + 1];
    assert!(matches!(
        shard::put(b"k", &value, PutOptions::default()),
        Err(Error::Refused(413, _))
    ));
    value.pop();
    let key = vec![1; MAX_KEY_LEN];
    assert_eq!(shard::put(&key, &value, PutOptions::default()), Ok(8));
    assert_eq!(shard::get(&key).unwrap().unwrap().value, value);
}

#[test]
fn legacy_value_reads_in_full_with_its_version_and_expiry() {
    legacy_value();
    let e = shard::get(b"k").unwrap().unwrap();
    assert_eq!(
        (e.version, e.expires_at, e.value.len()),
        (7, Some(2000), MAX_BODY - 128)
    );
    assert_eq!(e.value.last(), Some(&13));
    assert!(e.value[..e.value.len() - 1].iter().all(|b| *b == 42));
    assert!(encode_entry(&e).len() <= MAX_BODY);
    test_store::NOW.set(2000);
    assert_eq!(shard::get(b"k"), Ok(None));
}

#[test]
fn legacy_value_can_be_replaced_and_deleted_without_loading_it() {
    legacy_value();
    assert_eq!(
        shard::delete(b"k", Expect::Version(6), true),
        Err(Error::Conflict)
    );
    assert_eq!(
        shard::put(
            b"k",
            b"v",
            PutOptions {
                expect: Expect::Version(7),
                ..Default::default()
            }
        ),
        Ok(8)
    );
    test_store::exec(
        "UPDATE wasmkeep_kv SET value=zeroblob(?1)",
        &params![(MAX_BODY - 128) as i64],
    )
    .unwrap();
    assert_eq!(shard::delete(b"k", Expect::Version(8), true), Ok(true));
}

#[test]
fn empty_values_are_still_present() {
    fixed_shard();
    shard::put(b"k", b"", PutOptions::default()).unwrap();
    assert_eq!(shard::get(b"k").unwrap().unwrap().value, b"");
}

#[test]
fn ttl_write_waits_for_the_shards_expiry() {
    let mut io = FakeIo(Default::default());
    let client = Client::new("ttl", 1).with_read_cache(60_000);
    io.entry(b"old", 1);
    client.get_on(&mut io, b"k").unwrap();
    io.version(2);
    client
        .put_on(
            &mut io,
            b"k",
            b"new",
            PutOptions {
                ttl_ms: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    test_store::NOW.set(1150);
    let live = Entry {
        value: b"new".to_vec(),
        version: 2,
        expires_at: Some(1250),
    };
    io.reply(200, encode_entry(&live));
    assert_eq!(client.get_on(&mut io, b"k"), Ok(Some(live)));
    assert!(io.0.is_empty());
    test_store::NOW.set(1250);
    assert_eq!(client.get_on(&mut io, b"k"), Ok(None));
}

thread_local! {
    static DELAY: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[test]
fn delayed_replies_spend_the_cache_age() {
    let client = Client::new("slow", 1).with_read_cache(50);
    let mut io = FakeIo(Default::default());
    for key in ["get", "absent", "put", "delete"] {
        test_store::NOW.set(0);
        DELAY.set(200);
        let k = key.as_bytes();
        match key {
            "get" => assert_eq!(
                client.get_on(io.entry(b"A", 1), k).unwrap().unwrap().value,
                b"A"
            ),
            "absent" => assert_eq!(client.get_on(io.reply(404, vec![]), k), Ok(None)),
            "put" => assert_eq!(
                client.put_on(io.version(1), k, b"A", PutOptions::default()),
                Ok(1)
            ),
            _ => assert_eq!(client.delete_on(io.version(1), k, Expect::Any), Ok(true)),
        }
        test_store::NOW.set(201);
        DELAY.set(0);
        let got = client.get_on(io.entry(b"B", 2), k).unwrap();
        assert_eq!(got.unwrap().value, b"B", "{key}");
        assert_eq!(client.get_on(&mut io, k).unwrap().unwrap().value, b"B");
    }
}

#[test]
fn legacy_kv_never_returns_a_partial_or_replaced_value() {
    let size = MAX_BODY - 16;
    let descriptor = Entry {
        value: (size as u64).to_be_bytes().to_vec(),
        version: 7,
        expires_at: Some(2000),
    };
    let client = Client::new("legacy", 1).with_read_cache(50);
    let mut io = FakeIo(Default::default());
    for (status, body) in [
        (206, vec![1]),
        (409, vec![]),
        (404, vec![]),
        (200, encode_entry(&descriptor)),
    ] {
        io.reply(206, encode_entry(&descriptor)).reply(status, body);
        assert!(client.get_on(&mut io, b"k").is_err());
        assert!(io.0.is_empty());
    }
    fixed_shard();
    test_store::exec(
        "INSERT INTO wasmkeep_kv VALUES (?1, zeroblob(?2), 7, 2000)",
        &params![b"k".as_slice(), size as i64],
    )
    .unwrap();
    assert_eq!(
        shard::get_reply(b"k", Expect::Any),
        Ok((206, encode_entry(&descriptor)))
    );
    shard::put(b"k", b"new", PutOptions::default()).unwrap();
    assert_eq!(
        shard::get_reply(b"k", Expect::Version(7)),
        Err(Error::Conflict)
    );
}
