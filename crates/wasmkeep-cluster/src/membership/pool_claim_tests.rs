use super::*;

/// ADR 0055, sections 2 and 10: the claims ride line 11 among the
/// capability words, read back by binding; a reader that does not
/// know them (0.15's) reads the rest of the line as before, and a
/// node with no total writes none.
#[test]
fn claims_ride_line_11_and_an_older_reader_skips_them() {
    let m = Membership::new(Dir, Fixed(1_000), "a", "http://a", 10_000, 1_000).unwrap();
    // Whatever version these tests run as.
    let m = m.with_version("0.27.3");
    let bare = m.lease_payload();
    assert!(!String::from_utf8_lossy(&bare).contains("pool:"));
    let n = m.set_pool_claims(std::collections::BTreeMap::from([
        ("main".to_owned(), 4),
        ("cache".to_owned(), 0),
    ]));
    assert_eq!(
        m.set_pool_claims(m.pool_claims()),
        n,
        "unchanged: same number"
    );
    let (payload, number) = m.lease_payload_numbered();
    assert_eq!(number, n);
    let text = String::from_utf8(payload.clone()).unwrap();
    let line = text.lines().nth(8).unwrap();
    assert!(
        line.ends_with("multi-app pool:cache=0 pool:main=4"),
        "{line}"
    );
    let body = NodeLeaseObject {
        state: NodeState::Live,
        instance: Some("i".into()),
        written_at_ms: 1_000,
    }
    .encode_with(&payload);
    let info = NodeInfo::decode(&body).unwrap();
    assert_eq!(info.pool_claims.get("main"), Some(&4));
    assert_eq!(info.pool_claims.get("cache"), Some(&0));
    // Every other capability reads as it did without the claims.
    let without = NodeInfo::decode(
        &NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i".into()),
            written_at_ms: 1_000,
        }
        .encode_with(&bare),
    )
    .unwrap();
    assert_eq!(
        info.capabilities().collect::<Vec<_>>(),
        without.capabilities().collect::<Vec<_>>()
    );
}

struct Dir;
impl Directory for Dir {
    #[cfg(test)]
    async fn put(&self, _: &str, _: Vec<u8>) -> Result<(), BucketError> {
        Ok(())
    }
    async fn list(&self, _: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Ok(Vec::new())
    }
    async fn read(&self, _: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Ok(Vec::new())
    }
}

struct Fixed(u64);
impl Clock for Fixed {
    fn now_ms(&self) -> u64 {
        self.0
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms()
    }
}
