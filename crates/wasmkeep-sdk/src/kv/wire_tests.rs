//! The bytes between the store and its callers, as every release writes them
//! (`conformance/patterns/helpers-0.25.0.txt`).
use super::*;
use crate::wire::{hex, unhex};
#[test]
fn the_store_writes_and_reads_the_bytes_of_every_release() {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/patterns/helpers-0.25.0.txt"
    ))
    .unwrap();
    let mut n = 0;
    for l in text.lines().filter(|l| l.contains("|kv.")) {
        let v: Vec<&str> = l.split('|').collect();
        if v[0] == "request" {
            for h in v[3].split(',').filter(|h| h.starts_with(EXPECT)) {
                let e = h.split_once('=').unwrap().1;
                assert_eq!(Expect::decode(e).unwrap().encode(), e);
            }
            assert!(v[2].split_once(' ').unwrap().1.starts_with(PREFIX));
        } else if v[2] == "200" {
            let b = unhex(v[3]).unwrap();
            match v[1] {
                "kv.get" => {
                    let e = decode_entry(&b).unwrap();
                    assert_eq!(encode_entry(&e), b);
                    let until = e
                        .expires_at
                        .map(|t| format!(" until {t}"))
                        .unwrap_or_default();
                    assert_eq!(format!("{} v{}{until}", hex(&e.value), e.version), v[4]);
                }
                "kv.list" => {
                    let k = decode_keys(&b).unwrap();
                    assert_eq!(encode_keys(&k), b);
                    assert_eq!(
                        k.iter()
                            .map(|k| String::from_utf8(k.clone()).unwrap())
                            .collect::<Vec<_>>()
                            .join(" "),
                        v[4]
                    );
                }
                _ => assert_eq!(b.len(), 8),
            }
        }
        n += 1;
    }
    assert!(n > 10, "{n}");
}
