//! A workflow's status, as every release writes it (`conformance/patterns/helpers-0.25.0.txt`).
use super::*;
use crate::wire::{hex, unhex};
#[test]
fn a_status_is_the_bytes_of_every_release() {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/patterns/helpers-0.25.0.txt"
    ))
    .unwrap();
    let mut n = 0;
    for l in text.lines().filter(|l| {
        l.starts_with("answer|workflow.") && l.contains("|200|") && !l.contains(".event|")
    }) {
        let v: Vec<&str> = l.split('|').collect();
        let b = unhex(v[3]).unwrap();
        let s = decode_status(&b).unwrap();
        assert_eq!(encode_status(&s), b, "{l}");
        let mut t = format!("{} {}", s.state.as_str(), s.positions);
        if let Some(w) = s.wake_at {
            t += &format!(" until {w}");
        }
        if !s.waiting_for.is_empty() {
            t += &format!(" for {}", s.waiting_for.join(","));
        }
        if let Some(o) = &s.output {
            t += &format!(" output {}", hex(o));
        }
        if let Some(e) = &s.error {
            t += &format!(" error {e}");
        }
        assert_eq!(t, v[4]);
        let mut more = b.clone();
        more.push(0);
        // Every SDK ignores what a later one says after the positions.
        assert_eq!(decode_status(&more).as_ref(), Some(&s));
        n += 1;
    }
    assert!(n >= 5, "{n}");
}
