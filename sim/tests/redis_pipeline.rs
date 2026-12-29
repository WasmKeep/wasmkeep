//! Exhaust the possible redirects of two interleaved Redis slots.
#[path = "../../crates/wasmkeep-server/src/connect/redis/replay.rs"]
mod replay;

#[test]
fn a_slot_never_executes_a_late_retry_out_of_order() {
    let slots = [Some(1), Some(2), Some(1), Some(2), Some(1)];
    for first in 0..32 {
        for second in 0..32 {
            let mut pending: Vec<usize> = (0..slots.len()).collect();
            let mut ran = Vec::new();
            for moved in [first, second, 0] {
                pending.retain(|&i| {
                    if moved & (1 << i) != 0 {
                        return true;
                    }
                    assert!(
                        ran.iter().all(|&j| slots[i] != slots[j] || j < i),
                        "slot reordered at {i} after {ran:?}, redirects {first} then {second}"
                    );
                    ran.push(i);
                    false
                });
                replay::ordered(&mut pending, &slots, |i| ran.contains(&i));
            }
        }
    }
}
