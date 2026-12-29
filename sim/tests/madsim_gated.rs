//! ADR 0067, before any of it is built: answers held until their write is durable.
//! Run with RUSTFLAGS='--cfg madsim' WASMKEEP_SIM_SEEDS=200 cargo test
//! -p wasmkeep-sim --locked --test madsim_gated --target-dir target/madsim.

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/bucket.rs"]
mod bucket;
#[path = "support/gated.rs"]
mod gated;
#[path = "support/runtime.rs"]
mod runtime;

use gated::{Switch, Violation, caught, safe};

/// The five checks hold on every seed, and every order that they are for occurred.
#[test]
fn nothing_told_is_lost_and_every_order_occurs() {
    let counts = safe(Switch::Safe);
    println!("{counts:#?}");
    assert_eq!(counts.missing(), Vec::<String>::new(), "{counts:#?}");
}

#[test]
#[ignore]
fn one_seed() {
    let seed = std::env::var("SEED").unwrap().parse().unwrap();
    let o = gated::run(seed, Switch::Safe);
    println!(
        "{:?}\n{:#?}\n{}",
        o.violations,
        o.counts,
        o.notes.join("\n")
    );
}
