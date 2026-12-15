//! Cluster protocols under deterministic simulation.
//!
//! The protocols themselves live in the production crates
//! (`wasmkeep-cluster`), written against small traits so this crate can drive
//! the real code under madsim. `madsim_node_lease` drives the node lease and
//! ownership records the server uses (`node_lease::Owners`, ADR 0020),
//! checked for "never two live owners" under faults and clock skew.
//! `madsim_replication`, `madsim_alarm_index`, `madsim_drain` and
//! `madsim_socket_home` (ADR 0024) run on [`node`], a node on node leases
//! with its lease on a task of its own and its holds acting by the
//! server's own rule (`wasmkeep_cluster::holds`);
//! `madsim_batched` (ADR 0034) splits local commit, capture, entry PUT,
//! segment PUT, acknowledgement and completion in a shared protocol model.
//! It uses the production restore/GC planners and alarm rules, with abstract
//! hold validity; its alarm mutations also run in `madsim_alarm_index`.
//! `madsim_pool_total` (ADR 0055) runs the pool total's claims, split and
//! raise check (`wasmkeep_cluster::pool_total`) over nodes that join,
//! stop, are killed, lapse and are fenced, with late views.
//! [`driver`] holds what they share of a node's beliefs and clock.
//!
//! Simulations run under madsim (ADR 0006) and only build with
//! `RUSTFLAGS="--cfg madsim"`:
//!
//! ```text
//! RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim
//! ```
//!
//! `WASMKEEP_SIM_SEEDS` sets the number of seeds (default 200; [`seeds`]).

#![forbid(unsafe_code)]

pub mod check;
pub mod driver;
pub mod node;
pub mod rng;

/// The number of seeds a simulation runs: `WASMKEEP_SIM_SEEDS`, or
/// `default` when it is unset. Every simulation reads it through here.
///
/// # Panics
///
/// When `WASMKEEP_SIM_SEEDS` is set to anything but a positive number
/// ([`parse_seeds`]): a run asked for zero seeds, or for a count it cannot
/// read, would otherwise check nothing, or something else, and pass.
#[allow(clippy::panic)] // a simulation's setup: a bad count ends the run
pub fn seeds_or(default: u64) -> u64 {
    let raw = std::env::var_os("WASMKEEP_SIM_SEEDS");
    let raw = raw.as_ref().map(|r| {
        r.to_str()
            .unwrap_or_else(|| panic!("WASMKEEP_SIM_SEEDS is not text: {r:?}"))
    });
    parse_seeds(raw, default).unwrap_or_else(|e| panic!("{e}"))
}

/// [`seeds_or`] with the usual default of 200 seeds.
pub fn seeds() -> u64 {
    seeds_or(200)
}

/// A seed count as `WASMKEEP_SIM_SEEDS` gives it (`None`: unset, so
/// `default`). Zero, an empty value and anything that is not a whole
/// number are refused.
///
/// # Errors
///
/// Why `raw` is not a seed count.
pub fn parse_seeds(raw: Option<&str>, default: u64) -> Result<u64, String> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    match raw.trim().parse::<u64>() {
        Ok(0) => Err("WASMKEEP_SIM_SEEDS=0 would run no seed at all".to_owned()),
        Ok(n) => Ok(n),
        Err(e) => Err(format!(
            "WASMKEEP_SIM_SEEDS={raw:?} is not a seed count: {e}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_seeds;

    #[test]
    fn a_seed_count_is_a_positive_number_or_the_default() {
        assert_eq!(parse_seeds(None, 200), Ok(200));
        assert_eq!(parse_seeds(None, 100), Ok(100));
        assert_eq!(parse_seeds(Some("20000"), 200), Ok(20_000));
        assert_eq!(parse_seeds(Some(" 7 "), 200), Ok(7));
        for refused in ["0", "", "two", "-1", "1e3", "200 seeds"] {
            assert!(
                parse_seeds(Some(refused), 200).is_err(),
                "{refused:?} was taken for a seed count"
            );
        }
    }
}
