//! Node leases and actor ownership records (ADR 0020, [`node_lease`]),
//! heartbeats, discovery and forwarding.
//!
//! Protocol logic is generic over small traits ([`lease::Bucket`],
//! [`lease::Clock`]) and has no network, runtime or object-store dependency,
//! so the deterministic simulation in `sim/` can drive exactly this code
//! (ADR 0006). Production adapters implement the traits elsewhere.

#![forbid(unsafe_code)]

/// The WasmKeep version this build reports, in its heartbeat, its metrics
/// and `--version`: the workspace version for a release (built from its
/// tag), `<version>+<commit>` for any other build from a git checkout
/// (see `build.rs`).
pub const VERSION: &str = env!("WASMKEEP_VERSION");

#[cfg(test)]
mod version_tests {
    /// The version this build stands for: the workspace's, or the one the
    /// test-only feature `test-version` was given (see `build.rs`).
    pub(crate) const RELEASE: &str = match option_env!("WASMKEEP_TEST_VERSION") {
        Some(test) if cfg!(feature = "test-version") => test,
        _ => env!("CARGO_PKG_VERSION"),
    };

    #[test]
    fn the_version_is_the_release_or_names_its_commit() {
        let rest = super::VERSION
            .strip_prefix(RELEASE)
            .expect("starts with the version this build stands for");
        let rest = if RELEASE == env!("CARGO_PKG_VERSION") {
            rest.to_owned()
        } else {
            // Named as a test build, whatever follows.
            assert!(rest.starts_with("+test"), "{}", super::VERSION);
            rest.replacen("+test", "", 1).replacen('.', "+", 1)
        };
        if let Some(commit) = rest.strip_prefix('+') {
            assert!(commit.len() >= 12, "{}", super::VERSION);
            assert!(
                commit.bytes().all(|b| b.is_ascii_hexdigit()),
                "{}",
                super::VERSION
            );
        } else {
            assert_eq!(rest, "", "{}", super::VERSION);
        }
    }
}

pub mod alarm_index;
pub mod ancestry;
pub mod app_changed;
pub mod app_format;
pub mod backlog;
pub mod blob_sweep;
pub mod bucket_check;
pub mod clock_check;
pub mod control;
pub mod early_reads;
pub mod expiry;
pub mod failover;
pub mod finishing;
pub mod generation_floor;
pub mod hold_cell;
pub mod holds;
pub mod incarnation;
pub mod lease;
pub mod lease_removal;
pub mod legacy_layout;
pub mod listing;
pub mod local_heads;
pub mod membership;
pub mod node_lease;
#[cfg(feature = "object-store")]
pub mod object_store;
pub mod owner_tail;
pub mod placement;
pub mod pool_total;
pub mod rebalance;
pub mod recorded_head;
pub mod removal;
pub mod replication;
pub mod restore_fence;
pub mod restore_state;
pub mod restore_wait;
pub mod restored_to;
pub mod sealed_state;
pub mod state_root;
pub mod store;
pub mod takeover;
pub mod tenure;
pub mod upgrade;
pub mod was_restored;
pub mod witness;

pub mod actor_restore;
