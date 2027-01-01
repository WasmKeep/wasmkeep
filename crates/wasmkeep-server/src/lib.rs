//! HTTP front door and router wiring runtime, storage and cluster together.
//!
//! Requests under `/actor/<class>/<name>/...` go to actors (one instance per
//! name, events serialized through its mailbox, SQLite per actor). Anything
//! else, outside `/_wasmkeep/`, goes to an optional front: a stateless
//! `wasi:http` component, instantiated per request, which calls the actors
//! (ADR 0023).

#![forbid(unsafe_code)]

pub mod access;
mod actor;
mod alarm;
mod app_limits;
pub mod apps;
pub mod asks;
pub mod assets;
pub mod blobs;
mod channels;
mod cluster;
mod cluster_tls;
pub mod connect;
mod counted_store;
pub mod data_home;
pub mod data_lock;
pub mod egress;
pub mod env;
mod error;
pub mod fds;
pub mod file_inventory;
mod front;
pub mod guest_log;
mod guest_tables;
#[cfg(test)]
#[path = "../tests/support/guests.rs"]
mod guests;
mod http;
pub mod https;
mod local_layout;
mod logging;
pub use logging::push_escaped;
pub mod map_state;
pub mod metrics;
pub mod operator;
mod own_addresses;
mod rate_limit;
mod sql_queue;
pub use app_limits::AppLimits;
mod replica;
mod scratch;
pub mod sealed;
pub mod secret_store;
pub mod secrets;
pub mod settle;
mod shares;
mod socket_limits;
mod sql_threads;
pub mod state_keys;
mod supervisor;
pub mod traces;
mod warn_limit;
mod webhook;
mod websocket;
pub use channels::{ChannelLimits, MAX_CHANNELS_PER_SOCKET};
pub use guest_tables::{MAX_GUEST_FIELDS_BYTES, MAX_GUEST_RESOURCES};
pub use socket_limits::{
    ByteBudget, DEFAULT_QUEUED_BYTES, QUEUE_FLOOR, SocketBudget, SocketLimits,
};
pub use supervisor::{AppSpec, BuildRuntime, Listeners, Runtime, Supervisor, bind_port};

pub use access::{Access, AccessRules};
#[doc(hidden)]
pub use actor::{hold_node_snapshot_copies, hold_node_upload_budget};
/// The `family` label of a bucket key, for tests that watch the bucket
/// themselves.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn bucket_family_for_tests(key: &str) -> &'static str {
    counted_store::key_family(key)
}
/// The room for the answers of gated actors (ADR 0067), for tests that fill
/// it: small limits for this process, set before anything was gated, and what
/// was taken of it.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub mod gated_room {
    pub use crate::replica::GatedRoomLimits as Limits;
    use crate::replica::Room;

    /// Gives this process `limits`. Panics once it has its room.
    pub fn limit_for_tests(limits: Limits) {
        Room::limit_process(limits);
    }

    /// The most that was ever held, and the most that was ever taken.
    pub fn most_for_tests() -> (u64, u64) {
        Room::process().most()
    }

    /// Answers and bytes held now, the room taken, and how many wait for some.
    pub fn now_for_tests() -> (usize, u64, u64, usize) {
        let room = Room::process();
        let (answers, held) = room.held();
        (answers, held, room.taken(), room.waiting())
    }
}
pub use actor::{ActorConfig, ActorService, Starting};
pub use cluster::identity::{FirstRead, first_lease_read};
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use cluster::sealing::history_writers;
pub use cluster::witness::witness_folders;
pub use cluster::{
    ClusterConfig, ClusterPlaintext, ClusterTlsConfig, DEFAULT_HEARTBEAT, IMPLICIT_APP_NAME,
    NodeProcess, failover_wait_default, heartbeat_horizon_ms, older_nodes_advice,
    restored_actor_waits, sealing::SealingConfig,
};
pub use egress::{EgressPolicy, IpRange};
pub use env::ActorEnv;
pub use error::Error;
pub use front::DEFAULT_CPU_BUDGET as DEFAULT_FRONT_CPU_BUDGET;
pub use front::DeployedFront;
pub use guest_log::GuestLog;
pub use http::{
    App, Edge, HEALTH_PATH, HttpComponent, HttpPort, MAX_BODY_BYTES, READY_PATH, ServeLimits,
    note_panics, percent_decode, serve, serve_metrics, serve_with, serve_with_cluster_listener,
    serve_with_edge,
};
/// The version this build reports ([`wasmkeep_cluster::VERSION`]).
pub use wasmkeep_cluster::VERSION;
pub use wasmkeep_cluster::lease::LeaseConfig;
pub use wasmkeep_cluster::state_root::StateRoot;

/// Where `root`'s actor databases live under the data directory (ADR 0022):
/// the one place the local layout is spelled.
#[must_use]
pub fn state_dir(root: &StateRoot) -> wasmkeep_storage::StateDir {
    wasmkeep_storage::StateDir {
        dir: root.local(wasmkeep_storage::encode_segment),
        scratch: root.scratch(wasmkeep_storage::encode_segment),
        tenant: root.tenant().to_owned(),
    }
}

/// The folder of actor `class/name`'s history in the bucket, relative to
/// the bucket prefix and ending in `/` (what `Cluster::history_key`
/// lists): for the command line, which checks an actor exists before
/// asking for its delete (ADR 0028).
#[must_use]
pub fn history_folder(root: &StateRoot, class: &str, name: &str) -> String {
    format!(
        "{}/",
        root.key(
            wasmkeep_cluster::state_root::Family::History,
            &history::actor_tail(class, name),
        )
    )
}

/// The folder of app `tenant/app`'s local files under the data directory
/// `data_dir` (its databases and scratch space): what a node removes once
/// the app is deleted (ADR 0028).
#[must_use]
pub fn local_app_dir(data_dir: &std::path::Path, tenant: &str, app: &str) -> std::path::PathBuf {
    data_dir.join(StateRoot::new("", tenant, app).local_root(wasmkeep_storage::encode_segment))
}

/// Lease-free verified actor exports (ADR 0033).
pub use replica::history;

/// The runtime unit tests build (issue #374). The default pools slots for
/// 1,000 instances, a large virtual reservation per engine: about two dozen
/// unit tests each build one, and nextest runs them in parallel processes,
/// so a runner could fail to map the pool ("failed to create memory pool
/// mapping"). 64 instances leave room for every unit test's residents (57
/// after the front's tenth).
#[cfg(test)]
pub(crate) fn test_runtime() -> wasmkeep_runtime::Runtime {
    wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig {
        max_instances: 64,
        ..wasmkeep_runtime::RuntimeConfig::default()
    })
    .expect("test runtime")
}
