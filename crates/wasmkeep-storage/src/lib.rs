//! SQLite per actor, WAL replication and restore.
//!
//! One SQLite database per actor on local disk, opened in WAL mode and
//! sandboxed with an authorizer. For replication (M2), [`wal`] captures each
//! committed transaction's pages and [`ltx`] encodes them; restoring builds a
//! database back from those files.
//! This crate is synchronous and knows nothing about Wasm, HTTP or clusters;
//! callers run it on blocking threads.

// Denied everywhere but in `wal_index`, which reads SQLite's wal-index header.
#![deny(unsafe_code)]

mod db;
mod error;
#[cfg(feature = "fault-injection")]
pub mod faults;
pub mod files;
mod guest_functions;
mod local;
pub mod ltx;
mod path;
pub mod private;
pub mod readonly;
mod turns;
mod value;
pub mod wal;
mod wal_index;

pub use db::{
    ActorDb, CaptureHold, DB_FORMAT, DB_FORMAT_KEY, DEFAULT_MAX_CALL_BYTES,
    DEFAULT_SQLITE_HEAP_BYTES, DataRoot, MIN_SQLITE_HEAP_BYTES, PendingAlarms, ReservedObject,
    ReservedUse, Sqlite, StateDir, StatementCut, Storage, StorageConfig, call_bytes, check_sqlite,
    prepare_data_root,
};
pub use error::{SqlError, SqlErrorKind, StorageError};
pub use files::ActorFiles;
pub use guest_functions::EventSql;
pub use local::{claimed, local_is_at};
pub use path::{decode_segment, encode_segment};
pub use turns::LongTurns;
pub use value::{Rows, SqlValue};
