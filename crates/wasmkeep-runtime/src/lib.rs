//! Wasmtime engine, actor mailbox, hibernation and resource limits.
//!
//! This crate knows nothing about HTTP, sockets or clusters. It owns the
//! [`Runtime`] (a configured [`wasmtime::Engine`]) and the on-disk
//! [`ComponentCache`] of pre-compiled components.

// Unsafe is allowed in this crate only; every block needs a `// SAFETY:` comment.

mod address;
mod cache;
mod config;
mod cpu;
mod error;
mod mailbox;
mod memory;
mod p3;
mod pool;
mod residency;
mod runtime;
#[cfg(unix)]
pub mod socket;

pub use address::{ActorAddress, AddressError, MAX_IDENT_LEN, MAX_NAME_LEN, is_identifier};
pub use cache::ComponentCache;
pub use config::{DEFAULT_MAX_HOSTCALL_BYTES, RuntimeConfig};
pub use cpu::{CpuBudgetExceeded, CpuMeter, cpu_budget_exceeded_total};
pub use error::Error;
pub use mailbox::{
    BoxError, BoxFuture, DropCause, JobTiming, MailboxConfig, MailboxError, Mailboxes, ResidentPin,
    ResidentShare, ResidentTime, StepOutcome,
};
pub use memory::{
    AllocatorTrim, configure_malloc_arena_max, default_malloc_arena_max, trim_system_allocator,
};
pub use p3::{WASI_0_3_FLAG, async_abi, component_imports, is_wasi_0_3, wasi_0_3_name};
pub use pool::{PATIENT_SHARE, ResidentPool, WaitClass};
pub use residency::{Residency, Retained};
pub use runtime::Runtime;
