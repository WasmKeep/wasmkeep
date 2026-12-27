//! Connector tests that need no PostgreSQL: a scripted server on the
//! loopback, speaking just enough of the protocol for each case, and a
//! resolver the test controls.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod breaker;
mod failover;
mod mysql;
mod policy;
mod pool;
mod pooler;
mod postgres;
mod redis;
mod server_text;
pub(super) mod support;
mod transactions;
