//! The `wasmkeep:actor` WIT package and the host bindings generated from it.
//!
//! The WIT files live in `wit/` (with WASI 0.2.12 vendored in `wit/deps/`).
//! Host bindings cover the `actor-core` world: WasmKeep's own imports and the
//! `on-init` / `on-alarm` exports, and the `front-core` world (the imports a
//! front gets, [`FrontCore`]), which shares the `actors`, `calls`, `env` and
//! `blobs` types. `blobs` streams are `wasi:io` ones, mapped to
//! `wasmtime-wasi`'s bindings.
//! The `wasi:http/proxy` half of the `actor` and `front` worlds is served by
//! `wasmtime-wasi-http`.

#![forbid(unsafe_code)]

/// Path to the WIT package directory, for tooling and tests.
pub const WIT_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/wit");

/// Version of the `wasmkeep:actor` package these bindings were generated from.
pub const PACKAGE_VERSION: &str = "0.2.0";

#[allow(
    missing_docs,
    missing_debug_implementations,
    unreachable_pub,
    clippy::all
)]
mod generated {
    wasmtime::component::bindgen!({
        path: "wit",
        world: "actor-core",
        imports: { default: async | trappable },
        exports: { default: async },
        // `blobs` streams are WASI's own (ADR 0030, section 3): the ones
        // `wasmtime-wasi` keeps in the resource table.
        with: {
            "wasi:io": wasmtime_wasi::p2::bindings::io,
        },
    });
}

pub use generated::*;

pub mod ways_out;

#[allow(
    missing_docs,
    missing_debug_implementations,
    unreachable_pub,
    clippy::all
)]
mod front_generated {
    wasmtime::component::bindgen!({
        path: "wit",
        world: "front-core",
        imports: { default: async | trappable },
        with: {
            "wasmkeep:actor/actors": crate::generated::wasmkeep::actor::actors,
            "wasmkeep:actor/calls": crate::generated::wasmkeep::actor::calls,
            "wasmkeep:actor/env": crate::generated::wasmkeep::actor::env,
            "wasmkeep:actor/webhook": crate::generated::wasmkeep::actor::webhook,
            "wasmkeep:actor/http-stream": crate::generated::wasmkeep::actor::http_stream,
            "wasmkeep:actor/blobs": crate::generated::wasmkeep::actor::blobs,
            "wasmkeep:connect": crate::generated::wasmkeep::connect,
            "wasi:io": wasmtime_wasi::p2::bindings::io,
        },
    });
}

/// The `front-core` world's imports (`actors`, `calls`, `env`, `blobs` and
/// `wasmkeep:connect`),
/// for linking a front. Its interfaces are those of [`ActorCore`]: one
/// `Host` impl of each serves both.
pub use front_generated::FrontCore;

/// Every `wasmkeep:*` interface this build links, by full name: each
/// interface of the `wasmkeep:actor` and `wasmkeep:connect` packages in
/// `wit/` (a test holds the list to the files). A node links all of them
/// for an actor class, and a front the ones `front-core` imports.
///
/// A deploy, a rollback and a whole-app restore refuse a component that
/// imports a `wasmkeep:*` interface not listed here, whatever the live
/// nodes announce: it was built for a newer `wasmkeep`, and only a
/// deployer that knows its imports can judge whether the nodes link them
/// (docs/adr/0052-asynchronous-variants-of-wasmkeep-actor.md, section 9).
pub const LINKED_INTERFACES: &[&str] = &[
    "wasmkeep:actor/types@0.2.0",
    "wasmkeep:actor/storage@0.2.0",
    "wasmkeep:actor/alarms@0.2.0",
    "wasmkeep:actor/actors@0.2.0",
    "wasmkeep:actor/calls@0.2.0",
    "wasmkeep:actor/websockets@0.2.0",
    "wasmkeep:actor/env@0.2.0",
    "wasmkeep:actor/webhook@0.2.0",
    "wasmkeep:actor/http-stream@0.2.0",
    "wasmkeep:actor/blobs@0.2.0",
    "wasmkeep:connect/types@0.1.0",
    "wasmkeep:connect/postgres@0.1.0",
    "wasmkeep:connect/redis@0.1.0",
    "wasmkeep:connect/mysql@0.1.0",
    "wasmkeep:connect/nats@0.1.0",
    "wasmkeep:connect/s3@0.1.0",
    "wasmkeep:connect/postgres-transactions@0.1.0",
];

/// The `wasmkeep:*` interfaces of `wit/` this build declares but does not
/// link yet: their connector comes in a later change of the same release.
/// A deploy refuses a component that imports one, as it refuses an
/// interface it does not know ([`unlinked_import`]). Every interface of
/// the WIT is in exactly one of this list and [`LINKED_INTERFACES`] (a
/// test holds it).
pub const DECLARED_NOT_LINKED: &[&str] = &[];

/// The first import of `imports` (full names) in a `wasmkeep:*` package
/// that is not in [`LINKED_INTERFACES`]: an interface, or a version of
/// one, this build does not link.
#[must_use]
pub fn unlinked_import<'a>(imports: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    imports
        .into_iter()
        .find(|name| name.starts_with("wasmkeep:") && !LINKED_INTERFACES.contains(name))
}
