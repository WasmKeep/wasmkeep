use std::path::PathBuf;

use crate::BoxError;

/// Errors returned by the runtime.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A `RuntimeConfig` value is out of range.
    #[error("invalid runtime configuration: {0}")]
    InvalidConfig(&'static str),

    /// The engine configuration was rejected by Wasmtime, or the epoch
    /// thread could not start.
    #[error("invalid engine configuration")]
    EngineConfig(#[source] BoxError),

    /// The bytes are not a valid component, or compilation failed.
    #[error("failed to compile component")]
    Compile(#[source] BoxError),

    /// The component targets WASI 0.3 (ADR 0048), an experimental world
    /// this engine was not configured for
    /// ([`RuntimeConfig::experimental_wasi_0_3`](crate::RuntimeConfig::experimental_wasi_0_3)).
    #[error(
        "the component needs WASI 0.3 (it imports or exports `{name}`), which this node runs \
         only with `{flag}`: an experimental world, for code the operator trusts \
         (docs/build/wasi-0-3.md)",
        flag = crate::p3::WASI_0_3_FLAG
    )]
    Wasi03NotEnabled {
        /// The first `wasi:*@0.3.*` import or export found.
        name: String,
    },

    /// The component uses the component model's asynchronous ABI (a
    /// function lifted or lowered with the `async` option, or one of that
    /// ABI's built-ins), in itself or a component it nests, but imports and
    /// exports no `wasi:*@0.3.*` interface: on an engine with the opt-in it
    /// would be run as a WASI 0.2 component, whose rules it does not keep
    /// (#545).
    #[error(
        "the component uses the component model's asynchronous ABI ({what}, in it or in a \
         component it nests) but imports and exports no `wasi:*@0.3.*` interface: WasmKeep \
         runs a component as WASI 0.3 only when its own imports or exports name a 0.3 \
         interface, and does not run asynchronous code as WASI 0.2; build it for the WASI 0.3 \
         world (docs/build/wasi-0-3.md)"
    )]
    AsyncWithoutWasi03 {
        /// What uses it first ([`crate::async_abi`]).
        what: &'static str,
    },

    /// Instantiation failed (missing imports, pool exhausted, start trap).
    #[error("failed to instantiate component")]
    Instantiate(#[source] BoxError),

    /// Reading or writing the component cache failed.
    #[error("component cache I/O error at {path}")]
    CacheIo {
        /// The file or directory involved.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: std::io::Error,
    },
}

impl Error {
    pub(crate) fn engine_config(e: wasmtime::Error) -> Self {
        Self::EngineConfig(e.into_boxed_dyn_error())
    }

    pub(crate) fn compile(e: wasmtime::Error) -> Self {
        Self::Compile(e.into_boxed_dyn_error())
    }

    pub(crate) fn instantiate(e: wasmtime::Error) -> Self {
        Self::Instantiate(e.into_boxed_dyn_error())
    }

    pub(crate) fn cache_io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::CacheIo {
            path: path.into(),
            source,
        }
    }
}
