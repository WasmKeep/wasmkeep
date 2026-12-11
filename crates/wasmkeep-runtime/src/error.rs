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
         (docs/wasi-0-3.md)",
        flag = crate::p3::WASI_0_3_FLAG
    )]
    Wasi03NotEnabled {
        /// The first `wasi:*@0.3.*` import or export found.
        name: String,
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
