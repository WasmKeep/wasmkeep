//! workflow.wasm. Set CALLER, HANDLER, DEFINITION and FIRST on the class.
//! See the order-steps example.
#![forbid(unsafe_code)]

use wasmkeep_sdk::workflow::steps::Engine;
wasmkeep_sdk::export!(Engine);
