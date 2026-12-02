//! HTTP API for the sharded key-value example.
mod api;
struct App;
impl wasmkeep_sdk::Actor for App {}
impl wasmkeep_sdk::http::Guest for App {
    fn handle(r: wasmkeep_sdk::http::IncomingRequest, o: wasmkeep_sdk::http::ResponseOutparam) {
        api::handle(r, o);
    }
}
wasmkeep_sdk::export!(App);
