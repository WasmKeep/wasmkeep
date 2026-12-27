//! One handler per order. A handler may run twice with the same key.
//! The provider must remember the charge and its answer under that key.
#![forbid(unsafe_code)]

use std::time::Duration;
use wasmkeep_sdk::http::{self, Guest, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::workflow::steps::{self, After, Move, Next, Signal, Step};
use wasmkeep_sdk::{Actor, env, params, storage};

struct Orders;

impl Actor for Orders {
    fn on_init() -> Result<(), String> {
        steps::init_handler()?;
        storage::exec(
            "CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, receipt BLOB NOT NULL)",
            &[],
        )
        .map(drop)
        .map_err(|e| e.to_string())
    }
}

fn charge(step: &Step) -> Result<Move, String> {
    if !matches!(step.signal, Signal::Event(_)) {
        return Ok(Move::Fail("approval timed out".into()));
    }
    let url = env::get("PROVIDER_URL").ok_or("set PROVIDER_URL")?;
    let response = http::fetch(
        "POST",
        &url,
        &[("Idempotency-Key", &step.key)],
        &step.input,
        Duration::from_secs(5),
        4096,
    );
    let receipt = match response {
        Ok(r) if r.status == 200 && !r.truncated => r.body,
        _ => {
            return Ok(Move::Retry {
                error: "payment unavailable".into(),
                exhausted: None,
            });
        }
    };
    // The receipt and the exact answer commit together in steps::handle.
    storage::exec(
        "INSERT INTO receipts (key, receipt) VALUES (?, ?)",
        &params![step.key.as_str(), receipt.as_slice()],
    )
    .map_err(|e| e.to_string())?;
    Ok(Move::Next {
        result: receipt.clone(),
        next: Next {
            name: "ship".into(),
            input: receipt,
        },
        after: After::Now,
    })
}

fn order(step: &Step) -> Result<Option<Move>, String> {
    if step.definition != "v1" {
        return Ok(None);
    }
    let answer = match step.name.as_str() {
        "reserve" => Move::Next {
            result: b"reserved".to_vec(),
            next: Next {
                name: "approval".into(),
                input: step.input.clone(),
            },
            after: After::Sleep(100),
        },
        "approval" => Move::Next {
            result: vec![],
            next: Next {
                name: "charge".into(),
                input: step.input.clone(),
            },
            after: After::Wait {
                event: "approved".into(),
                timeout_ms: 60_000,
            },
        },
        "charge" => charge(step)?,
        "ship" => Move::Done([b"shipped ".as_slice(), &step.input].concat()),
        _ => return Ok(None),
    };
    Ok(Some(answer))
}

impl Guest for Orders {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        steps::handle("orders", request, out, order);
    }
}

wasmkeep_sdk::export!(Orders);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_definition_and_the_step_both_have_to_match() {
        let mut step = Step {
            definition: "v2".into(),
            name: "reserve".into(),
            input: b"tea".to_vec(),
            position: 0,
            key: "example".into(),
            signal: Signal::None,
        };
        assert_eq!(order(&step), Ok(None));
        step.definition = "v1".into();
        assert!(
            matches!(order(&step), Ok(Some(Move::Next { next, after: After::Sleep(100), .. }))
            if next.name == "approval" && next.input == b"tea")
        );
        step.name = "unknown".into();
        assert_eq!(order(&step), Ok(None));
        step.name = "charge".into();
        step.signal = Signal::Timeout;
        assert_eq!(
            order(&step),
            Ok(Some(Move::Fail("approval timed out".into())))
        );
        step.name = "ship".into();
        step.input = b"paid".to_vec();
        assert_eq!(order(&step), Ok(Some(Move::Done(b"shipped paid".to_vec()))));
    }
}
