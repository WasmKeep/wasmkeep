//! What a command asks the nodes of a running app, through the bucket, and what each
//! answers (ADR 0049, section 9): `wasmkeep map check` reaches the operator of a
//! sharded map so, with no port and no secret of its own. Whoever can write here can
//! deploy a component that does the same.
//!
//! ```text
//! control/asks/<tenant>/<app>/<id>              the request
//! control/asks/<tenant>/<app>/<id>=claim        the node that makes its call
//! control/asks/<tenant>/<app>/<id>.<node id>    what that node answers
//! ```
//!
//! **Not under the app's own `state/`:** whatever lies there says that the app has state,
//! and an app that had none before could not begin its first actor (ADR 0045).
//!
//! The command writes the request, then `control/changed` (ADR 0014), and deletes all
//! of them once it has read the answers. Nodes list this folder only when that marker
//! changed, never at rest: a command whose announcement was lost announces again.
//!
//! Every node of the app answers, each with the deploy that it runs. One of them makes
//! the call besides: the first to create the claim. It must run the very deploy that the
//! request is for, and the claim must come within the time that the request gives, both
//! as the bucket dates them: no call is made for a command that has gone, or after
//! another deploy. Objects older than [`TTL_MS`] are nobody's any more: a node that
//! lists them deletes them. Nodes before 0.21 never look here.

use serde_json::{Value, json};
use wasmkeep_cluster::membership::validate_node_id;
use wasmkeep_cluster::state_root::StateRoot;

/// How long these objects are kept at most, by the bucket's clock.
pub const TTL_MS: u64 = 10 * 60 * 1000;
/// The largest request that a node reads.
pub(crate) const MAX_BODY: u64 = 1 << 20;

/// A request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    /// The run of the command that made it: for the nodes' logs.
    pub run: String,
    /// The sequence of the deploy that it is for.
    pub deploy: u64,
    /// How long after its own date its call may be claimed (ms).
    pub within_ms: u64,
    /// The maps that must be held where a node says that it has settled
    /// ([`Answer::settled`]): `CLASS/MAP`.
    pub held: Vec<String>,
    /// A call to the operator of a map.
    pub call: Option<Call>,
}

/// A call to `operator/<map>` (`crates/wasmkeep-sdk/src/shard/operator-vectors.txt`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call {
    /// The map's name.
    pub map: String,
    /// `check` or `repair`. A node refuses what it does not know.
    pub op: String,
    /// The call's body.
    pub body: Vec<u8>,
}

/// What a node answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// The sequence of the deploy that it runs.
    pub deploy: u64,
    /// Its WasmKeep version.
    pub version: String,
    /// Asked about held maps, of the deploy that the request is for: no event of those
    /// classes that began before the hold is running here any more, and each actor of
    /// them on this node runs with the hold. Or why it cannot say so.
    pub settled: Option<Result<(), String>>,
    /// What came of the call, from the node that made it.
    pub called: Option<Called>,
}

/// What came of a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Called {
    /// The operator's answer: the HTTP status, and the body.
    Answered(u16, Vec<u8>),
    /// No answer of the operator: why.
    Failed(String),
}

impl Ask {
    /// As it is written.
    pub fn encode(&self) -> Vec<u8> {
        let mut ask = json!({"run": self.run, "deploy": self.deploy, "within_ms": self.within_ms});
        if !self.held.is_empty() {
            ask["held"] = json!(self.held);
        }
        if let Some(call) = &self.call {
            ask["call"] = json!({"map": call.map, "op": call.op, "body": hex(&call.body)});
        }
        ask.to_string().into_bytes()
    }

    /// `None`: it is not one that this version reads. What a later one adds is ignored.
    pub fn decode(body: &[u8]) -> Option<Self> {
        let v: Value = serde_json::from_slice(body).ok()?;
        let held = match v.get("held") {
            None => Vec::new(),
            Some(maps) => maps.as_array()?.iter().map(text).collect::<Option<_>>()?,
        };
        let call = match v.get("call") {
            None => None,
            Some(call) => Some(Call {
                map: text(&call["map"])?,
                op: text(&call["op"])?,
                body: unhex(call["body"].as_str()?)?,
            }),
        };
        Some(Self {
            run: text(&v["run"])?,
            deploy: v["deploy"].as_u64()?,
            within_ms: v["within_ms"].as_u64()?,
            held,
            call,
        })
    }
}

impl Answer {
    /// As it is written.
    pub fn encode(&self) -> Vec<u8> {
        let mut answer = json!({"deploy": self.deploy, "version": self.version});
        match &self.settled {
            None => {}
            Some(Ok(())) => answer["settled"] = json!(true),
            Some(Err(why)) => answer["settled"] = json!(why),
        }
        match &self.called {
            None => {}
            Some(Called::Answered(status, body)) => {
                answer["status"] = json!(status);
                answer["body"] = json!(hex(body));
            }
            Some(Called::Failed(why)) => answer["failed"] = json!(why),
        }
        answer.to_string().into_bytes()
    }

    /// `None`: it is not one.
    pub fn decode(body: &[u8]) -> Option<Self> {
        let v: Value = serde_json::from_slice(body).ok()?;
        let called = match (v.get("failed"), v.get("status")) {
            (Some(why), _) => Some(Called::Failed(text(why)?)),
            (None, Some(status)) => Some(Called::Answered(
                u16::try_from(status.as_u64()?).ok()?,
                unhex(v["body"].as_str()?)?,
            )),
            (None, None) => None,
        };
        let settled = match v.get("settled") {
            None => None,
            Some(Value::Bool(true)) => Some(Ok(())),
            Some(why) => Some(Err(text(why)?)),
        };
        Some(Self {
            deploy: v["deploy"].as_u64()?,
            version: text(&v["version"])?,
            settled,
            called,
        })
    }
}

fn text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}

/// The folder of an app's requests, relative to the bucket prefix, ending in `/`.
pub fn folder(root: &StateRoot) -> String {
    format!("control/asks/{}/{}/", root.tenant(), root.app())
}

/// The key of request `id` ([`wasmkeep_cluster::control::new_ordered_request_id`]).
pub fn key(root: &StateRoot, id: &str) -> String {
    format!("{}{id}", folder(root))
}

/// The key by which one node takes the call of the request `key` upon itself.
pub fn claim_key(key: &str) -> String {
    format!("{key}=claim")
}

/// Whether the claim of the request `key` came in time, by the bucket's own dates.
/// `None`: the listing does not have both.
pub(crate) fn in_time(key: &str, within_ms: u64, listed: &[(String, u64)]) -> Option<bool> {
    let at = |key: &str| listed.iter().find(|(k, _)| k == key).map(|(_, at)| *at);
    let (asked, claimed) = (at(key)?, at(&claim_key(key))?);
    Some(claimed.saturating_sub(asked) <= within_ms)
}

/// The key of `node`'s answer to the request `key`.
pub fn answer_key(key: &str, node: &str) -> String {
    format!("{key}.{node}")
}

/// The node whose answer to the request `key` this is.
pub fn answered_by<'a>(key: &str, listed: &'a str) -> Option<&'a str> {
    let node = listed.strip_prefix(key)?.strip_prefix('.')?;
    validate_node_id(node).ok().map(|()| node)
}

/// What a node finds in a listing: the requests that it has not answered, and the
/// objects that are too old.
pub(crate) fn due(
    root: &StateRoot,
    listed: &[(String, u64)],
    node: &str,
    now_ms: u64,
) -> (Vec<String>, Vec<String>) {
    let folder = folder(root);
    let (mut asks, mut old) = (Vec::new(), Vec::new());
    for (key, at) in listed {
        let Some(name) = key.strip_prefix(&folder) else {
            continue;
        };
        if now_ms.saturating_sub(*at) > TTL_MS {
            old.push(key.clone());
        } else if name.len() == 16
            && name.bytes().all(|b| b.is_ascii_hexdigit())
            && !listed.iter().any(|(k, _)| *k == answer_key(key, node))
        {
            asks.push(key.clone());
        }
    }
    (asks, old)
}

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(2 * bytes.len());
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// The inverse of [`hex`].
pub fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_answers_each_request_once_and_deletes_what_is_old() {
        let root = StateRoot::new("p", "acme", "shop");
        let id = |n: u8| format!("{n:016x}");
        let (one, two, gone) = (key(&root, &id(1)), key(&root, &id(2)), key(&root, &id(3)));
        assert_eq!(one, "control/asks/acme/shop/0000000000000001");
        let now = 2 * TTL_MS;
        let listed = [
            (one.clone(), now),
            (answer_key(&one, "node-a"), now),
            (two.clone(), now - TTL_MS),
            // Another node's answer is not this one's.
            (answer_key(&two, "node-ab"), now),
            (gone.clone(), now - TTL_MS - 1),
            (answer_key(&gone, "node-a"), now - TTL_MS - 1),
            (claim_key(&two), now),
            (format!("{}readme", folder(&root)), now),
        ];
        let (asks, old) = due(&root, &listed, "node-a", now);
        assert_eq!(asks, std::slice::from_ref(&two));
        assert_eq!(old, [gone.clone(), answer_key(&gone, "node-a")]);
        assert_eq!(
            answered_by(&two, &answer_key(&two, "node-ab")),
            Some("node-ab")
        );
        assert_eq!(answered_by(&two, &two), None);
        assert_eq!(answered_by(&two, &answer_key(&one, "node-a")), None);
    }

    #[test]
    fn a_claim_counts_by_the_buckets_dates() {
        let key = "control/asks/a/b/0000000000000001";
        let listed = |claimed: u64| [(key.to_owned(), 5000), (claim_key(key), claimed)];
        assert_eq!(in_time(key, 1000, &listed(5000)), Some(true));
        assert_eq!(in_time(key, 1000, &listed(6000)), Some(true));
        assert_eq!(in_time(key, 1000, &listed(7000)), Some(false));
        // The command has taken its request back.
        assert_eq!(in_time(key, 1000, &listed(5000)[1..]), None);
    }

    #[test]
    fn the_objects_are_what_another_version_reads() {
        let ask = Ask {
            run: "r1".into(),
            deploy: 7,
            within_ms: 20_000,
            held: vec!["kv/users".into()],
            call: Some(Call {
                map: "users".into(),
                op: "check".into(),
                body: vec![0, 255],
            }),
        };
        let text = r#"{"call":{"body":"00ff","map":"users","op":"check"},"deploy":7,"held":["kv/users"],"later":1,"run":"r1","within_ms":20000}"#;
        assert_eq!(Ask::decode(text.as_bytes()), Some(ask.clone()));
        assert_eq!(Ask::decode(&ask.encode()), Some(ask.clone()));
        let least = Ask {
            held: Vec::new(),
            call: None,
            ..ask
        };
        let text = r#"{"deploy":7,"run":"r1","within_ms":20000}"#;
        assert_eq!(Ask::decode(text.as_bytes()), Some(least.clone()));
        assert_eq!(Ask::decode(&least.encode()), Some(least));
        let answered = Some(Called::Answered(200, vec![0]));
        for (settled, called, more) in [
            (None, None, ""),
            (None, answered, r#","status":200,"body":"00""#),
            (
                None,
                Some(Called::Failed("why".into())),
                r#","failed":"why""#,
            ),
            (Some(Ok(())), None, r#","settled":true"#),
            (Some(Err("busy".into())), None, r#","settled":"busy""#),
        ] {
            let answer = Answer {
                deploy: 7,
                version: "0.21.0".into(),
                settled,
                called,
            };
            let text = format!(r#"{{"deploy":7,"version":"0.21.0","later":1{more}}}"#);
            assert_eq!(Answer::decode(text.as_bytes()), Some(answer.clone()));
            assert_eq!(Answer::decode(&answer.encode()), Some(answer));
        }
        assert_eq!(Ask::decode(b"{}"), None);
        // Not taken for a node that has settled.
        let not = br#"{"deploy":7,"version":"1","settled":false}"#;
        assert_eq!(Answer::decode(not), None);
        assert_eq!(
            Answer::decode(br#"{"deploy":7,"version":"1","status":200}"#),
            None
        );
        assert_eq!(unhex("00fF"), Some(vec![0, 255]));
        assert!(unhex("0").is_none() && unhex("0g").is_none() && unhex("\u{e9}").is_none());
    }
}
