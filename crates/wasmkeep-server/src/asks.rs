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
//!
//! **Of an app that is encrypted in the bucket** ([ADR 0051], section 9) the call and what
//! came of it are sealed: both hold keys of rows. Under the data key in use, as the request
//! of this id, or as this node's answer to it ([`ObjectName::asked`],
//! [`ObjectName::answered`]), so none is taken for another, of another app or id, nor an
//! answer for a request. The rest stays as it is: each node of the app answers it, and it
//! names what the bucket's keys name too. There is no way down:
//!
//! - a node of such an app makes no call that came in the clear, and says so. Nor one that
//!   the bucket dates otherwise than its id does, or that was sealed for another deploy: it
//!   was put back;
//! - a command reads how the app stands before each call ([`Asker`]). It writes nothing if
//!   it may not read that, or lacks the secrets key;
//! - `state seal --finish` and `state rotate-key --finish` end beside no such object that
//!   the app would take no more ([`Carries`]).
//!
//! A version before this form does not know it: its node leaves the request alone, and its
//! command cannot read the answer. That no node that knows no better is there rests on the
//! app's upgrade floor, as for the history.
//!
//! [ADR 0051]: ../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::sync::Arc;

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use serde_json::{Value, json};
use wasmkeep_cluster::membership::validate_node_id;
use wasmkeep_cluster::sealed_state::standing::Marked;
use wasmkeep_cluster::state_root::StateRoot;

use crate::sealed::{self, Accept, DataKey, Form, ObjectName, Opened};
use crate::secrets::SecretsKey;
use crate::state_keys::{NoAnswer, StateKeyError, StateKeys, Use};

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
    /// A call to a platform operator.
    pub call: Option<Carried<Call>>,
}

/// What may hold keys of rows, as it is in the bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Carried<T> {
    /// As it is: the app is not encrypted.
    Plain(T),
    /// A sealed object.
    Sealed(Vec<u8>),
}

/// A platform call. Map calls keep their original wire fields; job calls use
/// a distinct closed payload that older map readers cannot read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Call {
    /// A call to `operator/<map>` (the SDK's shard operator protocol).
    Map {
        /// The map's name.
        map: String,
        /// `check` or `repair`. A node refuses what it does not know.
        op: String,
        /// The call's body.
        body: Vec<u8>,
    },
    /// One named job operation; listing is bounded fanout by the command.
    Job(JobCall),
}

/// The only scheduled-job operations carried through the bucket. There is no
/// caller, actor address, custom path, or whole-list operation in this wire type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobCall {
    /// Read one job.
    Show {
        /// The manifest's job name.
        name: String,
    },
    /// Pause one job.
    Pause {
        /// The manifest's job name.
        name: String,
    },
    /// Resume one job.
    Resume {
        /// The manifest's job name.
        name: String,
    },
    /// Start one manual run with its deduplication id.
    Run {
        /// The manifest's job name.
        name: String,
        /// The operator-provided id, validated before mailbox admission.
        request_id: String,
    },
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
    /// What came of the call, from the node that made it; or, in the clear, why a node of an
    /// encrypted app makes none.
    pub called: Option<Carried<Called>>,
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
        match &self.call {
            None => {}
            Some(Carried::Plain(call)) => ask["call"] = call.to_json(),
            Some(Carried::Sealed(object)) => ask["call"] = json!({"sealed": hex(object)}),
        }
        ask.to_string().into_bytes()
    }

    /// `None`: it is not one that this version reads. Unknown envelope fields
    /// are ignored; the job call payload itself is closed.
    pub fn decode(body: &[u8]) -> Option<Self> {
        let v: Value = serde_json::from_slice(body).ok()?;
        let held = match v.get("held") {
            None => Vec::new(),
            Some(maps) => maps.as_array()?.iter().map(text).collect::<Option<_>>()?,
        };
        let call = match v.get("call") {
            None => None,
            Some(call) => Some(match call.get("sealed") {
                Some(_) if call.get("job").is_some() => return None,
                Some(object) => Carried::Sealed(unhex(object.as_str()?)?),
                None => Carried::Plain(Call::of_json(call)?),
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

impl Call {
    fn to_json(&self) -> Value {
        match self {
            Self::Map { map, op, body } => json!({"map": map, "op": op, "body": hex(body)}),
            Self::Job(job) => json!({"job": job.to_json()}),
        }
    }

    fn of_json(v: &Value) -> Option<Self> {
        if let Some(job) = v.get("job") {
            // The only outer additions are the existing sealed request terms.
            // In particular, a job can never also be a map or a sealed wrapper.
            if v.as_object()?
                .keys()
                .any(|key| !matches!(key.as_str(), "job" | "deploy" | "within_ms"))
            {
                return None;
            }
            return JobCall::of_json(job).map(Self::Job);
        }
        Some(Self::Map {
            map: text(&v["map"])?,
            op: text(&v["op"])?,
            body: unhex(v["body"].as_str()?)?,
        })
    }
}

impl JobCall {
    fn to_json(&self) -> Value {
        match self {
            Self::Show { name } => json!({"op":"show", "name":name}),
            Self::Pause { name } => json!({"op":"pause", "name":name}),
            Self::Resume { name } => json!({"op":"resume", "name":name}),
            Self::Run { name, request_id } => {
                json!({"op":"run", "name":name, "request_id":request_id})
            }
        }
    }

    fn of_json(v: &Value) -> Option<Self> {
        let fields = v.as_object()?.len();
        let name = text(&v["name"])?;
        match v["op"].as_str()? {
            "show" if fields == 2 => Some(Self::Show { name }),
            "pause" if fields == 2 => Some(Self::Pause { name }),
            "resume" if fields == 2 => Some(Self::Resume { name }),
            "run" if fields == 3 => Some(Self::Run {
                name,
                request_id: text(&v["request_id"])?,
            }),
            _ => None,
        }
    }
}

impl Called {
    /// The fields that say it.
    fn put_in(&self, v: &mut Value) {
        match self {
            Self::Answered(status, body) => {
                v["status"] = json!(status);
                v["body"] = json!(hex(body));
            }
            Self::Failed(why) => v["failed"] = json!(why),
        }
    }

    /// Of what has them. `Err`: they are not such fields.
    fn of_json(v: &Value) -> Result<Option<Self>, ()> {
        let status = |status: &Value| u16::try_from(status.as_u64()?).ok();
        let called = match (v.get("failed"), v.get("status")) {
            (Some(why), _) => text(why).map(Self::Failed),
            (None, Some(said)) => status(said)
                .zip(v["body"].as_str().and_then(unhex))
                .map(|(status, body)| Self::Answered(status, body)),
            (None, None) => return Ok(None),
        };
        called.map(Some).ok_or(())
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
            Some(Carried::Plain(called)) => called.put_in(&mut answer),
            Some(Carried::Sealed(object)) => answer["sealed"] = json!(hex(object)),
        }
        answer.to_string().into_bytes()
    }

    /// `None`: it is not one.
    pub fn decode(body: &[u8]) -> Option<Self> {
        let v: Value = serde_json::from_slice(body).ok()?;
        let called = match v.get("sealed") {
            Some(object) => Some(Carried::Sealed(unhex(object.as_str()?)?)),
            None => Called::of_json(&v).ok()?.map(Carried::Plain),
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

/// For what a call is made, which the request says in the clear too: each node answers it.
/// Sealed with the call, so that an old request cannot be put back for another deploy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Terms {
    /// [`Ask::deploy`].
    pub deploy: u64,
    /// [`Ask::within_ms`].
    pub within_ms: u64,
}

/// Seals `call`, asked for on `terms`, as that of the request at `key`.
///
/// # Errors
/// As [`sealed::seal`].
pub fn seal_call(
    root: &StateRoot,
    key: &str,
    call: &Call,
    terms: Terms,
    under: &DataKey,
) -> Result<Vec<u8>, sealed::SealedError> {
    let mut words = call.to_json();
    words["deploy"] = json!(terms.deploy);
    words["within_ms"] = json!(terms.within_ms);
    let words = words.to_string().into_bytes();
    let sealed = sealed::seal(under, &ObjectName::asked(root, id_of(key)), words);
    sealed.map_err(|failed| failed.error)
}

/// What [`seal_call`] sealed, of its opened bytes.
pub(crate) fn call_in(words: &[u8]) -> Option<(Call, Terms)> {
    let words: Value = serde_json::from_slice(words).ok()?;
    let terms = Terms {
        deploy: words["deploy"].as_u64()?,
        within_ms: words["within_ms"].as_u64()?,
    };
    Some((Call::of_json(&words)?, terms))
}

/// Whether the request at `key`, which the bucket dates `at_ms`, was made about then, by the
/// time in its id ([`wasmkeep_cluster::control::new_ordered_request_id`]). One that was put
/// back later was not: its id is part of what is sealed, and its date is the bucket's.
pub(crate) fn is_of_its_time(key: &str, at_ms: u64) -> bool {
    let made = id_of(key).get(..11);
    let made = made.and_then(|ms| u64::from_str_radix(ms, 16).ok());
    made.is_some_and(|made| made.abs_diff(at_ms) <= TTL_MS)
}

/// `called` as it is sealed.
pub(crate) fn words_of(called: &Called) -> Vec<u8> {
    let mut words = json!({});
    called.put_in(&mut words);
    words.to_string().into_bytes()
}

/// What `node`'s sealed answer `object` to the request at `key` says.
///
/// # Errors
/// It does not open with `under` as that, or is none.
pub fn open_called(
    root: &StateRoot,
    key: &str,
    node: &str,
    object: Vec<u8>,
    under: &DataKey,
) -> Result<Called, String> {
    let name = ObjectName::answered(root, id_of(key), node);
    let limit = object.len() as u64;
    match sealed::open([under], &name, object, limit, Accept::SealedOnly) {
        Ok(Opened::Sealed { ltx, .. }) => serde_json::from_slice(&ltx)
            .ok()
            .and_then(|words| Called::of_json(&words).ok()?)
            .ok_or_else(|| "it is not one that this version reads".to_owned()),
        Ok(Opened::Plain(_)) => Err("it is not encrypted".into()),
        Err(e) => Err(e.to_string()),
    }
}

/// The id of the request at `key`.
pub(crate) fn id_of(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// What an object of this folder has that may hold keys of rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Carries {
    Nothing,
    InTheClear,
    /// Under the data key of this number.
    Under(u64),
    /// This version cannot tell.
    Unknown,
}

/// See [`Carries`]. Why a call failed is in a node's own words, and is nothing.
pub(crate) fn carries(body: &[u8]) -> Carries {
    let Ok(Value::Object(v)) = serde_json::from_slice(body) else {
        return Carries::Unknown;
    };
    // The call first: what else is there says nothing of it.
    let call = v.get("call");
    let sealed = match call {
        Some(call) => call.get("sealed"),
        None => v.get("sealed"),
    };
    match sealed {
        Some(object) => match object.as_str().and_then(unhex).map(|o| sealed::peek(&o)) {
            Some(Ok(Form::Sealed { number, .. })) => Carries::Under(number),
            _ => Carries::Unknown,
        },
        None if call.is_some() || v.contains_key("status") => Carries::InTheClear,
        None => Carries::Nothing,
    }
}

/// What lies in the folder of the app of `root`, the bucket prefix with it, that has keys of
/// rows and that the app does not take, by `takes` ([`crate::state_keys::Current::takes`]); and apart what is older than
/// anybody waits for, by `now_ms` of the bucket's clock.
pub(crate) async fn refused_by(
    store: &dyn ObjectStore,
    root: &StateRoot,
    takes: impl Fn(Option<u64>) -> bool,
    now_ms: u64,
) -> object_store::Result<(Vec<StorePath>, Vec<StorePath>)> {
    let at = StorePath::from(root.whole(&folder(root)));
    let (mut refused, mut old) = (Vec::new(), Vec::new());
    for meta in store.list(Some(&at)).try_collect::<Vec<_>>().await? {
        let modified = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
        if now_ms.saturating_sub(modified) > TTL_MS {
            old.push(meta.location);
            continue;
        }
        // The claim of a node has its name in it, and no more.
        if meta.location.as_ref().ends_with("=claim") {
            continue;
        }
        let body = match store.get(&meta.location).await {
            Ok(found) => found.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => continue,
            Err(e) => return Err(e),
        };
        let taken = match carries(&body) {
            Carries::Nothing => true,
            Carries::InTheClear => takes(None),
            Carries::Under(number) => takes(Some(number)),
            Carries::Unknown => false,
        };
        if !taken {
            refused.push(meta.location);
        }
    }
    Ok((refused, old))
}

/// How a command asks for a call: sealed, if the app is encrypted.
#[derive(Debug)]
pub struct Asker {
    root: StateRoot,
    app: String,
    keys: StateKeys,
    secrets: Vec<SecretsKey>,
}

impl Asker {
    /// Of the app of `root` in `store`, with the secrets keys that the operator gave.
    #[must_use]
    pub fn new(store: &Arc<dyn ObjectStore>, root: &StateRoot, secrets: Vec<SecretsKey>) -> Self {
        let (tenant, app) = (root.tenant(), root.app());
        Self {
            keys: StateKeys::new(Arc::clone(store), root.prefix(), tenant, app),
            app: format!("{tenant}/{app}"),
            root: root.clone(),
            secrets,
        }
    }

    /// `call`, on `terms`, as the request at `key` has it. How the app stands is read each time: a
    /// command goes on for long, and an app may be encrypted meanwhile, or its data key
    /// rotated.
    ///
    /// # Errors
    /// Whether the app is encrypted is not known, or the key that it takes was not given:
    /// nothing is to be written then.
    pub async fn carry(
        &self,
        key: &str,
        call: Call,
        terms: Terms,
    ) -> Result<Carried<Call>, String> {
        let Some(under) = self.in_use().await? else {
            return Ok(Carried::Plain(call));
        };
        let sealed = seal_call(&self.root, key, &call, terms, &under);
        sealed.map(Carried::Sealed).map_err(|e| e.to_string())
    }

    /// What `node` answered to the request at `key`, whose call was `asked`.
    pub async fn read(
        &self,
        key: &str,
        node: &str,
        asked: &Carried<Call>,
        called: Carried<Called>,
    ) -> Called {
        let wrong = |why: &str| {
            Called::Failed(format!(
                "the answer of node {node} cannot be relied on: {why}"
            ))
        };
        match (asked, called) {
            // Why it made none.
            (_, Carried::Plain(called @ Called::Failed(_)))
            | (Carried::Plain(_), Carried::Plain(called)) => called,
            (Carried::Sealed(_), Carried::Plain(_)) => {
                wrong("it is not encrypted, and the request was")
            }
            (Carried::Plain(_), Carried::Sealed(_)) => {
                wrong("it is encrypted, and the request was not")
            }
            (Carried::Sealed(_), Carried::Sealed(object)) => {
                let Ok(Form::Sealed { number, .. }) = sealed::peek(&object) else {
                    return wrong("it is no encrypted object");
                };
                let under = match self.keys.read(&self.secrets, number).await {
                    Ok(under) => under,
                    Err(e) => return wrong(&e.to_string()),
                };
                open_called(&self.root, key, node, object, &under).unwrap_or_else(|e| wrong(&e))
            }
        }
    }

    /// The data key in use; `None`: the app is not encrypted.
    async fn in_use(&self) -> Result<Option<DataKey>, String> {
        let app = &self.app;
        let unread = |e: StateKeyError| match e {
            StateKeyError::Bucket(NoAnswer::Denied { .. }) => format!(
                "whether {app} is encrypted in the bucket is not known: {e}. What a map is asked \
                 has keys of rows in it, so nothing is asked"
            ),
            e => format!("how {app} is encrypted in the bucket: {e}. Nothing is asked"),
        };
        let line = self.keys.current().await.map_err(unread)?;
        if line.is_none_or(|line| line.used == Use::Unused) {
            // An older line was put back, or all of the keys are gone: the floor knows.
            return match self.keys.marked().await.map_err(unread)? {
                Marked::Never => Ok(None),
                // Or an older line was put back: nothing tells the two apart.
                Marked::Sealed if line.is_some() => Err(format!(
                    "{app} is being encrypted, by its upgrade floor, and its data keys do not say \
                     so yet: run this again when `wasmkeep state seal` has ended. Nothing is asked"
                )),
                Marked::Sealed => Err(format!(
                    "{app} is encrypted in the bucket, by its upgrade floor, and its data keys \
                     are not there. Nothing is asked"
                )),
                Marked::Unclear => Err(format!(
                    "whether {app} is encrypted in the bucket is not known: its upgrade floor \
                     cannot be read. Nothing is asked"
                )),
            };
        }
        if self.secrets.is_empty() {
            return Err(format!(
                "{app} is encrypted in the bucket, and so is what its maps are asked: give its \
                 secrets key (--secrets-key). Nothing is asked"
            ));
        }
        let read = self.keys.read_current(&self.secrets).await;
        match read.map_err(unread)? {
            Some((line, key)) if line.used > Use::Unused => Ok(Some(key)),
            _ => Err(format!(
                "how {app} is encrypted in the bucket changed while it was read. Nothing is asked"
            )),
        }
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
    fn jobs_have_a_closed_wire_that_old_map_readers_do_not_read() {
        let calls = [
            json!({"job":{"op":"show","name":"nightly"}}),
            json!({"job":{"op":"pause","name":"nightly"}}),
            json!({"job":{"op":"resume","name":"nightly"}}),
            json!({"job":{"op":"run","name":"nightly","request_id":"manual-é-17"}}),
        ];
        // These are exactly the fields required by the old map decoder.
        let old_map_reads = |v: &Value| {
            text(&v["map"])
                .zip(text(&v["op"]))
                .zip(v["body"].as_str().and_then(unhex))
                .is_some()
        };
        for call in calls {
            assert!(!old_map_reads(&call));
            let wire = json!({"run":"r1","deploy":7,"within_ms":20000,"call":call});
            let body = wire.to_string().into_bytes();
            let decoded = Ask::decode(&body).expect("the job wire must be readable");
            assert_eq!(decoded.encode(), body);
            assert_eq!(carries(&body), Carries::InTheClear);
        }
        for call in [
            json!({"job":{"op":"list","name":"nightly"}}),
            json!({"job":{"op":"run","name":"nightly"}}),
            json!({"job":{"op":"show","name":"nightly","request_id":"extra"}}),
            json!({"job":{"op":"show","name":"nightly","path":"/custom"}}),
            json!({"job":{"op":"show","name":"nightly"},"map":"users","op":"check","body":""}),
            json!({"job":{"op":"show","name":"nightly"},"sealed":"00ff"}),
            json!({"job":{"op":"show","name":"nightly"},"caller":"command"}),
        ] {
            let wire = json!({"run":"r1","deploy":7,"within_ms":20000,"call":call});
            assert!(Ask::decode(wire.to_string().as_bytes()).is_none(), "{wire}");
        }
    }

    #[test]
    fn the_objects_are_what_another_version_reads() {
        let ask = Ask {
            run: "r1".into(),
            deploy: 7,
            within_ms: 20_000,
            held: vec!["kv/users".into()],
            call: Some(Carried::Plain(Call::Map {
                map: "users".into(),
                op: "check".into(),
                body: vec![0, 255],
            })),
        };
        let text = r#"{"call":{"body":"00ff","map":"users","op":"check"},"deploy":7,"held":["kv/users"],"later":1,"run":"r1","within_ms":20000}"#;
        assert_eq!(ask.encode(), text.replace(",\"later\":1", "").as_bytes());
        assert_eq!(Ask::decode(text.as_bytes()), Some(ask.clone()));
        assert_eq!(Ask::decode(&ask.encode()), Some(ask.clone()));
        let sealed = Ask {
            call: Some(Carried::Sealed(vec![0, 255])),
            ..ask.clone()
        };
        let text = r#"{"call":{"sealed":"00ff"},"deploy":7,"held":["kv/users"],"run":"r1","within_ms":20000}"#;
        assert_eq!(Ask::decode(text.as_bytes()), Some(sealed.clone()));
        assert_eq!(Ask::decode(&sealed.encode()), Some(sealed));
        let least = Ask {
            held: Vec::new(),
            call: None,
            ..ask
        };
        let text = r#"{"deploy":7,"run":"r1","within_ms":20000}"#;
        assert_eq!(Ask::decode(text.as_bytes()), Some(least.clone()));
        assert_eq!(Ask::decode(&least.encode()), Some(least));
        let plain = |called| Some(Carried::Plain(called));
        let answered = plain(Called::Answered(200, vec![0]));
        for (settled, called, more) in [
            (None, None, ""),
            (None, answered, r#","status":200,"body":"00""#),
            (
                None,
                plain(Called::Failed("why".into())),
                r#","failed":"why""#,
            ),
            (
                None,
                Some(Carried::Sealed(vec![0, 255])),
                r#","sealed":"00ff""#,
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
