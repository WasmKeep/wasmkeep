use std::collections::BTreeMap;
use std::sync::Arc;

use super::{ROOTED_TOKEN, Writes, limits};
use crate::access::AccessRules;
use crate::actor::FRONT_CLASS as FRONT;
use crate::env::Vars;
use crate::secrets::valid_binding;

/// The origin of a trial, carried across every deploy and rollback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trial {
    pub run: String,
    pub started_ms: u64,
}

const TRIAL: &str = "wasmkeep-trial 1";

/// What the deploy pointer names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Current {
    /// Version directory id. Older releases derived it from the manifest.
    pub version: String,
    /// Deploy sequence number; increases with every change, rollbacks too.
    pub seq: u64,
    /// A version with access rules or configuration has been current
    /// (ADR 0013): written as a third field, which tools and nodes from
    /// before refuse, and kept by every later deploy and rollback.
    pub marked: bool,
    /// The app's actor state lives under its own root (ADR 0022): token
    /// `3`, which implies `marked` and which versions before 0.4.0 cannot
    /// read, so their `serve --app` and `deploy` stop. Written by every
    /// deploy and rollback of this version, and by `cluster migrate` (0.8.x
    /// and earlier; removed in 0.9.0).
    pub rooted: bool,
    /// A trial has a distinct pointer that older readers reject.
    pub trial: Option<Box<Trial>>,
}

impl Current {
    /// Reads the body of `apps/<tenant>/<app>/current`:
    /// `"<version> <seq>"`, `"<version> <seq> 2"` once marked, or
    /// `"<version> <seq> 3"` once rooted (and so marked). `None` if it is
    /// anything else, except the exact trial form below.
    pub fn parse(body: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(body).ok()?;
        if text.split_whitespace().next()? == "wasmkeep-trial" {
            let mut fields = text.strip_prefix(TRIAL)?.split_whitespace();
            let run = fields.next()?;
            if !run.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                return None;
            }
            let started_ms = fields.next()?.parse().ok()?;
            let current = Self {
                trial: Some(Box::new(Trial {
                    run: run.into(),
                    started_ms,
                })),
                version: fields.next()?.into(),
                seq: fields.next()?.parse().ok()?,
                rooted: true,
                marked: true,
            };
            return (started_ms > 0 && current.format() == text).then_some(current);
        }
        let mut parts = text.split_whitespace();
        let (Some(version), Some(seq), marked, None) = (
            parts.next(),
            parts.next().and_then(|s| s.parse().ok()),
            parts.next(),
            parts.next(),
        ) else {
            return None;
        };
        let (marked, rooted) = match marked {
            None => (false, false),
            Some("2") => (true, false),
            Some(ROOTED_TOKEN) => (true, true),
            Some(_) => return None,
        };
        Some(Self {
            version: version.to_owned(),
            seq,
            marked,
            rooted,
            trial: None,
        })
    }

    /// The stored form.
    pub fn format(&self) -> String {
        let Self {
            version,
            seq,
            marked,
            rooted,
            trial,
        } = self;
        if let Some(Trial { run, started_ms }) = trial.as_deref() {
            format!("{TRIAL} {run} {started_ms} {version} {seq}\n")
        } else if *rooted {
            format!("{version} {seq} {ROOTED_TOKEN}\n")
        } else if *marked {
            format!("{version} {seq} 2\n")
        } else {
            format!("{version} {seq}\n")
        }
    }
}

/// What `wasmkeep deploy` changes (ADR 0013).
#[derive(Default)]
pub struct Changes {
    /// The complete job and embedded timezone set: `None` preserves it,
    /// `Some(Default::default())` removes it, and `Some(set)` replaces it.
    /// Targets are validated against the resulting classes and access rules.
    pub schedules: Option<super::jobs::ScheduleSet>,
    /// Keep, replace, or remove the static assets index.
    pub assets: crate::assets::Change,
    /// Read contents back as well as checking their sizes.
    pub assets_verify: bool,
    /// The new class table; `None` keeps the current classes.
    pub classes: Option<Vec<(String, Vec<u8>)>>,
    /// `(class, spec)`: sets the class's rule (`open` removes it).
    pub access: Vec<(String, String)>,
    /// `(class, values)`: replaces the class's configuration (`None`, or
    /// no values, removes it).
    pub config: Vec<(String, Option<Vars>)>,
    /// The holds of sharded maps (`WASMKEEP_SHARD_HOLD`) that this lifts on purpose:
    /// `CLASS`, for every map that the class's new value leaves out, or `CLASS/MAP`. A
    /// deploy that would lift another is refused.
    pub lift_hold: std::collections::BTreeSet<String>,
    /// Only on this deploy (its sequence, [`Current::seq`]): refused if another one is
    /// current, for a caller that has looked at that one.
    pub only_on: Option<u64>,
    /// `(class, names)`: replaces the names the class requires among its
    /// values (ADR 0016); empty removes them.
    pub requires: Vec<(String, std::collections::BTreeSet<String>)>,
    /// `(class, limit)`: sets how long the class's actors may stay idle
    /// before they are deleted, in seconds (ADR 0028); `None` removes it.
    pub expire: Vec<(String, Option<u64>)>,
    /// `(class, mode)`: sets how the class's plain writes reach the bucket
    /// (ADR 0034). Classes not named keep theirs.
    pub writes: Vec<(String, Writes)>,
    /// `(class, entry)`: sets the class another class's actor of the same
    /// name is kept apart from at wake-up (`apart-from`, ADR 0043, section
    /// 2): another class, or [`wasmkeep_cluster::placement::APART_NONE`].
    /// `None` removes the entry, so the built-in rule applies. Classes not
    /// named keep theirs.
    pub apart: Vec<(String, Option<String>)>,
    /// `(class, entry)`: sets whether the class's actors wake spread over
    /// the live nodes (`spread`). `None` removes the entry, so the
    /// built-in rule applies. Classes not named keep theirs.
    pub spread: Vec<(String, Option<bool>)>,
    /// None preserves policies; Some replaces the complete policy set.
    pub limits: Option<limits::Policies>,
    /// The front (ADR 0023): kept by default.
    pub front: FrontChange,
    /// The front's configuration (`--front-config`): `None` keeps it,
    /// `Some(None)` (or no values) removes it.
    pub front_config: Option<Option<Vars>>,
    /// The names the front requires (`--front-requires`): `None` keeps
    /// them, an empty set removes them.
    pub front_requires: Option<std::collections::BTreeSet<String>>,
    /// Write every class's rule in the manifest, `open` included (a deploy
    /// from the project file, ADR 0026); else `open` is written as
    /// absence, as flag deploys write it.
    pub every_rule: bool,
    /// The version's connections (ADR 0032, section 3): `None` keeps the
    /// current ones, `Some` replaces them all (empty removes them).
    pub connections: Option<BTreeMap<String, Connection>>,
    /// Deploy over a current version that lost its manifest (this is then
    /// the whole next version, and nothing is kept) or a configuration (the
    /// rest is kept). `Some` holds what was there and is left out on
    /// purpose: a class, or a class whose configuration is lost (`_front`
    /// for the front). Refused while the current version can be read, and
    /// for an app without one (`apps::lost`).
    pub replace_lost: Option<Vec<String>>,
}

/// A part of a whole version (a deploy from the project file, ADR 0026):
/// its component, configuration and required names.
pub struct Part {
    pub wasm: Vec<u8>,
    /// `None` removes the part's configuration.
    pub config: Option<Vars>,
    /// Empty removes them.
    pub requires: std::collections::BTreeSet<String>,
    /// A class's idle limit in seconds (ADR 0028); `None`: never. Ignored
    /// for the front.
    pub expire: Option<u64>,
    /// How a class's plain writes reach the bucket (ADR 0034). Ignored for
    /// the front.
    pub writes: Writes,
    /// The class whose actor of the same name a class's actor is kept
    /// apart from (`apart-from`), or
    /// [`wasmkeep_cluster::placement::APART_NONE`]; `None`: the built-in
    /// rule. Ignored for the front.
    pub apart: Option<String>,
    /// Whether a class's actors wake spread over the live nodes
    /// (`spread`); `None`: the built-in rule. Ignored for the front.
    pub spread: Option<bool>,
}

impl std::fmt::Debug for Part {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Part")
            .field("wasm", &format_args!("{} bytes", self.wasm.len()))
            .field(
                "config",
                &self.config.as_ref().map(|v| v.keys().collect::<Vec<_>>()),
            )
            .field("requires", &self.requires)
            .field("expire", &self.expire)
            .field("writes", &self.writes)
            .field("apart", &self.apart)
            .field("spread", &self.spread)
            .finish()
    }
}

impl Changes {
    /// The whole version, as a project file gives it (ADR 0026): exactly
    /// these classes (`(name, rule, part)`, every rule written, `open`
    /// included), values and required names removed where a part has
    /// none, the front set or removed.
    #[must_use]
    pub fn whole(front: Option<Part>, classes: Vec<(String, String, Part)>) -> Self {
        let mut changes = Self {
            classes: Some(Vec::new()),
            schedules: Some(Default::default()),
            every_rule: true,
            assets: crate::assets::Change::Remove,
            limits: Some(Default::default()),
            ..Self::default()
        };
        for (name, access, part) in classes {
            changes.access.push((name.clone(), access));
            changes.config.push((name.clone(), part.config));
            changes.requires.push((name.clone(), part.requires));
            changes.expire.push((name.clone(), part.expire));
            changes.writes.push((name.clone(), part.writes));
            changes.apart.push((name.clone(), part.apart));
            changes.spread.push((name.clone(), part.spread));
            if let Some(table) = changes.classes.as_mut() {
                table.push((name, part.wasm));
            }
        }
        match front {
            Some(part) => {
                changes.front = FrontChange::Set(part.wasm);
                changes.front_config = Some(part.config);
                changes.front_requires = Some(part.requires);
            }
            None => changes.front = FrontChange::Remove,
        }
        changes
    }
}

/// What a deploy does with the front (ADR 0023).
#[derive(Default)]
pub enum FrontChange {
    /// The current front, if any, copied inside the bucket.
    #[default]
    Keep,
    /// This component (`--front PATH`).
    Set(Vec<u8>),
    /// None (`--no-front`): its configuration and required names go too.
    Remove,
}

impl std::fmt::Debug for FrontChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Keep => f.write_str("Keep"),
            Self::Set(bytes) => write!(f, "Set({} bytes)", bytes.len()),
            Self::Remove => f.write_str("Remove"),
        }
    }
}

impl std::fmt::Debug for Changes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let classes: Option<Vec<&str>> = self
            .classes
            .as_ref()
            .map(|c| c.iter().map(|(n, _)| n.as_str()).collect());
        let config: Vec<(&str, Option<Vec<&str>>)> = self
            .config
            .iter()
            .map(|(c, v)| {
                (
                    c.as_str(),
                    v.as_ref().map(|v| v.keys().map(String::as_str).collect()),
                )
            })
            .collect();
        f.debug_struct("Changes")
            .field("classes", &classes)
            .field("access", &self.access)
            .field("config", &config)
            .field("front", &self.front)
            .field("every_rule", &self.every_rule)
            .finish_non_exhaustive()
    }
}

/// One selected deploy and the version loaded from its immutable directory.
#[derive(Clone, Debug)]
pub struct DeployedVersion {
    /// The selected pointer; loading never rereads `current`.
    pub current: Current,
    /// The data belonging to `current.version`.
    pub version: Version,
}

/// The immutable deployment selected for a service start. Constructed from the
/// loaded version before its component and configuration fields are consumed.
#[derive(Clone)]
pub struct StartupSnapshot {
    pub(crate) current: Current,
    pub(crate) manifest: Arc<Manifest>,
}

impl std::fmt::Debug for StartupSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartupSnapshot")
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

impl DeployedVersion {
    /// Preserve the selected pointer and exact loaded manifest without reading
    /// the bucket again, even if `current` advances while components compile.
    pub fn startup_snapshot(&self) -> StartupSnapshot {
        StartupSnapshot {
            current: self.current.clone(),
            manifest: Arc::clone(&self.version.manifest),
        }
    }
}

/// What a node runs for one version (ADR 0013). Its `Debug` shows names
/// and sizes, never a configuration value.
#[derive(Clone)]
pub struct Version {
    /// The exact manifest used to load this version, including embedded zone rules.
    /// Shared by clones and deliberately omitted from `Debug`.
    pub manifest: Arc<Manifest>,
    /// Verified static assets of this version.
    pub assets: Option<crate::assets::Deployed>,
    /// Each class's component bytes.
    pub classes: Vec<(String, Vec<u8>)>,
    /// The version's access rules (classes not listed are open).
    pub access: AccessRules,
    /// Each class's plain configuration (classes not listed have none).
    pub config: BTreeMap<String, Vars>,
    /// Each class's required names (ADR 0016; classes not listed require
    /// none).
    pub requires: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Each class's idle limit in seconds (ADR 0028; classes not listed
    /// never expire).
    pub expire: BTreeMap<String, u64>,
    /// The classes whose writes are batched (ADR 0034; every other class
    /// is strict).
    pub batched: std::collections::BTreeSet<String>,
    /// The classes whose writes are acknowledged once a witness holds them
    /// (ADR 0046).
    pub peer_held: std::collections::BTreeSet<String>,
    /// The classes whose answers wait for their write to be durable (ADR
    /// 0067).
    pub gated: std::collections::BTreeSet<String>,
    /// What the version asks of placement for its own class names (ADR
    /// 0043, section 2); empty, the built-in rules alone.
    pub placing: wasmkeep_cluster::placement::Asked,
    /// Node-local ingress policies (ADR 0036).
    pub limits: limits::Policies,
    /// The version's front (ADR 0023), if it has one. Its values are not
    /// in `config` and `requires`, which hold classes only.
    pub front: Option<VersionFront>,
    /// Its connections (ADR 0032, section 3), by binding.
    pub connections: BTreeMap<String, Connection>,
}

/// A version's front as the bucket holds it. Its `Debug` shows sizes and
/// names, never a value.
#[derive(Clone)]
pub struct VersionFront {
    /// The component bytes, checked against the manifest's digest.
    pub wasm: Vec<u8>,
    /// Its plain configuration (`_front.config`).
    pub config: Vars,
    /// The names it requires among its values.
    pub requires: std::collections::BTreeSet<String>,
}

impl std::fmt::Debug for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let classes: Vec<(&str, usize)> = self
            .classes
            .iter()
            .map(|(n, b)| (n.as_str(), b.len()))
            .collect();
        let config: Vec<(&str, Vec<&str>)> = self
            .config
            .iter()
            .map(|(c, v)| (c.as_str(), v.keys().map(String::as_str).collect()))
            .collect();
        f.debug_struct("Version")
            .field("classes", &classes)
            .field("access", &self.access)
            .field("config", &config)
            .field(
                "front",
                &self.front.as_ref().map(|f| {
                    (
                        f.wasm.len(),
                        f.config.keys().map(String::as_str).collect::<Vec<_>>(),
                    )
                }),
            )
            .finish()
    }
}

impl std::fmt::Debug for VersionFront {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VersionFront")
            .field("wasm", &self.wasm.len())
            .field("config", &self.config.keys().collect::<Vec<_>>())
            .field("requires", &self.requires)
            .finish()
    }
}

/// A `.config` object's text: one `NAME='value'` line per name, sorted.
/// [`crate::env::parse`] reads it back unchanged: it removes one pair of
/// quotes and interprets nothing inside, and values have no line breaks.
#[must_use]
pub fn format_config(vars: &Vars) -> String {
    vars.iter().map(|(n, v)| format!("{n}='{v}'\n")).collect()
}

/// Parses a `.config` object: an `--env` file's format, at most
/// [`crate::env::MAX_FILE`] bytes. The error is `<line>: <problem>`, never
/// a value.
pub(super) fn parse_config(bytes: &[u8]) -> Result<Vars, String> {
    if bytes.len() as u64 > crate::env::MAX_FILE {
        return Err(format!(" larger than {} bytes", crate::env::MAX_FILE));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| " not UTF-8".to_owned())?;
    crate::env::parse(text)
}

/// A version's manifest: its classes, their access rules and
/// configuration digests, and the version before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// One file per named zone. UTC has no file (ADR 0062).
    pub zones: BTreeMap<String, std::sync::Arc<[u8]>>,
    /// Scheduled jobs in name order.
    pub jobs: BTreeMap<String, super::jobs::Job>,
    /// Publication sequence at the start of each continuous job definition.
    pub job_continuity: BTreeMap<String, u64>,
    /// SHA-256 of the canonical static assets index (format 7).
    pub assets: Option<String>,
    /// The version that was current when this one was deployed.
    pub previous: Option<String>,
    /// Class name -> SHA-256 of its component.
    pub classes: BTreeMap<String, String>,
    /// SHA-256 of the front's component (`front main <sha256>`, ADR 0023):
    /// written in format 3 only, so a version without a front keeps its
    /// bytes and id.
    pub front: Option<String>,
    /// Class name -> its access rule in canonical form
    /// ([`AccessRules::spec`]); open classes are not listed.
    pub access: BTreeMap<String, String>,
    /// Class name (or `_front`, with a front) -> SHA-256 of its `.config`
    /// object.
    pub config: BTreeMap<String, String>,
    /// Class name (or `_front`, with a front) -> the names it requires among its values (ADR 0016):
    /// a class missing one refuses its events.
    pub requires: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Class name -> how long its actors may stay idle before they are
    /// deleted, in seconds (`expire <class> <secs>`, ADR 0028): written in
    /// format 4 only, so a version without one keeps its bytes and id.
    pub expire: BTreeMap<String, u64>,
    /// Classes whose writes are batched (`writes <class> batched`, ADR
    /// 0034, section 15): written in format 5 only. `strict`, the default,
    /// is written as absence, said or not, so a version of strict classes
    /// keeps its format, bytes and id.
    pub batched: std::collections::BTreeSet<String>,
    /// Classes whose writes are acknowledged once a witness holds them
    /// (`writes <class> peer-held`, ADR 0046): written in format 9 only,
    /// so a version without one keeps its format, bytes and id.
    pub peer_held: std::collections::BTreeSet<String>,
    /// Classes whose answers wait for their write to be durable
    /// (`writes <class> gated`, ADR 0067): written in format 12 only, so a
    /// version without one keeps its format, bytes and id.
    pub gated: std::collections::BTreeSet<String>,
    /// What the version asks of placement for its own class names (ADR
    /// 0043, section 2): `apart <class> <other>` (`-` for none) and
    /// `spread <class> on|off`, written in format 8 only. A class without
    /// a line takes the built-in rule, so a version that says nothing
    /// keeps its format, bytes and id, and a node of 0.8 still reads it.
    pub placing: wasmkeep_cluster::placement::Asked,
    /// Node-local ingress policies (ADR 0036).
    pub limits: limits::Policies,
    /// The version's connections by binding name (`connection <binding>
    /// <kind> <pool> <max-rows> <max-bytes> <class,...>`, ADR 0032, section
    /// 3): written in format 10 only, so a version without one keeps its
    /// format, bytes and id. The URL is a secret and never in the manifest.
    pub connections: BTreeMap<String, Connection>,
}

/// The connection kinds this version carries (ADR 0032, section 2); any
/// other is refused by name.
pub const CONNECTION_KINDS: &[&str] = &["postgres", "redis", "mysql", "nats", "s3"];
/// At most this many connections in a version (ADR 0032, section 3).
pub const MAX_CONNECTIONS: usize = 8;
/// A binding's pool when the file says nothing (ADR 0032, section 7).
pub const DEFAULT_POOL: u32 = 5;
/// The largest `pool` a version may ask for; a node holds at most its own
/// per-binding limit whatever the version asks (ADR 0032, section 7).
pub const MAX_POOL: u32 = 1024;
/// The row cap of an answer, and the most a binding may ask for (ADR
/// 0032, section 8).
pub const MAX_ROWS: u64 = 10_000;
/// The byte cap of an answer, and the most a binding may ask for (ADR
/// 0032, section 8).
pub const MAX_BYTES: u64 = 8 * 1024 * 1024;
/// How long a transaction across calls lives from its `begin` when the
/// binding says nothing (ADR 0032, section 6), in milliseconds.
pub const DEFAULT_TRANSACTION_TIMEOUT_MS: u32 = 5_000;
/// The most `transaction-timeout-ms` may ask for (ADR 0032, section 6).
pub const MAX_TRANSACTION_TIMEOUT_MS: u32 = 10_000;

/// One connection of a version (ADR 0032, section 3): what kind, who may
/// use it and its caps. Its URL is the app's `_connection` secret of the
/// same name, or a node's own value; never here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    /// One of [`CONNECTION_KINDS`].
    pub kind: String,
    /// The S3 provider enforces the signed upload length.
    pub signed_size: bool,
    /// The S3 provider enforces both conditional PUT headers.
    pub conditional_writes: bool,
    /// Connections per node, 1 to [`MAX_POOL`].
    pub pool: u32,
    /// Rows in an answer, 1 to [`MAX_ROWS`].
    pub max_rows: u64,
    /// Bytes for a body or answer, up to [`Self::byte_limit`].
    pub max_bytes: u64,
    /// The classes that may use it, and `_front` for the front; never
    /// empty.
    pub classes: std::collections::BTreeSet<String>,
    /// `read-only` (PostgreSQL and MySQL, from 0.15): a standby preferred
    /// when the URL lists one, the session read-only, and `exec` and `batch`
    /// refused before anything is sent. Written as a trailing `read-only`
    /// token only when set, so a line without it keeps its bytes.
    pub read_only: bool,
    /// `pooler` (PostgreSQL only, from 0.15): the binding's URL reaches a
    /// pooler in this mode. Written as a trailing `pooler=<mode>` token
    /// only when set.
    pub pooler: Option<Pooler>,
    /// `mode` (Redis only, from 0.15): how the binding reaches its server.
    /// `None` is one server (or the first of the URL's hosts that opens).
    /// Written as a trailing `mode=<mode>` token only when set, followed
    /// in sentinel mode by `master=<name>`.
    pub mode: Option<RedisMode>,
    /// `transaction-timeout-ms` (PostgreSQL only, from 0.15): how long a
    /// transaction across calls lives from its `begin`, 1 to
    /// [`MAX_TRANSACTION_TIMEOUT_MS`]; `None` is
    /// [`DEFAULT_TRANSACTION_TIMEOUT_MS`]. Written as a trailing
    /// `transaction-timeout-ms=<ms>` token only when set.
    pub transaction_timeout_ms: Option<u32>,
    /// `pool-total` (from 0.16, ADR 0055): the most connections the nodes
    /// of the app hold for the binding, all together, 1 to
    /// [`MAX_POOL_TOTAL`]; `pool` is then each node's ceiling. Written as
    /// the line's last token, `pool-total=<n>`, only when
    /// set.
    pub pool_total: Option<u32>,
    /// `allow-connection` (from 0.16, #627): the only addresses the
    /// binding may connect to, checked as well as the node's policy,
    /// never instead (its URL's hosts, its sentinels and the primary they
    /// name, a cluster's nodes). Empty: the node's policy alone. In name
    /// order, each once, at most [`MAX_ALLOW_CONNECTION`], each in its one
    /// spelling ([`AllowConnection::is_canonical`]). Written as
    /// `allow-connection=<a>,<b>` before `pool-total`, only when set.
    pub allow_connection: Vec<AllowConnection>,
}

/// The largest `pool-total` a binding may state (ADR 0055, section 1).
pub const MAX_POOL_TOTAL: u32 = wasmkeep_cluster::pool_total::MAX_TOTAL;

/// The most entries a binding's `allow-connection` may list.
pub const MAX_ALLOW_CONNECTION: usize = 16;

pub use crate::connect::AllowConnection;

/// Reads a binding's `allow-connection` as a manifest line writes it
/// (`10.0.0.0/24,[10.0.0.5/32]:6379`): `None` unless every entry parses,
/// is in its one spelling, and they are in name order, each once, 1 to
/// [`MAX_ALLOW_CONNECTION`] of them.
#[must_use]
pub fn allow_connection_from_text(text: &str) -> Option<Vec<AllowConnection>> {
    let mut out = Vec::new();
    let mut last: Option<&str> = None;
    for entry in text.split(',') {
        if last.is_some_and(|l| l >= entry) {
            return None;
        }
        last = Some(entry);
        let parsed: AllowConnection = entry.parse().ok()?;
        if !parsed.is_canonical(entry) {
            return None;
        }
        out.push(parsed);
    }
    (1..=MAX_ALLOW_CONNECTION)
        .contains(&out.len())
        .then_some(out)
}

/// A binding's `allow-connection` as a manifest line writes it: each
/// entry's one spelling, in name order, each once.
#[must_use]
pub fn allow_connection_text(allow: &[AllowConnection]) -> String {
    let mut entries: Vec<String> = allow.iter().map(ToString::to_string).collect();
    entries.sort();
    entries.dedup();
    entries.join(",")
}

/// How a Redis binding reaches its servers (`mode` on a binding; ADR
/// 0032, section 4).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RedisMode {
    /// A Redis or Valkey cluster: the URL's hosts are seeds, the slot map
    /// comes from the cluster, each command goes to its key's primary and
    /// redirects are followed.
    Cluster,
    /// Redis or Valkey Sentinel: the URL's hosts are sentinels, asked in
    /// order for the address of the primary they know as `master`; every
    /// call goes to that primary.
    Sentinel {
        /// The name the sentinels monitor the primary under (`master` on
        /// a binding), [`RedisMode::valid_master`].
        master: String,
    },
}

/// The longest name of a primary a binding may ask sentinels for.
pub const MAX_MASTER_NAME: usize = 64;

impl RedisMode {
    /// Its name in the project file and on the manifest line.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Cluster => "cluster",
            Self::Sentinel { .. } => "sentinel",
        }
    }

    /// The name of the primary the sentinels are asked for, in sentinel
    /// mode.
    #[must_use]
    pub fn master(&self) -> Option<&str> {
        match self {
            Self::Cluster => None,
            Self::Sentinel { master } => Some(master),
        }
    }

    /// The mode a name gives without a primary's name (`cluster`), or
    /// `None`.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "cluster" => Some(Self::Cluster),
            _ => None,
        }
    }

    /// Whether `name` may name a primary on a manifest line: 1 to
    /// [`MAX_MASTER_NAME`] bytes of ASCII letters, digits, `.`, `_` and
    /// `-`, so that it is one token of the line and never needs quoting.
    #[must_use]
    pub fn valid_master(name: &str) -> bool {
        (1..=MAX_MASTER_NAME).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    }
}

/// The mode of a pooler between the node and PostgreSQL (`pooler` on a
/// binding, ADR 0032, section 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Pooler {
    /// PgBouncer's `pool_mode = transaction`, or a pooler that, like it,
    /// lends a server connection for one transaction at a time: unnamed
    /// statements only, no `DISCARD ALL` between calls, and only the
    /// startup parameters such a pooler passes.
    Transaction,
}

impl Pooler {
    /// Its name in the project file and on the manifest line.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Transaction => "transaction",
        }
    }

    /// The mode a name gives, or `None`.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "transaction" => Some(Self::Transaction),
            _ => None,
        }
    }
}

impl Connection {
    /// The largest body a binding of this kind accepts.
    #[must_use]
    pub fn byte_limit(kind: &str) -> u64 {
        if kind == "s3" {
            16 * 1024 * 1024
        } else {
            MAX_BYTES
        }
    }

    /// Checks one connection on its own (`binding` names it in the
    /// error): its name, kind and caps and a non-empty list of classes.
    /// Whether its classes exist is the version's to say.
    ///
    /// # Errors
    /// What is wrong, naming the binding.
    pub fn check(&self, binding: &str) -> Result<(), String> {
        if !valid_binding(binding) {
            return Err(format!(
                "connection {binding:?}: a binding name is [a-z][a-z0-9_]{{0,31}} (no `-`)"
            ));
        }
        if !CONNECTION_KINDS.contains(&self.kind.as_str()) {
            return Err(format!(
                "connection {binding}: unknown kind `{}`; this version carries {}",
                self.kind,
                CONNECTION_KINDS.join(", ")
            ));
        }
        if !(1..=MAX_POOL).contains(&self.pool) {
            return Err(format!(
                "connection {binding}: pool must be 1 to {MAX_POOL}"
            ));
        }
        if !(1..=MAX_ROWS).contains(&self.max_rows) {
            return Err(format!(
                "connection {binding}: max-rows must be 1 to {MAX_ROWS}, the default"
            ));
        }
        if self.kind != "s3" && (self.signed_size || self.conditional_writes) {
            return Err(format!(
                "connection {binding}: signed-size and conditional-writes apply to s3 only"
            ));
        }
        let bytes = Self::byte_limit(&self.kind);
        if !(1..=bytes).contains(&self.max_bytes) {
            return Err(format!(
                "connection {binding}: max-bytes must be 1 to {bytes}, the default"
            ));
        }
        if self.classes.is_empty() {
            return Err(format!(
                "connection {binding}: classes must name at least one class or `{FRONT}`"
            ));
        }
        if self.read_only && !matches!(self.kind.as_str(), "postgres" | "mysql") {
            return Err(format!(
                "connection {binding}: read-only applies to a postgres or mysql connection only"
            ));
        }
        if self.pooler.is_some() && self.kind != "postgres" {
            return Err(format!(
                "connection {binding}: pooler applies to a postgres connection only"
            ));
        }
        if let Some(ms) = self.transaction_timeout_ms {
            if self.kind != "postgres" {
                return Err(format!(
                    "connection {binding}: transaction-timeout-ms applies to a postgres connection only"
                ));
            }
            if !(1..=MAX_TRANSACTION_TIMEOUT_MS).contains(&ms) {
                return Err(format!(
                    "connection {binding}: transaction-timeout-ms must be 1 to {MAX_TRANSACTION_TIMEOUT_MS}"
                ));
            }
        }
        if self.mode.is_some() && self.kind != "redis" {
            return Err(format!(
                "connection {binding}: mode applies to a redis connection only"
            ));
        }
        if let Some(master) = self.mode.as_ref().and_then(RedisMode::master)
            && !RedisMode::valid_master(master)
        {
            return Err(format!(
                "connection {binding}: the master name is 1 to {MAX_MASTER_NAME} letters, digits, \
                 `.`, `_` or `-`"
            ));
        }
        if self.allow_connection.len() > MAX_ALLOW_CONNECTION {
            return Err(format!(
                "connection {binding}: allow-connection lists at most {MAX_ALLOW_CONNECTION} \
                 entries"
            ));
        }
        let mut last: Option<String> = None;
        for entry in &self.allow_connection {
            let text = entry.to_string();
            if !entry.is_canonical(&text) {
                return Err(format!(
                    "connection {binding}: allow-connection {text}: an address is set past the \
                     prefix; write the range's first address"
                ));
            }
            if last.as_ref().is_some_and(|l| *l >= text) {
                return Err(format!(
                    "connection {binding}: allow-connection lists its entries in name order, \
                     each once"
                ));
            }
            last = Some(text);
        }
        if let Some(total) = self.pool_total {
            if !(1..=MAX_POOL_TOTAL).contains(&total) {
                return Err(format!(
                    "connection {binding}: pool-total must be 1 to {MAX_POOL_TOTAL}"
                ));
            }
            // A part is never below what a node needs (ADR 0055, section
            // 3): 2 for a binding several classes share.
            if total < 2 && self.classes.len() > 1 {
                return Err(format!(
                    "connection {binding}: pool-total must be at least 2 when several classes \
                     share it (each holds at most its bound - 1)"
                ));
            }
            if self.pool > total {
                return Err(format!(
                    "connection {binding}: pool ({}) is the most one node holds and cannot be \
                     above pool-total ({total})",
                    self.pool
                ));
            }
        }
        // Each class of a shared binding holds at most `pool - 1`
        // connections (ADR 0032, section 7): a pool of 1 would leave none.
        if self.pool < 2 && self.classes.len() > 1 {
            return Err(format!(
                "connection {binding}: pool must be at least 2 when several classes share it \
                 (each holds at most pool - 1)"
            ));
        }
        Ok(())
    }

    /// Its manifest line, every field written, classes in name order.
    fn line(&self, binding: &str) -> String {
        let classes: Vec<&str> = self.classes.iter().map(String::as_str).collect();
        let mut keys = String::new();
        if self.read_only {
            keys.push_str(" read-only");
        }
        if let Some(pooler) = self.pooler {
            keys.push_str(" pooler=");
            keys.push_str(pooler.name());
        }
        if let Some(ms) = self.transaction_timeout_ms {
            keys.push_str(" transaction-timeout-ms=");
            keys.push_str(&ms.to_string());
        }
        if let Some(mode) = &self.mode {
            keys.push_str(" mode=");
            keys.push_str(mode.name());
            if let Some(master) = mode.master() {
                keys.push_str(" master=");
                keys.push_str(master);
            }
        }
        if self.signed_size {
            keys.push_str(" signed-size=true");
        }
        if self.conditional_writes {
            keys.push_str(" conditional-writes=true");
        }
        if !self.allow_connection.is_empty() {
            keys.push_str(" allow-connection=");
            keys.push_str(&allow_connection_text(&self.allow_connection));
        }
        if let Some(total) = self.pool_total {
            keys.push_str(" pool-total=");
            keys.push_str(&total.to_string());
        }
        format!(
            "connection {binding} {} {} {} {} {}{keys}\n",
            self.kind,
            self.pool,
            self.max_rows,
            self.max_bytes,
            classes.join(",")
        )
    }

    /// How long a transaction across calls on this binding lives from its
    /// `begin` (ADR 0032, section 6).
    #[must_use]
    pub fn transaction_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(u64::from(
            self.transaction_timeout_ms
                .unwrap_or(DEFAULT_TRANSACTION_TIMEOUT_MS)
                .min(MAX_TRANSACTION_TIMEOUT_MS),
        ))
    }

    /// Reads a `connection` line: `(binding, connection)`, or `None` if it
    /// is not exactly one, every number in its canonical form, and the
    /// keys of 0.15 after the classes, each at most once, in the order
    /// [`Self::line`] writes them.
    fn from_line(line: &str) -> Option<(String, Self)> {
        let mut parts = line.split(' ');
        let (
            Some("connection"),
            Some(binding),
            Some(kind),
            Some(pool),
            Some(rows),
            Some(bytes),
            Some(classes),
        ) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        )
        else {
            return None;
        };
        // Each key at most once, in the order `line` writes them; an
        // unknown token refuses the line.
        let mut next = parts.next();
        let read_only = next == Some("read-only");
        if read_only {
            next = parts.next();
        }
        let pooler = match next.and_then(|t| t.strip_prefix("pooler=")) {
            Some(mode) => {
                next = parts.next();
                Some(Pooler::named(mode)?)
            }
            None => None,
        };
        let number = |text: &str| -> Option<u64> {
            let canonical = !text.is_empty()
                && text.bytes().all(|b| b.is_ascii_digit())
                && !text.starts_with('0');
            canonical.then(|| text.parse().ok()).flatten()
        };
        let transaction_timeout_ms =
            match next.and_then(|t| t.strip_prefix("transaction-timeout-ms=")) {
                Some(ms) => {
                    next = parts.next();
                    Some(u32::try_from(number(ms)?).ok()?)
                }
                None => None,
            };
        let mode = match next.and_then(|t| t.strip_prefix("mode=")) {
            // `mode=sentinel` is always followed by its primary's name.
            Some("sentinel") => {
                let master = parts.next()?.strip_prefix("master=")?;
                next = parts.next();
                Some(RedisMode::Sentinel {
                    master: master.to_owned(),
                })
            }
            Some(mode) => {
                next = parts.next();
                Some(RedisMode::named(mode)?)
            }
            None => None,
        };
        let signed_size = next == Some("signed-size=true");
        if signed_size {
            next = parts.next();
        }
        let conditional_writes = next == Some("conditional-writes=true");
        if conditional_writes {
            next = parts.next();
        }
        // Fail closed: an entry that does not read, or is not in its one
        // spelling and order, refuses the line (and the manifest).
        let allow_connection = match next.and_then(|t| t.strip_prefix("allow-connection=")) {
            Some(list) => {
                next = parts.next();
                allow_connection_from_text(list)?
            }
            None => Vec::new(),
        };
        let pool_total = match next.and_then(|t| t.strip_prefix("pool-total=")) {
            Some(total) => {
                next = parts.next();
                Some(u32::try_from(number(total)?).ok()?)
            }
            None => None,
        };
        if next.is_some() {
            return None;
        }
        let mut set = std::collections::BTreeSet::new();
        let mut last: Option<&str> = None;
        for class in classes.split(',') {
            // In name order, each once: one spelling per version.
            if class.is_empty() || last.is_some_and(|l| l >= class) {
                return None;
            }
            last = Some(class);
            set.insert(class.to_owned());
        }
        let connection = Self {
            kind: kind.to_owned(),
            pool: u32::try_from(number(pool)?).ok()?,
            max_rows: number(rows)?,
            max_bytes: number(bytes)?,
            classes: set,
            read_only,
            pooler,
            mode,
            transaction_timeout_ms,
            pool_total,
            signed_size,
            conditional_writes,
            allow_connection,
        };
        connection.check(binding).ok()?;
        Some((binding.to_owned(), connection))
    }
}

impl Manifest {
    /// How `class` writes in this version.
    pub(super) fn writes(&self, class: &str) -> Writes {
        if self.batched.contains(class) {
            Writes::Batched
        } else if self.peer_held.contains(class) {
            Writes::PeerHeld
        } else if self.gated.contains(class) {
            Writes::Gated
        } else {
            Writes::Strict
        }
    }
    fn table(classes: &BTreeMap<String, String>) -> String {
        classes
            .iter()
            .map(|(n, d)| format!("class {n} {d}\n"))
            .collect()
    }

    /// Compare the contents of two versions, including job lines and their
    /// rule bytes. The previous version and directory id do not count.
    #[must_use]
    pub fn identity(&self) -> String {
        let mut out = Self::table(&self.classes);
        if let Some(digest) = &self.front {
            out.push_str(&format!("front main {digest}\n"));
        }
        if let Some(digest) = &self.assets {
            out.push_str(&format!("assets {digest}\n"));
        }
        for (class, spec) in &self.access {
            out.push_str(&format!("access {class} {spec}\n"));
        }
        for (class, digest) in &self.config {
            out.push_str(&format!("config {class} {digest}\n"));
        }
        for (class, names) in &self.requires {
            for name in names {
                out.push_str(&format!("requires {class} {name}\n"));
            }
        }
        for (class, secs) in &self.expire {
            out.push_str(&format!("expire {class} {secs}\n"));
        }
        for class in &self.batched {
            out.push_str(&format!("writes {class} batched\n"));
        }
        for class in &self.peer_held {
            out.push_str(&format!("writes {class} peer-held\n"));
        }
        for class in &self.gated {
            out.push_str(&format!("writes {class} gated\n"));
        }
        for (name, policy) in &self.limits {
            out.push_str(&policy.line(name));
        }
        for (class, other) in &self.placing.apart {
            out.push_str(&format!("apart {class} {other}\n"));
        }
        for (class, on) in &self.placing.spread {
            let on = if *on { "on" } else { "off" };
            out.push_str(&format!("spread {class} {on}\n"));
        }
        for (binding, connection) in &self.connections {
            out.push_str(&connection.line(binding));
        }
        for (name, rules) in &self.zones {
            out.push_str(&super::jobs::zone_line(name, rules));
        }
        for (name, job) in &self.jobs {
            out.push_str(&super::jobs::line(
                job,
                name,
                self.job_continuity.get(name).copied().unwrap_or(0),
            ));
        }
        out
    }

    /// 12 with a `gated` class (ADR 0067), whatever else it has;
    /// 11 with a scheduled job (ADR 0062),
    /// 10 with a connection (ADR 0032, section 3); 9 with a `peer-held`
    /// class (ADR 0046); 8 with a per-class placement
    /// key (ADR 0043, section 2), the first number behind the upgrade
    /// floor; 7 with static assets;
    /// 6 with ingress policies (ADR 0036); 5 with a batched class (ADR
    /// 0034); 4 with an idle limit (ADR
    /// 0028); 3 with a front, or an explicit `open` rule (ADR 0023); else 1
    /// when there are neither rules nor configuration (the form from before
    /// ADR 0013, kept as the minimal one), else 2.
    #[must_use]
    pub fn format_number(&self) -> u8 {
        if !self.gated.is_empty() {
            12
        } else if !self.jobs.is_empty() {
            11
        } else if !self.connections.is_empty() {
            10
        } else if !self.peer_held.is_empty() {
            9
        } else if !self.placing.is_empty() {
            8
        } else if self.assets.is_some() {
            7
        } else if !self.limits.is_empty() {
            6
        } else if !self.batched.is_empty() {
            5
        } else if !self.expire.is_empty() {
            4
        } else if self.front.is_some() || self.access.values().any(|s| s == "open") {
            3
        } else if self.access.is_empty() && self.config.is_empty() && self.requires.is_empty() {
            1
        } else {
            2
        }
    }

    pub(super) fn format(&self) -> String {
        let mut out = format!("wasmkeep-manifest {}\n", self.format_number());
        if let Some(p) = &self.previous {
            out.push_str(&format!("previous {p}\n"));
        }
        out.push_str(&self.identity());
        out
    }

    /// Decode a deploy manifest without contacting or mutating the app.
    pub fn parse(text: &str) -> Option<Self> {
        Self::decode(text.as_bytes()).ok()
    }

    /// Read stored bytes for inspection or backup. A job error names the job.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let text = std::str::from_utf8(bytes)
            .map_err(|e| super::jobs::utf8_error(&bytes[..e.valid_up_to()]))?;
        // Manifest 12 has every line of 11, its jobs included.
        if let Some(number @ ("11" | "12")) = text
            .lines()
            .next()
            .and_then(|l| l.strip_prefix("wasmkeep-manifest "))
        {
            if bytes.len() > super::MAX_MANIFEST {
                return Err(format!("manifest {number} exceeds 1 MiB"));
            }
            return super::jobs::parse(text);
        }
        Self::parse_table(text).ok_or_else(|| "invalid manifest".into())
    }

    pub(super) fn parse_table(text: &str) -> Option<Self> {
        let mut lines = text.lines();
        let format = match lines.next()? {
            "wasmkeep-manifest 1" => 1,
            "wasmkeep-manifest 2" => 2,
            "wasmkeep-manifest 3" => 3,
            "wasmkeep-manifest 4" => 4,
            "wasmkeep-manifest 5" => 5,
            "wasmkeep-manifest 6" => 6,
            "wasmkeep-manifest 7" => 7,
            "wasmkeep-manifest 8" => 8,
            "wasmkeep-manifest 9" => 9,
            "wasmkeep-manifest 10" => 10,
            "wasmkeep-manifest 11" => 11,
            "wasmkeep-manifest 12" => 12,
            _ => return None,
        };
        let mut manifest = Self {
            zones: BTreeMap::new(),
            jobs: BTreeMap::new(),
            job_continuity: BTreeMap::new(),
            assets: None,
            previous: None,
            classes: BTreeMap::new(),
            front: None,
            access: BTreeMap::new(),
            config: BTreeMap::new(),
            requires: BTreeMap::new(),
            expire: BTreeMap::new(),
            batched: std::collections::BTreeSet::new(),
            peer_held: std::collections::BTreeSet::new(),
            gated: std::collections::BTreeSet::new(),
            placing: Default::default(),
            limits: Default::default(),
            connections: BTreeMap::new(),
        };
        for line in lines {
            // A connection (ADR 0032, section 3), once per binding.
            if line.starts_with("connection ") {
                let (binding, connection) = Connection::from_line(line)?;
                if format < 10 || manifest.connections.insert(binding, connection).is_some() {
                    return None;
                }
                continue;
            }
            if line.starts_with("limit ") {
                if format < 6 {
                    return None;
                }
                let (name, policy) = limits::Policy::from_line(line)?;
                if manifest.limits.insert(name, policy).is_some() {
                    return None;
                }
                limits::validate(&manifest.limits).ok()?;
                continue;
            }
            // `access` keeps the rest of the line: names may hold spaces.
            if format >= 2
                && let Some(rest) = line.strip_prefix("access ")
            {
                let (class, spec) = rest.split_once(' ')?;
                // Format 3 also says `open` (ADR 0023), which earlier
                // formats write as absence.
                if format >= 3 && spec == "open" && !class.is_empty() {
                    manifest.access.insert(class.to_owned(), spec.to_owned());
                    continue;
                }
                let mut check = AccessRules::default();
                check.replace(class, spec).ok()?;
                if class.is_empty() || check.spec(class).as_deref() != Some(spec) {
                    return None; // open, or not canonical
                }
                manifest.access.insert(class.to_owned(), spec.to_owned());
                continue;
            }
            let mut parts = line.split_whitespace();
            match (parts.next(), parts.next(), parts.next(), parts.next()) {
                (Some("assets"), Some(d), None, None)
                    if format >= 7
                        && manifest.assets.is_none()
                        && crate::assets::valid_digest(d) =>
                {
                    manifest.assets = Some(d.into());
                }
                (Some("previous"), Some(v), None, None) => manifest.previous = Some(v.to_owned()),
                // Only app classes can supply components.
                (Some("class"), Some(n), Some(d), None) if wasmkeep_runtime::is_identifier(n) => {
                    manifest.classes.insert(n.to_owned(), d.to_owned());
                }
                // At most one front, named `main`.
                (Some("front"), Some("main"), Some(d), None)
                    if format >= 3 && manifest.front.is_none() =>
                {
                    manifest.front = Some(d.to_owned());
                }
                (Some("config"), Some(n), Some(d), None) if format >= 2 => {
                    manifest.config.insert(n.to_owned(), d.to_owned());
                }
                // A class's idle limit (ADR 0028), once per class.
                (Some("expire"), Some(n), Some(secs), None)
                    if format >= 4 && !manifest.expire.contains_key(n) =>
                {
                    let secs: u64 = secs.parse().ok()?;
                    if !(wasmkeep_cluster::expiry::MIN_IDLE_SECS
                        ..=wasmkeep_cluster::expiry::MAX_IDLE_SECS)
                        .contains(&secs)
                    {
                        return None;
                    }
                    manifest.expire.insert(n.to_owned(), secs);
                }
                // A batched class (ADR 0034), once per class. `strict` is
                // never written: it is the absence of the line.
                (Some("writes"), Some(n), Some("batched"), None)
                    if format >= 5 && !manifest.batched.contains(n) =>
                {
                    manifest.batched.insert(n.to_owned());
                }
                // A class acknowledged on a witness (ADR 0046), once per
                // class, never also batched. Manifest 10 has every line of
                // 9.
                (Some("writes"), Some(n), Some("peer-held"), None)
                    if format >= 9 && !manifest.peer_held.contains(n) =>
                {
                    manifest.peer_held.insert(n.to_owned());
                }
                // A class whose answers wait for their write (ADR 0067),
                // once per class, in no other mode.
                (Some("writes"), Some(n), Some("gated"), None)
                    if format >= 12 && !manifest.gated.contains(n) =>
                {
                    manifest.gated.insert(n.to_owned());
                }
                // A class kept apart from another's actor of the same name
                // (ADR 0043, section 2), once per class: a class, or `-`.
                (Some("apart"), Some(n), Some(o), None)
                    if format >= 8 && !manifest.placing.apart.contains_key(n) =>
                {
                    manifest.placing.apart.insert(n.to_owned(), o.to_owned());
                }
                // A class said to spread or not, once per class.
                (Some("spread"), Some(n), Some(on @ ("on" | "off")), None)
                    if format >= 8 && !manifest.placing.spread.contains_key(n) =>
                {
                    manifest.placing.spread.insert(n.to_owned(), on == "on");
                }
                (Some("requires"), Some(n), Some(name), None)
                    if format >= 2 && crate::env::valid_name(name) =>
                {
                    manifest
                        .requires
                        .entry(n.to_owned())
                        .or_default()
                        .insert(name.to_owned());
                }
                _ => return None,
            }
        }
        if format == 7 && manifest.assets.is_none() {
            return None;
        }
        // Format 8 says it for a placement line, and its lines name the
        // version's own classes, each in one pair at most.
        if format == 8 && manifest.placing.is_empty() {
            return None;
        }
        // Format 9 says it for a `peer-held` class, and a class has one
        // mode of writes.
        if format == 9 && manifest.peer_held.is_empty()
            // Format 10 says it for a connection, at most eight of them.
            || format == 10 && manifest.connections.is_empty()
            || manifest.connections.len() > MAX_CONNECTIONS
            || manifest
                .peer_held
                .iter()
                .any(|c| manifest.batched.contains(c))
            // Format 12 says it for a `gated` class, which has one mode.
            || format == 12 && manifest.gated.is_empty()
            || manifest
                .gated
                .iter()
                .any(|c| manifest.batched.contains(c) || manifest.peer_held.contains(c))
        {
            return None;
        }
        manifest
            .placing
            .check(|c| manifest.classes.contains_key(c))
            .ok()?;
        let known = |c: &String| manifest.classes.contains_key(c);
        // The front's scope holds values and required names, never a rule,
        // and only beside a `front` line.
        let scoped = |c: &String| known(c) || (manifest.front.is_some() && c == FRONT);
        if !manifest.access.keys().all(known)
            || !manifest.expire.keys().all(known)
            || !manifest.batched.iter().all(known)
            || !manifest.peer_held.iter().all(known)
            || !manifest.gated.iter().all(known)
            || !manifest.config.keys().all(scoped)
            || !manifest.requires.keys().all(scoped)
            || !manifest
                .connections
                .values()
                .all(|c| c.classes.iter().all(scoped))
        {
            return None;
        }
        Some(manifest)
    }
}
