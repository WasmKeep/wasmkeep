//! Static asset index and host-only serving (ADR 0030).
mod site;
pub use site::Site;

use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_FILE: u64 = 25 * 1024 * 1024;
pub const MAX_TOTAL: u64 = 512 * 1024 * 1024;
pub const MAX_FILES: usize = 20_000;
pub const MAX_INDEX: usize = 8 * 1024 * 1024;
/// The first line of an assets index. Every line of an index is known to
/// its reader, so a new line needs a new header and a gate (ADR 0043,
/// section 2).
pub const INDEX_HEADER: &str = "wasmkeep-assets 1";
/// The legacy form with protected names (#487).
pub const INDEX_HEADER_PROTECTED: &str = "wasmkeep-assets 2";
/// Site rules require the 0.30 gate, with or without protected names.
pub const INDEX_HEADER_SITE: &str = "wasmkeep-assets 3";
/// At most this many `protected` lines: the oldest are dropped first
/// ([`Index::trim_protected`]).
pub const MAX_PROTECTED: usize = 20_000;

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub fn valid_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn valid_segments(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 1024
        && !s.chars().any(|c| c.is_control() || c == '\\')
        && s.split('/').all(|p| !p.is_empty() && p != "." && p != "..")
}
pub fn valid_name(s: &str) -> bool {
    valid_segments(s) && !reserved_path(s)
}
fn reserved_path(path: &str) -> bool {
    matches!(path.split('/').next(), Some("actor" | "_wasmkeep"))
}
pub fn valid_prefix(s: &str) -> bool {
    s.strip_suffix('/').is_some_and(valid_name)
}
fn checked_path(raw: &str) -> Option<String> {
    if raw.to_ascii_lowercase().contains("%2f") {
        return None;
    }
    let path = decode(raw.strip_prefix('/')?)?;
    let name = path.strip_suffix('/').unwrap_or(&path);
    (path.is_empty() || valid_segments(name)).then_some(path)
}
fn request_path(raw: &str) -> Option<String> {
    checked_path(raw).filter(|path| !reserved_path(path))
}
fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"._~/-".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
fn decode(s: &str) -> Option<String> {
    crate::http::percent_decode(s)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Content {
    pub digest: String,
    pub size: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    pub content_type: String,
    pub identity: Content,
    pub br: Option<Content>,
    pub gzip: Option<Content>,
}
impl File {
    pub fn contents(&self) -> impl Iterator<Item = &Content> {
        std::iter::once(&self.identity)
            .chain(self.br.iter())
            .chain(self.gzip.iter())
    }
}
/// A name an earlier version served under an `immutable` prefix, and
/// that this index does not serve so with the same bytes (#487): browsers
/// may hold `digest` for it for a year, so a later deploy must not give
/// the name other bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Protected {
    /// The `seq` of the last version that served the name immutable:
    /// the order in which [`Index::trim_protected`] drops entries.
    pub seq: u64,
    /// The identity digest it was served with.
    pub digest: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    /// Absent in forms 1 and 2. Only a new scan or deploy supplies defaults.
    pub site: Option<Box<Site>>,
    pub not_found: String,
    pub front_first: BTreeSet<String>,
    pub immutable: BTreeSet<String>,
    /// Never taken from a deploy's caller: the deploy computes it from
    /// the previous index ([`carry`]).
    pub protected: BTreeMap<String, Protected>,
    pub files: BTreeMap<String, File>,
}
impl Default for Index {
    fn default() -> Self {
        Self {
            site: None,
            not_found: "front".into(),
            front_first: BTreeSet::new(),
            immutable: BTreeSet::new(),
            protected: BTreeMap::new(),
            files: BTreeMap::new(),
        }
    }
}
/// `2 added, 1 changed`, of the entries of two maps; nothing if they are the same.
fn counts<K: Ord, V: PartialEq>(old: &BTreeMap<K, V>, new: &BTreeMap<K, V>) -> Option<String> {
    let added = new.keys().filter(|k| !old.contains_key(*k)).count();
    let removed = old.keys().filter(|k| !new.contains_key(*k)).count();
    let same = |(k, v): &(&K, &V)| new.get(*k).is_none_or(|n| n == *v);
    let changed = old.len() - old.iter().filter(same).count();
    let said: Vec<_> = [(added, "added"), (changed, "changed"), (removed, "removed")]
        .into_iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, what)| format!("{n} {what}"))
        .collect();
    (!said.is_empty()).then(|| said.join(", "))
}

fn protected_line(name: &str, p: &Protected) -> String {
    format!("protected {} {} {}\n", p.seq, encode(name), p.digest)
}
impl Index {
    /// Whether `name` is under one of this index's `immutable` prefixes.
    pub fn is_immutable(&self, name: &str) -> bool {
        self.immutable.iter().any(|p| name.starts_with(p))
    }
    pub fn bytes(&self) -> Vec<u8> {
        let header = if self.site.is_some() {
            INDEX_HEADER_SITE
        } else if self.protected.is_empty() {
            INDEX_HEADER
        } else {
            INDEX_HEADER_PROTECTED
        };
        let mut out = format!("{header}\nnot-found {}\n", self.not_found);
        if let Some(site) = &self.site {
            site.write(&mut out);
        }
        for p in &self.front_first {
            out.push_str(&format!("front-first {}\n", encode(p)));
        }
        for p in &self.immutable {
            out.push_str(&format!("immutable {}\n", encode(p)));
        }
        for (name, p) in &self.protected {
            out.push_str(&protected_line(name, p));
        }
        for (name, file) in &self.files {
            out.push_str(&format!("file {} {}", encode(name), file.content_type));
            for (encoding, content) in [
                ("identity", Some(&file.identity)),
                ("br", file.br.as_ref()),
                ("gzip", file.gzip.as_ref()),
            ] {
                if let Some(c) = content {
                    out.push_str(&format!(" {encoding}:{}:{}", c.digest, c.size));
                }
            }
            out.push('\n');
        }
        out.into_bytes()
    }
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        if let Some(version) = bytes
            .split(|b| *b == b'\n')
            .next()
            .and_then(|line| std::str::from_utf8(line).ok())
            .and_then(|line| line.strip_prefix("wasmkeep-assets "))
            .and_then(|n| n.parse::<u32>().ok())
            && version > 3
        {
            return Err(format!("unsupported wasmkeep-assets {version} index"));
        }
        Self::parse_inner(bytes)
            .ok_or_else(|| "invalid or noncanonical wasmkeep-assets index".to_owned())
    }
    fn parse_inner(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_INDEX {
            return None;
        }
        let mut lines = std::str::from_utf8(bytes).ok()?.lines();
        if !matches!(
            lines.next()?,
            INDEX_HEADER | INDEX_HEADER_PROTECTED | INDEX_HEADER_SITE
        ) {
            return None;
        }
        let mut index = Self {
            not_found: lines.next()?.strip_prefix("not-found ")?.into(),
            ..Self::default()
        };
        for line in lines {
            let parts: Vec<_> = line.split(' ').collect();
            match parts.as_slice() {
                ["html-extension", flag] if index.site.is_none() => {
                    index.site = Some(Box::new(Site::new(flag.parse().ok()?)));
                }
                ["header", path, key, value] => {
                    index
                        .site
                        .as_mut()?
                        .header(&decode(path)?, &decode(key)?, &decode(value)?)
                        .ok()?;
                }
                ["redirect", from, to, status] => {
                    index
                        .site
                        .as_mut()?
                        .redirect(&decode(from)?, &decode(to)?, status.parse().ok()?)
                        .ok()?;
                }
                ["front-first", p] => {
                    if !index.front_first.insert(decode(p)?) {
                        return None;
                    }
                }
                ["immutable", p] => {
                    if !index.immutable.insert(decode(p)?) {
                        return None;
                    }
                }
                ["protected", seq, name, digest] => {
                    let p = Protected {
                        seq: seq.parse().ok()?,
                        digest: (*digest).into(),
                    };
                    if index.protected.insert(decode(name)?, p).is_some() {
                        return None;
                    }
                }
                ["file", name, mime, variants @ ..] => {
                    let mut cs = variants.iter();
                    let identity = parse_content(cs.next()?, "identity")?;
                    let mut file = File {
                        content_type: (*mime).into(),
                        identity,
                        br: None,
                        gzip: None,
                    };
                    for c in cs {
                        if c.starts_with("br:") && file.br.is_none() {
                            file.br = Some(parse_content(c, "br")?);
                        } else if c.starts_with("gzip:") && file.gzip.is_none() {
                            file.gzip = Some(parse_content(c, "gzip")?);
                        } else {
                            return None;
                        }
                    }
                    if index.files.insert(decode(name)?, file).is_some() {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        index.validate().ok()?;
        (index.bytes() == bytes).then_some(index)
    }
    /// What is another in this index than in `old`, a line each: counts and the names of
    /// rules, never a value. What a deploy carries for itself is not among it.
    pub(crate) fn changes_from(&self, old: &Self) -> Vec<String> {
        let mut out = Vec::new();
        out.extend(counts(&old.files, &self.files).map(|n| format!("files: {n}")));
        let none = Site::new(false);
        let site = |index: &Self| index.site.as_deref().unwrap_or(&none).clone();
        out.extend(site(self).changes_from(&site(old)));
        let rules: Vec<_> = [
            ("not-found", old.not_found != self.not_found),
            ("front-first", old.front_first != self.front_first),
            ("immutable", old.immutable != self.immutable),
        ]
        .into_iter()
        .filter_map(|(name, other)| other.then_some(name))
        .collect();
        if !rules.is_empty() {
            out.push(format!("rules: {} changed", rules.join(", ")));
        }
        out
    }

    pub fn html_extension(&self) -> bool {
        self.site.as_ref().is_some_and(|site| site.html_extension)
    }

    pub fn validate_rules(&self) -> Result<(), String> {
        if let Some(site) = &self.site {
            site.check_files(self)?;
        }
        if !matches!(self.not_found.as_str(), "front" | "spa" | "404") {
            return Err("not-found must be front, spa or 404".into());
        }
        for p in self.front_first.iter().chain(&self.immutable) {
            if !valid_prefix(p) {
                return Err(format!(
                    "invalid assets prefix {p:?}: must name whole segments and end in /"
                ));
            }
        }
        Ok(())
    }
    pub fn validate(&self) -> Result<(), String> {
        self.validate_rules()?;
        if self.files.len() > MAX_FILES {
            return Err("more than 20,000 asset files".into());
        }
        if self.protected.len() > MAX_PROTECTED {
            return Err(format!("more than {MAX_PROTECTED} protected asset names"));
        }
        for (name, p) in &self.protected {
            if !valid_name(name) || !valid_digest(&p.digest) {
                return Err(format!("invalid protected asset name {name:?}"));
            }
        }
        let mut total = 0_u64;
        let mut sizes = BTreeMap::new();
        for (name, file) in &self.files {
            if !valid_name(name) {
                return Err(format!("invalid asset name {name:?}"));
            }
            if file.content_type.is_empty()
                || !file.content_type.is_ascii()
                || file
                    .content_type
                    .bytes()
                    .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
                || !file.content_type.contains('/')
            {
                return Err(format!("invalid content type for {name}"));
            }
            for c in file.contents() {
                if !valid_digest(&c.digest) || c.size > MAX_FILE {
                    return Err(format!("invalid content digest or size for {name}"));
                }
                if sizes
                    .insert(&c.digest, c.size)
                    .is_some_and(|old| old != c.size)
                {
                    return Err("one digest has conflicting sizes".into());
                }
            }
            total = total
                .checked_add(file.identity.size)
                .ok_or("assets size overflow")?;
        }
        if total > MAX_TOTAL {
            return Err("assets exceed 512 MiB".into());
        }
        if self.not_found == "spa" && !self.files.contains_key("index.html") {
            return Err("spa requires root index.html".into());
        }
        if self.bytes().len() > MAX_INDEX {
            return Err("assets index exceeds 8 MiB".into());
        }
        Ok(())
    }
}
impl Index {
    /// Drops the oldest `protected` entries (lowest `seq`, then name)
    /// until at most [`MAX_PROTECTED`] remain and the index fits in
    /// [`MAX_INDEX`]. Returns how many were dropped and the highest `seq`
    /// among them, for the deploy's warning.
    pub fn trim_protected(&mut self) -> Option<(usize, u64)> {
        let mut size = self.bytes().len();
        let mut order: Vec<(u64, String)> = self
            .protected
            .iter()
            .map(|(n, p)| (p.seq, n.clone()))
            .collect();
        order.sort();
        let mut dropped = 0;
        let mut last = 0;
        for (seq, name) in order {
            if self.protected.len() <= MAX_PROTECTED && size <= MAX_INDEX {
                break;
            }
            if let Some(p) = self.protected.remove(&name) {
                size -= protected_line(&name, &p).len();
                dropped += 1;
                last = seq;
            }
        }
        (dropped > 0).then_some((dropped, last))
    }
}

/// The names `new` must keep the bytes of, given `old`, the index of the
/// version it replaces, whose `seq` is `seq` (#487): `old`'s own
/// protected names, and the names `old` served under its `immutable`
/// prefixes; less those `new` serves under its own prefixes with the
/// same bytes (they are protected while it is current, and carried from
/// it by the next deploy). Entries carried from `old.protected` keep
/// their `seq`.
///
/// # Errors
/// A name `new` serves with other bytes than one of those, or than `old`
/// had for a name under one of `new`'s prefixes: the refusal.
pub fn carry(old: &Index, new: &Index, seq: u64) -> Result<BTreeMap<String, Protected>, String> {
    let mut set = old.protected.clone();
    for (name, file) in &old.files {
        if old.is_immutable(name) {
            set.insert(
                name.clone(),
                Protected {
                    seq,
                    digest: file.identity.digest.clone(),
                },
            );
        }
    }
    for (name, file) in &new.files {
        let kept = set.get(name).map(|p| &p.digest).or_else(|| {
            if new.is_immutable(name) {
                old.files.get(name).map(|f| &f.identity.digest)
            } else {
                None
            }
        });
        if kept.is_some_and(|d| d != &file.identity.digest) {
            return Err(format!("immutable asset {name:?} changed contents"));
        }
    }
    set.retain(|name, p| {
        !(new.is_immutable(name)
            && new
                .files
                .get(name)
                .is_some_and(|f| f.identity.digest == p.digest))
    });
    Ok(set)
}
fn parse_content(s: &str, encoding: &str) -> Option<Content> {
    let (e, rest) = s.split_once(':')?;
    let (digest, size) = rest.split_once(':')?;
    (e == encoding).then_some(Content {
        digest: digest.into(),
        size: size.parse().ok()?,
    })
}
#[derive(Clone, Debug)]
pub struct Bundle {
    pub index: Index,
    pub contents: BTreeMap<String, Vec<u8>>,
}
#[derive(Default, Debug)]
pub enum Change {
    #[default]
    Keep,
    Set(Bundle),
    Remove,
}

#[cfg(test)]
#[path = "assets_tests.rs"]
mod tests;

mod serving;
pub use serving::{Cache, Deployed, State};

/// Default process budget for embedders using ActorConfig directly.
pub fn default_cache() -> std::sync::Arc<Cache> {
    static CACHE: std::sync::LazyLock<std::sync::Arc<Cache>> =
        std::sync::LazyLock::new(|| Cache::new(1024 * 1024 * 1024));
    CACHE.clone()
}

mod local;
pub use local::Local;
