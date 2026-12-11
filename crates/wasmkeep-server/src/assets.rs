//! Static asset index and host-only serving (ADR 0030).
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_FILE: u64 = 25 * 1024 * 1024;
pub const MAX_TOTAL: u64 = 512 * 1024 * 1024;
pub const MAX_FILES: usize = 20_000;
pub const MAX_INDEX: usize = 8 * 1024 * 1024;
/// The first line of an assets index. Every line of an index is known to
/// its reader, so a new line needs a new header and its word (ADR 0043,
/// section 2).
pub const INDEX_HEADER: &str = "wasmkeep-assets 1";
/// The first line of an index that carries `protected` lines (#487):
/// written only for an index that has one, and only once the app's floor
/// is at 0.14 (`wasmkeep_cluster::upgrade::ASSETS_PROTECTED`). An index
/// without one keeps [`INDEX_HEADER`] and its bytes.
pub const INDEX_HEADER_PROTECTED: &str = "wasmkeep-assets 2";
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
pub fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 1024
        && !s.chars().any(|c| c.is_control() || c == '\\')
        && s.split('/').all(|p| !p.is_empty() && p != "." && p != "..")
        && !matches!(s.split('/').next(), Some("actor" | "_wasmkeep"))
}
pub fn valid_prefix(s: &str) -> bool {
    s.strip_suffix('/').is_some_and(valid_name)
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
    let mut bytes = Vec::new();
    let mut rest = s.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%' {
            bytes.push(u8::from_str_radix(std::str::from_utf8(rest.get(1..3)?).ok()?, 16).ok()?);
            rest = rest.get(3..)?;
        } else {
            bytes.push(b);
            rest = tail;
        }
    }
    String::from_utf8(bytes).ok()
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
            not_found: "front".into(),
            front_first: BTreeSet::new(),
            immutable: BTreeSet::new(),
            protected: BTreeMap::new(),
            files: BTreeMap::new(),
        }
    }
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
        let header = if self.protected.is_empty() {
            INDEX_HEADER
        } else {
            INDEX_HEADER_PROTECTED
        };
        let mut out = format!("{header}\nnot-found {}\n", self.not_found);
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
        Self::parse_inner(bytes)
            .ok_or_else(|| "invalid or noncanonical wasmkeep-assets index".to_owned())
    }
    fn parse_inner(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_INDEX {
            return None;
        }
        let mut lines = std::str::from_utf8(bytes).ok()?.lines();
        // Either header: the canonical form below allows `protected`
        // lines under the second only, and the second only with one.
        if !matches!(lines.next()?, INDEX_HEADER | INDEX_HEADER_PROTECTED) {
            return None;
        }
        let mut index = Self {
            not_found: lines.next()?.strip_prefix("not-found ")?.into(),
            ..Self::default()
        };
        for line in lines {
            let parts: Vec<_> = line.split(' ').collect();
            match parts.as_slice() {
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
    pub fn validate_rules(&self) -> Result<(), String> {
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
