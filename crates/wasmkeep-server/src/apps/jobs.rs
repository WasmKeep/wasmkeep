//! The zone and job lines of manifest 11 (ADR 0062).

use std::collections::BTreeSet;
use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
pub use wasmkeep_sdk::jobs::{Cron, Zone};

use super::Manifest;
use crate::assets::digest;

pub const MAX_JOBS: usize = 256;
pub const MAX_CRON_BYTES: usize = 256;
pub const MAX_PATH_BYTES: usize = 1024;
pub const MAX_ZONE_BYTES: usize = 128 * 1024;
pub const MAX_ATTEMPTS: u8 = 100;
pub const DEFAULT_ATTEMPTS: u8 = 12;
/// The default actor call deadline. Manifest 11 fixes it at 30 s less 5 s.
pub const MAX_TIMEOUT_SECONDS: u8 = 25;

/// One job, keyed by its name. Each named zone belongs to the version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub cron: String,
    pub timezone: String,
    pub class: String,
    pub actor: String,
    pub path: String,
    pub attempts: u8,
    pub timeout_seconds: u8,
}

/// Zone names in a project and a manifest have the same grammar.
pub fn valid_zone(name: &str) -> bool {
    name == "UTC"
        || (name.len() <= 255
            && name.contains('/')
            && !name.starts_with("right/")
            && !name.starts_with("posix/")
            && name.split('/').all(|part| {
                !part.is_empty()
                    && !part.starts_with('.')
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-+.".contains(&b))
            }))
}

pub fn valid_path(path: &str) -> bool {
    path.len() <= MAX_PATH_BYTES
        && path.starts_with('/')
        && !path.starts_with("//")
        && path.bytes().all(|b| b.is_ascii_graphic() && b != b'#')
}

pub fn valid_cron_text(text: &str) -> bool {
    text.len() <= MAX_CRON_BYTES
        && text
            .split(' ')
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_graphic()))
}

impl Job {
    pub(super) fn line(&self, name: &str) -> String {
        format!(
            "job {name} {} {} {} {} {} {} {}\n",
            STANDARD.encode(&self.cron),
            self.timezone,
            self.class,
            STANDARD.encode(&self.actor),
            self.path,
            self.attempts,
            self.timeout_seconds,
        )
    }

    fn read(fields: &str, manifest: &Manifest) -> Result<Self, &'static str> {
        let mut fields = fields.split(' ');
        let mut field = || fields.next().ok_or("missing job field");
        let text = |s: &str| String::from_utf8(STANDARD.decode(s).ok()?).ok();
        let cron = text(field()?).ok_or("invalid cron encoding")?;
        if !valid_cron_text(&cron) {
            return Err("invalid cron text");
        }
        let timezone = field()?;
        if timezone != "UTC" && !manifest.zones.contains_key(timezone) {
            return Err("missing zone");
        }
        let class = field()?;
        if class == super::FRONT {
            return Err("a front cannot receive jobs");
        }
        if !manifest.classes.contains_key(class) {
            return Err("actor class missing from this version");
        }
        if !manifest.access.get(class).is_some_and(|s| s == "internal") {
            return Err("actor class must be internal");
        }
        let actor = text(field()?).ok_or("invalid actor name encoding")?;
        wasmkeep_runtime::ActorAddress::new("app", class, &actor)
            .map_err(|_| "invalid actor address")?;
        let path = field()?;
        if !valid_path(path) {
            return Err("invalid request path");
        }
        let number = |s: &str, max| s.parse::<u8>().ok().filter(|n| (1..=max).contains(n));
        let attempts = number(field()?, MAX_ATTEMPTS).ok_or("invalid attempts")?;
        let timeout_seconds =
            number(field()?, MAX_TIMEOUT_SECONDS).ok_or("invalid timeout_seconds")?;
        if fields.next().is_some() {
            return Err("unexpected job field");
        }
        Ok(Self {
            cron,
            timezone: timezone.into(),
            class: class.into(),
            actor,
            path: path.into(),
            attempts,
            timeout_seconds,
        })
    }
}

pub(super) fn zone_line(name: &str, rules: &[u8]) -> String {
    format!("zone {name} {} {}\n", digest(rules), STANDARD.encode(rules))
}

fn read_zone(fields: &str) -> Result<Arc<[u8]>, &'static str> {
    let (hash, encoded) = fields.split_once(' ').ok_or("missing zone field")?;
    if encoded.is_empty() || !encoded.len().is_multiple_of(4) {
        return Err("invalid zone encoding");
    }
    // The last quartet can also hold a file one byte over the limit.
    let padding = usize::from(encoded.ends_with('=')) + usize::from(encoded.ends_with("=="));
    if encoded.len() / 4 * 3 - padding > MAX_ZONE_BYTES {
        return Err("zone rules exceed 128 KiB");
    }
    let rules = STANDARD
        .decode(encoded)
        .map_err(|_| "invalid zone encoding")?;
    if digest(&rules) != hash {
        return Err("zone digest mismatch");
    }
    Ok(rules.into())
}

// Even a damaged line can reach a terminal through a diagnostic.
fn label(line: &str) -> String {
    line.split_ascii_whitespace()
        .nth(1)
        .unwrap_or("?")
        .chars()
        .take(64)
        .flat_map(char::escape_default)
        .collect()
}

pub(super) fn utf8_error(prefix: &[u8]) -> String {
    let line = prefix.rsplit(|&b| b == b'\n').next().unwrap_or_default();
    match std::str::from_utf8(line) {
        Ok(line) if line.starts_with("job ") => format!("job {}: invalid UTF-8", label(line)),
        Ok(line) if line.starts_with("zone ") => format!("zone {}: invalid UTF-8", label(line)),
        _ => "manifest is not UTF-8".into(),
    }
}

/// Check only the stored form. The calendar and TZif readers can change.
pub(super) fn parse(text: &str) -> Result<Manifest, String> {
    let at = ["\nzone ", "\njob "]
        .iter()
        .filter_map(|prefix| text.find(prefix).map(|i| i + 1))
        .min()
        .unwrap_or(text.len());
    let (table, lines) = text.split_at(at);
    let mut manifest =
        Manifest::parse_table(table).ok_or("invalid manifest table or unknown line")?;
    for line in lines.lines() {
        let mut parts = line.splitn(3, ' ');
        let kind = parts.next();
        let name = parts.next().unwrap_or_default();
        let fields = parts.next().unwrap_or_default();
        match kind {
            Some("zone") => {
                if !manifest.jobs.is_empty() {
                    return Err("zone after job".into());
                }
                if name == "UTC" || !valid_zone(name) {
                    return Err(format!("zone {}: invalid zone name", label(line)));
                }
                if manifest.zones.len() >= MAX_JOBS {
                    return Err("manifest 11 exceeds 256 zones".into());
                }
                let rules = read_zone(fields).map_err(|why| format!("zone {name}: {why}"))?;
                if manifest.zones.insert(name.to_owned(), rules).is_some() {
                    return Err(format!("zone {name}: repeated zone"));
                }
            }
            Some("job") => {
                if !wasmkeep_runtime::is_identifier(name) {
                    return Err(format!("job {}: invalid job name", label(line)));
                }
                if manifest.jobs.len() >= MAX_JOBS {
                    return Err(format!("job {name}: manifest 11 exceeds 256 jobs"));
                }
                if let Some((last, _)) = manifest.jobs.last_key_value()
                    && last.as_str() >= name
                {
                    return Err(format!("job {name}: repeated or out of order after {last}"));
                }
                let job =
                    Job::read(fields, &manifest).map_err(|why| format!("job {name}: {why}"))?;
                manifest.jobs.insert(name.to_owned(), job);
            }
            _ => return Err(format!("unknown manifest line for {}", label(line))),
        }
    }
    if manifest.jobs.is_empty() {
        return Err("manifest 11 needs at least one job".into());
    }
    let used: BTreeSet<_> = manifest.jobs.values().map(|job| &job.timezone).collect();
    for name in manifest.zones.keys() {
        if !used.contains(name) {
            return Err(format!("zone {name}: unused zone"));
        }
    }
    // The writer orders both tables and gives each field a single spelling.
    if manifest.format() != text {
        return Err("noncanonical manifest table, zones or jobs".into());
    }
    Ok(manifest)
}

impl Manifest {
    /// Inspection and backup can read more than this build can run.
    pub(super) fn require_support(&self) -> Result<(), String> {
        for (name, rules) in &self.zones {
            Zone::from_tzif(rules).map_err(|why| format!("zone {name}: {why}"))?;
        }
        for (name, job) in &self.jobs {
            Cron::parse(&job.cron).map_err(|why| format!("job {name}: cron: {why}"))?;
        }
        if !wasmkeep_cluster::membership::RUNS_JOBS
            && let Some((name, _)) = self.jobs.first_key_value()
        {
            return Err(format!(
                "job {name}: this version does not run scheduled jobs"
            ));
        }
        Ok(())
    }
}
