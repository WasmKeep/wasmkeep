//! The job lines at the end of a deploy manifest (ADR 0062).

use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
pub use wasmkeep_sdk::jobs::{Cron, Zone};

use super::Manifest;

/// One job, keyed by its name. Keep the spelling of the cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub cron: String,
    pub timezone: String,
    pub rules: Arc<[u8]>,
    pub class: String,
    pub actor: String,
    pub path: String,
}

/// The only zone that needs no installed file.
pub const UTC: &[u8] = b"UTC0";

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
    path.starts_with('/')
        && !path.starts_with("//")
        && !path.contains('#')
        && path.parse::<http::uri::PathAndQuery>().is_ok()
}

impl Job {
    pub fn digest(&self) -> String {
        format!("{:x}", Sha256::digest(&self.rules))
    }

    pub(super) fn line(&self, name: &str) -> String {
        format!(
            "job {name} {} {} {} {} {} {} {}\n",
            STANDARD.encode(&self.cron),
            self.timezone,
            self.digest(),
            self.class,
            STANDARD.encode(&self.actor),
            self.path,
            STANDARD.encode(&self.rules),
        )
    }

    fn read(fields: &str, manifest: &Manifest) -> Result<Self, &'static str> {
        let mut fields = fields.split(' ');
        let mut field = || fields.next().ok_or("missing job field");
        let text = |s: &str| String::from_utf8(STANDARD.decode(s).ok()?).ok();
        let cron = text(field()?).ok_or("invalid cron encoding")?;
        Cron::parse(&cron)?;
        let timezone = field()?;
        if !valid_zone(timezone) {
            return Err("invalid time zone name");
        }
        let digest = field()?;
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
        let rules = field()?;
        if fields.next().is_some() {
            return Err("unexpected job field");
        }
        if rules.len() > Zone::MAX_BYTES.div_ceil(3) * 4 {
            return Err("zone rules exceed 128 KiB");
        }
        let rules = STANDARD
            .decode(rules)
            .map_err(|_| "invalid zone encoding")?;
        let job = Self {
            cron,
            timezone: timezone.into(),
            class: class.into(),
            actor,
            path: path.into(),
            rules: rules.into(),
        };
        if job.digest() != digest {
            return Err("zone digest mismatch");
        }
        if timezone == "UTC" {
            if job.rules.as_ref() != UTC {
                return Err("expected UTC0 rules for UTC");
            }
        } else {
            Zone::from_tzif(&job.rules)?;
        }
        Ok(job)
    }
}

// Even an invalid job line can reach a terminal through a diagnostic.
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
        _ => "manifest is not UTF-8".into(),
    }
}

/// Read the table first, then check every job against that exact table.
/// Compare with the writer to reject ambiguous tables and alternate encodings.
pub(super) fn parse(text: &str) -> Result<Manifest, String> {
    let at = text.find("\njob ").map_or(text.len(), |i| i + 1);
    let (table, lines) = text.split_at(at);
    // If the job keyword itself was damaged, the last table line can
    // still name the job.
    let first = label(
        lines
            .lines()
            .next()
            .or_else(|| table.lines().next_back())
            .unwrap_or_default(),
    );
    let invalid = || format!("job {first}: invalid manifest table or unknown line");
    let mut manifest = Manifest::parse_table(table).ok_or_else(invalid)?;
    if lines.is_empty() {
        return Err("manifest 11 needs at least one job".into());
    }
    for line in lines.lines() {
        let mut parts = line.splitn(3, ' ');
        let kind = parts.next();
        let name = parts.next().unwrap_or_default();
        if kind != Some("job") || !wasmkeep_runtime::is_identifier(name) {
            return Err(format!(
                "job {first}: unknown line or invalid job name {}",
                label(line)
            ));
        }
        if let Some((last, _)) = manifest.jobs.last_key_value()
            && last.as_str() >= name
        {
            return Err(format!("job {name}: repeated or out of order after {last}"));
        }
        let job = Job::read(parts.next().unwrap_or_default(), &manifest)
            .map_err(|why| format!("job {name}: {why}"))?;
        manifest.jobs.insert(name.to_owned(), job);
    }
    if manifest.format() != text {
        return Err(invalid());
    }
    Ok(manifest)
}
