//! The zone and job lines of manifest 11 (ADR 0062).

use super::Manifest;
use crate::assets::digest;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
pub use wasmkeep_sdk::jobs::{
    Cron, DEFAULT_ATTEMPTS, DIGEST_ENCODING, Job, MAX_ATTEMPTS, MAX_CRON_BYTES, MAX_JOBS,
    MAX_PATH_BYTES, MAX_TIMEOUT_SECONDS, MAX_ZONE_BYTES, SCHEDULER_CLASS, Zone, definition_digest,
    valid_cron_text, valid_path, valid_zone,
};

const STORED_TIMEOUT_SECONDS: u16 = 3600;

/// One replacement of a version's schedules, including the exact timezone
/// bytes used by its jobs. UTC is built in and has no entry in `zones`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScheduleSet {
    pub jobs: BTreeMap<String, Job>,
    pub zones: BTreeMap<String, Arc<[u8]>>,
}

impl ScheduleSet {
    pub(super) fn select(given: Option<Self>, previous: Option<&Manifest>) -> Self {
        given.unwrap_or_else(|| {
            previous.map_or_else(Self::default, |m| Self {
                jobs: m.jobs.clone(),
                zones: m.zones.clone(),
            })
        })
    }
}

pub(super) fn line(job: &Job, name: &str, continuity: u64) -> String {
    format!(
        "job {name} {} {} {} {} {} {} {} {continuity}\n",
        STANDARD.encode(&job.cron),
        job.timezone,
        job.class,
        STANDARD.encode(&job.actor),
        job.path,
        job.attempts,
        job.timeout_seconds,
    )
}

fn read(fields: &str, manifest: &Manifest) -> Result<(Job, u64), &'static str> {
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
    wasmkeep_runtime::ActorAddress::application("app", class, &actor)
        .map_err(|_| "invalid actor address")?;
    let path = field()?;
    if !valid_path(path) {
        return Err("invalid request path");
    }
    let attempts = field()?
        .parse::<u8>()
        .ok()
        .filter(|n| (1..=MAX_ATTEMPTS).contains(n))
        .ok_or("invalid attempts")?;
    let timeout_seconds = field()?
        .parse::<u16>()
        .ok()
        .filter(|n| (1..=STORED_TIMEOUT_SECONDS).contains(n))
        .ok_or("invalid timeout_seconds")?;
    let continuity = field()?
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or("invalid continuity sequence")?;
    if fields.next().is_some() {
        return Err("unexpected job field");
    }
    Ok((
        Job {
            cron,
            timezone: timezone.into(),
            class: class.into(),
            actor,
            path: path.into(),
            attempts,
            timeout_seconds,
        },
        continuity,
    ))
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
                let (job, continuity) =
                    read(fields, &manifest).map_err(|why| format!("job {name}: {why}"))?;
                manifest.jobs.insert(name.to_owned(), job);
                manifest.job_continuity.insert(name.to_owned(), continuity);
            }
            _ => return Err(format!("unknown manifest line for {}", label(line))),
        }
    }
    // Manifest 12 says it for a `gated` class, with or without jobs.
    if manifest.jobs.is_empty() && manifest.gated.is_empty() {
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
    /// Bind every present job to the selected deploy's sequence. Inspection of
    /// an unselected version checks its stored form without inventing a seq.
    pub fn check_job_sequence(&self, sequence: u64) -> Result<(), String> {
        self.check_continuity()?;
        for (name, continuity) in &self.job_continuity {
            if *continuity > sequence {
                return Err(format!(
                    "job {name}: continuity sequence {continuity} exceeds deploy {sequence}"
                ));
            }
        }
        Ok(())
    }

    fn check_continuity(&self) -> Result<(), String> {
        if self.jobs.keys().ne(self.job_continuity.keys()) {
            return Err("job continuity names must match the job names".into());
        }
        for (name, continuity) in &self.job_continuity {
            if *continuity == 0 {
                return Err(format!("job {name}: invalid continuity sequence"));
            }
        }
        Ok(())
    }

    // Only the writer assigns continuity. The project's ScheduleSet contains
    // definitions, never deployment history supplied by a caller.
    pub(crate) fn assign_job_continuity(&mut self, previous: Option<&Self>, sequence: u64) {
        self.job_continuity = self
            .jobs
            .iter()
            .map(|(name, job)| {
                let old = previous
                    .filter(|old| {
                        old.jobs.get(name) == Some(job)
                            && (job.timezone == "UTC"
                                || old.zones.get(&job.timezone) == self.zones.get(&job.timezone))
                    })
                    .and_then(|old| old.job_continuity.get(name))
                    .copied();
                (name.clone(), old.unwrap_or(sequence))
            })
            .collect();
    }
    /// Inspection and backup can read more than this build can run.
    pub(super) fn require_support(&self) -> Result<(), String> {
        if !wasmkeep_cluster::membership::RUNS_JOBS
            && let Some((name, _)) = self.jobs.first_key_value()
        {
            return Err(format!(
                "job {name}: this version does not run scheduled jobs"
            ));
        }
        self.check_schedules()
    }

    // A writer starts with typed fields, not decoded bytes. Validate the
    // complete stored form too, so target/access edits cannot strand a kept
    // job and a malformed typed field cannot produce an unreadable version.
    pub(super) fn check_written_schedules(&self) -> Result<(), String> {
        self.check_continuity()?;
        if self.jobs.is_empty() && self.zones.is_empty() {
            return Ok(());
        }
        if self.jobs.is_empty() {
            return Err("zone rules require at least one job".into());
        }
        let encoded = self.format();
        if Self::decode(encoded.as_bytes())? != *self {
            return Err("schedule fields must preserve the typed manifest in stored form".into());
        }
        self.check_schedules()
    }

    pub(super) fn check_schedules(&self) -> Result<(), String> {
        self.check_continuity()?;
        for (name, rules) in &self.zones {
            Zone::from_tzif(rules).map_err(|why| format!("zone {name}: {why}"))?;
        }
        for (name, job) in &self.jobs {
            if !job.supported_timeout() {
                return Err(format!(
                    "job {name}: this build supports timeout_seconds from 1 to {MAX_TIMEOUT_SECONDS}"
                ));
            }
            Cron::parse(&job.cron).map_err(|why| format!("job {name}: cron: {why}"))?;
        }
        Ok(())
    }
}
