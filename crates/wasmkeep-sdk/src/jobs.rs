//! Scheduled job calculations. All instants are Unix milliseconds.
//! The caller supplies both the time and the zone rules.

mod cron;
mod posix;
mod rules;
mod zone;

pub use cron::Cron;
pub use rules::*;
pub use zone::Zone;

#[cfg(test)]
mod calendar_tests;
#[cfg(test)]
mod model;

pub const SCHEDULER_CLASS: &str = "wk-jobs";
pub const SCHEDULER_NAME: &str = "main";
pub const RESERVED_CLASS: &str = "Class wk-jobs is reserved for scheduled jobs. Rename the class.";
pub const MAX_JOBS: usize = 256;
pub const MAX_CRON_BYTES: usize = 256;
pub const MAX_PATH_BYTES: usize = 1024;
pub const MAX_ZONE_BYTES: usize = 128 * 1024;
pub const MAX_ATTEMPTS: u8 = 100;
pub const DEFAULT_ATTEMPTS: u8 = 12;
/// What this build can run within the event deadline.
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
    pub timeout_seconds: u16,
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
    pub fn supported_timeout(&self) -> bool {
        (1..=u16::from(MAX_TIMEOUT_SECONDS)).contains(&self.timeout_seconds)
    }
}

pub const CONTROL: &str = "/wasmkeep-jobs/v1/";
pub const TIMEOUT_HEADER: &str = "x-wasmkeep-job-timeout";

/// One platform request. The job definitions use the same framing in SQLite.
/// The host supplies the app name. The component gets its tenant from the host.
pub fn apply_body(
    app: &str,
    sequence: u64,
    jobs: &std::collections::BTreeMap<String, Job>,
    zones: &std::collections::BTreeMap<String, std::sync::Arc<[u8]>>,
) -> Vec<u8> {
    let mut w = crate::wire::Writer::default();
    w.bytes(app.as_bytes())
        .u64(sequence)
        .u64(zones.len() as u64);
    for (name, data) in zones {
        w.bytes(name.as_bytes()).bytes(data);
    }
    for (name, job) in jobs {
        w.bytes(name.as_bytes()).bytes(&job.encode());
    }
    w.finish()
}

impl Job {
    fn encode(&self) -> Vec<u8> {
        let mut w = crate::wire::Writer::default();
        for s in [
            &self.cron,
            &self.timezone,
            &self.class,
            &self.actor,
            &self.path,
        ] {
            w.bytes(s.as_bytes());
        }
        w.u64(self.attempts.into()).u64(self.timeout_seconds.into());
        w.finish()
    }
}

#[cfg(feature = "actor")]
pub mod scheduler;
