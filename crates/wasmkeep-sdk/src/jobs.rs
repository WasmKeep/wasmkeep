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

pub const SCHEDULER_CLASS: &str = "_jobs";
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

pub const HOST_JOB: &str = "WASMKEEP_HOST_JOB";
pub const JOB_NOT_SENT: &str = "job version changed before dispatch";
pub const SEQUENCE_HEADER: &str = "x-wasmkeep-job-sequence";

/// Supported continuity, job and zone framing in a stored scheduler digest.
pub const DIGEST_ENCODING: i64 = 2;

/// Shown by both the host deploy check and the scheduler.
pub fn recovery(name: &str, reason: &str) -> String {
    format!(
        "{reason}. Check the deploy and node version. Use actor restore _jobs/{name} from a matching backup, then apply again."
    )
}

/// The host selects the job by the actor's own name. Only an explicit
/// absence means removal. A missing host value stops the event.
pub fn current_job(app: &str, sequence: u64, definition: Option<(u64, &Job, &[u8])>) -> String {
    let mut w = crate::wire::Writer::default();
    w.bytes(app.as_bytes()).u64(sequence);
    let mut bytes = w.finish();
    bytes.extend(definition_bytes(definition));
    crate::wire::hex(&bytes)
}

fn definition_bytes(definition: Option<(u64, &Job, &[u8])>) -> Vec<u8> {
    let mut w = crate::wire::Writer::default();
    if let Some((continuity, job, zone)) = definition {
        w.u64(continuity).bytes(&job.encode()).bytes(zone);
    }
    w.finish()
}

/// The stored scheduler identity, shared by guest execution and restore checks.
/// An explicit absence has an empty digest, not the hash of an empty payload.
pub fn definition_digest(definition: Option<(u64, &Job, &[u8])>) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    match definition {
        Some(_) => Sha256::digest(definition_bytes(definition)).to_vec(),
        None => Vec::new(),
    }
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
