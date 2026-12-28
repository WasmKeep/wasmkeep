//! Job declarations and their local deploy preview.

use super::{Class, DeValue, Project, Source, Table, get, known_keys, string, table};
use anyhow::Context;
use chrono::{DateTime, TimeDelta};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use wasmkeep_server::apps::jobs::{
    Cron, DEFAULT_ATTEMPTS, Job as Stored, MAX_ATTEMPTS, MAX_CRON_BYTES, MAX_JOBS, MAX_PATH_BYTES,
    MAX_TIMEOUT_SECONDS, MAX_ZONE_BYTES, RESERVED_CLASS, SCHEDULER_CLASS, Zone, valid_cron_text,
    valid_path, valid_zone,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Job {
    cron: Cron,
    pub(super) stored: Stored,
    zone_at: String,
    cron_at: String,
}

pub(super) fn parse(
    src: &Source<'_>,
    root: &Table<'_>,
    classes: &BTreeMap<String, Class>,
) -> Result<BTreeMap<String, Job>, String> {
    let mut jobs = BTreeMap::new();
    let Some(entries) =
        table(src, root, "jobs").map_err(|e| format!("{e}. Use a table like [jobs.digest]."))?
    else {
        return Ok(jobs);
    };
    for key in entries.keys() {
        if classes.contains_key(SCHEDULER_CLASS) {
            return src.err(key.span(), RESERVED_CLASS);
        }
        if jobs.len() == MAX_JOBS {
            return src.err(key.span(), format!("use at most {MAX_JOBS} jobs"));
        }
        let name = key.get_ref().as_ref();
        if !wasmkeep_runtime::is_identifier(name) {
            return src.err(
                key.span(),
                "use [jobs.name] with a name matching [a-z][a-z0-9-]{0,63}",
            );
        }
        let what = format!("[jobs.{name}]");
        let fields = table(src, entries, name)
            .map_err(|e| format!("{e}. Use {what}."))?
            .ok_or_else(|| format!("{}: use {what}", src.at(key.span())))?;
        known_keys(
            src,
            fields,
            &what,
            &[
                "cron",
                "timezone",
                "actor",
                "path",
                "attempts",
                "timeout_seconds",
            ],
        )?;
        let at =
            |field: &str| src.at(get(fields, field).map_or_else(|| key.span(), |(_, v)| v.span()));
        let required = |field: &str, example: &str| {
            let hint = format!("Write {field} = {example:?} in {what}.");
            string(src, fields, field, &what)
                .map_err(|e| format!("{e}. {hint}"))?
                .ok_or_else(|| format!("{}: {hint}", at(field)))
        };
        let number = |field: &str, default: u8, max: u8| {
            let Some((_, value)) = get(fields, field) else {
                return Ok(default);
            };
            let n = match value.get_ref() {
                DeValue::Integer(n) => n.to_string().parse::<u8>().ok(),
                _ => None,
            };
            n.filter(|n| (1..=max).contains(n)).ok_or_else(|| {
                format!(
                    "{}: {what} {field}: use an integer from 1 to {max}.",
                    at(field)
                )
            })
        };
        let attempts = number("attempts", DEFAULT_ATTEMPTS, MAX_ATTEMPTS)?;
        let timeout_seconds = number("timeout_seconds", MAX_TIMEOUT_SECONDS, MAX_TIMEOUT_SECONDS)?;
        let expression = required("cron", "15 8 * * MON-FRI")?
            .split([' ', '\t'])
            .filter(|field| !field.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        if !valid_cron_text(&expression) {
            return Err(format!(
                "{}: {what} cron: use up to {MAX_CRON_BYTES} bytes of printable ASCII.",
                at("cron")
            ));
        }
        let cron = Cron::parse(&expression).map_err(|e| {
            format!(
                "{}: {what} cron: {e}. Example: cron = \"15 8 * * MON-FRI\".",
                at("cron")
            )
        })?;
        let zone_at = at("timezone");
        let timezone = string(src, fields, "timezone", &what)
            .map_err(|e| format!("{e}. Write timezone = \"UTC\"."))?
            .unwrap_or_else(|| "UTC".into());
        if !valid_zone(&timezone) {
            return Err(format!(
                "{zone_at}: {what} timezone: use UTC or an IANA name like Europe/Paris."
            ));
        }
        let actor = required("actor", "worker/one")?;
        let Some((class, instance)) = actor.split_once('/') else {
            return Err(format!("{}: {what} actor: use CLASS/NAME.", at("actor")));
        };
        if !classes.get(class).is_some_and(|c| c.access == "internal") {
            return Err(format!(
                "{}: {what} actor: choose an existing internal class. The front cannot receive jobs.",
                at("actor")
            ));
        }
        wasmkeep_runtime::ActorAddress::new("app", class, instance)
            .map_err(|e| format!("{}: {what} actor: {e}. Use CLASS/NAME.", at("actor")))?;
        let path = required("path", "/summary")?;
        if !valid_path(&path) {
            return Err(format!(
                "{}: {what} path: use a request path like /summary with up to {MAX_PATH_BYTES} bytes of printable ASCII without spaces or #.",
                at("path")
            ));
        }
        jobs.insert(
            name.to_owned(),
            Job {
                cron,
                stored: Stored {
                    cron: expression,
                    timezone,
                    class: class.into(),
                    actor: instance.into(),
                    path,
                    attempts,
                    timeout_seconds: timeout_seconds.into(),
                },
                zone_at,
                cron_at: at("cron"),
            },
        );
    }
    Ok(jobs)
}

pub(super) fn read_zone(root: &Path, name: &str) -> anyhow::Result<(Zone, Arc<[u8]>)> {
    let root = root.canonicalize()?;
    let path = root.join(name).canonicalize()?;
    anyhow::ensure!(
        path.starts_with(&root) && path.is_file(),
        "expected a file under {}",
        root.display()
    );
    let mut data = Vec::new();
    File::open(path)?
        .take(MAX_ZONE_BYTES as u64 + 1)
        .read_to_end(&mut data)?;
    anyhow::ensure!(data.len() <= MAX_ZONE_BYTES, "zone rules exceed 128 KiB");
    let zone = Zone::from_tzif(&data).map_err(anyhow::Error::msg)?;
    Ok((zone, data.into()))
}

fn version(root: &Path) -> Option<String> {
    let mut header = String::new();
    File::open(root.join("tzdata.zi"))
        .ok()?
        .take(128)
        .read_to_string(&mut header)
        .ok()?;
    let label = header.lines().next()?.strip_prefix("# version ")?;
    (!label.is_empty()
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b)))
    .then(|| label.to_owned())
}

pub(crate) fn plan(project: &Project, root: &Path, now: i64) -> anyhow::Result<Vec<String>> {
    let mut out = vec![format!(
        "{}/{} from {}. Scheduled jobs (preview only):",
        project.tenant,
        project.name,
        project.path.display()
    )];
    let mut zones = BTreeMap::new();
    if project
        .jobs
        .values()
        .any(|job| job.stored.timezone != "UTC")
        && let Some(version) = version(root)
    {
        out.push(format!("  tzdata {version}"));
    }
    let utc = Zone::utc();
    for (name, job) in &project.jobs {
        let stored = &job.stored;
        let tz = &stored.timezone;
        out.push(format!(
            "  {name}  {}  {tz}  POST {}/{} {}  attempts {}  timeout_seconds {}",
            stored.cron,
            stored.class,
            stored.actor,
            stored.path,
            stored.attempts,
            stored.timeout_seconds
        ));
        let zone = if tz == "UTC" {
            &utc
        } else {
            let (zone, rules) = match zones.entry(tz) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(read_zone(root, tz).with_context(|| {
                        format!(
                            "{}: [jobs.{name}] timezone {tz}: install its zone data or use UTC",
                            job.zone_at
                        )
                    })?)
                }
            };
            out.push(format!(
                "    SHA-256 {}",
                wasmkeep_server::assets::digest(rules)
            ));
            zone
        };
        let mut at = now;
        for _ in 0..3 {
            at = job
                .cron
                .next(zone, at)
                .with_context(|| format!("{}: [jobs.{name}] cron has no future time in {tz}. Choose a different hour or date.", job.cron_at))?;
            let utc = DateTime::from_timestamp_millis(at).context("date out of range")?;
            let offset = zone
                .offset_seconds(at)
                .context("zone offset out of range")?;
            let local = utc
                .checked_add_signed(TimeDelta::seconds(i64::from(offset)))
                .context("local date out of range")?;
            out.push(format!(
                "    {} {tz}  {}Z",
                local.format("%FT%T"),
                utc.format("%FT%T")
            ));
        }
    }
    Ok(out)
}
