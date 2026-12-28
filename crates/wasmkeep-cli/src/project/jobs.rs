//! Job declarations and their local deploy preview.

use super::{Class, Project, Source, Table, get, known_keys, string, table};
use anyhow::Context;
use chrono::{DateTime, TimeDelta};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use wasmkeep_sdk::jobs::{Cron, Zone};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Job {
    cron: Cron,
    expression: String,
    timezone: String,
    zone_at: String,
    cron_at: String,
    actor: String,
    path: String,
}

fn valid_zone(name: &str) -> bool {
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
        known_keys(src, fields, &what, &["cron", "timezone", "actor", "path"])?;
        let at =
            |field: &str| src.at(get(fields, field).map_or_else(|| key.span(), |(_, v)| v.span()));
        let required = |field: &str, example: &str| {
            let hint = format!("Write {field} = {example:?} in {what}.");
            string(src, fields, field, &what)
                .map_err(|e| format!("{e}. {hint}"))?
                .ok_or_else(|| format!("{}: {hint}", at(field)))
        };
        let expression = required("cron", "15 8 * * MON-FRI")?;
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
        if !path.starts_with('/')
            || path.starts_with("//")
            || path.contains('#')
            || path.parse::<hyper::http::uri::PathAndQuery>().is_err()
        {
            return Err(format!(
                "{}: {what} path: use a request path like /summary.",
                at("path")
            ));
        }
        jobs.insert(
            name.to_owned(),
            Job {
                cron,
                expression,
                timezone,
                zone_at,
                cron_at: at("cron"),
                actor,
                path,
            },
        );
    }
    Ok(jobs)
}

fn read_zone(root: &Path, name: &str) -> anyhow::Result<(Zone, String)> {
    if name == "UTC" {
        return Ok((Zone::utc(), format!("{:x}", Sha256::digest(b"UTC0"))));
    }
    let root = root.canonicalize()?;
    let path = root.join(name).canonicalize()?;
    anyhow::ensure!(
        path.starts_with(&root) && path.is_file(),
        "expected a file under {}",
        root.display()
    );
    let mut data = Vec::new();
    File::open(path)?
        .take(Zone::MAX_BYTES as u64 + 1)
        .read_to_end(&mut data)?;
    let zone = Zone::from_tzif(&data).map_err(anyhow::Error::msg)?;
    Ok((zone, format!("{:x}", Sha256::digest(&data))))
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
    if project.jobs.values().any(|job| job.timezone != "UTC")
        && let Some(version) = version(root)
    {
        out.push(format!("  tzdata {version}"));
    }
    for (name, job) in &project.jobs {
        let tz = &job.timezone;
        let (zone, digest) = match zones.entry(tz) {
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
            "  {name}  {}  {tz}  POST {} {}",
            job.expression
                .split_ascii_whitespace()
                .collect::<Vec<_>>()
                .join(" "),
            job.actor,
            job.path
        ));
        out.push(format!("    SHA-256 {digest}"));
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
