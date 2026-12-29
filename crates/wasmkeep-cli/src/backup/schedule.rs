//! One writer per app. A pending ID is durable before create makes its first request.
use super::*;
use std::{
    fs::{self, File},
    io::Write,
    path::Path,
    time::{Duration, Instant},
};

#[derive(Debug, Args)]
pub struct Schedule {
    /// Local directory for this app's lock and state.
    #[arg(long)]
    state: PathBuf,
    /// Print how old the last verified backup is, and exit. Needs only --state.
    #[arg(long, conflicts_with_all = ["daily_utc", "every_hours", "keep_days", "metrics_file", "bucket", "app", "to", "to_env", "files", "history"])]
    status: bool,
    /// Fail status if the last verified backup is older than this, in hours.
    #[arg(long, default_value_t = 26, value_parser = clap::value_parser!(u32).range(1..))]
    alert_after_hours: u32,
    /// One app, TENANT/APP.
    #[arg(long, required_unless_present = "status", value_parser = crate::parse_app)]
    app: Option<(String, String)>,
    /// Source s3://BUCKET[/PREFIX]. Uses the process environment.
    #[arg(long, required_unless_present = "status")]
    bucket: Option<String>,
    /// Archive s3://BUCKET[/PREFIX]. Use a prefix just for this app.
    #[arg(long, required_unless_present = "status")]
    to: Option<String>,
    /// Archive AWS_* settings.
    #[arg(long)]
    to_env: Option<PathBuf>,
    #[command(flatten)]
    secrets: crate::SecretsKeyArgs,
    /// Copy each actor's head or all retained history.
    #[arg(long, value_enum, default_value = "head")]
    history: History,
    /// Run once a day at this UTC time.
    #[arg(long, value_name = "HH:MM", value_parser = daily, conflicts_with = "every_hours",
        required_unless_present_any = ["status", "every_hours"])]
    daily_utc: Option<u64>,
    /// Run at fixed intervals from midnight UTC on 1970-01-01.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..=24))]
    every_hours: Option<u32>,
    /// Write node_exporter metrics here after each change.
    #[arg(long)]
    metrics_file: Option<PathBuf>,
    /// Prune older runs only after a full verification.
    #[arg(long, value_name = "N", requires = "prune_env", value_parser = clap::value_parser!(u32).range(1..))]
    keep_days: Option<u32>,
    /// Separate archive settings with DELETE access.
    #[arg(long, requires = "keep_days")]
    prune_env: Option<PathBuf>,
}

fn daily(s: &str) -> Result<u64, String> {
    use chrono::Timelike;
    chrono::NaiveTime::parse_from_str(s, "%H:%M")
        .ok()
        .filter(|t| t.format("%H:%M").to_string() == s)
        .map(|t| u64::from(t.num_seconds_from_midnight()))
        .ok_or_else(|| "expected a UTC time from 00:00 to 23:59".into())
}

fn now() -> anyhow::Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs())
}
fn utc(seconds: u64) -> anyhow::Result<String> {
    Ok(chrono::DateTime::from_timestamp(seconds.try_into()?, 0)
        .context("invalid time")?
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

// The deadline is also a high water mark. Never rewind it on a clock correction.
struct Slots {
    period: u64,
    offset: u64,
}
impl Slots {
    fn next(&self, time: u64) -> u64 {
        let slot = time - time % self.period + self.offset;
        if slot > time {
            slot
        } else {
            slot + self.period
        }
    }
}

fn replace(path: &Path, bytes: &[u8], public: bool) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    #[cfg(unix)]
    if public {
        use std::os::unix::fs::PermissionsExt;
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o644))?;
    }
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

fn read_state(path: &Path) -> anyhow::Result<Value> {
    let state: Value = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(state["version"] == 1, "unknown backup state version");
    number(&state, "next")?;
    text(&state, "identity")?;
    if !state["last_verified"].is_null() {
        number(&state, "last_verified")?;
    }
    if !state[COPY_BEGAN].is_null() {
        number(&state, COPY_BEGAN)?;
    }
    match text(&state, "result")? {
        "waiting" => ensure!(state["last_verified"].is_null(), "invalid initial state"),
        "pending" | "failed" | "verified" => {
            safe_id(text(&state, "id")?)?;
            number(&state, "slot")?;
            ensure!(
                state["result"] != "verified" || state["last_verified"].is_number(),
                "missing verification time"
            );
        }
        _ => bail!("unknown backup result"),
    }
    Ok(state)
}

/// Of the state: when the copy of the last verified run began. How old the backup is counts from
/// there, and not from `last_verified`, when its check ended: that may be days later, and a run is
/// no newer for being checked again.
const COPY_BEGAN: &str = "copy_began";

fn at(state: &Value, field: &str) -> anyhow::Result<String> {
    state[field]
        .as_u64()
        .map(utc)
        .transpose()
        .map(|s| s.unwrap_or_else(|| "never".into()))
}

impl Schedule {
    fn metrics(&self, state: &Value) -> anyhow::Result<()> {
        let Some(path) = &self.metrics_file else {
            return Ok(());
        };
        let (tenant, app) = self.app.as_ref().context("missing app")?;
        let labels = format!("tenant={},app={}", json!(tenant), json!(app));
        let output = format!(
            "wasmkeep_backup_verified_copy_timestamp_seconds{{{labels}}} {}\nwasmkeep_backup_alert_after_seconds{{{labels}}} {}\n",
            state[COPY_BEGAN].as_u64().unwrap_or(0),
            u64::from(self.alert_after_hours) * 3600
        );
        replace(path, output.as_bytes(), true).context("writing backup metrics")
    }

    fn create_args(&self) -> anyhow::Result<Create> {
        let app = self.app.clone().context("missing app")?;
        Ok(Create {
            app: Some(app),
            all: false,
            bucket: self.bucket.clone().context("missing bucket")?,
            to: self.to.clone().context("missing destination")?,
            to_env: self.to_env.clone(),
            secrets: self.secrets.clone(),
            history: self.history,
            require_continuous: None,
            history_retention_secs: 3600,
            cache: None,
            endpoint: None,
        })
    }

    fn pruner(
        &self,
        create: &Create,
        stores: &CreateStores,
    ) -> anyhow::Result<Option<(Store, u32)>> {
        use object_store::aws::AmazonS3ConfigKey as C;
        let Some((file, days)) = self.prune_env.as_ref().zip(self.keep_days) else {
            return Ok(None);
        };
        let settings = Settings::read(file)?;
        let builder = settings.builder()?;
        let id = builder
            .get_config_value(&C::AccessKeyId)
            .context("missing prune access key")?;
        ensure!(
            !id.is_empty()
                && builder
                    .get_config_value(&C::SecretAccessKey)
                    .is_some_and(|s| !s.is_empty())
                && builder
                    .get_config_value(&C::SkipSignature)
                    .is_none_or(|v| v == "false")
                && stores
                    .writer
                    .builder()?
                    .get_config_value(&C::AccessKeyId)
                    .as_ref()
                    != Some(&id)
                && Settings::environment()
                    .builder()?
                    .get_config_value(&C::AccessKeyId)
                    .as_ref()
                    != Some(&id),
            "--prune-env needs its own archive credentials"
        );
        let (store, _, origin) = configured_settled(
            &create.to,
            &settings,
            Some(crate::parse_bucket(&create.bucket)?.0),
            None,
        )?;
        ensure!(
            origin == stores.dest_endpoint,
            "prune endpoint differs from archive"
        );
        Ok(Some((store, days)))
    }
}

struct Job {
    create: Create,
    source: Store,
    sp: String,
    dest: Store,
    dp: String,
    name: String,
}
impl Job {
    async fn copy(&self, id: &str) -> anyhow::Result<()> {
        let lanes = Lanes::one().with_scratch()?;
        create_run(
            &self.create,
            &self.source,
            &self.sp,
            &self.dest,
            &self.dp,
            Creation::Scheduled(id.to_owned()),
            None,
            &lanes,
        )
        .await?;
        Ok(())
    }

    /// How many actors the run has, how many of them are provisional if it says so, and when
    /// its copy began (Unix seconds).
    async fn check(&self, id: &str) -> anyhow::Result<(usize, Option<u64>, u64)> {
        let lanes = Lanes::one().with_scratch()?;
        let run = load_in(&self.dest, &self.dp, id, &lanes).await?;
        ensure!(
            run.complete["source"] == self.create.bucket
                && run.apps.len() == 1
                && run.apps[0]["app"] == self.name,
            "unexpected backup source or app"
        );
        ensure!(array(&run.complete, "failed")?.is_empty(), "partial run");
        let secrets = self
            .create
            .secrets
            .load()
            .map_err(|_| anyhow::anyhow!("cannot read secrets key"))?;
        let keys = reading::Keys {
            secrets: &secrets,
            digests_only: false,
            only: None,
        };
        let reading = Reading::of_run(&keys, &self.sp, &run.apps, lanes.scratch()).await?;
        ensure!(reading.why_closed().is_none(), "missing secrets key");
        let checked = verify_read(
            &reading,
            &self.dest,
            &self.dp,
            id,
            run,
            None,
            // As a restore needs it: an encrypted file that does not open has the right digest too.
            files::Bodies::Deep,
            Check::Schedule,
            &lanes,
        )
        .await?;
        let began = began_ms(id, &checked.complete).context("invalid start of the run")?;
        let provisional = checked.complete[super::standing::COUNT].as_u64();
        Ok((
            checked.actors.len(),
            provisional,
            u64::try_from(began)? / 1000,
        ))
    }
}

// Never put a storage error, a file's contents or key IDs in the journal.
fn reason(e: &anyhow::Error, creating: bool) -> &'static str {
    // Whatever is wrong with a file is said after its name, which the app chose.
    let said = e.to_string();
    let of_a_file = said.starts_with("file ");
    if matches!(
        e.downcast_ref::<history::Error>(),
        Some(history::Error::NeedsKey { .. })
    ) || !of_a_file && said.contains("secrets key")
    {
        "missing or unreadable secrets key"
    } else if said.starts_with("partial") {
        "partial run"
    } else if bucket_failed(e) {
        "storage error"
    } else if !of_a_file && said.contains("verification report") {
        "verification report did not match"
    } else if creating {
        "create failed"
    } else if matches!(
        e.downcast_ref::<history::Error>(),
        Some(history::Error::Missing(_))
    ) {
        "missing archive object"
    } else {
        "archive verification failed"
    }
}

pub(super) async fn run(args: &Schedule) -> anyhow::Result<()> {
    let path = args.state.join("state.json");
    if args.status {
        let state = read_state(&path)?;
        println!(
            "copy_began={} last_verified={} result={}",
            at(&state, COPY_BEGAN)?,
            at(&state, "last_verified")?,
            text(&state, "result")?
        );
        let began = state[COPY_BEGAN].as_u64().context("no verified backup")?;
        let age = now()?
            .checked_sub(began)
            .context("the last verified backup is from the future")?;
        ensure!(
            age <= u64::from(args.alert_after_hours) * 3600,
            "last verified backup is too old"
        );
        return Ok(());
    }
    fs::create_dir_all(&args.state)?;
    let lock = File::open(&args.state)?;
    lock.try_lock()
        .context("cannot lock backup state directory")?;
    if let Some(metrics) = &args.metrics_file {
        ensure!(
            metrics.file_name() != path.file_name(),
            "metrics cannot replace backup state"
        );
    }
    let mut create = args.create_args()?;
    let stores = create_stores(&create)?;
    let prune = args.pruner(&create, &stores)?;
    let (tenant, app) = create.app.as_ref().context("missing app")?;
    let name = format!("{tenant}/{app}");
    ensure!(!name.chars().any(char::is_control), "invalid app name");
    let identity = digest(&serde_json::to_vec(&json!([
        stores.source_endpoint,
        create.bucket,
        name,
        stores.dest_endpoint,
        create.to
    ]))?);
    create.endpoint = Some(stores.source_endpoint);
    let job = Job {
        create,
        source: stores.source,
        sp: stores.sp,
        dest: stores.dest,
        dp: stores.dp,
        name,
    };
    let slots = Slots {
        period: u64::from(args.every_hours.unwrap_or(24)) * 3600,
        offset: args.daily_utc.unwrap_or(0),
    };
    let mut state = if path.try_exists()? {
        let s = read_state(&path)?;
        ensure!(
            s["identity"] == identity,
            "state belongs to a different source, app or archive"
        );
        s
    } else {
        json!({"version":1,"identity":identity,"result":"waiting","last_verified":null,COPY_BEGAN:null,"next":slots.next(now()?)})
    };
    let save = |s: &Value| replace(&path, &serde_json::to_vec(s)?, false);
    let time = now()?;
    let mut next = number(&state, "next")?;
    if next % slots.period != slots.offset {
        next = slots.next(time.max(state["slot"].as_u64().unwrap_or(0)));
        state["next"] = json!(next);
    }
    save(&state)?;
    args.metrics(&state)?;
    let due = if state["result"] == "pending" {
        number(&state, "slot")?
    } else if time >= next {
        slots.next(time) - slots.period
    } else {
        next
    };
    println!(
        "app={} next={} copy_began={} last_verified={}",
        job.name,
        utc(due)?,
        at(&state, COPY_BEGAN)?,
        at(&state, "last_verified")?
    );
    loop {
        let time = now()?;
        let recover = state["result"] == "pending";
        if !recover && time < next {
            tokio::time::sleep(Duration::from_secs((next - time).min(30))).await;
            continue;
        }
        let start = Instant::now();
        if !recover {
            next = slots.next(time);
            state["next"] = json!(next);
            state["slot"] = json!(next - slots.period);
            state["id"] = json!(new_run_id()?);
            state["result"] = json!("pending");
            save(&state)?;
        }
        let id = text(&state, "id")?.to_owned();
        let copied = if recover { Ok(()) } else { job.copy(&id).await };
        let creating = copied.is_err();
        let result = match copied {
            Err(e) => Err(e),
            Ok(()) => {
                let mut delay = 5;
                loop {
                    let result = job.check(&id).await;
                    if !result.as_ref().is_err_and(bucket_failed) {
                        break result;
                    }
                    eprintln!(
                        "app={} id={id} archive unavailable, retry in {delay}s",
                        job.name
                    );
                    tokio::time::sleep(Duration::from_secs(delay)).await;
                    delay = (delay * 2).min(300);
                }
            }
        };
        let finished = now()?;
        if !recover {
            next = next.max(slots.next(finished));
            state["next"] = json!(next);
        }
        let outcome = match &result {
            Ok((actors, provisional, began)) => {
                state["result"] = json!("verified");
                state["last_verified"] = json!(finished);
                // By the clock of the archive, which may be ahead of this one.
                state[COPY_BEGAN] = json!((*began).min(finished));
                let provisional = provisional.map(|n| format!(" provisional={n}"));
                format!(
                    "verified actors={actors}{}",
                    provisional.unwrap_or_default()
                )
            }
            Err(e) => {
                let why = reason(e, creating);
                if !creating && why != "missing or unreadable secrets key" {
                    let _ =
                        report_refusal(&job.dest, &job.dp, &id, None, &anyhow::anyhow!(why)).await;
                }
                state["result"] = json!("failed");
                format!("not verified ({why})")
            }
        };
        save(&state)?;
        args.metrics(&state)?;
        println!(
            "app={} id={id} slot={} {} duration_ms={} {outcome} copy_began={} last_verified={} next={}",
            job.name,
            utc(number(&state, "slot")?)?,
            if recover { "recheck" } else { "create" },
            start.elapsed().as_millis(),
            at(&state, COPY_BEGAN)?,
            at(&state, "last_verified")?,
            utc(next)?
        );
        if result.is_ok()
            && let Some((store, days)) = &prune
        {
            if prune::scheduled(store, &job.dp, *days, &id).await.is_err() {
                eprintln!(
                    "app={} id={id} prune failed, check archive credentials and locks",
                    job.name
                );
            }
            if !recover && now()? >= next {
                next = slots.next(now()?);
                state["next"] = json!(next);
                save(&state)?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: Schedule,
    }

    #[test]
    fn exactly_one_valid_time_and_a_separate_pruner() {
        let parse = |extra: &[&str]| {
            Cli::try_parse_from(
                [
                    "schedule",
                    "--state",
                    "dir",
                    "--app",
                    "acme/shop",
                    "--bucket",
                    "s3://live",
                    "--to",
                    "s3://archive",
                ]
                .into_iter()
                .chain(extra.iter().copied()),
            )
        };
        for bad in ["2:00", "00:0", "24:00", "12:60", "23:59Z", "00:00:00"] {
            assert!(parse(&["--daily-utc", bad]).is_err());
        }
        for bad in [
            &[][..],
            &["--every-hours", "0"],
            &["--every-hours", "25"],
            &["--daily-utc", "01:01", "--every-hours", "1"],
            &["--every-hours", "1", "--keep-days", "1"],
            &["--every-hours", "1", "--prune-env", "x"],
            &["--every-hours", "1", "--keep-days", "0", "--prune-env", "x"],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
        for good in ["1", "7", "24"] {
            assert!(parse(&["--every-hours", good]).is_ok());
        }
        assert!(
            parse(&["--daily-utc", "23:59"])
                .is_ok_and(|c| c.args.daily_utc == Some(86340) && c.args.history == History::Head)
        );
    }

    #[test]
    fn next_daily_slot_across_midnight() {
        let slots = Slots {
            period: 86400,
            offset: 7200,
        };
        assert_eq!(slots.next(0), 7200);
        assert_eq!(slots.next(7199), 7200);
        assert_eq!(slots.next(7200), 93600);
        assert_eq!(slots.next(86400), 93600);
    }
}
