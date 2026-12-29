//! The forced command. Only its arguments grant access. No journal
//! metadata, cursor, diagnostic or unmatched message goes back over SSH.
use super::*;
use std::{
    process::Stdio,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

const PAGE: u64 = 1024 * 1024;

async fn filters(app: &str, unit: &str) -> Result<Query> {
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take(8193)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(bytes.len() <= 8192, "request too large");
    let v: Value = serde_json::from_slice(&bytes).context("invalid filters")?;
    ensure!(v["app"] == app && v["unit"] == unit, "outside reader scope");
    let q = Query {
        app: app.into(),
        unit: unit.into(),
        since: v["since"].as_u64().context("missing duration")?,
        follow: v["follow"].as_bool().context("missing follow")?,
        actor: v["actor"].as_str().map(String::from),
        level: v["level"].as_str().context("missing level")?.into(),
    };
    ensure!(q.request() == v, "invalid filters");
    q.validate()?;
    Ok(q)
}

async fn send(s: &str) -> Result<()> {
    let mut out = tokio::io::stdout();
    out.write_all(format!("{s}\n").as_bytes()).await?;
    out.flush().await?;
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Position {
    boot: String,
    cursor: String,
}

struct Scan {
    since: u64,
    until: Duration,
    position: Option<Position>,
    supported: bool,
    skipped: bool,
}

enum Page {
    More,
    End,
}

impl Scan {
    async fn page(&mut self, q: &Query, probe: bool) -> Result<Page> {
        let mut cmd = Command::new("journalctl");
        cmd.args([
            "--system",
            "--quiet",
            "--no-pager",
            "--all",
            "--output=json",
            "--output-fields=_SYSTEMD_UNIT,_TRANSPORT,_BOOT_ID,MESSAGE",
        ])
        .arg(format!("_SYSTEMD_UNIT={}", q.unit))
        .arg("_TRANSPORT=stdout");
        // Inclusive seek. journalctl may silently seek to a neighbour when
        // vacuum removed the cursor. Require the exact entry as a witness.
        let mut resume = self.position.is_some();
        if let Some(p) = &self.position {
            cmd.arg(format!("--cursor={}", p.cursor));
        } else if probe {
            cmd.arg("--lines=1");
        } else {
            cmd.arg(format!("--since=@{}", self.since));
        }
        // Freeze the end across pages. Even a busy unit must finish a
        // snapshot. Follow advances the window only after draining it.
        cmd.arg(format!(
            "--until=@{}.{:06}",
            self.until.as_secs(),
            self.until.subsec_micros()
        ));
        let mut child = cmd
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut input =
            BufReader::new(child.stdout.take().context("missing journal pipe")?).take(PAGE);
        let mut advanced = false;
        loop {
            // The page can end inside a UTF-8 character. Retry that
            // entire entry on the next page before decoding it.
            let mut raw = Vec::new();
            let n = timeout(Duration::from_secs(5), input.read_until(b'\n', &mut raw)).await??;
            if input.limit() == 0 {
                ensure!(advanced, "journal entry too large");
                child.kill().await?;
                return Ok(Page::More);
            }
            if n == 0 {
                break;
            }
            ensure!(
                raw.ends_with(b"\n") && n <= 128 * 1024,
                "invalid journal entry"
            );
            let entry: Value = serde_json::from_slice(&raw)?;
            if entry["_SYSTEMD_UNIT"] != q.unit || entry["_TRANSPORT"] != "stdout" {
                continue;
            }
            let field = |key: &str| {
                entry[key]
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 4096)
                    .map(String::from)
                    .context("invalid cursor")
            };
            let pos = Position {
                boot: field("_BOOT_ID")?,
                cursor: field("__CURSOR")?,
            };
            if resume {
                ensure!(self.position.as_ref() == Some(&pos), "lost cursor");
                resume = false;
                continue;
            }
            ensure!(self.position.as_ref() != Some(&pos), "repeated cursor");
            self.position = Some(pos);
            advanced = true;
            let Some(message) = entry["MESSAGE"].as_str() else {
                self.skipped = true;
                continue;
            };
            let Ok(row) = serde_json::from_str::<Value>(message) else {
                self.skipped = true;
                continue;
            };
            // A server writes compact JSON. Reject ambiguous encodings
            // (including duplicate app keys) before considering the app.
            let compact = row.to_string();
            if row["v"] != 1
                || message.len() > 32 * 1024
                || (message != compact && message != event::encode(&row))
            {
                self.skipped = true;
                continue;
            }
            self.supported = true;
            if !probe && q.matches(&row) {
                send(&event::encode(&row)).await?;
            }
        }
        ensure!(
            timeout(Duration::from_secs(5), child.wait())
                .await??
                .success()
                && !resume,
            "journal read failed"
        );
        Ok(Page::End)
    }
}

pub(super) async fn read(app: &str, unit: &str) -> Result<()> {
    let q = filters(app, unit).await?;
    let until = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let mut scan = Scan {
        since: until.as_secs().saturating_sub(q.since),
        until,
        position: None,
        supported: false,
        skipped: false,
    };
    loop {
        let probe = scan.position.is_none() && !scan.supported;
        match scan.page(&q, false).await {
            Ok(Page::More) => {
                send("more").await?;
                continue;
            }
            Ok(Page::End) => {}
            Err(_) => {
                send("gap").await?;
                anyhow::bail!("journal gap")
            }
        }
        if probe && scan.position.is_none() {
            // A quiet window is valid on a JSON node. Probe its last
            // entry without sending it or advancing the window's cursor.
            timeout(Duration::from_secs(5), scan.page(&q, true)).await??;
            scan.position = None;
        }
        if !scan.supported {
            send("unsupported").await?;
            anyhow::bail!("no version 1 events")
        }
        if scan.skipped {
            send("gap").await?;
            anyhow::bail!("unreadable journal entries")
        }
        if !q.follow {
            return send("done").await;
        }
        send("idle").await?;
        sleep(Duration::from_secs(1)).await;
        scan.until = SystemTime::now().duration_since(UNIX_EPOCH)?;
    }
}
