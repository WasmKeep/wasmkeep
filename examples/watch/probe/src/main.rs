//! `watch-probe`: see `examples/watch/README.md`.

use std::io::Write as _;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use watch_checks::{Kind, List, MIN_KEY};
use watch_probe::net::{Policy, Tls};
use watch_probe::round::{Board, Config, all, summary};

const USAGE: &str = "\
watch-probe: makes the checks of a Watch board

  watch-probe run CONFIG KEY_FILE     one round: ask the board, check, report
  watch-probe check LIST              read a list and say if it is right
  watch-probe import-kuma TABLE OUT   turn Uptime Kuma's monitors into a list
  watch-probe once LIST [--spread SECONDS] [--kind KIND]... [--out FILE]
                                      make each check of a list once, from here,
                                      without a board; prints counts only

OUT and FILE are made readable by you alone.
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let done = match args.as_slice() {
        ["run", config, key] => run(Path::new(config), Path::new(key)),
        ["check", list] => {
            read_list(Path::new(list)).map(|l| format!("{} checks, all right", l.checks.len()))
        }
        ["import-kuma", table, out] => import(Path::new(table), Path::new(out)),
        ["once", list, options @ ..] => once(Path::new(list), options),
        _ => {
            eprint!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    // Not a return: a name lookup that hangs in a thread must not hold the
    // program until the next round.
    match done {
        Ok(said) => {
            println!("{said}");
            std::process::exit(0)
        }
        Err(why) => {
            eprintln!("watch-probe: {why}");
            std::process::exit(1)
        }
    }
}

fn read(path: &Path) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn read_list(path: &Path) -> Result<List, String> {
    List::parse(&read(path)?)
}

/// Writes a new file that only this user can read.
fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let said = |e| format!("{}: {e}", path.display());
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .and_then(|mut f| f.write_all(bytes))
        .map_err(said)
}

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())
}

/// Whether a file of this mode and owner is closed to others. The group may
/// read root's: systemd hands a service its credentials so (the access list
/// it sets shows as the group's right), and `0640 root:service` is usual.
fn is_private(mode: u32, owner: u32) -> bool {
    match mode & 0o077 {
        0 => true,
        0o040 => owner == 0,
        _ => false,
    }
}

fn run(config: &Path, key: &Path) -> Result<String, String> {
    let config: Config =
        serde_json::from_slice(&read(config)?).map_err(|e| format!("the configuration: {e}"))?;
    let mode = std::fs::metadata(key).map_err(|e| format!("{}: {e}", key.display()))?;
    if !is_private(mode.mode(), mode.uid()) {
        return Err(format!("{}: others can open it: chmod 600", key.display()));
    }
    let key = String::from_utf8(read(key)?).map_err(|_| "the key is not text")?;
    let key = key.trim();
    if key.len() < MIN_KEY {
        return Err(format!("the key is shorter than {MIN_KEY} characters"));
    }
    let tls = Tls::new(config.ca.as_deref())?;
    let board = Board {
        config: &config,
        key,
        tls: &tls,
    };
    runtime()?.block_on(board.round())
}

fn import(table: &Path, out: &Path) -> Result<String, String> {
    let (list, notes) = watch_probe::kuma::import(&read(table)?)?;
    let mut json = serde_json::to_vec_pretty(&list).map_err(|e| e.to_string())?;
    json.push(b'\n');
    write_private(out, &json)?;
    for note in &notes {
        eprintln!("{note}");
    }
    Ok(format!("{} checks written", list.checks.len()))
}

fn once(list: &Path, options: &[&str]) -> Result<String, String> {
    let mut spread = 20;
    let mut kinds: Vec<Kind> = Vec::new();
    let mut out: Option<PathBuf> = None;
    let mut rest = options.iter();
    while let Some(option) = rest.next() {
        let value = rest.next().ok_or(format!("{option} needs a value"))?;
        match *option {
            "--spread" => spread = value.parse().map_err(|_| "--spread takes seconds")?,
            "--kind" => kinds
                .push(serde_json::from_value((*value).into()).map_err(|_| "--kind: no such kind")?),
            "--out" => out = Some(value.into()),
            other => return Err(format!("no option {other}")),
        }
    }
    let mut list = read_list(list)?;
    list.checks
        .retain(|c| kinds.is_empty() || kinds.contains(&c.kind));
    // The list is the operator's own, on this machine: its ports are allowed.
    // Private addresses are not.
    let policy = Policy {
        kinds: list.checks.iter().map(|c| c.kind).collect(),
        ports: list
            .checks
            .iter()
            .filter_map(|c| {
                c.port
                    .or_else(|| url::Url::parse(c.url.as_ref()?).ok()?.port())
            })
            .chain([80, 443])
            .collect(),
        allow_private: false,
    };
    let tls = Tls::new(None)?;
    let outcomes = runtime()?.block_on(all(list.checks, Duration::from_secs(spread), policy, tls));
    if let Some(out) = out {
        let json = serde_json::to_vec_pretty(&outcomes).map_err(|e| e.to_string())?;
        write_private(&out, &json)?;
    }
    Ok(summary(&outcomes))
}

#[cfg(test)]
mod tests {
    use super::is_private;

    #[test]
    fn a_key_file_is_closed_to_the_group_and_to_others() {
        for (mode, owner, private) in [
            (0o100_600, 1000, true),
            (0o100_400, 1000, true),
            (0o100_640, 1000, false),
            (0o100_440, 0, true),
            (0o100_640, 0, true),
            (0o100_660, 0, false),
            (0o100_604, 0, false),
            (0o100_644, 1000, false),
            (0o100_610, 0, false),
        ] {
            assert_eq!(is_private(mode, owner), private, "{mode:o} of {owner}");
        }
    }
}
