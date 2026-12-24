//! What the probes say, and what it means: whose turn a check is, and when it
//! is down.

use std::cell::RefCell;
use std::collections::HashMap;

use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::params;
use watch_checks::{
    Asked, Check, MAX_CLOCK_SKEW_MS, Outcome, PROBE_HEADER, Report, SIGNATURE_HEADER, TIME_HEADER,
    Work, is_sealed, minute, seal, turn,
};

use crate::access::Keys;
use crate::{DAY_MS, HOUR_MS, JSON, TEXT, alerts, answer, exec, int, list, now, query, text};

/// A probe that sent nothing for this long is silent: its word no longer
/// counts, and the others take its turns.
pub(crate) const SILENT_MS: i64 = 240_000;
/// The alarm tells of a silent probe a second after [`SILENT_MS`]. If this
/// much more has passed, the board was away and not the probe.
const LATE_MS: i64 = 60_000;
/// The longest between a turn given and its report.
const TURN_MS: u64 = 180_000;
/// Times in a row that no probe can make a check before it is told.
const UNABLE: i64 = 3;
/// Checks the signature of a name that no probe has, so that the answer
/// takes as long as for one that has.
const NOBODY: &str = "no probe has this key, whatever the name";
/// Hours and days kept.
const HOURS: i64 = 8 * 24;
const DAYS: i64 = 400;
const EVENTS: i64 = 2_000;

thread_local! {
    /// The probes that asked for work, and when: a probe that starts counts
    /// before its first report.
    static ASKED: RefCell<HashMap<String, i64>> = RefCell::new(HashMap::new());
    /// The time of each probe's last request: one that is not later is a
    /// replay. The last report's is also in the database.
    static LAST: RefCell<HashMap<String, i64>> = RefCell::new(HashMap::new());
    /// The minute each check was last given out. In memory: a node that dies
    /// can cost one check too many, once.
    static GIVEN: RefCell<HashMap<String, u64>> = RefCell::new(HashMap::new());
}

pub(crate) fn probe(request: &IncomingRequest, out: ResponseOutparam, what: &str, keys: &Keys) {
    let header = |name: &str| {
        let value = request.headers().get(name).into_iter().next()?;
        String::from_utf8(value).ok()
    };
    let refuse = |out| answer(out, 401, TEXT, &[], "no\n");
    let (Some(name), Some(time), Some(signature)) = (
        header(PROBE_HEADER),
        header(TIME_HEADER).and_then(|t| t.parse::<u64>().ok()),
        header(SIGNATURE_HEADER),
    ) else {
        return refuse(out);
    };
    let known = keys.probes.iter().find(|(n, _)| *n == name);
    let key = known.map_or(NOBODY, |(_, key)| key);
    let body = http::read_body(request, 1024 * 1024).unwrap_or_default();
    let host = request.authority().unwrap_or_default();
    let asked = Asked {
        method: "POST",
        host: &host,
        what,
        probe: &name,
        time,
    };
    let good = asked.is_signed(key, &body, &signature);
    let Some((name, _)) = known.filter(|_| good) else {
        return refuse(out);
    };
    if u64::try_from(now()).unwrap_or(0).abs_diff(time) > MAX_CLOCK_SKEW_MS {
        return answer(out, 409, TEXT, &[], "this clock and the probe's differ\n");
    }
    match is_later(name, time) {
        Ok(true) => {}
        Ok(false) => return answer(out, 409, TEXT, &[], "not later than the last request\n"),
        Err(e) => {
            eprintln!("probe {name}: {e}");
            return answer(out, 500, TEXT, &[], "failed\n");
        }
    }
    let done = match what {
        "work" => {
            work(name, keys).and_then(|w| serde_json::to_string(&w).map_err(|e| e.to_string()))
        }
        _ => match serde_json::from_slice::<Report>(&body) {
            Ok(r) if is_ours(name, &r, keys) => {
                take(name, time, &r, keys).map(|()| "{}".to_owned())
            }
            _ => return answer(out, 400, TEXT, &[], "not a report of a turn\n"),
        },
    };
    match done {
        Ok(body) => answer(out, 200, JSON, &[], body),
        Err(e) => {
            eprintln!("probe {name}, {what}: {e}");
            answer(out, 500, TEXT, &[], "failed\n");
        }
    }
}

/// Whether `time` is later than the probe's last request, and keeps it.
fn is_later(name: &str, time: u64) -> Result<bool, String> {
    let time = i64::try_from(time).unwrap_or(i64::MAX);
    let rows = query("SELECT sent FROM probes WHERE name = ?1", &params![name])?;
    let reported = int(&rows, 0, "sent").unwrap_or(0);
    Ok(LAST.with_borrow_mut(|last| {
        let last = last.entry(name.to_owned()).or_insert(0);
        let later = time > (*last).max(reported);
        if later {
            *last = time;
        }
        later
    }))
}

/// The board's signature of a turn: of what was given, to whom, and when.
fn ticket(name: &str, turn: u64, given: &[String]) -> (String, String) {
    (format!("ticket\n{name}\n{turn}"), given.join("\n"))
}

/// Whether a report answers a turn this board gave to this probe, lately.
fn is_ours(name: &str, report: &Report, keys: &Keys) -> bool {
    let now = u64::try_from(now()).unwrap_or(0);
    let (words, given) = ticket(name, report.turn, &report.given);
    report.turn <= now
        && now - report.turn < TURN_MS
        && is_sealed(&keys.owner, &words, given.as_bytes(), &report.ticket)
}

/// The probes that count, in the order of `PROBE_KEYS`: those that are not
/// silent. One that never reported counts once it asked for work; one that
/// fell silent only once it reports again, so that a probe that asks and
/// never answers does not keep its turns.
fn awake(keys: &Keys, now: i64) -> Result<Vec<String>, String> {
    let rows = query("SELECT name, silent FROM probes WHERE sent > 0", &[])?;
    let silent: HashMap<String, bool> = (0..rows.len())
        .map(|i| (text(&rows, i, "name"), int(&rows, i, "silent") == Some(1)))
        .collect();
    Ok(ASKED.with_borrow(|asked| {
        keys.probes
            .iter()
            .map(|(name, _)| name)
            .filter(|name| match silent.get(*name) {
                Some(silent) => !silent,
                None => asked.get(*name).is_some_and(|at| *at > now - SILENT_MS),
            })
            .cloned()
            .collect()
    }))
}

/// The checks whose turn it is for `name`, now.
fn work(name: &str, keys: &Keys) -> Result<Work, String> {
    let now = now();
    ASKED.with_borrow_mut(|a| a.insert(name.to_owned(), now));
    let awake = awake(keys, now)?;
    let me = awake.iter().position(|p| p == name);
    let now = u64::try_from(now).unwrap_or(0);
    let minute = minute(now);
    let mut checks = list::checks()?;
    GIVEN.with_borrow_mut(|given| {
        checks.retain(|c| {
            let mine = turn(c, minute, awake.len()).is_some_and(|t| Some(t) == me);
            if !mine || given.get(&c.id) == Some(&minute) {
                return false;
            }
            given.insert(c.id.clone(), minute);
            true
        });
    });
    let given: Vec<String> = checks.iter().map(|c| c.id.clone()).collect();
    let (words, given) = ticket(name, now, &given);
    Ok(Work {
        turn: now,
        ticket: seal(&keys.owner, &words, given.as_bytes()),
        checks,
    })
}

/// Records one report: the word of `name` on each check, the state that
/// follows, and the counters. One transaction.
fn take(name: &str, sent: u64, report: &Report, keys: &Keys) -> Result<(), String> {
    let sent = i64::try_from(sent).unwrap_or(i64::MAX);
    crate::transaction(
        || {
            // Each turn is taken once: a report sent again after a lost
            // answer has a new time and the same turn.
            let last = query("SELECT turn FROM probes WHERE name = ?1", &params![name])?;
            let turn = i64::try_from(report.turn).unwrap_or(i64::MAX);
            if int(&last, 0, "turn").is_some_and(|l| l >= turn) {
                return Ok(false);
            }
            let mut changed = silence(keys, Some((name, sent)))?;
            let awake = awake(keys, now())?;
            exec(
                "UPDATE probes SET turn = ?2 WHERE name = ?1",
                &params![name, turn],
            )?;
            // One word on each check, and only on those it was given.
            for id in &report.given {
                if let Some(outcome) = report.results.iter().find(|o| o.id == *id) {
                    changed |= record(name, outcome, &awake)?;
                }
            }
            Ok(changed)
        },
        |changed| *changed,
    )?;
    alerts::schedule()
}

/// Notes the news of a probe, and which probes fell silent. True if a probe
/// changed its state.
pub(crate) fn silence(keys: &Keys, news: Option<(&str, i64)>) -> Result<bool, String> {
    let now = now();
    let mut changed = false;
    let rows = query("SELECT name, news, silent FROM probes", &[])?;
    let mut known: HashMap<String, (i64, bool)> = (0..rows.len())
        .map(|i| {
            let news = int(&rows, i, "news").unwrap_or(0);
            let silent = int(&rows, i, "silent") == Some(1);
            (text(&rows, i, "name"), (news, silent))
        })
        .collect();
    let has_key = |name: &String| keys.probes.iter().any(|(n, _)| n == name);
    for name in known.keys().filter(|name| !has_key(name)) {
        exec(
            "DELETE FROM probes WHERE name = ?1",
            &params![name.as_str()],
        )?;
        exec("DELETE FROM seen WHERE probe = ?1", &params![name.as_str()])?;
    }
    known.retain(|name, _| has_key(name));
    // Every probe's news is old at once when the board was away: that says
    // nothing of the probes, so all of them start again as they were.
    let oldest = known.values().filter(|(_, silent)| !silent);
    let oldest = oldest.map(|(news, _)| *news).min().unwrap_or(now);
    if now - oldest > SILENT_MS + LATE_MS {
        exec(
            "UPDATE probes SET news = ?1 WHERE silent = 0",
            &params![now],
        )?;
        for (last, silent) in known.values_mut() {
            if !*silent {
                *last = now;
            }
        }
        let minutes = (now - oldest) / 60_000;
        alerts::add(
            "probe",
            &format!("Watch itself was away for about {minutes} minutes."),
        )?;
        changed = true;
    }
    for (name, _) in &keys.probes {
        let was = known.get(name);
        if let Some((_, sent)) = news.filter(|(n, _)| n == name) {
            exec(
                "INSERT INTO probes (name, sent, news, silent) VALUES (?1, ?2, ?3, 0)
                 ON CONFLICT (name) DO UPDATE SET sent = ?2, news = ?3, silent = 0",
                &params![name.as_str(), sent, now],
            )?;
            if was.is_some_and(|(_, silent)| *silent) {
                alerts::add("probe", &format!("Probe {name} reports again."))?;
                changed = true;
            }
            continue;
        }
        match was {
            None => {
                // Not heard yet: it has as long as any other to say something.
                exec(
                    "INSERT INTO probes (name, sent, news, silent) VALUES (?1, 0, ?2, 0)",
                    &params![name.as_str(), now],
                )?;
            }
            Some((last, false)) if now - last > SILENT_MS => {
                exec(
                    "UPDATE probes SET silent = 1 WHERE name = ?1",
                    &params![name.as_str()],
                )?;
                let minutes = (now - last) / 60_000;
                alerts::add(
                    "probe",
                    &format!("No news from probe {name} for {minutes} minutes."),
                )?;
                changed = true;
            }
            Some(_) => {}
        }
    }
    Ok(changed)
}

/// What the probes say together about one check.
#[derive(Default, PartialEq, Debug)]
pub(crate) struct Words {
    /// Probes that see it fail, and see it work.
    pub failing: usize,
    pub working: usize,
    /// Failures in a row, of all of them together.
    pub fails: u32,
    /// Probes with news that did not say they cannot make this check.
    pub able: usize,
}

/// The new state: down when two probes see it (one, if only one can tell) and
/// there were more failures in a row than `retries`; up when one sees it work
/// and too few see it fail.
pub(crate) fn state(before: &str, words: &Words, retries: u32) -> &'static str {
    let enough = words.failing >= 2.min(words.able).max(1);
    match before {
        "down" if enough || words.working == 0 => "down",
        _ if enough && words.fails > retries => "down",
        "up" => "up",
        _ if words.working > 0 => "up",
        _ => "unknown",
    }
}

fn words(check: &Check, awake: &[String]) -> Result<Words, String> {
    let rows = query(
        "SELECT probe, at, ok, fails FROM seen WHERE id = ?1",
        &params![check.id.as_str()],
    )?;
    // A word is good until its probe's turn has come twice again.
    let period = i64::try_from(check.every_s()).unwrap_or(0) * 1_000;
    let probes = i64::try_from(awake.len()).unwrap_or(1);
    let since = now() - period * (probes + 1) - 120_000;
    let mut words = Words {
        able: awake.len(),
        ..Words::default()
    };
    for i in 0..rows.len() {
        if !awake.contains(&text(&rows, i, "probe")) || int(&rows, i, "at").unwrap_or(0) < since {
            continue;
        }
        match int(&rows, i, "ok") {
            None => words.able -= 1,
            Some(1) => words.working += 1,
            Some(_) => {
                words.failing += 1;
                words.fails += u32::try_from(int(&rows, i, "fails").unwrap_or(0)).unwrap_or(0);
            }
        }
    }
    Ok(words)
}

/// A probe's text, on one line and short.
fn clean(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).take(200).collect()
}

/// Records one result. True if the state of its check changed.
fn record(probe: &str, outcome: &Outcome, awake: &[String]) -> Result<bool, String> {
    let id = outcome.id.as_str();
    let rows = query(
        "SELECT json, state, since, cert_told, unable, unable_told FROM checks WHERE id = ?1",
        &params![id],
    )?;
    let Some(check) = list::check(&rows, 0) else {
        return Ok(false); // taken off the list meanwhile
    };
    let now = now();
    let detail = clean(&outcome.detail);
    exec(
        "INSERT INTO seen (id, probe, at, ok, fails, detail) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT (id, probe) DO UPDATE SET at = ?3, ok = ?4, detail = ?6,
         fails = CASE ?4 WHEN 0 THEN fails + 1 ELSE 0 END",
        &params![
            id,
            probe,
            now,
            outcome.ok.map(i64::from),
            i64::from(outcome.ok == Some(false)),
            detail.as_str()
        ],
    )?;
    let words = words(&check, awake)?;
    if outcome.ok.is_none() {
        // Nobody watches a check that no probe can make: say so, once.
        let times = int(&rows, 0, "unable").unwrap_or(0) + 1;
        let told = int(&rows, 0, "unable_told") == Some(1);
        let tell = !told && words.able == 0 && times >= UNABLE;
        exec(
            "UPDATE checks SET unable = ?2, unable_told = max(unable_told, ?3),
             detail = CASE WHEN ?4 = 0 THEN ?5 ELSE detail END WHERE id = ?1",
            &params![
                id,
                times,
                i64::from(tell),
                i64::try_from(words.able).unwrap_or(0),
                detail.as_str()
            ],
        )?;
        if tell {
            let name = &check.name;
            alerts::add(
                "unable",
                &format!("NOT WATCHED: {name}: no probe can make this check: {detail}."),
            )?;
        }
        return Ok(tell);
    }
    let before = text(&rows, 0, "state");
    let after = state(&before, &words, check.retries);
    let mut changed = after != before;
    if changed {
        let label = if check.group.is_empty() {
            check.name.clone()
        } else {
            format!("{} ({})", check.name, check.group)
        };
        let one = if words.failing == 1 {
            ". Seen by one place only"
        } else {
            ""
        };
        exec(
            "UPDATE checks SET state = ?2, since = ?3 WHERE id = ?1",
            &params![id, after, now],
        )?;
        // That a new check works is no news.
        if (before.as_str(), after) != ("unknown", "up") {
            let why = if after == "down" {
                format!("{detail}{one}")
            } else {
                String::new()
            };
            exec(
                "INSERT INTO events (at, id, state, detail) VALUES (?1, ?2, ?3, ?4)",
                &params![now, id, after, why],
            )?;
        }
        exec(
            "DELETE FROM events WHERE seq <= (SELECT max(seq) FROM events) - ?1",
            &params![EVENTS],
        )?;
        match (before.as_str(), after) {
            (_, "down") => alerts::add("down", &format!("DOWN: {label}: {detail}{one}."))?,
            ("down", "up") => {
                let minutes = int(&rows, 0, "since").map_or(0, |s| (now - s) / 60_000);
                alerts::add("up", &format!("Up again: {label}, after {minutes} min."))?;
            }
            _ => {}
        }
    }
    // The page shows why it fails while it fails; else, the last answer.
    exec(
        "UPDATE checks SET unable = 0, unable_told = 0, ms = ?2, detail = CASE WHEN ?3 = 1 OR ?4 = 0 THEN ?5 ELSE detail END WHERE id = ?1",
        &params![
            id,
            i64::try_from(outcome.ms).unwrap_or(0),
            i64::from(outcome.ok == Some(false)),
            i64::try_from(words.failing).unwrap_or(0),
            detail.as_str()
        ],
    )?;
    if let Some(until) = outcome.cert_until {
        let days = (until * 1_000 - now) / DAY_MS;
        // Once a day until it is renewed. By time, not by certificate: two
        // machines behind one name may show two.
        let today = int(&rows, 0, "cert_told").is_some_and(|at| now - at < DAY_MS);
        let tell = days < i64::from(check.cert_days()) && !today;
        exec(
            "UPDATE checks SET cert_until = ?2, cert_told = CASE ?3 WHEN 1 THEN ?4 ELSE cert_told END WHERE id = ?1",
            &params![id, until, i64::from(tell), now],
        )?;
        if tell {
            let name = &check.name;
            alerts::add(
                "certificate",
                &format!("Certificate of {name}: {days} days left."),
            )?;
            changed = true;
        }
    }
    if after == "unknown" {
        return Ok(changed);
    }
    for (span, length, keep) in [("h", HOUR_MS, HOURS), ("d", DAY_MS, DAYS)] {
        let at = now / length;
        exec(
            "INSERT INTO history (span, id, at, n, bad) VALUES (?1, ?2, ?3, 1, ?4)
             ON CONFLICT (span, id, at) DO UPDATE SET n = n + 1, bad = bad + ?4",
            &params![span, id, at, i64::from(after == "down")],
        )?;
        exec(
            "DELETE FROM history WHERE span = ?1 AND id = ?2 AND at < ?3",
            &params![span, id, at - keep],
        )?;
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::{Words, state};

    fn words(failing: usize, working: usize, fails: u32, able: usize) -> Words {
        Words {
            failing,
            working,
            fails,
            able,
        }
    }

    #[test]
    fn down_needs_two_places_and_more_failures_than_retries() {
        // Three probes, two retries.
        assert_eq!(state("up", &words(1, 2, 9, 3), 2), "up", "one place alone");
        assert_eq!(state("up", &words(2, 1, 2, 3), 2), "up", "not enough yet");
        assert_eq!(state("up", &words(2, 1, 3, 3), 2), "down");
        assert_eq!(state("unknown", &words(1, 0, 1, 3), 0), "unknown");
        assert_eq!(state("unknown", &words(0, 1, 0, 3), 0), "up");
    }

    #[test]
    fn up_again_needs_a_success_and_no_two_places_against_it() {
        assert_eq!(state("down", &words(2, 1, 9, 3), 2), "down");
        assert_eq!(state("down", &words(1, 1, 9, 3), 2), "up");
        // Its failures grew old, and nobody saw it work: still down.
        assert_eq!(state("down", &words(0, 0, 0, 3), 2), "down");
    }

    #[test]
    fn one_probe_is_enough_when_only_one_can_tell() {
        assert_eq!(state("up", &words(1, 0, 3, 1), 2), "down");
        assert_eq!(state("up", &words(1, 0, 2, 1), 2), "up");
    }
}
