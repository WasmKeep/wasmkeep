//! What the probes say, and what it means: whose turn a check is, and when it
//! is down.

use std::cell::RefCell;
use std::collections::HashMap;

use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::{Rows, params};
use watch_checks::{
    Asked, Check, MAX_CLOCK_SKEW_MS, Outcome, PROBE_HEADER, Report, SIGNATURE_HEADER, TIME_HEADER,
    Work, is_sealed, minute, seal, turn,
};

use crate::access::Keys;
use crate::{
    DAY_MS, HOUR_MS, JSON, STATEMENTS, TEXT, alerts, answer, exec, int, list, now, query, set,
    setting, text,
};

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
    STATEMENTS.set(0);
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
            Ok(r) if is_ours(name, &r, keys) => take(name, time, &r, keys)
                .map(|()| serde_json::json!({ "statements": STATEMENTS.get() }).to_string()),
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
            changed |= record(name, report, &awake)?;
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
        alerts::add_all(&[(
            "probe",
            format!("Watch itself was away for about {minutes} minutes."),
        )])?;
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
                alerts::add_all(&[("probe", format!("Probe {name} reports again."))])?;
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
                alerts::add_all(&[(
                    "probe",
                    format!("No news from probe {name} for {minutes} minutes."),
                )])?;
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

/// One probe's last word on a check, as `seen` keeps it.
struct Word {
    probe: String,
    at: i64,
    ok: Option<i64>,
    fails: i64,
}

fn words(check: &Check, said: &[Word], awake: &[String], now: i64) -> Words {
    // A word is good until its probe's turn has come twice again.
    let period = i64::try_from(check.every_s()).unwrap_or(0) * 1_000;
    let probes = i64::try_from(awake.len()).unwrap_or(1);
    let since = now - period * (probes + 1) - 120_000;
    let mut words = Words {
        able: awake.len(),
        ..Words::default()
    };
    for word in said {
        if !awake.contains(&word.probe) || word.at < since {
            continue;
        }
        match word.ok {
            None => words.able -= 1,
            Some(1) => words.working += 1,
            Some(_) => {
                words.failing += 1;
                words.fails += u32::try_from(word.fails).unwrap_or(0);
            }
        }
    }
    words
}

/// A probe's text, on one line and short.
fn clean(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).take(200).collect()
}

/// Records what one report says: one word on each check, and only on those it
/// was given. True if the state of any check changed.
///
/// When a machine falls, everything on it is down in the same report, and
/// that one must not be the one that fails. So the work in the database does
/// not grow with the report: what is needed is read at once, decided here,
/// and written with one statement for each table.
fn record(probe: &str, report: &Report, awake: &[String]) -> Result<bool, String> {
    let results: HashMap<&str, &Outcome> = report
        .results
        .iter()
        .rev() // the first word on a check is the one that stays
        .map(|o| (o.id.as_str(), o))
        .collect();
    let given: Vec<&str> = report
        .given
        .iter()
        .map(String::as_str)
        .filter(|id| results.contains_key(id))
        .collect();
    if given.is_empty() {
        return Ok(false);
    }
    let ids = serde_json::json!(given).to_string();
    let mut said: HashMap<String, Vec<Word>> = HashMap::new();
    let rows = query(
        "SELECT id, probe, at, ok, fails FROM seen WHERE id IN (SELECT value FROM json_each(?1))",
        &params![ids.as_str()],
    )?;
    for i in 0..rows.len() {
        said.entry(text(&rows, i, "id")).or_default().push(Word {
            probe: text(&rows, i, "probe"),
            at: int(&rows, i, "at").unwrap_or(0),
            ok: int(&rows, i, "ok"),
            fails: int(&rows, i, "fails").unwrap_or(0),
        });
    }
    // Taken off the list meanwhile: not in the rows, and so left out.
    let rows = query(
        "SELECT id, json, state, since, detail, ms, cert_until, cert_told, unable, unable_told
         FROM checks WHERE id IN (SELECT value FROM json_each(?1))",
        &params![ids.as_str()],
    )?;
    let now = now();
    let mut done = Done::default();
    for i in 0..rows.len() {
        let id = text(&rows, i, "id");
        if let (Some(check), Some(outcome)) = (list::check(&rows, i), results.get(id.as_str())) {
            let said = said.entry(id).or_default();
            done.judge(
                probe,
                &Before::read(&rows, i, check),
                outcome,
                said,
                awake,
                now,
            );
        }
    }
    done.write(probe, now)
}

/// A check before a word on it.
struct Before {
    check: Check,
    state: String,
    since: Option<i64>,
    detail: String,
    ms: Option<i64>,
    cert_until: Option<i64>,
    cert_told: Option<i64>,
    unable: i64,
    unable_told: bool,
}

impl Before {
    fn read(rows: &Rows, i: usize, check: Check) -> Self {
        Self {
            check,
            state: text(rows, i, "state"),
            since: int(rows, i, "since"),
            detail: text(rows, i, "detail"),
            ms: int(rows, i, "ms"),
            cert_until: int(rows, i, "cert_until"),
            cert_told: int(rows, i, "cert_told"),
            unable: int(rows, i, "unable").unwrap_or(0),
            unable_told: int(rows, i, "unable_told") == Some(1),
        }
    }
}

/// What a report changes: the rows to write, each table's as SQL reads them
/// from one JSON array.
#[derive(Default)]
struct Done {
    seen: Vec<(String, Option<i64>, i64, String)>,
    checks: Vec<Row>,
    /// Check, new state, why.
    events: Vec<(String, &'static str, String)>,
    /// Check, and 1 if it is down.
    history: Vec<(String, i64)>,
    alerts: Vec<(&'static str, String)>,
    changed: bool,
}

/// A row of `checks`, without what the list gives: id, state, since, detail,
/// ms, cert_until, cert_told, unable, unable_told.
type Row = (
    String,
    String,
    Option<i64>,
    String,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    i64,
    i64,
);

impl Done {
    /// Takes the word of `probe` on one check, and decides what follows.
    fn judge(
        &mut self,
        probe: &str,
        before: &Before,
        outcome: &Outcome,
        said: &mut Vec<Word>,
        awake: &[String],
        now: i64,
    ) {
        let Before { check, .. } = before;
        let id = check.id.as_str();
        let said_detail = clean(&outcome.detail);
        let last = said.iter().position(|w| w.probe == probe);
        let last = last.map(|i| said.swap_remove(i));
        let fails = match outcome.ok {
            Some(false) => last.map_or(0, |w| w.fails) + 1,
            _ => 0,
        };
        let ok = outcome.ok.map(i64::from);
        said.push(Word {
            probe: probe.to_owned(),
            at: now,
            ok,
            fails,
        });
        self.seen
            .push((id.to_owned(), ok, fails, said_detail.clone()));
        let words = words(check, said, awake, now);
        let Before {
            mut since,
            mut ms,
            mut cert_until,
            mut cert_told,
            ..
        } = *before;
        let mut after = before.state.as_str();
        let mut detail = before.detail.as_str();
        let (mut unable, mut unable_told) = (0, false);
        if outcome.ok.is_none() {
            // Nobody watches a check that no probe can make: say so, once.
            unable = before.unable + 1;
            let tell = !before.unable_told && words.able == 0 && unable >= UNABLE;
            unable_told = before.unable_told || tell;
            if words.able == 0 {
                detail = &said_detail;
            }
            if tell {
                let name = &check.name;
                self.alerts.push((
                    "unable",
                    format!("NOT WATCHED: {name}: no probe can make this check: {said_detail}."),
                ));
                self.changed = true;
            }
        } else {
            let new = state(&before.state, &words, check.retries);
            after = new;
            if new != before.state {
                self.change(before, new, &said_detail, words.failing == 1, now);
                since = Some(now);
            }
            ms = i64::try_from(outcome.ms).ok();
            // The page shows why it fails while it fails; else, the last
            // answer.
            if outcome.ok == Some(false) || words.failing == 0 {
                detail = &said_detail;
            }
            if let Some(until) = outcome.cert_until {
                cert_until = Some(until);
                let days = (until.saturating_mul(1_000) - now) / DAY_MS;
                // Once a day until it is renewed. By time, not by
                // certificate: two machines behind one name may show two.
                let today = cert_told.is_some_and(|at| now - at < DAY_MS);
                if days < i64::from(check.cert_days()) && !today {
                    cert_told = Some(now);
                    let name = &check.name;
                    self.alerts.push((
                        "certificate",
                        format!("Certificate of {name}: {days} days left."),
                    ));
                    self.changed = true;
                }
            }
            if after != "unknown" {
                self.history
                    .push((id.to_owned(), i64::from(after == "down")));
            }
        }
        self.checks.push((
            id.to_owned(),
            after.to_owned(),
            since,
            detail.to_owned(),
            ms,
            cert_until,
            cert_told,
            unable,
            i64::from(unable_told),
        ));
    }

    /// Notes that a check changed its state, and tells who should know.
    fn change(
        &mut self,
        before: &Before,
        after: &'static str,
        detail: &str,
        alone: bool,
        now: i64,
    ) {
        let check = &before.check;
        let label = if check.group.is_empty() {
            check.name.clone()
        } else {
            format!("{} ({})", check.name, check.group)
        };
        let one = if alone {
            ". Seen by one place only"
        } else {
            ""
        };
        self.changed = true;
        // That a new check works is no news.
        if (before.state.as_str(), after) == ("unknown", "up") {
            return;
        }
        let why = if after == "down" {
            format!("{detail}{one}")
        } else {
            String::new()
        };
        self.events.push((check.id.clone(), after, why));
        match (before.state.as_str(), after) {
            (_, "down") => self
                .alerts
                .push(("down", format!("DOWN: {label}: {detail}{one}."))),
            ("down", "up") => {
                let minutes = before.since.map_or(0, |s| (now - s) / 60_000);
                self.alerts
                    .push(("up", format!("Up again: {label}, after {minutes} min.")));
            }
            _ => {}
        }
    }

    /// Writes it all, one statement a table.
    fn write(self, probe: &str, now: i64) -> Result<bool, String> {
        exec(
            "INSERT INTO seen (id, probe, at, ok, fails, detail)
             SELECT value ->> 0, ?2, ?3, value ->> 1, value ->> 2, value ->> 3
             FROM json_each(?1) WHERE true
             ON CONFLICT (id, probe) DO UPDATE SET at = excluded.at, ok = excluded.ok,
             fails = excluded.fails, detail = excluded.detail",
            &params![json(&self.seen)?, probe, now],
        )?;
        exec(
            "UPDATE checks SET (state, since, detail, ms, cert_until, cert_told, unable, unable_told) =
             (new.value ->> 1, new.value ->> 2, new.value ->> 3, new.value ->> 4, new.value ->> 5,
              new.value ->> 6, new.value ->> 7, new.value ->> 8)
             FROM json_each(?1) AS new WHERE checks.id = new.value ->> 0",
            &params![json(&self.checks)?],
        )?;
        if !self.events.is_empty() {
            exec(
                "INSERT INTO events (at, id, state, detail)
                 SELECT ?2, value ->> 0, value ->> 1, value ->> 2 FROM json_each(?1)",
                &params![json(&self.events)?, now],
            )?;
            exec(
                "DELETE FROM events WHERE seq <= (SELECT max(seq) FROM events) - ?1",
                &params![EVENTS],
            )?;
        }
        alerts::add_all(&self.alerts)?;
        if !self.history.is_empty() {
            exec(
                "INSERT INTO history (span, id, at, n, bad)
                 SELECT s.value ->> 0, h.value ->> 0, s.value ->> 1, 1, h.value ->> 1
                 FROM json_each(?1) AS h, json_each(?2) AS s WHERE true
                 ON CONFLICT (span, id, at) DO UPDATE SET n = n + 1, bad = bad + excluded.bad",
                &params![
                    json(&self.history)?,
                    serde_json::json!([["h", now / HOUR_MS], ["d", now / DAY_MS]]).to_string()
                ],
            )?;
        }
        forget(now)?;
        Ok(self.changed)
    }
}

fn json(rows: &impl serde::Serialize) -> Result<String, String> {
    serde_json::to_string(rows).map_err(|e| e.to_string())
}

/// Deletes the hours and days that are too old, once an hour.
fn forget(now: i64) -> Result<(), String> {
    let hour = now / HOUR_MS;
    if setting("forgot")? == hour {
        return Ok(());
    }
    for (span, oldest) in [("h", hour - HOURS), ("d", now / DAY_MS - DAYS)] {
        exec(
            "DELETE FROM history WHERE span = ?1 AND id IN (SELECT id FROM checks) AND at < ?2",
            &params![span, oldest],
        )?;
    }
    set("forgot", hour)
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
