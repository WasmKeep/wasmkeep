//! What the bucket holds of an app's data keys, copy by copy, for
//! `wasmkeep state status` ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 8). It reads what [`StateKeys::read`] refuses, says why, and
//! says what it could not check. It holds ids, numbers and times, never a
//! key: no [`DataKey`](crate::sealed::DataKey) leaves this file.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use super::{
    Current, FilesUse, History, Plain, RESERVATION, StateKeyError, StateKeys, Use, age, answered,
    copy_name, created_ms, id_of, parse_copy, unwrap_copy,
};
use wasmkeep_cluster::sealed_state::standing::Marked;
use wasmkeep_cluster::state_root::StateRoot;

use crate::secrets::SecretsKey;

/// How the app stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing {
    /// Nothing is under `state-keys/`: not sealed.
    NoKeys,
    /// `current` is `none`: not sealed, its first key being drawn, or left
    /// so by a command that died.
    Drawing,
    /// What `current` says.
    Line {
        /// As it is written.
        line: Current,
        /// `None`: its MAC was checked. Else why it could not be.
        unchecked: Option<StateKeyError>,
    },
    /// `current` is gone, altered or unreadable: every node refuses the app.
    Broken {
        /// Why.
        why: StateKeyError,
        /// What it says, if it can be read all the same. Not to be believed.
        says: Option<Current>,
    },
}

/// One wrapped copy of a data key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Copy {
    /// It opens, and is the key its number has.
    Opens,
    /// It has the right form; the secrets key it is wrapped under was not
    /// given.
    NotChecked,
    /// It does not open, or is another key.
    Damaged(StateKeyError),
}

/// One data key number.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Number {
    /// Its reservation is there.
    pub reserved: bool,
    /// The data key id: of the key, if a copy opened, else as the
    /// reservation says.
    pub id: Option<String>,
    /// When it was drawn, if a copy opened.
    pub created_ms: Option<u64>,
    /// Its copies, by the id of the secrets key each is wrapped under.
    pub copies: BTreeMap<String, Copy>,
}

/// An app's data keys, as found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// `tenant/app`.
    pub app: String,
    /// How it stands.
    pub standing: Standing,
    /// Every number there is something of.
    pub numbers: BTreeMap<u64, Number>,
    /// When a copy of each secrets key that opens the data key in use was last tried
    /// ([`StateKeys::try_copy`]), by its id; `None`: never.
    pub tried: BTreeMap<String, Option<u64>>,
    /// Ids of the secrets keys that were given.
    pub given: Vec<String>,
    /// What the history is sealed under, if it was read.
    pub history: Option<History>,
    /// The time ages are counted at, in milliseconds since the epoch.
    pub now_ms: u64,
    /// What is missing or damaged.
    pub problems: Vec<String>,
    /// What works, and is the operator's to do something about.
    pub to_do: Vec<String>,
    /// What is harmless, and good to know.
    pub notes: Vec<String>,
    /// What could not be checked, and why.
    pub not_checked: Vec<String>,
}

impl StateKeys {
    /// Everything there is to say of the app's data keys, with `keys` (none
    /// is fine: it says what it then could not check), and with what
    /// `history` found, if it was read. It writes nothing.
    ///
    /// # Errors
    /// The bucket's only: anything wrong with the keys is in the report.
    pub async fn report(
        &self,
        keys: &[SecretsKey],
        history: Option<History>,
        now_ms: u64,
    ) -> Result<Report, StateKeyError> {
        let mut report = Report {
            app: format!("{}/{}", self.tenant, self.app),
            standing: self.standing(keys).await?,
            numbers: BTreeMap::new(),
            tried: BTreeMap::new(),
            given: keys.iter().map(|key| key.id().to_owned()).collect(),
            history,
            now_ms,
            problems: Vec::new(),
            to_do: Vec::new(),
            notes: Vec::new(),
            not_checked: Vec::new(),
        };
        if let Some(line) = report.line().filter(|line| line.used > Use::Unused) {
            match self.marked().await? {
                Marked::Sealed => {}
                Marked::Never => report.to_do.push(
                    "the app's upgrade floor does not say that the app is encrypted. A node that \
                     may not read state-keys/ would take it for one that is not, and write in the \
                     clear: run `wasmkeep state seal` again, which says it there and changes \
                     nothing else"
                        .into(),
                ),
                Marked::Unclear => report.not_checked.push(
                    "whether the app's upgrade floor says that it is encrypted: it cannot be read"
                        .into(),
                ),
            }
            let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
            let found =
                crate::asks::refused_by(self.store.as_ref(), &root, |u| line.takes(u), now_ms)
                    .await;
            match found.map(|(refused, old)| [refused, old].concat()) {
                Ok(there) if there.is_empty() => {}
                Ok(there) => report.to_do.push(format!(
                    "what `map check` or `map repair` asked is still there, in the clear, under a \
                     data key that the app takes no more, or older than anybody waits for, and \
                     may have keys of rows in it: {}. Once no such command runs, delete it",
                    there
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
                Err(e) => report
                    .not_checked
                    .push(format!("what maps were asked (control/asks/): {e}")),
            }
        }
        for (number, listed) in self.list().await? {
            let mut one = Number {
                reserved: listed.reserved,
                ..Number::default()
            };
            let mut reserved = None;
            if listed.reserved {
                match answered(self.reserved(number).await)? {
                    Ok(id) => reserved = id,
                    Err(e) => report.problems.push(e.to_string()),
                }
            }
            let mut opened: Option<Plain> = None;
            for id in listed.under {
                let name = copy_name(number, &id);
                let read = match answered(self.fetch(&name).await)? {
                    // Gone since the listing.
                    Ok(None) => continue,
                    Ok(Some((object, _))) => match keys.iter().find(|key| key.id() == id) {
                        Some(key) => unwrap_copy(key, &self.place(), number, &object).map(Some),
                        None => parse_copy(&name, &id, &object).map(|_| None),
                    },
                    Err(e) => Err(e),
                };
                let copy = match read {
                    Ok(None) => Copy::NotChecked,
                    Ok(Some(plain)) => {
                        let differs = reserved.is_some_and(|id| id != id_of(&plain))
                            || opened.as_ref().is_some_and(|first| *first != plain);
                        opened.get_or_insert(plain);
                        if differs {
                            Copy::Damaged(StateKeyError::Differ(number))
                        } else {
                            Copy::Opens
                        }
                    }
                    Err(why) => Copy::Damaged(why),
                };
                one.copies.insert(id, copy);
            }
            one.id = opened
                .as_ref()
                .map(id_of)
                .or(reserved)
                .map(|id| id.to_string());
            one.created_ms = opened.as_ref().map(created_ms);
            report.numbers.insert(number, one);
        }
        let current = report.line().map(|line| line.number);
        let current = current.and_then(|number| report.numbers.get(&number));
        let ids: Vec<String> =
            current.map_or_else(Vec::new, |one| one.copies.keys().cloned().collect());
        for id in ids {
            match answered(self.last_tried(&id).await) {
                Ok(tried) => drop(report.tried.insert(id, tried.unwrap_or_default())),
                // Its right is another than that on the data keys.
                Err(e) => report.not_checked.push(format!(
                    "when a copy of secrets key {id} was last tried: {e}"
                )),
            }
        }
        report.judge();
        Ok(report)
    }

    async fn standing(&self, keys: &[SecretsKey]) -> Result<Standing, StateKeyError> {
        let found = match answered(self.current_version().await)? {
            Ok((None, None)) => return Ok(Standing::NoKeys),
            Ok((None, Some(_))) => return Ok(Standing::Drawing),
            Ok((Some(line), _)) => line,
            Err(why) => return Ok(Standing::Broken { why, says: None }),
        };
        let line = found.current;
        match answered(self.check(keys, &found).await)? {
            Ok(_) => Ok(Standing::Line {
                line,
                unchecked: None,
            }),
            // No given key opens the data key: not a fault of the line.
            Err(e @ StateKeyError::OtherSecretsKeys { .. }) => Ok(Standing::Line {
                line,
                unchecked: Some(e),
            }),
            Err(why) => Ok(Standing::Broken {
                why,
                says: Some(line),
            }),
        }
    }
}

impl Report {
    /// The line, whether it can be believed or not.
    #[must_use]
    pub fn line(&self) -> Option<Current> {
        match &self.standing {
            Standing::Line { line, .. } => Some(*line),
            Standing::Broken { says, .. } => *says,
            Standing::NoKeys | Standing::Drawing => None,
        }
    }

    /// Whether the app is sealed, as written: see [`Self::is_checked`].
    /// `None`: what is there cannot tell, or its history says otherwise.
    #[must_use]
    pub fn sealed(&self) -> Option<bool> {
        let sealed = match &self.standing {
            Standing::NoKeys | Standing::Drawing => false,
            Standing::Line { line, .. } => line.used != Use::Unused,
            Standing::Broken { .. } => return None,
        };
        (sealed || !self.has_sealed_history()).then_some(sealed)
    }

    /// Whether [`Self::sealed`] was checked: a line by its MAC, and an app that
    /// says it is not sealed by its history, since whoever wipes `state-keys/`
    /// leaves the history sealed.
    #[must_use]
    pub fn is_checked(&self) -> bool {
        let line = match &self.standing {
            Standing::NoKeys | Standing::Drawing => true,
            Standing::Line { unchecked, .. } => unchecked.is_none(),
            Standing::Broken { .. } => false,
        };
        match self.sealed() {
            Some(true) => line,
            Some(false) => line && self.history.is_some(),
            None => false,
        }
    }

    fn has_sealed_history(&self) -> bool {
        self.history.as_ref().is_some_and(|h| !h.sealed.is_empty())
    }

    /// The age of data key `number`; `None` if it is not known.
    #[must_use]
    pub fn age(&self, number: u64) -> Option<Duration> {
        age(self.numbers.get(&number)?.created_ms?, self.now_ms)
    }

    /// Fills in what is wrong, what is not and what was not checked.
    fn judge(&mut self) {
        let line = self.line();
        let current = line.map(|line| line.number);
        match &self.standing {
            Standing::Broken { why, .. } => self.problems.insert(
                0,
                format!(
                    "{why}. Every node and command refuses the app until the line is back: from a \
                     version the bucket kept, or a backup, or with `wasmkeep state seal \
                     --rewrite-current`"
                ),
            ),
            Standing::Line {
                unchecked: Some(why),
                ..
            } => self.not_checked.push(format!(
                "whether state-keys/current is authentic: {}",
                self.why_not(why)
            )),
            Standing::Drawing => self.notes.push(
                "state-keys/current is `none`: a first data key is being drawn, or the command \
                 that drew it died. Nothing is sealed; run `wasmkeep state seal` again"
                    .into(),
            ),
            Standing::Line { .. } | Standing::NoKeys => {}
        }
        if self.sealed() == Some(true) {
            let files = line.and_then(|line| line.files);
            self.notes.push(match files.map(|files| files.used) {
                None if line.is_some_and(|line| line.turn.links.is_some()) => "files are not encrypted yet, \
                         and about to be: links to them lead to nodes. An hour after every node \
                         knew that, `wasmkeep state seal --files` can go on; with --give-up it \
                         takes this back. Static assets, names and sizes are not encrypted"
                    .into(),
                None => "only actors' state is encrypted: files (`wasmkeep:actor/blobs`), static \
                         assets, names and sizes are not"
                    .into(),
                Some(FilesUse::SealedOnly) => "files are encrypted too, and one in the clear is \
                                               refused. Static assets, names and sizes are not \
                                               encrypted"
                    .into(),
                Some(FilesUse::Sealed) => "a file is encrypted when it is written, and one from \
                                           before that may still be in the clear in the bucket, \
                                           and is read: of an app that had some before, or whose \
                                           first deploy was cut off or was not the only one. \
                                           `wasmkeep app files` counts them, and `wasmkeep state seal \
                                           --files --finish` ends it. Static assets, names and \
                                           sizes are not encrypted"
                    .into(),
            });
        }
        let sealed = self.sealed() == Some(true);
        for (id, _) in self.tried.iter().filter(|(_, at)| sealed && at.is_none()) {
            self.to_do.push(format!(
                "no copy of secrets key {id} was ever tried here. Whoever loses that key loses \
                 the app's state and every backup of it, for good: bring your copy back from \
                 where you keep it, and run `wasmkeep state try-copy`"
            ));
        }
        self.judge_gaps(line);
        // Of the current one only: a rotation is what gives a new age, and
        // changes nothing of the others.
        if let Some(number) = current
            && self
                .numbers
                .get(&number)
                .is_some_and(|one| one.created_ms.is_some())
            && self.age(number).is_none()
        {
            self.to_do.push(format!(
                "the age of data key {number}, the current one, is unknown: the clock of the \
                 machine that drew it was wrong, or this one's is. No rotation by age would ever \
                 come for it. Check this machine's clock; if it is right, run `wasmkeep state \
                 rotate-key`"
            ));
        }
        let named = |number| {
            let history = self.history.as_ref()?;
            Some(history.sealed.get(&number).map_or(0, |under| under.count()))
        };
        for (&number, one) in &self.numbers {
            if !one.reserved {
                self.problems.push(format!(
                    "data key {number}: its reservation (state-keys/{}) is missing. Its copies \
                     still open it",
                    copy_name(number, RESERVATION)
                ));
            }
            for (id, copy) in &one.copies {
                match copy {
                    Copy::Damaged(why) => self
                        .problems
                        .push(format!("data key {number}, under secrets key {id}: {why}")),
                    Copy::NotChecked => self.not_checked.push(format!(
                        "whether data key {number} opens under secrets key {id}: that key was not \
                         given"
                    )),
                    Copy::Opens => {}
                }
            }
            if !one.copies.is_empty() {
                continue;
            }
            let text = format!("data key {number} was reserved and has no wrapped copy");
            match named(number) {
                _ if current == Some(number) => self.problems.push(format!(
                    "{text}, and it is the current one: every node refuses the app"
                )),
                Some(objects @ 1..) => self.problems.push(format!(
                    "{text}, and {objects} object(s) of the history are sealed under it: they \
                     cannot be read"
                )),
                Some(0) => self.notes.push(format!(
                    "{text}. No object of the history names it: its command died before it used it"
                )),
                None => self.notes.push(format!(
                    "{text}: its command died before it used it, or still runs, or its copies \
                     were deleted. --history tells whether anything is sealed under it"
                )),
            }
        }
        self.judge_history(line);
    }

    /// Why something was not checked, as an operator can act on it.
    fn why_not(&self, why: &StateKeyError) -> String {
        if self.given.is_empty() {
            "no secrets key was given (--secrets-key)".into()
        } else {
            why.to_string()
        }
    }

    /// Numbers of which nothing is left: each is drawn after every one before
    /// it, so a number that is skipped was there.
    fn judge_gaps(&mut self, line: Option<Current>) {
        let mut gaps = Vec::new();
        let mut next = 0;
        for &number in self.numbers.keys() {
            if number > next {
                gaps.push((next, number - 1));
            }
            next = number.saturating_add(1);
        }
        if let Some(line) = line
            && line.number >= next
        {
            gaps.push((next, line.number));
        }
        // What the app takes no more, and what it does, each on its own.
        let oldest = line.map_or(0, |line| line.oldest);
        for (from, to) in gaps {
            if from < oldest {
                self.judge_gap(from, to.min(oldest - 1), Some(oldest));
            }
            if to >= oldest {
                self.judge_gap(from.max(oldest), to, None);
            }
        }
    }

    /// Of the data keys `from` to `to` nothing is left. `retired`: the app takes nothing under
    /// a number below that one, theirs among them.
    fn judge_gap(&mut self, from: u64, to: u64, retired: Option<u64>) {
        let which = if from == to {
            format!("data key {from}: nothing is left of it")
        } else {
            format!("data keys {from} to {to}: nothing is left of them")
        };
        let sealed = self.history.as_ref().map(|history| &history.sealed);
        let needed = sealed.is_some_and(|sealed| sealed.range(from..=to).next().is_some());
        match retired.filter(|_| !needed) {
            Some(oldest) => self.notes.push(format!(
                "{which}. The app takes nothing under a data key below {oldest}, so nothing here \
                 needs it: a restore into a new place brings the keys that its backup needs. An \
                 older backup carries its own"
            )),
            None => self.problems.push(format!(
                "{which}, not even a reservation. What was sealed under them cannot be read; a \
                 backup carries the keys"
            )),
        }
    }

    fn judge_history(&mut self, line: Option<Current>) {
        let Some(history) = &self.history else {
            self.not_checked.push(if self.sealed() == Some(false) {
                "whether the history holds sealed objects, which would mean that the app was \
                 sealed and lost its data keys: it was not read (--history)"
                    .into()
            } else {
                "what the history is sealed under, and how much of it is plain: it was not read \
                 (--history)"
                    .into()
            });
            return;
        };
        if history.unreadable > 0 {
            self.problems.push(format!(
                "{} object(s) of the history are neither plain nor sealed in a form this version \
                 reads: {}",
                history.unreadable,
                history.unreadable_named.join(", ")
            ));
        }
        if history.other > 0 {
            self.notes.push(format!(
                "{} object(s) in the actors' folders are no history by their names, and were not \
                 looked at: {}",
                history.other,
                history.other_named.join(", ")
            ));
        }
        let broken = matches!(self.standing, Standing::Broken { .. });
        if !broken && self.sealed().is_none() {
            self.problems.push(
                "the history holds sealed objects, and state-keys/current does not say that the \
                 app is sealed: its data keys or its line are missing, or were put back to an \
                 older state. A backup carries them"
                    .into(),
            );
        }
        for (&number, under) in &history.sealed {
            let example = &under.example;
            let held = self.numbers.get(&number);
            if held.is_none() && self.line().is_none_or(|line| number > line.number) {
                self.problems.push(format!(
                    "{} object(s) are sealed under data key {number}, of which nothing is here \
                     (one is {example})",
                    under.count()
                ));
            }
            let id = held.and_then(|one| one.id.as_ref());
            let foreign: u64 = under
                .by_id
                .iter()
                .filter(|(named, _)| id.is_some_and(|id| id != *named))
                .map(|(_, count)| count)
                .sum();
            if foreign > 0 {
                self.problems.push(format!(
                    "{foreign} object(s) name data key {number} with an id it does not have: they \
                     were sealed under another key"
                ));
            }
        }
        let Some(line) = line else { return };
        let below = history.below(line.oldest);
        if below > 0 {
            self.problems.push(format!(
                "{below} object(s) are sealed under a number below the oldest accepted, {}: \
                 readers refuse them",
                line.oldest
            ));
        }
        if line.used == Use::SealedOnly && history.plain > 0 {
            self.problems.push(format!(
                "{} object(s) are plain, in an app that is sealed-only: readers refuse them",
                history.plain
            ));
        }
    }

    fn headline(&self) -> String {
        if let Standing::Broken { why, .. } = &self.standing {
            return format!("BROKEN: {why}. Whether it is sealed is not known");
        }
        if self.sealed().is_none() {
            return "BROKEN: it says that it is not sealed, and its history is".into();
        }
        let said: String = match &self.standing {
            Standing::NoKeys => "not sealed (it has no data key)".into(),
            Standing::Drawing => "not sealed (its first data key is not ready)".into(),
            Standing::Broken { .. } => String::new(),
            Standing::Line { line, .. } => match line.used {
                Use::Unused => "not sealed (it has a data key that nothing uses yet)".into(),
                Use::Sealed => {
                    "sealed; plain history is still read (the conversion is not finished)".into()
                }
                Use::SealedOnly => "sealed-only: plain history is refused".into(),
            },
        };
        let how = match &self.standing {
            _ if self.is_checked() => "",
            Standing::Line {
                unchecked: Some(_), ..
            } => " As written, NOT CHECKED: see below.",
            _ => " Its history was NOT READ: see below.",
        };
        format!("{said}.{how}")
    }

    /// The report as text, several lines.
    #[must_use]
    pub fn to_text(&self) -> String {
        let mut out = format!("{}: {}\n", self.app, self.headline());
        if let Some(line) = self.line() {
            let checked = match &self.standing {
                Standing::Line {
                    unchecked: None, ..
                } => "authentic",
                Standing::Line { .. } => "not checked",
                _ => "NOT to be believed",
            };
            let _ = writeln!(
                out,
                "  current line: data key {}, oldest accepted {}, use {} ({checked})",
                line.number,
                line.oldest,
                line.used.word()
            );
        }
        let current = self.line().map(|line| line.number);
        for (&number, one) in &self.numbers {
            let mark = if current == Some(number) {
                " (current)"
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "  data key {number}{mark}: age {}, id {}",
                self.age(number).map_or_else(|| "unknown".into(), days),
                one.id.as_deref().unwrap_or("unknown")
            );
            for (id, copy) in &one.copies {
                let state = match copy {
                    Copy::Opens => "opens",
                    Copy::NotChecked => "not checked",
                    Copy::Damaged(_) => "DAMAGED",
                };
                let _ = writeln!(out, "    wrapped under secrets key {id}: {state}");
            }
            if one.copies.is_empty() {
                let _ = writeln!(out, "    no wrapped copy");
            }
        }
        for (id, tried) in &self.tried {
            let Some(at) = tried else { continue };
            let ago = Duration::from_millis(self.now_ms.saturating_sub(*at));
            let _ = writeln!(
                out,
                "  a copy of secrets key {id} was last tried {} ago, and opened them",
                days(ago)
            );
        }
        if let Some(history) = &self.history {
            let _ = writeln!(
                out,
                "  history: {} object(s), {} plain (counted by their first bytes, not opened)",
                history.total(),
                history.plain
            );
            for (number, under) in &history.sealed {
                let _ = writeln!(out, "    sealed under data key {number}: {}", under.count());
            }
        }
        for (title, lines) in [
            ("Missing or damaged", &self.problems),
            ("To do", &self.to_do),
            ("Good to know", &self.notes),
            ("Not checked", &self.not_checked),
        ] {
            if !lines.is_empty() {
                let _ = writeln!(out, "{title}:");
                for line in lines {
                    let _ = writeln!(out, "  - {line}");
                }
            }
        }
        out
    }

    /// The report as JSON. An age, an id or `sealed` that is not known is
    /// `null`.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::json;
        let state = match &self.standing {
            Standing::NoKeys => "no-data-key",
            Standing::Drawing => "drawing-first-key",
            Standing::Line { line, .. } => line.used.word(),
            Standing::Broken { .. } => "broken",
        };
        let checked = matches!(
            self.standing,
            Standing::Line {
                unchecked: None,
                ..
            }
        );
        let current = self.line().map(|line| {
            json!({
                "data_key": line.number,
                "oldest_accepted": line.oldest,
                "use": line.used.word(),
                "files": line.files.map(|files| json!({
                    "use": files.used.word(),
                    "oldest_accepted": files.oldest,
                })),
                "files_links_only": line.turn.links.is_some(),
                "files_step_known_since_ms": line.turn.since,
                "authentic": match &self.standing {
                    Standing::Broken { .. } => Some(false),
                    _ => checked.then_some(true),
                },
            })
        });
        let keys: Vec<_> = self
            .numbers
            .iter()
            .map(|(&number, one)| {
                let copies: Vec<_> = one
                    .copies
                    .iter()
                    .map(|(id, copy)| {
                        let (state, error) = match copy {
                            Copy::Opens => ("opens", None),
                            Copy::NotChecked => ("not-checked", None),
                            Copy::Damaged(why) => ("damaged", Some(why.to_string())),
                        };
                        json!({"secrets_key_id": id, "state": state, "error": error})
                    })
                    .collect();
                json!({
                    "number": number,
                    "id": one.id,
                    "reserved": one.reserved,
                    "age_secs": self.age(number).map(|age| age.as_secs()),
                    "wrapped_under": copies,
                })
            })
            .collect();
        let history = self.history.as_ref().map(|history| {
            let sealed: Vec<_> = history
                .sealed
                .iter()
                .map(|(number, under)| json!({"data_key": number, "objects": under.count()}))
                .collect();
            json!({
                "objects": history.total(),
                "plain": history.plain,
                "sealed": sealed,
                "unreadable": history.unreadable,
                "other": history.other,
            })
        });
        json!({
            "app": self.app,
            "sealed": self.sealed(),
            "checked": self.is_checked(),
            "state": state,
            "current": current,
            "data_keys": keys,
            "key_copies_tried_ms": self.tried,
            "history": history,
            "problems": self.problems,
            "to_do": self.to_do,
            "notes": self.notes,
            "not_checked": self.not_checked,
        })
    }
}

/// An age in the two largest units that say something.
fn days(age: Duration) -> String {
    let minutes = age.as_secs() / 60;
    let (days, hours) = (minutes / (24 * 60), minutes / 60);
    match (days, hours) {
        (0, 0) => format!("{minutes} min"),
        (0, _) => format!("{hours} h {} min", minutes % 60),
        _ => format!("{days} d {} h", hours % 24),
    }
}
