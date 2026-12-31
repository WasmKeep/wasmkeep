//! `actor restore` of one actor of a sharded map (ADR 0049): refused while
//! the map is not held, unless the operator accepts what that can cost.
//!
//! A split or a merge moves rows between two shards that trust each other's
//! last word. Put back alone, one of them forgets its own, and the other
//! deletes, or serves, on the strength of it. The guide's order avoids that:
//! hold, wait, a quiet moment, `check`, `repair`, lift.
//!
//! A quiet moment is no good either if it lies before a change that moved rows
//! of this shard: it would serve the rows of then, and once that change has
//! ended nothing in the map tells them from the newer ones. Nor is one before a
//! change that the directory took, for the directory: its map is then older than the
//! shards, and gives what they serve to others. The keeper may go back: the directory
//! alone says who serves, and `repair` raises the keeper's numbers.
use anyhow::bail;
use wasmkeep_storage::{ActorDb, SqlValue};

/// The shard class's configuration value that holds its maps, as the SDKs
/// read it.
const HOLD: &str = "WASMKEEP_SHARD_HOLD";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    Shard,
    Keeper,
    Directory,
}
/// An actor's part in a sharded map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Member {
    part: Part,
    /// The class of the map's shards and keeper: the one whose
    /// configuration holds the map.
    class: String,
    map: String,
    /// A split or a merge was running, by this database.
    pub(crate) changing: bool,
    /// The number of that change, if all that is left of it here is to hear
    /// that it is over: [`Moment::changing`].
    ending: Option<i64>,
    /// The highest number of a change that was over for this shard, by its own
    /// database: no clock is asked. `None`: not a shard, or one that was itself
    /// put back or deleted, whose number says nothing.
    pub(crate) done: Option<i64>,
    /// The version of the map in this database: the directory's.
    pub(crate) version: Option<i64>,
}
impl Member {
    pub(crate) fn is_directory(&self) -> bool {
        self.part == Part::Directory
    }
    /// The map's keeper, `(class, name)`: it lists the map's changes.
    pub(crate) fn keeper(&self) -> (&str, &str) {
        (&self.class, &self.map)
    }
}

/// How far from a change a moment must be: a shard finishes its part a little after
/// the keeper has written the end. As long as a call may still arrive, too: the wait
/// after a hold. The node's own bound for that, by which a restored actor waits.
fn margin_ms() -> i64 {
    i64::try_from(wasmkeep_server::restored_actor_waits().as_millis()).unwrap_or(i64::MAX)
}
/// The same, as the command says it.
fn margin() -> String {
    format!("{} s", margin_ms() / 1_000)
}

/// How long after a keeper's mark of a restore or a delete its list may still
/// lack a change: the longest a request lives before it is carried out, since
/// what the keeper took in meanwhile is gone. With 20 minutes for one begun in its
/// last minute, and for a node whose clock is behind. The same for both kinds.
const FORGETS_FOR_MS: i64 = {
    use wasmkeep_cluster::control::{DELETE_TTL_MS, RESTORE_TTL_MS};
    let longest = if DELETE_TTL_MS > RESTORE_TTL_MS {
        DELETE_TTL_MS
    } else {
        RESTORE_TTL_MS
    };
    longest as i64 + 20 * 60_000
};

/// A map's changes as its keeper lists them.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Changes {
    /// When each began, and ended (`None`: it runs).
    all: Vec<(i64, Option<i64>)>,
    /// No change since this time is missing (`None`: any may be).
    since: Option<i64>,
    forgot: Forgot,
    /// The numbers of those that ended.
    over: Vec<i64>,
    /// Those that moved rows, or may have; `None`: not said here.
    moved: Option<Vec<Moved>>,
    /// The map's directory, `CLASS/NAME`.
    directory: Option<String>,
}
/// What a keeper that was itself put back, or deleted, may lack. It may also give
/// a change's number again.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Forgot {
    /// It never was.
    #[default]
    Nothing,
    /// Changes that began before this time.
    Until(i64),
    /// Any: it does not say when that was.
    Any,
}
/// A change that moved rows from one shard to another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Moved {
    op: i64,
    begun: i64,
    ended: Option<i64>,
    /// `CLASS/MAP.<n>`, both.
    from: String,
    to: String,
    /// A move by `repair`, not a split or a merge.
    repair: bool,
    took: Took,
}
/// Whether the map took a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Took {
    Yes,
    /// The keeper ended it and does not say: most often it was cancelled, or
    /// refused by the directory. But a keeper that was stopped after the
    /// directory took it, and whose source was then put back, looks the same once
    /// `repair` has ended the change. The version of the map tells
    /// ([`Changes::settle`]): it moves with each change that is taken. With one
    /// that is not, too, since 0.19: the keeper has the directory shut it out. The
    /// entries tell then, since that moves none of theirs.
    Perhaps {
        /// It when this change was let in, by the answer the keeper recorded.
        before: Option<i64>,
        after: After,
    },
}
/// Where the version of the map after a change is found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    /// When the next change was let in, which the list has.
    Next(i64),
    /// It was the last one: in the directory.
    Now,
    /// Changes are missing after it.
    Missing,
}
/// What the directory's database says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Directory {
    pub(crate) version: i64,
    /// The highest version of an entry: that of the last change that was taken.
    taken: Option<i64>,
    /// Put back, it has a version again that it had before.
    forgot: Forgot,
}
impl Directory {
    pub(crate) fn of(db: &mut ActorDb) -> anyhow::Result<Self> {
        let map = rows(
            db,
            "wasmkeep_directory_map",
            "SELECT version FROM wasmkeep_directory_map",
        )?;
        let Some(SqlValue::Integer(version)) = map.first().and_then(|r| r.first()) else {
            bail!("it holds no map");
        };
        Ok(Self {
            version: *version,
            taken: number_of(db, "SELECT max(version) FROM wasmkeep_directory_entries"),
            forgot: forgot(db)?,
        })
    }
}
/// A moment against a map's changes.
#[derive(Debug, PartialEq, Eq)]
enum Near {
    /// No change ran then, nor within the margin.
    Quiet,
    Busy,
    /// The list does not say, and why.
    Unknown(String),
}
impl Changes {
    /// Whether `c` moved rows of the shard `actor`, or the map if it is the
    /// directory: a repair's move changes no map.
    fn concerns(&self, c: &Moved, actor: &str) -> bool {
        let map = self.directory.as_deref() == Some(actor) && !c.repair;
        map || c.from == actor || c.to == actor
    }
    /// From the keeper's database; one that is no keeper's lists none.
    ///
    /// A keeper forgets its oldest requests, the ones it refused counted
    /// with the changes. They are numbered one by one, so the list is whole
    /// from the last gap on. A refused one is written while another change
    /// runs, whose own row can be gone: only a change that was let in shows
    /// that none ran before it. One that was itself put back, or deleted, may
    /// have forgotten any of before: its list is whole from then on. Only the
    /// last time counts, since each comes after what the one before cost.
    pub(crate) fn of(db: &mut ActorDb) -> anyhow::Result<Self> {
        let rows = rows(
            db,
            "wasmkeep_shard_grants",
            "SELECT seq, op, begun, ended FROM wasmkeep_shard_grants ORDER BY seq DESC",
        )?;
        let int = |v: Option<&SqlValue>| match v {
            Some(SqlValue::Integer(n)) => Some(*n),
            _ => None,
        };
        // A keeper that was asked nothing yet has nothing to have forgotten.
        let keeper = self::rows(
            db,
            "wasmkeep_shard_keeper",
            "SELECT * FROM wasmkeep_shard_keeper",
        )?;
        let mut since = (rows.is_empty() && !keeper.is_empty()).then_some(i64::MIN);
        let (mut all, mut over, mut next) = (Vec::new(), Vec::new(), None);
        for row in &rows {
            let (Some(seq), Some(begun)) = (int(row.first()), int(row.get(2))) else {
                anyhow::bail!("a row of the keeper's list does not read");
            };
            let granted = int(row.get(1)).is_some();
            if next.is_none_or(|n| n == seq) {
                next = Some(seq - 1);
                if seq == 1 {
                    since = Some(i64::MIN);
                } else if granted {
                    since = Some(begun);
                }
            }
            if let Some(op) = int(row.get(1)) {
                let ended = int(row.get(3));
                all.push((begun, ended));
                over.extend(ended.map(|_| op));
            }
        }
        // One that was asked nothing yet has no list.
        let moved = if rows.is_empty() {
            Some(Vec::new())
        } else {
            moved(db)
        };
        let mut forgot = forgot(db)?;
        // Deleted and set up again, it still has its first request: nothing is
        // missing since then, if that was sooner.
        if let (Forgot::Until(until), Some(i64::MIN), Some(deleted)) = (forgot, since, deleted(db)?)
            && let Some(first) = rows.last().and_then(|row| int(row.get(2)))
            && first >= deleted
        {
            forgot = Forgot::Until(first.min(until));
        }
        let since = match forgot {
            Forgot::Nothing => since,
            Forgot::Until(until) => since.map(|since| since.max(until)),
            Forgot::Any => None,
        };
        Ok(Self {
            since,
            forgot,
            all,
            over,
            moved,
            directory: directory_of(db),
        })
    }
    /// The directory to ask, `(class, name)`, if a change is in the list that
    /// `actor` was in, and of which the keeper does not say whether the map took
    /// it.
    pub(crate) fn asks(&self, actor: &str) -> Option<(&str, &str)> {
        let mut of = self.moved.iter().flatten();
        let open = of.any(|c| c.took != Took::Yes && self.concerns(c, actor));
        self.directory
            .as_deref()
            .filter(|_| open)
            .and_then(|at| at.split_once('/'))
    }
    /// Leaves out the changes that the map did not take, by its version. A
    /// directory that was itself put back since has one again that it had before:
    /// then they stay, as changes that may have moved rows.
    pub(crate) fn settle(&mut self, directory: &Directory) {
        let whole = |c: &Moved| match directory.forgot {
            Forgot::Nothing => true,
            Forgot::Until(until) => c.begun >= until,
            Forgot::Any => false,
        };
        if let Some(moved) = &mut self.moved {
            moved.retain(|c| {
                let Took::Perhaps { before, after } = c.took else {
                    return true;
                };
                let after = match after {
                    After::Next(version) => Some(version),
                    After::Now => Some(directory.version),
                    After::Missing => None,
                };
                // None that was asked at that version or later was taken.
                let none = before.is_some() && directory.taken.is_some_and(|v| Some(v) <= before);
                !(whole(c) && before.is_some() && (before == after || none))
            });
        }
    }
    fn near(&self, ms: i64) -> impl Iterator<Item = &(i64, Option<i64>)> {
        self.all.iter().filter(move |(begun, ended)| {
            begun.saturating_sub(margin_ms()) < ms
                && ended.is_none_or(|e| ms < e.saturating_add(margin_ms()))
        })
    }
    fn at(&self, ms: i64) -> Near {
        if self.near(ms).next().is_some() {
            return Near::Busy;
        }
        self.lacks(ms).map_or(Near::Quiet, Near::Unknown)
    }
    /// Why the list may lack a change of `ms` or later, if it may.
    fn lacks(&self, ms: i64) -> Option<String> {
        match (self.since, self.forgot) {
            (Some(since), _) if ms >= since => None,
            (_, Forgot::Until(until)) if ms < until => Some(format!(
                "the keeper was itself put back or deleted, and its list is whole only from {} on",
                time(until)
            )),
            (Some(_), _) => Some("it is older than the changes the keeper still lists".into()),
            (None, Forgot::Any) => {
                Some("the keeper was itself put back or deleted, and does not say when".into())
            }
            (None, _) => Some("the keeper is not there, or lists only requests it refused".into()),
        }
    }
    /// Whether a `repair` moves rows to or from the shard `actor` now. Its source may be
    /// deleting them already, which shows at no other shard.
    fn moves_now(&self, actor: &str) -> bool {
        let mut of = self.moved.iter().flatten();
        of.any(|c| c.repair && c.ended.is_none() && (c.from == actor || c.to == actor))
    }
    /// The last change that `actor` was in ([`Self::concerns`]) after `ms`, however
    /// soon after: that the moment is also beside it is another matter, which
    /// `--accept-lost-writes` accepts.
    fn later(&self, actor: &str, ms: i64) -> Option<&Moved> {
        let of = self.moved.iter().flatten();
        of.filter(|c| self.concerns(c, actor))
            .filter(|c| c.begun > ms)
            .max_by_key(|c| c.begun)
    }
    /// The last change that moved rows of the shard `actor`, or may have, and that
    /// was not over for it when `done` was the last one that was. The clocks of two nodes can
    /// place such a moment after the change. A keeper that was itself put back may
    /// give a number again.
    fn unfinished(&self, actor: &str, done: i64) -> Option<&Moved> {
        let of = self.moved.iter().flatten();
        of.filter(|c| self.concerns(c, actor))
            .filter(|c| c.ended.is_some() && c.op > done)
            .filter(|_| self.forgot == Forgot::Nothing)
            .max_by_key(|c| c.begun)
    }
    /// The first quiet moment from `ms` on that is after every change that
    /// moved rows of `actor`.
    fn after_all(&self, actor: &str, ms: i64) -> Option<i64> {
        let from = self.later(actor, ms).map_or(ms, |last| last.begun);
        let [_, after] = self.quiet_around(from);
        after.filter(|at| self.later(actor, *at).is_none())
    }
    /// The nearest whole seconds before and after `ms` that are quiet by
    /// this list, each judged as it will be given.
    fn quiet_around(&self, ms: i64) -> [Option<i64>; 2] {
        let whole = |ms: i64| ms - ms.rem_euclid(1_000);
        let mut before = whole(ms);
        while let Some(begun) = self.near(before).map(|c| c.0).min() {
            before = whole(begun.saturating_sub(margin_ms()));
        }
        let mut after = Some(whole(ms) + 1_000);
        while let Some(at) = after {
            let Some(ends) = self
                .near(at)
                .map(|c| c.1)
                .max_by_key(|e| e.unwrap_or(i64::MAX))
            else {
                break;
            };
            after = ends.map(|e| whole(e.saturating_add(margin_ms() + 999)));
        }
        [Some(before), after].map(|m| m.filter(|m| self.at(*m) == Near::Quiet))
    }
}

/// The moment asked for, and what is known of it.
pub(crate) struct Moment {
    pub(crate) ms: i64,
    /// The keeper's list, or why it could not be read.
    pub(crate) changes: Result<Changes, String>,
    /// `CLASS/NAME` of the actor.
    pub(crate) actor: String,
    /// It is the last of the actor's history: to go back there loses nothing.
    pub(crate) last: bool,
    /// It has a later version of the map than the directory now.
    pub(crate) ahead: bool,
}
impl Moment {
    /// Whether a change of the map ran then, by the actor's own database or
    /// by the keeper's list.
    fn is(&self, member: &Member) -> Near {
        if self.changing(member) {
            return Near::Busy;
        }
        match &self.changes {
            // First: a change that is listed there counts, whoever was in it.
            Ok(changes) => match changes.at(self.ms) {
                Near::Quiet => self.untold(member).map_or(Near::Quiet, Near::Unknown),
                near => near,
            },
            Err(_) => Near::Unknown(self.unread().unwrap_or_default()),
        }
    }
    /// That the keeper's list could not be read, if so.
    fn unread(&self) -> Option<String> {
        let e = self.changes.as_ref().err()?;
        Some(format!("the keeper's list could not be read: {e}"))
    }
    /// Why nobody can say whether rows of this shard have moved since the
    /// moment, or whether the map has changed since, for its directory. The keeper
    /// may go back.
    pub(crate) fn untold(&self, member: &Member) -> Option<String> {
        if member.part == Part::Keeper || self.last || self.ahead {
            return None;
        }
        let Ok(changes) = &self.changes else {
            return self.unread();
        };
        if changes.moved.is_none() {
            return Some("the keeper's list does not say which shards were in a change".into());
        }
        if member.is_directory() && changes.directory.as_ref() != Some(&self.actor) {
            return Some("the keeper does not name this directory".into());
        }
        changes.lacks(self.ms)
    }
    /// Whether a change ran, by the actor's own database.
    ///
    /// The shard that gave a range away drops its record last, once the keeper
    /// has written the end. Stopped between the two, it holds that record until
    /// it runs again, so that every moment until then shows it. Nothing is left
    /// to do in it: the range is given and cleaned, or the change was cancelled
    /// and its copy dropped, and asked again, the other shard and the keeper
    /// answer that it is over. The keeper's list then says alone which moments
    /// are quiet.
    pub(crate) fn changing(&self, member: &Member) -> bool {
        let over = |changes: &Changes| {
            // A keeper that was itself put back may give a number again.
            changes.since.is_some()
                && changes.forgot == Forgot::Nothing
                && member.ending.is_some_and(|op| changes.over.contains(&op))
        };
        member.changing && !self.changes.as_ref().is_ok_and(over)
    }
    /// The last change that moved rows of the actor after the moment, by the
    /// clocks or by its own database. The keeper is never in one.
    fn later(&self, member: &Member) -> Option<&Moved> {
        let changes = self.changes.as_ref().ok().filter(|_| !self.last)?;
        let by_clock = changes.later(&self.actor, self.ms);
        by_clock.or_else(|| self.unfinished(member))
    }
    /// A change that moved rows of the actor and was not over for it, by its own
    /// database at that moment.
    pub(crate) fn unfinished(&self, member: &Member) -> Option<&Moved> {
        let changes = self.changes.as_ref().ok()?;
        changes.unfinished(&self.actor, member.done?)
    }
    /// Whether a change moved rows of this shard after the moment, or nobody can
    /// say: then only `--accept-old-rows` lets it go back alone.
    pub(crate) fn needs_old_rows(&self, member: &Member) -> bool {
        self.later(member).is_some() || self.untold(member).is_some()
    }
    /// The moments worth offering in its place, none after `now`: whoever
    /// offers one first sees that this actor's history has it, and that no
    /// change ran in it. Neither is before a change that moved rows of this
    /// shard.
    pub(crate) fn others(&self, member: &Member, now: i64) -> [Option<i64>; 2] {
        let Ok(changes) = &self.changes else {
            return [None, None];
        };
        let busy = self.is(member) == Near::Busy;
        if !busy && !self.needs_old_rows(member) {
            return [None, None];
        }
        let [before, _] = changes.quiet_around(self.ms);
        let before = before.filter(|ms| busy && changes.later(&self.actor, *ms).is_none());
        // Not before the list is whole, nor before the last change.
        let from = changes.since.map_or(self.ms, |since| since.max(self.ms));
        let from = from.max(self.later(member).map_or(from, |last| last.begun));
        let around = [before, changes.after_all(&self.actor, from)];
        around.map(|m| m.filter(|m| *m <= now))
    }
}
pub(crate) fn now_ms() -> i64 {
    chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now()).timestamp_millis()
}
/// As `--at` takes it back: with its milliseconds, unless it has none.
fn time(ms: i64) -> String {
    let at = chrono::DateTime::from_timestamp_millis(ms);
    let format = if ms.rem_euclid(1_000) == 0 {
        chrono::SecondsFormat::Secs
    } else {
        chrono::SecondsFormat::Millis
    };
    at.map_or(format!("{ms} ms"), |t| t.to_rfc3339_opts(format, true))
}

/// The age of a deploy, by this machine's clock against the bucket's.
fn ago(seconds: i64) -> String {
    if seconds >= 0 {
        return format!("{seconds} s ago");
    }
    format!(
        "{} s in the future by this machine's clock, which is likely behind: set it right, or run \
         this from another machine",
        seconds.unsigned_abs()
    )
}

/// Whether the keeper was put back or deleted, and until when that may have cost
/// it a change: [`Changes::forgot`].
fn forgot(db: &mut ActorDb) -> anyhow::Result<Forgot> {
    use wasmkeep_cluster::incarnation::{DELETE_MARK, RESTORE_MARK, RESTORES_KEY};
    let mut until = None;
    for key in [RESTORE_MARK, DELETE_MARK] {
        let Some(mark) = db.meta(key)?.filter(|mark| !mark.is_empty()) else {
            continue;
        };
        let asked = mark.split(' ').next().and_then(|ms| ms.parse::<i64>().ok());
        let Some(asked) = asked else {
            return Ok(Forgot::Any);
        };
        until = until.max(Some(asked.saturating_add(FORGETS_FOR_MS)));
    }
    let counted = db.meta(RESTORES_KEY)?.is_some_and(|n| n != "0");
    Ok(match until {
        Some(until) => Forgot::Until(until),
        // It counts one, and does not say which.
        None if counted => Forgot::Any,
        None => Forgot::Nothing,
    })
}

/// When the keeper was deleted, if that is the last thing that was done to it.
fn deleted(db: &mut ActorDb) -> anyhow::Result<Option<i64>> {
    use wasmkeep_cluster::incarnation::{DELETE_MARK, RESTORE_MARK};
    let mut asked = |key| -> anyhow::Result<Option<i64>> {
        let mark = db.meta(key)?.unwrap_or_default();
        Ok(mark.split(' ').next().and_then(|ms| ms.parse().ok()))
    };
    let (deleted, back) = (asked(DELETE_MARK)?, asked(RESTORE_MARK)?);
    Ok(deleted.filter(|_| deleted > back))
}

/// The number that `sql` gives, if it does.
fn number_of(db: &mut ActorDb, sql: &str) -> Option<i64> {
    let rows = db.host_query(sql, &[]).ok()?;
    match rows.values.first()?.first()? {
        SqlValue::Integer(n) => Some(*n),
        _ => None,
    }
}

/// `CLASS/NAME` of the directory, as the keeper wrote it.
fn directory_of(db: &mut ActorDb) -> Option<String> {
    let rows = db.host_query("SELECT directory FROM wasmkeep_shard_keeper", &[]);
    match rows.ok()?.values.first()?.first()? {
        SqlValue::Text(at) => Some(at.clone()),
        _ => None,
    }
}

/// The map's version in the answer of a change that was let in: its number, the
/// target (a length of 4 bytes before it), the version, big-endian.
fn version_in(answer: &[u8]) -> Option<i64> {
    let (_, rest) = answer.split_at_checked(8)?;
    let (len, rest) = rest.split_at_checked(4)?;
    let len = u32::from_be_bytes(len.try_into().ok()?);
    let (_, version) = rest.split_at_checked(usize::try_from(len).ok()?)?;
    i64::try_from(u64::from_be_bytes(version.try_into().ok()?)).ok()
}

/// The changes the keeper lists that moved rows, or may have. `version` is the
/// map's once it took the change; a repair's move is no change of the map, and
/// has none. A split or a merge that ended without one: [`Took::Perhaps`].
fn moved(db: &mut ActorDb) -> Option<Vec<Moved>> {
    let next = db.host_query("SELECT next_op FROM wasmkeep_shard_keeper", &[]);
    let next = next
        .ok()
        .and_then(|rows| match rows.values.first()?.first()? {
            SqlValue::Integer(op) => Some(*op),
            _ => None,
        });
    let rows = db.host_query(
        "SELECT begun, ended, caller, target, change IS NULL, op, version IS NULL, answer \
         FROM wasmkeep_shard_grants WHERE op IS NOT NULL ORDER BY op",
        &[],
    );
    let text = |v: &SqlValue| match v {
        SqlValue::Text(t) => Some(t.clone()),
        _ => None,
    };
    let int = |v: &SqlValue| match v {
        SqlValue::Integer(n) => Some(*n),
        _ => None,
    };
    let version = |row: &Vec<SqlValue>| match row.get(7)? {
        SqlValue::Blob(answer) => version_in(answer),
        _ => None,
    };
    let rows = rows.ok()?.values;
    let read = |(n, row): (usize, &Vec<SqlValue>)| {
        let op = int(row.get(5)?)?;
        let ended = int(row.get(1)?);
        let repair = int(row.get(4)?)? != 0;
        let took = if repair || ended.is_none() || int(row.get(6)?)? == 0 {
            Took::Yes
        } else {
            let after = match rows.get(n + 1) {
                Some(row) if int(row.get(5)?)? == op + 1 => version(row).map(After::Next),
                Some(_) => None,
                None => (next == Some(op + 1)).then_some(After::Now),
            };
            Took::Perhaps {
                before: version(row),
                after: after.unwrap_or(After::Missing),
            }
        };
        Some(Moved {
            op,
            begun: int(row.first()?)?,
            ended,
            from: text(row.get(2)?)?,
            to: text(row.get(3)?)?,
            repair,
            took,
        })
    };
    rows.iter().enumerate().map(read).collect()
}

/// What `sql` gives, or nothing if `table` is not there.
fn rows(db: &mut ActorDb, table: &str, sql: &str) -> anyhow::Result<Vec<Vec<SqlValue>>> {
    let there = db.host_query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
        &[SqlValue::Text(table.into())],
    )?;
    Ok(if there.values.is_empty() {
        Vec::new()
    } else {
        db.host_query(sql, &[])?.values
    })
}

/// Whether a shard or a keeper follows the rules for a restore of one actor of a map
/// (ADR 0058, sections 2 to 4), by its database as it is now: it has stored the
/// incarnation that it runs as. The classes that do not know the rules, and one that
/// has not run since they were deployed, have not. After a rollback to an older SDK
/// the table stays, and this is wrong.
pub(crate) fn follows(db: &mut ActorDb) -> anyhow::Result<bool> {
    let own = rows(
        db,
        "wasmkeep_shard_life",
        "SELECT own FROM wasmkeep_shard_life WHERE id = 1",
    )?;
    let own = own.first().and_then(|row| row.first());
    Ok(own.is_some_and(|own| *own != SqlValue::Null))
}

/// The same of a directory: it has the table, with a row or not.
pub(crate) fn takes_notes(db: &mut ActorDb) -> anyhow::Result<bool> {
    let table =
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'wasmkeep_directory_note'";
    Ok(!db.host_query(table, &[])?.values.is_empty())
}

/// `MAP.<n>`, `n` written without a leading zero.
fn shard_name(name: &str) -> Option<&str> {
    let (map, n) = name.split_once('.')?;
    let number: u64 = n.parse().ok()?;
    (number.to_string() == n).then_some(map)
}

/// What the actor `class/name` is, by the tables its database holds: those
/// of the Rust and TypeScript SDKs, which share them. The name alone proves
/// nothing (`cart/user.42`), and a directory is also a pattern of its own.
///
/// Each part is judged on its own: a table of the app's own that bears the
/// name of another part's does not hide what the actor is.
pub(crate) fn member(db: &mut ActorDb, class: &str, name: &str) -> anyhow::Result<Option<Member>> {
    let mut unread = None;
    for part in [keeper, shard, directory] {
        match part(db, class, name) {
            Ok(None) => {}
            Ok(member) => return Ok(member),
            Err(e) => unread = unread.or(Some(e)),
        }
    }
    unread.map_or(Ok(None), Err)
}

fn keeper(db: &mut ActorDb, class: &str, name: &str) -> anyhow::Result<Option<Member>> {
    let keeper = rows(
        db,
        "wasmkeep_shard_keeper",
        "SELECT current FROM wasmkeep_shard_keeper",
    )?;
    Ok(keeper.first().map(|row| Member {
        part: Part::Keeper,
        class: class.to_owned(),
        map: name.to_owned(),
        changing: row.first().is_some_and(|v| *v != SqlValue::Null),
        ending: None,
        done: None,
        version: None,
    }))
}

fn shard(db: &mut ActorDb, class: &str, name: &str) -> anyhow::Result<Option<Member>> {
    let Some(map) = shard_name(name) else {
        return Ok(None);
    };
    let meta = rows(
        db,
        "wasmkeep_shard_meta",
        "SELECT id FROM wasmkeep_shard_meta",
    )?;
    let ranges = rows(
        db,
        "wasmkeep_shard_ranges",
        "SELECT 1 FROM wasmkeep_shard_ranges LIMIT 1",
    )?;
    if meta.is_empty() && ranges.is_empty() {
        return Ok(None);
    }
    let change = rows(
        db,
        "wasmkeep_shard_change",
        "SELECT 1 FROM wasmkeep_shard_change LIMIT 1",
    )?;
    // Where this does not read, the change counts as any other.
    let ending = db.host_query(
        "SELECT op FROM wasmkeep_shard_change \
         WHERE role = 'source' AND step IN ('finishing', 'cancelling')",
        &[],
    );
    let ending = ending
        .ok()
        .and_then(|rows| match rows.values.first()?.first()? {
            SqlValue::Integer(op) => Some(*op),
            _ => None,
        });
    let ended = number_of(db, "SELECT ended FROM wasmkeep_shard_meta WHERE id = 1");
    // The other side of a change serves its rows once its part is `open`, and
    // hears later that the change is over.
    let open = number_of(
        db,
        "SELECT op FROM wasmkeep_shard_change WHERE role = 'target' AND step = 'open'",
    );
    let done = ended
        .map(|ended| ended.max(ending.or(open).unwrap_or(ended)))
        .filter(|_| matches!(forgot(db), Ok(Forgot::Nothing)));
    Ok(Some(Member {
        part: Part::Shard,
        class: class.to_owned(),
        map: map.to_owned(),
        changing: !change.is_empty(),
        ending,
        done,
        version: None,
    }))
}

fn directory(db: &mut ActorDb, _: &str, _: &str) -> anyhow::Result<Option<Member>> {
    let owner = rows(
        db,
        "wasmkeep_directory_map",
        "SELECT owner FROM wasmkeep_directory_map",
    )?;
    let target = rows(
        db,
        "wasmkeep_directory_entries",
        "SELECT target FROM wasmkeep_directory_entries LIMIT 1",
    )?;
    let text = |rows: &[Vec<SqlValue>]| match rows.first().and_then(|r| r.first()) {
        Some(SqlValue::Text(t)) => Some(t.clone()),
        _ => None,
    };
    let (Some(owner), Some(target)) = (text(&owner), text(&target)) else {
        return Ok(None);
    };
    let version = Directory::of(db).ok().map(|directory| directory.version);
    // The keeper `CLASS/MAP` owns it, and its entries are `CLASS/MAP.<n>`.
    Ok(target.split_once('/').and_then(|(class, name)| {
        let map = shard_name(name)?;
        let keeper = format!("{class}/{map}");
        let owned = owner == keeper || owner.ends_with(&format!("/{keeper}"));
        owned.then(|| Member {
            part: Part::Directory,
            class: class.to_owned(),
            map: map.to_owned(),
            changing: false,
            ending: None,
            done: None,
            version,
        })
    }))
}

/// Whether the hold's value names `map`, as the SDKs read it.
fn names(value: &str, map: &str) -> bool {
    value
        .split(|c: char| c == ',' || c.is_whitespace())
        .any(|m| m == "*" || m == map)
}

/// The hold's value with `map` added: the file deployed replaces the one
/// before, so the maps already held stay in it.
fn with(value: Option<&str>, map: &str) -> String {
    match value.map(str::trim).filter(|v| !v.is_empty()) {
        Some(held) => format!("{held},{map}"),
        None => map.to_owned(),
    }
}

/// What the guard needs of the command.
pub(crate) struct Asked<'a> {
    pub(crate) app: &'a wasmkeep_server::apps::AppRef,
    /// `TENANT/APP`.
    pub(crate) app_name: &'a str,
    pub(crate) bucket: &'a str,
    /// `CLASS/NAME`.
    pub(crate) actor: &'a str,
    pub(crate) moment: Moment,
    /// Quiet moments before and after it, which this actor's history has.
    pub(crate) others: [Option<i64>; 2],
    /// `--accept-lost-writes`.
    pub(crate) accepted: bool,
    /// `--accept-old-rows`.
    pub(crate) accepts_old: bool,
    /// The actor is the map's directory.
    pub(crate) directory: bool,
    /// Which of the actor and the map's keeper are not known to follow the rules for
    /// a restore ([`follows`]).
    pub(crate) lawless: Vec<String>,
}
impl Asked<'_> {
    /// What comes of a directory that is put back to an older map than its shards
    /// have.
    const OLDER_MAP: &'static str = "The directory put back alone names the shards of that moment, and \
         the shards do not go back with it: each still serves what a later map gave it, the older \
         one gives that to others, and repair then takes healthy ranges out of service.";
    /// Why this actor cannot go back to the moment alone: `last` moved rows of
    /// it since, or changed the map.
    fn old(&self, last: &Moved) -> String {
        if last.from != self.actor && last.to != self.actor {
            return self.old_map(last);
        }
        let what = if last.repair {
            "a move by `repair`"
        } else {
            "a split or a merge"
        };
        let sure = last.took == Took::Yes;
        let (gave, other) = match (last.from == self.actor, sure) {
            (true, true) => ("gave rows to", &last.to),
            (false, true) => ("took rows from", &last.from),
            (true, false) => ("may have given rows to", &last.to),
            (false, false) => ("may have taken rows from", &last.from),
        };
        let ended = last.ended.map_or("has not ended".to_owned(), |ms| {
            format!("ended {}", time(ms))
        });
        let mut text = format!(
            "The moment you chose ({}) is before {what} in which this shard {gave} \
             {other} (it began {} and {ended}). ",
            time(self.moment.ms),
            time(last.begun),
        );
        if !sure {
            text += "The map's keeper does not say whether it was carried out or cancelled, and \
                     the version of the map does not tell. If it was carried out: ";
        }
        if last.begun <= self.moment.ms {
            text += "By the clocks it began before that moment, but in this shard's own database \
                     it was not over then. ";
        }
        text += "Put back alone, the shard serves, or gives away, the rows of that moment, while \
                 the newer ones are on another shard or deleted. Once that change has ended \
                 nothing tells old rows from new ones: check is clean, and serves them.";
        if self.accepts_old {
            return text;
        }
        text += &match self.others[1] {
            Some(ms) => format!(" --at {} is after it.", time(ms)),
            None => format!(" Choose a moment at least {} after its end.", margin()),
        };
        text + " To go back further, restore the whole map, or the app, to one moment. Only if the \
                rows written since are of no value: --accept-old-rows."
    }
    /// Why the directory cannot go back to the moment alone: the map took `last`
    /// since.
    fn old_map(&self, last: &Moved) -> String {
        let ended = last.ended.map_or("has not ended".to_owned(), |ms| {
            format!("ended {}", time(ms))
        });
        let sure = if last.took == Took::Yes {
            ""
        } else {
            " (whether it was carried out or cancelled cannot be told)"
        };
        let mut text = format!(
            "The moment you chose ({}) is before a split or a merge that gave rows of {} to {}: \
             it began {} and {ended}{sure}. {}",
            time(self.moment.ms),
            last.from,
            last.to,
            time(last.begun),
            Self::OLDER_MAP,
        );
        if self.accepts_old {
            return text;
        }
        text += &match self.others[1] {
            Some(ms) => format!(" --at {} is after it, and loses nothing.", time(ms)),
            None => format!(
                " Choose a moment at least {} after its end: the latest one loses nothing.",
                margin()
            ),
        };
        text + " To go back further, restore the whole map, or the app, to one moment. Only to \
                have the older map, knowingly: --accept-old-rows."
    }
    /// Why the directory cannot go back to the moment alone, when nobody can say
    /// whether the map has changed since.
    fn untold_map(&self, why: &str) -> String {
        let mut text = format!(
            "Whether a split or a merge has changed the map since the moment you chose ({}) \
             cannot be told: {why}. If one has: {}",
            time(self.moment.ms),
            Self::OLDER_MAP,
        );
        if self.accepts_old {
            return text;
        }
        if let Some(ms) = self.others[1] {
            text += &format!(
                " --at {} is a moment that can be told, and is good.",
                time(ms)
            );
        }
        text + " Or restore the whole map, or the app, to one moment. If you know that the map has \
                not changed since then: --accept-old-rows."
    }
    /// Why this shard cannot go back to the moment alone, when nobody can say
    /// whether its rows have moved since.
    fn untold(&self, why: &str) -> String {
        let mut text = format!(
            "Whether a split, a merge or a move by `repair` was running then, or has moved rows \
             of this shard since the moment you chose ({}), cannot be told: {why}. If one has \
             moved them, the shard put back alone serves the rows of that moment instead of the \
             newer ones, check is clean over them, and nothing shows it afterwards.",
            time(self.moment.ms)
        );
        if self.accepts_old {
            return text;
        }
        if let Some(ms) = self.others[1] {
            text += &format!(
                " --at {} is a moment that can be told, and is good.",
                time(ms)
            );
        }
        text + " Or restore the whole map, or the app, to one moment. If you know that no change \
                moved this shard's rows since then: --accept-old-rows."
    }
    /// Why the moment asked for is no good, and which are; `said`: the one after
    /// is given already.
    fn busy(&self, said: bool) -> String {
        let mut text = format!(
            "At the moment you chose ({}), a split or a merge of the map was running, or was less \
             than {} away. The hold does not help there: this actor would be put back into a \
             change that another shard has finished since, repair can take it for one still \
             running, and writes are lost once the hold is lifted.",
            time(self.moment.ms),
            margin()
        );
        let [before, after] = self.others;
        if let Some(ms) = before {
            text += &format!(
                " --at {} is before it: a range that this actor received since is then gone from it.",
                time(ms)
            );
        } else if self.no_way_before() {
            text += if self.directory {
                " No moment before it is good for the directory alone: the shards have made that \
                 change. Only the whole map can go back there."
            } else {
                " No moment before it is good for this shard alone: that change moved rows of it, \
                 and it would serve the old ones. Only the whole map can go back there."
            };
        }
        if let Some(ms) = after.filter(|_| !said) {
            text += &format!(
                " --at {} is after it: a range that this actor gave away in it stays given.",
                time(ms)
            );
        }
        if before.is_none() && after.is_none() && !self.accepted && !self.no_way_before() {
            text += &format!(
                " The keeper's status lists the last changes: choose a moment at least {} from any.",
                margin()
            );
        }
        if self.accepted {
            return text;
        }
        text + " Only the way out of a range that check says is lost, stale or served by two is a \
                restore into or beside a change: for that one, with the map held, this refusal is \
                expected, and --accept-lost-writes is the way."
    }
    /// That nothing keeps two shards from serving one range after this restore, if so.
    fn no_rules(&self) -> Option<String> {
        if self.lawless.is_empty() {
            return None;
        }
        let text = format!(
            "After this restore two shards can serve one range, and acknowledged writes be lost, \
             as in 0.18: {} not known to follow the rules that prevent it. Either the map's \
             classes do not have them (those in TypeScript, or built with an SDK before 0.19), \
             or the actor has not run since they were deployed.",
            match self.lawless.as_slice() {
                [one] => format!("{one} is"),
                all => format!("{} are", all.join(" and ")),
            }
        );
        if self.accepts_old {
            return Some(text);
        }
        Some(
            text + " Run Admin::check once, and try again. If it says the same, only what is done \
                    under the hold protects the map: hold it, restore, and run check and repair \
                    until it is clean before you lift the hold. To accept that: \
                    --accept-old-rows, which does not stand for the hold.",
        )
    }
    /// Whether what ran at the moment moved rows of this shard.
    fn no_way_before(&self) -> bool {
        let changes = self.moment.changes.as_ref();
        changes.is_ok_and(|changes| {
            let [before, _] = changes.quiet_around(self.moment.ms);
            before.is_some_and(|ms| changes.later(self.actor, ms).is_some())
        })
    }
}

/// Refuses the restore of a map's actor while the map is not held, or to a
/// moment in a change, or says what is left to do. Nothing is written before
/// this answers: whether the map is held.
pub(crate) async fn check(asked: &Asked<'_>, member: &Member) -> anyhow::Result<bool> {
    let Member {
        part, class, map, ..
    } = member;
    let actor = asked.actor;
    let what = match part {
        Part::Shard => format!("{actor} is a shard of the sharded map {map}"),
        Part::Keeper => format!("{actor} is the keeper of the sharded map {map}"),
        Part::Directory => {
            format!("{actor} is the directory of the sharded map {map} (class {class})")
        }
    };
    let mut value = None;
    let why = match asked.app.deployed_config(class).await {
        Ok(config) => {
            value = config.and_then(|c| c.get(HOLD).cloned());
            match &value {
                Some(v) if names(v, map) => None,
                Some(v) => Some(format!(
                    "{HOLD} is {v:?} in the deployed configuration of {class}, which does not \
                     name it"
                )),
                None => Some(format!(
                    "the deployed configuration of {class} does not set {HOLD}"
                )),
            }
        }
        Err(e) => Some(format!(
            "the deployed configuration of {class} could not be read: {e}"
        )),
    };
    let near = asked.moment.is(member);
    let old = match asked.moment.later(member) {
        Some(last) => Some(asked.old(last)),
        None => asked.moment.untold(member).map(|why| {
            if asked.directory {
                asked.untold_map(&why)
            } else {
                asked.untold(&why)
            }
        }),
    };
    // Neither the hold nor `--accept-lost-writes` makes up for it.
    let refused = old.as_ref().filter(|_| !asked.accepts_old);
    let busy = (near == Near::Busy).then(|| asked.busy(refused.is_some()));
    let busy = match (busy, refused) {
        (Some(busy), Some(old)) => {
            let both = if asked.accepted {
                ""
            } else {
                " For this moment both have to be accepted: --accept-old-rows and \
                 --accept-lost-writes."
            };
            Some(format!("{old} And: {busy}{both}"))
        }
        (busy, old) => busy.or_else(|| old.cloned()),
    };
    if let Some(old) = old.as_ref().filter(|_| asked.accepts_old) {
        eprintln!("warning: {old}");
    }
    let runs = asked.moment.changes.as_ref();
    if runs.is_ok_and(|changes| changes.moves_now(actor)) && !asked.accepted {
        bail!(
            "{what}, and a repair moves rows to it or from it now. Put back in the middle of that, \
             the rows can be on no shard. Let the repair end: run it again until check is clean, \
             then ask for this restore again. To restore now, and lose what that can lose: \
             --accept-lost-writes. Nothing was changed."
        );
    }
    // Where rows or the map may be older, that is said above, and refused.
    if let Near::Unknown(why) = near
        && old.is_none()
    {
        eprintln!(
            "warning: could not check whether a split or a merge was running at the moment you \
             chose ({}): {why}. If one was, or was less than {} away, writes can be lost, held \
             or not.",
            time(asked.moment.ms),
            margin()
        );
    }
    let no_rules = asked.no_rules();
    if let Some(no_rules) = no_rules.as_ref().filter(|_| asked.accepts_old) {
        eprintln!("warning: {no_rules}");
    }
    // As for old rows: neither the hold nor `--accept-lost-writes` makes up for it.
    let no_rules = no_rules.filter(|_| !asked.accepts_old);
    let list = format!(
        "wasmkeep actor list {} {class} --map {map} --bucket {}",
        asked.app_name, asked.bucket
    );
    let after = format!(
        "`{list}` gives the highest shard number. With it, call Admin::check, then Admin::repair, \
         from your app's code (the sharded-kv example: POST admin/check?highest=N, then \
         admin/repair?highest=N)."
    );
    let margin = margin();
    let Some(why) = why else {
        if let Some(busy) = &busy {
            if !asked.accepted || refused.is_some() {
                let also = no_rules.map_or(String::new(), |why| format!(" And: {why}"));
                bail!("{what}, which is held. {busy}{also} Nothing was changed.");
            }
            eprintln!("warning: {busy}");
        }
        if let Some(why) = no_rules {
            bail!("{what}, which is held. {why} Nothing was changed.");
        }
        // A call sent before the hold may still arrive: before 0.18 a held
        // shard obeys it.
        let taken = asked.app.deployed_at_ms().await.map_err(|e| e.to_string());
        let (age, long_enough) = held_since(taken, now_ms());
        if !long_enough && !asked.accepted {
            bail!(
                "{what}, which is held, by a configuration deployed {age}. A call sent before \
                 every node took it can still arrive. Wait until at least {margin} after the last \
                 node has taken it, then run this again. To restore without the wait, and lose \
                 what that can lose: --accept-lost-writes. Nothing was changed."
            );
        }
        println!(
            "{what}, which is held: {HOLD} names it in the configuration deployed {age}. A node's \
             own --env, or a secret of that name, wins over it, and this command sees neither. \
             After this restore: {after} Lift the hold only once check is clean. Until the \
             restore is done, deploy nothing and run no repair: a node refuses it after either. \
             And clear no range that is aside (Admin::clear_aside): nothing finds that out."
        );
        return Ok(true);
    };
    if asked.accepted && (refused.is_some() || no_rules.is_some()) {
        let both: Vec<_> = refused.into_iter().chain(&no_rules).cloned().collect();
        bail!("{what}. {} Nothing was changed.", both.join(" And: "));
    }
    if asked.accepted {
        eprintln!(
            "warning: {what}, and the map is not known to be held ({why}). Restoring it now can \
             lose acknowledged writes, and leave two shards serving one range. After it: {after}"
        );
        if let Some(busy) = busy {
            eprintln!("warning: {busy}");
        }
        return Ok(false);
    }
    bail!(
        "{what}, and the map is not known to be held: {why}. Restoring one actor of a map that \
         runs can lose acknowledged writes, and leave two shards serving one range. Nothing was \
         changed. In this order:\n\
         1. Hold the map: set {HOLD}={hold} in the configuration of {class} (the whole file: it \
         replaces the one deployed), and `wasmkeep deploy --app {app} --config {class}=FILE \
         --bucket {bucket}`.\n\
         2. Wait until {margin} after the last node has taken it.\n\
         3. Run this command again, {when}\n\
         4. {after}\n\
         5. Lift the hold only once check is clean. If it does not get clean, stay held, \
         and see the guide.\n\
         The guide: docs/operate/backup-and-restore.md, \"A sharded key-value store\". To restore \
         without all this, and lose what it can lose: --accept-lost-writes{also}.{no_rules}",
        no_rules = no_rules
            .as_ref()
            .map_or(String::new(), |why| format!("\nBesides: {why}")),
        also = if refused.is_some() || no_rules.is_some() {
            " and --accept-old-rows"
        } else {
            ""
        },
        app = asked.app_name,
        bucket = asked.bucket,
        hold = with(value.as_deref(), map),
        margin = margin,
        when = busy.map_or_else(
            || format!(
                "with a moment when no split or merge was running, at least {margin} away from \
                 any. The keeper's status lists the last ones."
            ),
            |busy| format!("with another moment. {busy}"),
        ),
    )
}

/// How long ago the configuration that holds a map was deployed, in words, and whether
/// a call from before it can no longer arrive. A time that cannot be read is no reason
/// to go on.
fn held_since(taken: Result<i64, String>, now: i64) -> (String, bool) {
    match taken {
        Ok(at) => {
            let age = now.saturating_sub(at) / 1_000;
            (ago(age), age * 1_000 >= margin_ms())
        }
        Err(e) => (format!("at a time that could not be read ({e})"), false),
    }
}

/// `actor`, of a held map, could not be read as it is now (`why`), so that a node will
/// not find out whether a repair of the map ran before it carries the restore out.
/// Refused unless both losses are accepted: the restore may be the way to mend it.
pub(crate) fn unread_member(actor: &str, why: &str, accepted: bool) -> anyhow::Result<()> {
    let what = format!(
        "{actor} could not be read as it is now ({why}): if a repair of the map runs before this \
         restore is done, nothing finds it out, and rows can be lost."
    );
    if !accepted {
        bail!(
            "{what} Run it again if the bucket did not answer. If its database is damaged and you \
             accept that: --accept-lost-writes and --accept-old-rows, and run no repair until the \
             restore is done. Nothing was changed."
        );
    }
    eprintln!("warning: {what}");
    Ok(())
}

/// Whether `actor` is part of a map could not be read. One whose name is that of a
/// shard or of a directory (`MAP.<n>`, `shard:MAP`) is taken for one: refused unless
/// both losses are accepted. Any other is let through, with a warning: the restore may
/// be the way to mend it.
pub(crate) fn unknown(actor: &str, name: &str, why: &str, accepted: bool) -> anyhow::Result<()> {
    let guide = "docs/operate/backup-and-restore.md, \"A sharded key-value store\"";
    let named = shard_name(name).is_some() || name.starts_with("shard:");
    if named && !accepted {
        bail!(
            "Whether {actor} is part of a sharded map could not be told: {why}. Its name is like \
             that of a shard or of a directory of one, and for those a restore can lose \
             acknowledged writes, or bring old rows back, unless the map is held and the moment \
             is right ({guide}). Run it again if the bucket did not answer. If it is part of no \
             map, or its database is damaged and you accept both: --accept-lost-writes and \
             --accept-old-rows. Nothing was changed."
        );
    }
    eprintln!(
        "warning: could not check whether {actor} is part of a sharded map ({why}). If it is a \
         shard, a keeper or a directory of one, this restore can lose acknowledged writes unless \
         the map is held first ({guide})."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const META: &str = "CREATE TABLE wasmkeep_shard_meta (id INTEGER PRIMARY KEY, ended INTEGER)";
    const RANGES: &str = "CREATE TABLE wasmkeep_shard_ranges (lo BLOB PRIMARY KEY, state TEXT)";
    const CHANGE: &str = "CREATE TABLE wasmkeep_shard_change (id INTEGER PRIMARY KEY, op INTEGER, role TEXT, step TEXT)";
    const KEEPER: &str =
        "CREATE TABLE wasmkeep_shard_keeper (id INTEGER PRIMARY KEY, current INTEGER)";
    const MAP: &str = "CREATE TABLE wasmkeep_directory_map (id INTEGER PRIMARY KEY, owner TEXT)";
    const ENTRIES: &str =
        "CREATE TABLE wasmkeep_directory_entries (lo BLOB PRIMARY KEY, target TEXT)";

    fn of(class: &str, name: &str, sql: &[&str]) -> Option<Member> {
        database(class, name, sql, |db| member(db, class, name).unwrap())
    }
    fn database<T>(
        class: &str,
        name: &str,
        sql: &[&str],
        read: impl FnOnce(&mut ActorDb) -> T,
    ) -> T {
        let dir = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(dir.path());
        let mut db = wasmkeep_storage::Storage::new(config, state)
            .open(class, name)
            .unwrap();
        for sql in sql {
            db.exec(sql, &[]).unwrap();
        }
        read(&mut db)
    }
    #[allow(clippy::unnecessary_wraps, reason = "compared with `of`")]
    fn part(part: Part, changing: bool) -> Option<Member> {
        Some(Member {
            part,
            class: "kv".into(),
            map: "users".into(),
            changing,
            ending: None,
            done: None,
            version: None,
        })
    }

    /// By what its database holds, never by its name: a cart called
    /// `users.3`, a class called `kv` and a directory of its own are none.
    #[test]
    fn a_maps_actors_are_known_by_their_tables() {
        let row = "INSERT INTO wasmkeep_shard_meta VALUES (1, NULL)";
        let range = "INSERT INTO wasmkeep_shard_ranges VALUES (x'00', 'serving')";
        let shard = part(Part::Shard, false);
        assert_eq!(of("kv", "users.3", &[META, row]), shard);
        assert_eq!(of("kv", "users.3", &[RANGES, range]), shard);
        assert_eq!(of("kv", "users.3", &[]), None);
        assert_eq!(of("kv", "users.3", &[META, RANGES, CHANGE]), None);
        assert_eq!(of("kv", "users.03", &[META, row]), None);
        for (role, step, op, ending) in [
            ("source", "copying", "4", None),
            ("source", "cleaning", "4", None),
            ("source", "finishing", "4", Some(4)),
            ("source", "cancelling", "4", Some(4)),
            ("source", "cancelling", "NULL", None),
            ("target", "open", "4", None),
        ] {
            let change =
                format!("INSERT INTO wasmkeep_shard_change VALUES (1, {op}, '{role}', '{step}')");
            let mut want = part(Part::Shard, true).unwrap();
            want.ending = ending;
            let all = [META, row, CHANGE, &change];
            assert_eq!(of("kv", "users.3", &all), Some(want), "{role} {step}");
        }

        let keeper = |current: &str| {
            let row = format!("INSERT INTO wasmkeep_shard_keeper VALUES (1, {current})");
            of("kv", "users", &[KEEPER, &row])
        };
        assert_eq!(keeper("NULL"), part(Part::Keeper, false));
        assert_eq!(keeper("7"), part(Part::Keeper, true));
        assert_eq!(of("kv", "users", &[KEEPER]), None);

        // Beside a table of the app's own that bears another part's name.
        let own = "CREATE TABLE wasmkeep_shard_keeper (note TEXT)";
        assert_eq!(of("kv", "users.3", &[own, META, row]), shard);
        let alone = |db: &mut ActorDb| member(db, "kv", "users.3").is_err();
        assert!(database("kv", "users.3", &[own], alone));

        let directory = |owner: &str, target: &str| {
            let map = format!("INSERT INTO wasmkeep_directory_map VALUES (1, '{owner}')");
            let entry =
                format!("INSERT INTO wasmkeep_directory_entries VALUES (x'00', '{target}')");
            of("directory", "shard:users", &[MAP, &map, ENTRIES, &entry])
        };
        for owner in ["kv/users", "acme/kv/users"] {
            assert_eq!(
                directory(owner, "kv/users.0"),
                part(Part::Directory, false),
                "{owner}"
            );
        }
        for (owner, target) in [
            ("routes/main", "kv/users.0"),
            ("kv/users", "rooms/lobby"),
            ("kv/users", "kv/users"),
            ("xkv/users", "kv/users.0"),
        ] {
            assert_eq!(directory(owner, target), None, "{owner} {target}");
        }
    }

    #[test]
    fn the_hold_is_read_as_the_shards_read_it() {
        for (value, held) in [
            ("users", true),
            ("carts, users", true),
            ("carts users", true),
            ("*", true),
            ("", false),
            ("users2", false),
            ("users.0", false),
        ] {
            assert_eq!(names(value, "users"), held, "{value:?}");
        }
    }

    /// A clock that is behind would refuse again and again: it is named.
    #[test]
    fn a_deploy_in_the_future_is_a_clock_that_is_behind() {
        assert_eq!(ago(12), "12 s ago");
        let behind = ago(-90);
        assert!(behind.starts_with("90 s in the future"), "{behind}");
        assert!(behind.contains("clock"), "{behind}");
    }

    fn listed(all: &[(i64, Option<i64>)], since: Option<i64>) -> Changes {
        let (all, over) = (all.to_vec(), Vec::new());
        Changes {
            all,
            since,
            forgot: Forgot::Nothing,
            over,
            moved: Some(Vec::new()),
            directory: None,
        }
    }

    /// Each moment is judged by the changes near it. Those offered in its
    /// place are judged as they are given, in whole seconds.
    #[test]
    fn a_quiet_moment_is_far_from_any_change() {
        let all = [
            (1_000_000, Some(1_010_000)),
            (1_060_000, Some(1_070_500)),
            (2_000_000, None),
        ];
        let changes = listed(&all, Some(i64::MIN));
        for (ms, busy) in [
            (969_000, false),
            (969_001, true),
            (1_040_000, true),
            (1_101_499, true),
            // As far as `check` says to go: 31 s after the end.
            (1_101_500, false),
            (9_000_000, true),
        ] {
            assert_eq!(changes.at(ms) == Near::Busy, busy, "{ms}");
        }
        // The change that runs has no other side.
        let around = |ms| changes.quiet_around(ms);
        assert_eq!(around(9_000_000), [Some(1_969_000), None]);
        // The two first are too close to leave a moment between them.
        assert_eq!(around(1_065_000), [Some(969_000), Some(1_102_000)]);
        assert_eq!(around(1_005_000), [Some(969_000), Some(1_102_000)]);
        // Rounded, a moment can fall back into the change before.
        let tight = [(1_000_000, Some(1_000_200)), (1_060_900, Some(1_061_000))];
        let tight = listed(&tight, Some(i64::MIN));
        assert_eq!(tight.at(1_031_200), Near::Busy);
        assert_eq!(tight.quiet_around(1_060_900)[0], Some(969_000));
    }

    /// The list vouches only for what it cannot have forgotten: a moment
    /// before that is not known, and is never offered.
    #[test]
    fn a_moment_older_than_the_list_is_not_known() {
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER)";
        let grants = |rows: &str, more: &[&str]| {
            let rows = format!("INSERT INTO wasmkeep_shard_grants VALUES {rows}");
            let sql = [&[schema, &rows], more].concat();
            database("kv", "users", &sql, Changes::of)
        };
        // A change, one that runs, and a refused request, all numbered.
        let whole = grants("(1, 1, 10, 20), (2, 2, 30, NULL), (3, NULL, 40, NULL)", &[]);
        let all = [(30, None), (10, Some(20))];
        let mut want = listed(&all, Some(i64::MIN));
        want.over = vec![1];
        want.moved = None;
        assert_eq!(whole.unwrap(), want);
        // The oldest are gone: refusals took their room. One kept for its
        // caller stands before the gap, and vouches for nothing.
        let gap = grants(
            "(7, 1, 1000000, 1001000), (90, 8, 5000000, 5000100), (91, 9, 6000000, 6001000)",
            &[],
        );
        let gap = gap.unwrap();
        assert_eq!(gap.since, Some(5_000_000));
        assert_eq!(gap.at(1_000_500), Near::Busy);
        assert!(matches!(gap.at(3_000_000), Near::Unknown(_)));
        assert_eq!(
            gap.quiet_around(6_000_500),
            [Some(5_969_000), Some(6_032_000)]
        );
        assert_eq!(gap.quiet_around(1_000_500), [None, None]);
        let mut early = gap;
        early.since = Some(5_990_000);
        assert_eq!(early.quiet_around(6_000_500)[0], None);
        // One change ran from 1,000,000 to 10,000,000. The requests refused
        // in it took the room of its own row: they vouch for nothing.
        let refused: Vec<_> = (35..=290)
            .map(|n| format!("({n}, NULL, {}, NULL)", 1_000_000 + n * 31_000))
            .collect();
        let only = grants(&refused.join(", "), &[]).unwrap();
        assert_eq!((only.all, only.since), (Vec::new(), None));
        let next = format!("{}, (291, 2, 11000000, 11001000)", refused.join(", "));
        let next = grants(&next, &[]).unwrap();
        assert_eq!(next.since, Some(11_000_000));
        assert!(matches!(next.at(9_500_000), Near::Unknown(_)));
        // Not a keeper; a keeper asked nothing yet; one put back.
        let not = database("kv", "users", &[], |db| Changes::of(db).unwrap());
        assert_eq!(not, listed(&[], None));
        let new = [KEEPER, "INSERT INTO wasmkeep_shard_keeper VALUES (1, NULL)"];
        let new = database("kv", "users", &new, |db| Changes::of(db).unwrap());
        assert_eq!(new, listed(&[], Some(i64::MIN)));
        let back = database(
            "kv",
            "users",
            &[
                schema,
                "INSERT INTO wasmkeep_shard_grants VALUES (1, 1, 10, 20)",
            ],
            |db| {
                db.set_meta(wasmkeep_cluster::incarnation::RESTORES_KEY, "1")
                    .unwrap();
                Changes::of(db).unwrap()
            },
        );
        let mut want = listed(&[(10, Some(20))], None);
        want.over = vec![1];
        want.moved = None;
        want.forgot = Forgot::Any;
        assert_eq!(back, want);
        assert_eq!(back.quiet_around(15), [None, None]);
        // A table of that name that is the app's own.
        let other = ["CREATE TABLE wasmkeep_shard_grants (note TEXT)"];
        assert!(database("kv", "users", &other, |db| Changes::of(db).is_err()));
    }

    /// The actor's own database, or the keeper's list, is enough to refuse;
    /// a list that could not be read is said, never taken for a quiet time.
    #[test]
    fn a_moment_is_busy_by_either_account() {
        let shard = |changing| part(Part::Shard, changing).unwrap();
        let list = || Ok(listed(&[(1_000_000, Some(1_010_000))], Some(i64::MIN)));
        let moment = |ms, changes| Moment {
            ms,
            changes,
            actor: "kv/users.0".into(),
            last: false,
            ahead: false,
        };
        let is = |changing, m: &Moment| m.is(&shard(changing));
        assert_eq!(is(false, &moment(5_000, list())), Near::Quiet);
        assert_eq!(is(false, &moment(1_005_000, list())), Near::Busy);
        assert_eq!(is(true, &moment(5_000, list())), Near::Busy);
        let unread = moment(5_000, Err("no such actor".to_owned()));
        assert!(matches!(is(false, &unread), Near::Unknown(_)));
        assert_eq!(is(true, &unread), Near::Busy);
        assert_eq!(unread.others(&shard(true), i64::MAX), [None, None]);
        assert!(unread.needs_old_rows(&shard(false)));
        assert!(!unread.needs_old_rows(&part(Part::Keeper, false).unwrap()));
        assert_eq!(
            moment(5_000, list()).others(&shard(false), i64::MAX),
            [None, None]
        );
        let busy = moment(1_005_000, list());
        let both = [Some(969_000), Some(1_041_000)];
        assert_eq!(busy.others(&shard(false), 1_041_000), both);
        // Not in the future.
        assert_eq!(busy.others(&shard(false), 1_040_999), [both[0], None]);
    }

    /// A shard that was stopped before it dropped its record of a change that
    /// the keeper has ended says nothing against a moment that is quiet by the
    /// keeper's list. Any other record does, and so does that one where the
    /// list does not vouch for it.
    #[test]
    fn a_record_of_a_change_that_is_over_does_not_count() {
        let list = |since| {
            let mut list = listed(&[(1_000_000, Some(1_010_000)), (2_000_000, None)], since);
            list.over = vec![4];
            Ok(list)
        };
        let whole = Some(i64::MIN);
        let is = |ending, ms, changes| {
            let mut shard = part(Part::Shard, true).unwrap();
            shard.ending = ending;
            let moment = Moment {
                ms,
                changes,
                actor: "kv/users.0".into(),
                last: false,
                ahead: false,
            };
            moment.is(&shard)
        };
        assert_eq!(is(Some(4), 1_041_000, list(whole)), Near::Quiet);
        assert_eq!(is(Some(4), 1_005_000, list(whole)), Near::Busy);
        assert_eq!(is(None, 1_041_000, list(whole)), Near::Busy);
        assert_eq!(is(Some(5), 1_041_000, list(whole)), Near::Busy);
        assert_eq!(is(Some(4), 1_041_000, list(None)), Near::Busy);
        let unread = Err("no such actor".to_owned());
        assert_eq!(is(Some(4), 1_041_000, unread), Near::Busy);
    }

    /// A quiet moment before a change that moved rows of the shard is refused,
    /// whichever side it was on; one before a change of others is not, nor one
    /// before a change that was cancelled. What is offered is after the last.
    #[test]
    fn a_shard_does_not_go_back_to_before_its_rows_moved() {
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, version INTEGER, answer BLOB)";
        // 1: a split of 0 to 1. 2: one of 0 to 2, cancelled. 3: a merge of 2,
        // kept by 1. 4: a repair's move from 1 to 3, which has no version. 5:
        // refused.
        let rows = "INSERT INTO wasmkeep_shard_grants VALUES \
             (1, 1, 1000000, 1001000, 'kv/users.0', 'kv/users.1', x'00', 2, NULL), \
             (2, 2, 2000000, 2001000, 'kv/users.0', 'kv/users.2', x'00', NULL, NULL), \
             (3, 3, 3000000, 3001000, 'kv/users.2', 'kv/users.1', x'00', 3, NULL), \
             (4, 4, 4000000, 4001000, 'kv/users.1', 'kv/users.3', NULL, NULL, NULL), \
             (5, NULL, 5000000, NULL, 'kv/users.0', NULL, NULL, NULL, NULL)";
        // What the directory says of the second is another test's.
        let list = || {
            let mut list = database("kv", "users", &[schema, rows], |db| {
                Changes::of(db).unwrap()
            });
            list.moved.as_mut().unwrap().retain(|c| c.op != 2);
            list
        };
        let member = part(Part::Shard, false).unwrap();
        let ask = |shard: &str, ms| {
            let moment = Moment {
                ms,
                changes: Ok(list()),
                actor: format!("kv/users.{shard}"),
                last: false,
                ahead: false,
            };
            let last = moment.later(&member).map(|c| c.begun / 1_000_000);
            (last, moment.others(&member, i64::MAX))
        };
        let quiet = |at: i64| [None, Some(at)];
        // Seconds before a change it is no better: that the moment is also
        // beside it is accepted by another flag.
        for before in [1, 10_000, 30_000, 30_001] {
            let ms = 1_000_000 - before;
            assert_eq!(ask("0", ms), (Some(1), quiet(1_032_000)), "{before}");
        }
        // Inside it, there is only that other flag to ask for.
        assert_eq!(ask("0", 1_000_000), (None, quiet(1_032_000)));
        // The source of a split, its target, a merge's two, a move's two.
        assert_eq!(ask("0", 500_000), (Some(1), quiet(1_032_000)));
        assert_eq!(ask("1", 500_000), (Some(4), quiet(4_032_000)));
        assert_eq!(ask("2", 500_000), (Some(3), quiet(3_032_000)));
        assert_eq!(ask("1", 3_500_000), (Some(4), quiet(4_032_000)));
        assert_eq!(ask("3", 3_500_000), (Some(4), quiet(4_032_000)));
        // After its last one; only a cancelled one, or one of others, since.
        assert_eq!(ask("0", 1_500_000), (None, [None, None]));
        assert_eq!(ask("2", 3_500_000), (None, [None, None]));
        assert_eq!(ask("1", 4_500_000), (None, [None, None]));
        // Beside one: the moment before is offered only if it was not in it.
        assert_eq!(
            ask("0", 3_000_500),
            (None, [Some(2_969_000), Some(3_032_000)])
        );
        assert_eq!(ask("2", 3_000_500), (None, quiet(3_032_000)));
        assert_eq!(ask("1", 3_000_500), (Some(4), quiet(4_032_000)));
        // A list that does not say who was in a change is no answer.
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER)";
        let rows = "INSERT INTO wasmkeep_shard_grants VALUES (1, 1, 1000000, 1001000)";
        let shard = part(Part::Shard, false).unwrap();
        let at = |ms| Moment {
            ms,
            changes: Ok(database("kv", "users", &[schema, rows], |db| {
                Changes::of(db).unwrap()
            })),
            actor: "kv/users.0".into(),
            last: false,
            ahead: false,
        };
        assert!(matches!(at(2_000_000).is(&shard), Near::Unknown(_)));
        assert!(at(2_000_000).needs_old_rows(&shard));
        // But the change it lists there counts all the same.
        assert_eq!(at(1_000_500).is(&shard), Near::Busy);
        assert_eq!(at(1_020_000).is(&shard), Near::Busy);
    }

    /// A keeper that was put back or deleted lacks what it took in before that
    /// was carried out, as late as its request lives. Its list is whole after
    /// that, and only a moment before needs to be known otherwise. The last mark
    /// counts, whichever it is, and one of before 0.18, which counted nothing.
    #[test]
    fn a_keepers_list_is_whole_again_some_time_after_it_was_put_back() {
        use wasmkeep_cluster::control::{DELETE_TTL_MS, RESTORE_TTL_MS};
        use wasmkeep_cluster::incarnation::{DELETE_MARK, RESTORE_MARK, RESTORES_KEY};
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, version INTEGER, answer BLOB)";
        let rows = "INSERT INTO wasmkeep_shard_grants VALUES (1, 1, 1000000, 1001000, 'kv/users.0', 'kv/users.1', x'00', 2, NULL)";
        let back = |marks: &[(&str, &str)]| {
            database("kv", "users", &[schema, rows], |db| {
                for (key, value) in marks {
                    db.set_meta(key, value).unwrap();
                }
                Changes::of(db).unwrap()
            })
        };
        let lag = FORGETS_FOR_MS;
        for lives in [RESTORE_TTL_MS, DELETE_TTL_MS] {
            assert!(lag >= i64::try_from(lives).unwrap() + 20 * 60_000);
        }
        // What the guide says.
        assert_eq!(lag, 80 * 60_000);
        assert_eq!(back(&[]).since, Some(i64::MIN));
        for (marks, asked) in [
            (
                &[(RESTORE_MARK, "5000000 a"), (RESTORES_KEY, "1")][..],
                5_000_000,
            ),
            (&[(RESTORE_MARK, "5000000 a")][..], 5_000_000),
            // Put back twice: the mark of the second.
            (
                &[(RESTORE_MARK, "9000000 b"), (RESTORES_KEY, "2")][..],
                9_000_000,
            ),
            // Put back, then deleted and set up again; or the other way round.
            (
                &[(RESTORE_MARK, "5000000 a"), (DELETE_MARK, "7000000 c")][..],
                7_000_000,
            ),
            (
                &[(RESTORE_MARK, "8000000 a"), (DELETE_MARK, "7000000 c")][..],
                8_000_000,
            ),
        ] {
            let list = back(marks);
            assert_eq!(list.since, Some(asked + lag), "{marks:?}");
            // What it lists still counts, and before that nothing is vouched for.
            assert_eq!(list.at(1_000_500), Near::Busy);
            assert!(matches!(list.at(asked + lag - 1), Near::Unknown(_)));
            assert_eq!(list.at(asked + lag), Near::Quiet);
            let shard = part(Part::Shard, false).unwrap();
            let moment = |ms| Moment {
                ms,
                changes: Ok(back(marks)),
                actor: "kv/users.0".into(),
                last: false,
                ahead: false,
            };
            assert!(moment(asked).needs_old_rows(&shard));
            assert!(!moment(asked + lag).needs_old_rows(&shard));
            // The first moment it vouches for is offered.
            let offered = [None, Some(asked + lag + 1_000)];
            assert_eq!(moment(asked).others(&shard, i64::MAX), offered);
        }
        // It counts one and does not say when, or says what does not read.
        for marks in [&[(RESTORES_KEY, "1")][..], &[(RESTORE_MARK, "soon a")][..]] {
            let list = back(marks);
            assert_eq!((list.since, list.forgot), (None, Forgot::Any), "{marks:?}");
        }
        assert_eq!(back(&[(RESTORES_KEY, "0")]).since, Some(i64::MIN));
    }

    /// The answer that a keeper records for a change it lets in, as
    /// `Writer::u64(op).bytes(target).u64(version)` of the SDKs writes it.
    fn answer(op: u64, version: u64) -> String {
        let target = b"kv/users.1";
        let len = u32::try_from(target.len()).unwrap().to_be_bytes();
        let parts = [&op.to_be_bytes()[..], &len, target, &version.to_be_bytes()];
        let hex: String = parts
            .concat()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        format!("x'{hex}'")
    }

    /// A split that the keeper ended without a version of the map: the map's own
    /// tells whether it took it. Where that does not tell, the change counts, and
    /// is said to be one that may have moved rows.
    #[test]
    fn a_change_that_may_have_been_taken_counts_unless_the_map_says_no() {
        let grants = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, version INTEGER, answer BLOB)";
        let keeper = "CREATE TABLE wasmkeep_shard_keeper (id INTEGER PRIMARY KEY, directory TEXT, next_op INTEGER)";
        // Change 4, without a version, let in at version 7; then the given ones.
        let list = |next_op: u64, more: &[(u64, u64)]| {
            let row = |(op, at): (u64, u64), version: &str, shards: &str| {
                format!(
                    "INSERT INTO wasmkeep_shard_grants VALUES ({op}, {op}, {op}000000, {op}001000, \
                     {shards}, x'00', {version}, {})",
                    answer(op, at)
                )
            };
            let mut sql = vec![
                grants.to_owned(),
                keeper.to_owned(),
                format!(
                    "INSERT INTO wasmkeep_shard_keeper VALUES (1, 'directory/shard:users', {next_op})"
                ),
                row((4, 7), "NULL", "'kv/users.0', 'kv/users.1'"),
            ];
            let others = "'kv/users.8', 'kv/users.9'";
            sql.extend(more.iter().map(|more| row(*more, "99", others)));
            let sql: Vec<_> = sql.iter().map(String::as_str).collect();
            database("kv", "users", &sql, |db| Changes::of(db).unwrap())
        };
        let map = |version, forgot| Directory {
            version,
            taken: Some(version),
            forgot,
        };
        // As 0.19 leaves it: changes were shut out, and none was taken since `taken`.
        let shut_out = |version, taken| Directory {
            version,
            taken: Some(taken),
            forgot: Forgot::Nothing,
        };
        let whole = Forgot::Nothing;
        for (what, changes, directory, counts) in [
            (
                "the last, and the map as it was",
                list(5, &[]),
                map(7, whole),
                false,
            ),
            (
                "the last, and the map moved",
                list(5, &[]),
                map(8, whole),
                true,
            ),
            ("not the last", list(6, &[(5, 7)]), map(9, whole), false),
            (
                "the last, and shut out",
                list(5, &[]),
                shut_out(8, 7),
                false,
            ),
            (
                "not the last, and all shut out",
                list(6, &[(5, 8)]),
                shut_out(9, 6),
                false,
            ),
            (
                "shut out or taken, and a later one was",
                list(6, &[(5, 8)]),
                shut_out(9, 9),
                true,
            ),
            (
                "the next found the map moved",
                list(6, &[(5, 8)]),
                map(9, whole),
                true,
            ),
            (
                "the next is missing",
                list(7, &[(6, 7)]),
                map(9, whole),
                true,
            ),
            (
                "the next is missing, and none was taken since",
                list(7, &[(6, 8)]),
                shut_out(9, 7),
                false,
            ),
            (
                "numbers were passed over since",
                list(6, &[]),
                map(9, whole),
                true,
            ),
            (
                "the directory was put back since",
                list(5, &[]),
                map(7, Forgot::Until(4_000_001)),
                true,
            ),
            (
                "the directory was put back before",
                list(5, &[]),
                map(7, Forgot::Until(4_000_000)),
                false,
            ),
            ("nobody knows when", list(5, &[]), map(7, Forgot::Any), true),
        ] {
            let shard = part(Part::Shard, false).unwrap();
            for actor in ["kv/users.0", "kv/users.1"] {
                let asks = Some(("directory", "shard:users"));
                assert_eq!(changes.asks(actor), asks, "{what}");
            }
            assert_eq!(changes.asks("kv/users.3"), None, "{what}");
            let mut settled = changes;
            settled.settle(&directory);
            for actor in ["kv/users.0", "kv/users.1"] {
                let later = settled.later(actor, 3_000_000);
                assert_eq!(later.is_some(), counts, "{what}: {actor}");
                assert!(later.is_none_or(|c| c.took != Took::Yes), "{what}");
            }
            let moment = Moment {
                ms: 3_000_000,
                changes: Ok(settled),
                actor: "kv/users.0".into(),
                last: false,
                ahead: false,
            };
            assert_eq!(moment.later(&shard).is_some(), counts, "{what}");
        }
        // Not known before, nor after: that is no equality.
        let mut unread = list(7, &[(6, 7)]);
        for c in unread.moved.iter_mut().flatten() {
            if let Took::Perhaps { before, .. } = &mut c.took {
                *before = None;
            }
        }
        unread.settle(&map(7, whole));
        assert!(unread.later("kv/users.0", 3_000_000).is_some());
        // An answer that does not read says nothing.
        assert_eq!(version_in(&[0; 8]), None);
        assert_eq!(version_in(&[0xff; 12]), None);
        assert_eq!(version_in(&[0; 21]), None);
        assert_eq!(version_in(&[0; 20]), Some(0));
    }

    /// The directory's version, and whether it was put back.
    #[test]
    fn the_directorys_version_is_read_with_its_marks() {
        let map = [
            "CREATE TABLE wasmkeep_directory_map (id INTEGER PRIMARY KEY, version INTEGER)",
            "INSERT INTO wasmkeep_directory_map VALUES (1, 7)",
        ];
        let read = |sql: &[&str], mark: Option<&str>| {
            database("directory", "shard:users", sql, |db| {
                if let Some(mark) = mark {
                    let key = wasmkeep_cluster::incarnation::RESTORE_MARK;
                    db.set_meta(key, mark).unwrap();
                }
                Directory::of(db)
            })
        };
        let of = |forgot| Directory {
            version: 7,
            taken: None,
            forgot,
        };
        assert_eq!(read(&map, None).unwrap(), of(Forgot::Nothing));
        let until = Forgot::Until(1_000 + FORGETS_FOR_MS);
        assert_eq!(read(&map, Some("1000 a")).unwrap(), of(until));
        let entries = "CREATE TABLE wasmkeep_directory_entries (lo BLOB, version INTEGER)";
        let rows = "INSERT INTO wasmkeep_directory_entries VALUES (x'00', 3), (x'80', 5)";
        let taken = read(&[&map[..], &[entries, rows]].concat(), None).unwrap();
        assert_eq!((taken.version, taken.taken), (7, Some(5)));
        assert!(read(&[], None).is_err());
        assert!(read(&map[..1], None).is_err());
    }

    /// A moment that the clocks place after a change, in which the shard's own
    /// database had not ended it, is before it. A shard that was itself put back
    /// says nothing by that number, nor does a keeper that may give one again.
    #[test]
    fn a_change_that_was_not_over_for_the_shard_counts_whatever_the_clocks_say() {
        use wasmkeep_cluster::incarnation::{DELETE_MARK, RESTORE_MARK};
        let moved = |op, begun, took| Moved {
            op,
            begun,
            ended: Some(begun + 1_000),
            from: "kv/users.0".into(),
            to: "kv/users.1".into(),
            repair: false,
            took,
        };
        let perhaps = Took::Perhaps {
            before: None,
            after: After::Missing,
        };
        let later = |done, last, forgot| {
            let mut changes = listed(&[], Some(i64::MIN));
            changes.forgot = forgot;
            changes.moved = Some(vec![
                moved(3, 1_000_000, Took::Yes),
                moved(5, 2_000_000, last),
            ]);
            let mut shard = part(Part::Shard, false).unwrap();
            shard.done = done;
            let moment = Moment {
                ms: 5_000_000,
                changes: Ok(changes),
                actor: "kv/users.1".into(),
                last: false,
                ahead: false,
            };
            moment.later(&shard).map(|c| c.op)
        };
        let whole = Forgot::Nothing;
        assert_eq!(later(Some(5), Took::Yes, whole), None);
        assert_eq!(later(Some(4), Took::Yes, whole), Some(5));
        assert_eq!(later(Some(3), Took::Yes, whole), Some(5));
        assert_eq!(later(Some(0), Took::Yes, whole), Some(5));
        assert_eq!(later(None, Took::Yes, whole), None);
        // One that may have been taken counts as one that was.
        assert_eq!(later(Some(3), perhaps, whole), Some(5));
        assert_eq!(later(Some(5), perhaps, whole), None);
        assert_eq!(later(Some(3), Took::Yes, Forgot::Until(0)), None);

        // Read with the shard's record of a change at its last step.
        let meta = [META, "INSERT INTO wasmkeep_shard_meta VALUES (1, 3)"];
        let done = |more: &[&str], mark: Option<&str>| {
            let sql = [&meta[..], more].concat();
            database("kv", "users.1", &sql, |db| {
                if let Some(key) = mark {
                    db.set_meta(key, "1000 a").unwrap();
                }
                member(db, "kv", "users.1").unwrap().unwrap().done
            })
        };
        assert_eq!(done(&[], None), Some(3));
        // The shard that got the rows has them from `open` on: `check` can ask for
        // a restore to that very moment.
        for (role, step, want) in [
            ("source", "finishing", 5),
            ("source", "cleaning", 3),
            ("target", "incoming", 3),
            ("target", "open", 5),
        ] {
            let row =
                format!("INSERT INTO wasmkeep_shard_change VALUES (1, 5, '{role}', '{step}')");
            assert_eq!(done(&[CHANGE, &row], None), Some(want), "{role} {step}");
            assert_eq!(done(&[CHANGE, &row], Some(RESTORE_MARK)), None);
        }
        assert_eq!(done(&[], Some(RESTORE_MARK)), None);
        assert_eq!(done(&[], Some(DELETE_MARK)), None);
    }

    /// A keeper that was deleted and set up again has its whole list as long as
    /// its first request is there. One put back since is another matter.
    #[test]
    fn a_keeper_set_up_again_lists_all_since_its_first_request() {
        use wasmkeep_cluster::incarnation::{DELETE_MARK, RESTORE_MARK};
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER)";
        let since = |rows: &str, marks: &[(&str, &str)]| {
            let rows = format!("INSERT INTO wasmkeep_shard_grants VALUES {rows}");
            let list = database("kv", "users", &[schema, &rows], |db| {
                for (key, value) in marks {
                    db.set_meta(key, value).unwrap();
                }
                Changes::of(db).unwrap()
            });
            list.since.unwrap()
        };
        let first = "(1, 1, 2000000, 2001000), (2, 2, 3000000, 3001000)";
        let deleted = (DELETE_MARK, "1000000 a");
        assert_eq!(since(first, &[deleted]), 2_000_000);
        let lag = 1_000_000 + FORGETS_FOR_MS;
        // Its first request came days later: it was whole long before that.
        let days = "(1, 1, 300000000, 300001000), (2, 2, 400000000, 400001000)";
        assert_eq!(since(days, &[deleted]), lag);
        // The first is gone; or a row from before the delete, by some clock.
        let gap = "(2, 2, 3000000, 3001000), (3, 3, 4000000, 4001000)";
        assert_eq!(since(gap, &[deleted]), lag);
        assert_eq!(since("(1, 1, 999999, 999999)", &[deleted]), lag);
        // Put back after it, or at the same time.
        for back in ["1000000 b", "1500000 b"] {
            let at: i64 = back.split(' ').next().unwrap().parse().unwrap();
            let marks = [deleted, (RESTORE_MARK, back)];
            assert_eq!(since(first, &marks), at + FORGETS_FOR_MS, "{back}");
        }
        let marks = [deleted, (RESTORE_MARK, "900000 b")];
        assert_eq!(since(first, &marks), 2_000_000);
    }

    /// The last moment of the shard's history loses no row, whatever is not
    /// known of the time since.
    #[test]
    fn a_shard_may_go_back_to_where_it_is() {
        let shard = part(Part::Shard, false).unwrap();
        for last in [false, true] {
            for changes in [
                Err("no such actor".to_owned()),
                Ok(listed(&[], None)),
                Ok(listed(&[], Some(9_000_000))),
            ] {
                let moment = Moment {
                    ms: 5_000_000,
                    changes,
                    actor: "kv/users.0".into(),
                    last,
                    ahead: false,
                };
                assert_eq!(moment.needs_old_rows(&shard), !last);
            }
        }
    }

    /// What cannot be read is no reason to go on.
    #[test]
    fn a_hold_of_unknown_age_and_a_member_that_does_not_read_are_refused() {
        let now = 1_000_000;
        let since = |at| held_since(at, now);
        assert_eq!(since(Ok(now - margin_ms())), ("31 s ago".into(), true));
        assert!(!since(Ok(now - margin_ms() + 1)).1);
        assert!(!since(Ok(now + 5_000)).1);
        let (text, enough) = since(Err("no answer".into()));
        assert!(!enough && text.contains("no answer"), "{text}");
        let refused = unread_member("kv/users.0", "no answer", false).unwrap_err();
        let refused = refused.to_string();
        for says in [
            "kv/users.0",
            "no answer",
            "--accept-lost-writes and --accept-old-rows",
        ] {
            assert!(refused.contains(says), "{refused}");
        }
        unread_member("kv/users.0", "no answer", true).unwrap();
    }

    /// The rules for a restore are followed by a shard or a keeper that has stored its
    /// incarnation, and by a directory that has the table of its note. Without the
    /// table, without a row, or with a null, it is not known.
    #[test]
    fn who_follows_the_rules_for_a_restore() {
        let life = "CREATE TABLE wasmkeep_shard_life (id INTEGER PRIMARY KEY, own TEXT)";
        let row = |own: &str| format!("INSERT INTO wasmkeep_shard_life VALUES (1, {own})");
        for (sql, want) in [
            (vec![], false),
            (vec![life.to_owned()], false),
            (vec![life.to_owned(), row("NULL")], false),
            (vec![life.to_owned(), row("'a.0'")], true),
        ] {
            let sql: Vec<_> = sql.iter().map(String::as_str).collect();
            let got = database("kv", "users.1", &sql, |db| follows(db).unwrap());
            assert_eq!(got, want, "{sql:?}");
        }
        // One of the app's own of that name does not read.
        let other = ["CREATE TABLE wasmkeep_shard_life (note TEXT)"];
        assert!(database("kv", "users.1", &other, |db| follows(db).is_err()));
        let note = "CREATE TABLE wasmkeep_directory_note (id INTEGER PRIMARY KEY)";
        for (sql, want) in [(&[][..], false), (&[note][..], true)] {
            let got = database("directory", "shard:users", sql, |db| {
                takes_notes(db).unwrap()
            });
            assert_eq!(got, want);
        }
    }

    /// The directory does not go back to before a change that the map took, since
    /// its shards have made it. A repair's move, and one that was cancelled, change
    /// no map. Forward, to after its last change, nothing is asked; the keeper may
    /// go back.
    #[test]
    fn a_directory_does_not_go_back_to_before_a_change_of_the_map() {
        let split = Moved {
            op: 1,
            begun: 1_000_000,
            ended: Some(1_001_000),
            from: "kv/users.0".into(),
            to: "kv/users.1".into(),
            repair: false,
            took: Took::Yes,
        };
        let repair = Moved {
            op: 2,
            begun: 2_000_000,
            ended: Some(2_001_000),
            repair: true,
            ..split.clone()
        };
        let at = |ms, named: bool, since, ahead| {
            let all = [(1_000_000, Some(1_001_000)), (2_000_000, Some(2_001_000))];
            let mut changes = listed(&all, since);
            changes.moved = Some(vec![split.clone(), repair.clone()]);
            changes.directory = named.then(|| "directory/shard:users".into());
            Moment {
                ms,
                changes: Ok(changes),
                actor: "directory/shard:users".into(),
                last: false,
                ahead,
            }
        };
        let of = |which| part(which, false).unwrap();
        let (directory, whole) = (of(Part::Directory), Some(i64::MIN));
        let before = at(500_000, true, whole, false);
        assert_eq!(before.later(&directory).map(|c| c.op), Some(1));
        assert!(before.needs_old_rows(&directory));
        let offered = [None, Some(1_032_000)];
        assert_eq!(before.others(&directory, i64::MAX), offered);
        // After the split, before the repair and after it.
        for ms in [1_032_000, 2_032_000] {
            let after = at(ms, true, whole, false);
            assert!(!after.needs_old_rows(&directory), "{ms}");
            assert_eq!(after.is(&directory), Near::Quiet, "{ms}");
        }
        // A move of a repair that runs, at its two shards and no other.
        let mut runs = listed(&[(2_000_000, None)], whole);
        runs.moved = Some(vec![Moved {
            ended: None,
            ..repair.clone()
        }]);
        for (actor, moves) in [
            ("kv/users.0", true),
            ("kv/users.1", true),
            ("kv/users.2", false),
        ] {
            assert_eq!(runs.moves_now(actor), moves, "{actor}");
        }
        runs.moved = Some(vec![repair.clone()]);
        assert!(!runs.moves_now("kv/users.0"));
        // Not known: refused, unless the map of then is a later one than now.
        for (named, since) in [(false, whole), (true, None), (true, Some(9_000_000))] {
            assert!(at(3_000_000, named, since, false).needs_old_rows(&directory));
            assert!(!at(3_000_000, named, since, true).needs_old_rows(&directory));
        }
        // A later version does not hide a change that is known.
        assert!(at(500_000, true, whole, true).needs_old_rows(&directory));
        for since in [whole, None] {
            let moment = at(500_000, true, since, false);
            let moment = Moment {
                actor: "kv/users".into(),
                ..moment
            };
            assert!(!moment.needs_old_rows(&of(Part::Keeper)));
        }
    }

    /// A moment that is printed is one that `--at` takes back as it was.
    #[test]
    fn a_printed_moment_is_the_one_meant() {
        for (ms, text) in [
            (1_000, "1970-01-01T00:00:01Z"),
            (1_001, "1970-01-01T00:00:01.001Z"),
            (999, "1970-01-01T00:00:00.999Z"),
        ] {
            assert_eq!(time(ms), text);
            assert_eq!(crate::actor_read::parse_at(text).unwrap(), ms);
        }
    }

    /// The file deployed replaces the one before: the maps held stay in it.
    #[test]
    fn a_map_is_added_to_those_held() {
        for (value, want) in [
            (None, "users"),
            (Some(""), "users"),
            (Some("carts, orders"), "carts, orders,users"),
            (Some("carts orders "), "carts orders,users"),
        ] {
            let hold = with(value, "users");
            assert_eq!(hold, want);
            for map in ["users", "carts", "orders"] {
                assert_eq!(
                    names(&hold, map),
                    map == "users" || value.is_some_and(|v| v.contains(map))
                );
            }
        }
    }
}
