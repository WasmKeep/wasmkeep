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
//! ended nothing in the map tells them from the newer ones.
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
}
impl Member {
    /// The map's keeper, `(class, name)`: it lists the map's changes.
    pub(crate) fn keeper(&self) -> (&str, &str) {
        (&self.class, &self.map)
    }
}

/// How far from a change a moment must be: a shard finishes its part a
/// little after the keeper has written the end. As long as a call may still
/// arrive, too: the wait after a hold.
const MARGIN_MS: i64 = 30_000;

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
    begun: i64,
    ended: Option<i64>,
    /// `CLASS/MAP.<n>`, both.
    from: String,
    to: String,
    /// A move by `repair`, not a split or a merge.
    repair: bool,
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
            "SELECT 1 FROM wasmkeep_shard_keeper",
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
        let forgot = forgot(db)?;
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
        })
    }
    fn near(&self, ms: i64) -> impl Iterator<Item = &(i64, Option<i64>)> {
        self.all.iter().filter(move |(begun, ended)| {
            begun.saturating_sub(MARGIN_MS) <= ms
                && ended.is_none_or(|e| ms <= e.saturating_add(MARGIN_MS))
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
    /// The last change that moved rows of the shard `actor` after `ms`, however
    /// soon after: that the moment is also beside it is another matter, which
    /// `--accept-lost-writes` accepts.
    fn later(&self, actor: &str, ms: i64) -> Option<&Moved> {
        let of = self.moved.iter().flatten();
        of.filter(|c| c.from == actor || c.to == actor)
            .filter(|c| c.begun > ms)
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
            before = whole(begun.saturating_sub(MARGIN_MS + 1));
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
            after = ends.map(|e| whole(e.saturating_add(MARGIN_MS)) + 1_000);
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
    /// moment, if so. The others hold no rows.
    fn untold(&self, member: &Member) -> Option<String> {
        if member.part != Part::Shard {
            return None;
        }
        let Ok(changes) = &self.changes else {
            return self.unread();
        };
        if changes.moved.is_none() {
            return Some("the keeper's list does not say which shards were in a change".into());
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
    /// The last change that moved rows of the actor after the moment. Only a
    /// shard is ever in one.
    fn later(&self) -> Option<&Moved> {
        self.changes.as_ref().ok()?.later(&self.actor, self.ms)
    }
    /// Whether a change moved rows of this shard after the moment, or nobody can
    /// say: then only `--accept-old-rows` lets it go back alone.
    pub(crate) fn needs_old_rows(&self, member: &Member) -> bool {
        self.later().is_some() || self.untold(member).is_some()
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
        // Not before the list is whole.
        let from = changes.since.map_or(self.ms, |since| since.max(self.ms));
        let around = [before, changes.after_all(&self.actor, from)];
        around.map(|m| m.filter(|m| *m <= now))
    }
}
pub(crate) fn now_ms() -> i64 {
    chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now()).timestamp_millis()
}
fn time(ms: i64) -> String {
    let at = chrono::DateTime::from_timestamp_millis(ms);
    at.map_or(format!("{ms} ms"), |t| {
        t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    })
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

/// The changes the keeper lists that moved rows. `version` is the map's once it
/// took the change: a split or a merge without one was cancelled, or refused by
/// the directory, before the other shard could serve a row. A repair's move is no
/// change of the map, and has none.
fn moved(db: &mut ActorDb) -> Option<Vec<Moved>> {
    let rows = db.query(
        "SELECT begun, ended, caller, target, change IS NULL FROM wasmkeep_shard_grants \
         WHERE op IS NOT NULL AND (version IS NOT NULL OR change IS NULL OR ended IS NULL)",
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
    let read = |row: &Vec<SqlValue>| {
        Some(Moved {
            begun: int(row.first()?)?,
            ended: int(row.get(1)?),
            from: text(row.get(2)?)?,
            to: text(row.get(3)?)?,
            repair: int(row.get(4)?)? != 0,
        })
    };
    rows.ok()?.values.iter().map(read).collect()
}

/// What `sql` gives, or nothing if `table` is not there.
fn rows(db: &mut ActorDb, table: &str, sql: &str) -> anyhow::Result<Vec<Vec<SqlValue>>> {
    let there = db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
        &[SqlValue::Text(table.into())],
    )?;
    Ok(if there.values.is_empty() {
        Vec::new()
    } else {
        db.query(sql, &[])?.values
    })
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
    let ending = db.query(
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
    Ok(Some(Member {
        part: Part::Shard,
        class: class.to_owned(),
        map: map.to_owned(),
        changing: !change.is_empty(),
        ending,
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
}
impl Asked<'_> {
    /// Why this shard cannot go back to the moment alone: `last` moved rows of
    /// it since.
    fn old(&self, last: &Moved) -> String {
        let what = if last.repair {
            "a move by `repair`"
        } else {
            "a split or a merge"
        };
        let (gave, other) = if last.from == self.actor {
            ("gave rows to", &last.to)
        } else {
            ("took rows from", &last.from)
        };
        let ended = last.ended.map_or("has not ended".to_owned(), |ms| {
            format!("ended {}", time(ms))
        });
        let mut text = format!(
            "The moment you chose ({}) is before {what} in which this shard {gave} \
             {other} (it began {} and {ended}). Put back alone, the shard serves, or gives away, \
             the rows of that moment, while the newer ones are on another shard or deleted. Once \
             that change has ended nothing tells old rows from new ones: check is clean, and \
             serves them.",
            time(self.moment.ms),
            time(last.begun),
        );
        if self.accepts_old {
            return text;
        }
        text += &match self.others[1] {
            Some(ms) => format!(" --at {} is after it.", time(ms)),
            None => " Choose a moment at least 30 s after its end.".to_owned(),
        };
        text + " To go back further, restore the whole map, or the app, to one moment. Only if the \
                rows written since are of no value: --accept-old-rows."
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
    /// Why the moment asked for is no good, and which are.
    fn busy(&self) -> String {
        let mut text = format!(
            "At the moment you chose ({}), a split or a merge of the map was running, or was less \
             than 30 s away. The hold does not help there: this actor would be put back into a \
             change that another shard has finished since, repair can take it for one still \
             running, and writes are lost once the hold is lifted.",
            time(self.moment.ms)
        );
        let [before, after] = self.others;
        if let Some(ms) = before {
            text += &format!(
                " --at {} is before it: a range that this actor received since is then gone from it.",
                time(ms)
            );
        } else if self.no_way_before() {
            text += " No moment before it is good for this shard alone: that change moved rows of \
                     it, and it would serve the old ones. Only the whole map can go back there.";
        }
        if let Some(ms) = after {
            text += &format!(
                " --at {} is after it: a range that this actor gave away in it stays given.",
                time(ms)
            );
        }
        if before.is_none() && after.is_none() && !self.accepted && !self.no_way_before() {
            text += " The keeper's status lists the last changes: choose a moment at least 30 s \
                     from any.";
        }
        if self.accepted {
            return text;
        }
        text + " Only the way out of a range that check says is lost, stale or served by two is a \
                restore into or beside a change: for that one, with the map held, this refusal is \
                expected, and --accept-lost-writes is the way."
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
/// this answers.
pub(crate) async fn check(asked: &Asked<'_>, member: &Member) -> anyhow::Result<()> {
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
    let busy = (near == Near::Busy).then(|| asked.busy());
    let old = match asked.moment.later() {
        Some(last) => Some(asked.old(last)),
        None => asked.moment.untold(member).map(|why| asked.untold(&why)),
    };
    // Neither the hold nor `--accept-lost-writes` makes up for it.
    let refused = old.as_ref().filter(|_| !asked.accepts_old);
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
    // Of a shard it is said above, and refused.
    if let Near::Unknown(why) = near
        && *part != Part::Shard
    {
        eprintln!(
            "warning: could not check whether a split or a merge was running at the moment you \
             chose ({}): {why}. If one was, or was less than 30 s away, writes can be lost, held \
             or not.",
            time(asked.moment.ms)
        );
    }
    let list = format!(
        "wasmkeep actor list {} {class} --map {map} --bucket {}",
        asked.app_name, asked.bucket
    );
    let after = format!(
        "`{list}` gives the highest shard number. With it, call Admin::check, then Admin::repair, \
         from your app's code (the sharded-kv example: POST admin/check?highest=N, then \
         admin/repair?highest=N)."
    );
    let Some(why) = why else {
        if let Some(busy) = &busy {
            if !asked.accepted || refused.is_some() {
                bail!("{what}, which is held. {busy} Nothing was changed.");
            }
            eprintln!("warning: {busy}");
        }
        // A call sent before the hold may still arrive: before 0.18 a held
        // shard obeys it.
        let taken = asked.app.deployed_at_ms().await.ok();
        let now = now_ms();
        let age = taken.map(|at| now.saturating_sub(at) / 1_000);
        if let Some(age) = age.filter(|age| *age * 1_000 < MARGIN_MS)
            && !asked.accepted
        {
            bail!(
                "{what}, which is held, by a configuration deployed {}. A call sent before \
                 every node took it can still arrive. Wait until at least 30 s after the last \
                 node has taken it, then run this again. To restore without the wait, and lose \
                 what that can lose: --accept-lost-writes. Nothing was changed.",
                ago(age)
            );
        }
        let age = age.map_or_else(|| "at a time that could not be read".to_owned(), ago);
        println!(
            "{what}, which is held: {HOLD} names it in the configuration deployed {age}. A node's \
             own --env, or a secret of that name, wins over it, and this command sees neither. \
             After this restore: {after} Lift the hold only once check is clean."
        );
        return Ok(());
    };
    if let Some(old) = refused.filter(|_| asked.accepted) {
        bail!("{what}. {old} Nothing was changed.");
    }
    if asked.accepted {
        eprintln!(
            "warning: {what}, and the map is not known to be held ({why}). Restoring it now can \
             lose acknowledged writes, and leave two shards serving one range. After it: {after}"
        );
        if let Some(busy) = busy {
            eprintln!("warning: {busy}");
        }
        return Ok(());
    }
    bail!(
        "{what}, and the map is not known to be held: {why}. Restoring one actor of a map that \
         runs can lose acknowledged writes, and leave two shards serving one range. Nothing was \
         changed. In this order:\n\
         1. Hold the map: set {HOLD}={hold} in the configuration of {class} (the whole file: it \
         replaces the one deployed), and `wasmkeep deploy --app {app} --config {class}=FILE \
         --bucket {bucket}`.\n\
         2. Wait until 30 s after the last node has taken it.\n\
         3. Run this command again, {when}\n\
         4. {after}\n\
         5. Lift the hold only once check is clean. If it does not get clean, stay held, \
         and see the guide.\n\
         The guide: docs/deploy/backup-and-restore.md, \"A sharded key-value store\". To restore \
         without all this, and lose what it can lose: --accept-lost-writes{also}.",
        also = refused.map_or("", |_| " and --accept-old-rows"),
        app = asked.app_name,
        bucket = asked.bucket,
        hold = with(value.as_deref(), map),
        when = busy.map_or_else(
            || "with a moment when no split or merge was running, at least 30 s away from any. \
                The keeper's status lists the last ones."
                .to_owned(),
            |busy| format!("with another moment. {busy}"),
        ),
    )
}

/// Whether the actor is part of a map could not be read.
pub(crate) fn unknown(actor: &str, why: &str) -> String {
    format!(
        "warning: could not check whether {actor} is part of a sharded map ({why}). If it is a \
         shard, a keeper or a directory of one, this restore can lose acknowledged writes unless \
         the map is held first (docs/deploy/backup-and-restore.md, \"A sharded key-value store\")."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const META: &str = "CREATE TABLE wasmkeep_shard_meta (id INTEGER PRIMARY KEY)";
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
        })
    }

    /// By what its database holds, never by its name: a cart called
    /// `users.3`, a class called `kv` and a directory of its own are none.
    #[test]
    fn a_maps_actors_are_known_by_their_tables() {
        let row = "INSERT INTO wasmkeep_shard_meta VALUES (1)";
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
            (969_999, false),
            (970_000, true),
            (1_040_000, true),
            (1_100_500, true),
            (1_100_501, false),
            (9_000_000, true),
        ] {
            assert_eq!(changes.at(ms) == Near::Busy, busy, "{ms}");
        }
        // The change that runs has no other side.
        let around = |ms| changes.quiet_around(ms);
        assert_eq!(around(9_000_000), [Some(1_969_000), None]);
        // The two first are too close to leave a moment between them.
        assert_eq!(around(1_065_000), [Some(969_000), Some(1_101_000)]);
        assert_eq!(around(1_005_000), [Some(969_000), Some(1_101_000)]);
        // Rounded, a moment can fall back into the change before.
        let tight = [(1_000_000, Some(1_000_200)), (1_060_900, Some(1_061_000))];
        let tight = listed(&tight, Some(i64::MIN));
        assert_eq!(tight.at(1_030_899), Near::Quiet);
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
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, version INTEGER)";
        // 1: a split of 0 to 1. 2: one of 0 to 2, cancelled. 3: a merge of 2,
        // kept by 1. 4: a repair's move from 1 to 3, which has no version. 5:
        // refused.
        let rows = "INSERT INTO wasmkeep_shard_grants VALUES \
             (1, 1, 1000000, 1001000, 'kv/users.0', 'kv/users.1', x'00', 2), \
             (2, 2, 2000000, 2001000, 'kv/users.0', 'kv/users.2', x'00', NULL), \
             (3, 3, 3000000, 3001000, 'kv/users.2', 'kv/users.1', x'00', 3), \
             (4, 4, 4000000, 4001000, 'kv/users.1', 'kv/users.3', NULL, NULL), \
             (5, NULL, 5000000, NULL, 'kv/users.0', NULL, NULL, NULL)";
        let list = || {
            database("kv", "users", &[schema, rows], |db| {
                Changes::of(db).unwrap()
            })
        };
        let ask = |shard: &str, ms| {
            let moment = Moment {
                ms,
                changes: Ok(list()),
                actor: format!("kv/users.{shard}"),
            };
            let member = part(Part::Shard, false).unwrap();
            let last = moment.later().map(|c| c.begun / 1_000_000);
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
        let schema = "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, version INTEGER)";
        let rows = "INSERT INTO wasmkeep_shard_grants VALUES (1, 1, 1000000, 1001000, 'kv/users.0', 'kv/users.1', x'00', 2)";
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
