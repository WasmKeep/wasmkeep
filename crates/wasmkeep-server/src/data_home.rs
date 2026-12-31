//! Whether an app's folder under the data directory may be the only copy of its data.
//!
//! Without a bucket it is: `serve --project`, a component or `--actor` alone, and `--app`
//! without `--node-id`, whose version comes from the bucket and whose data does not go
//! there. In a cluster the bucket decides: a node removes its folder when the app was
//! deleted, created again or restored, sets databases aside, and takes an actor the
//! bucket does not know for a new one. A start with a cluster over the first kind of
//! folder would so lose data, and is refused before it touches anything there.
//!
//! **The mark.** Every start leaves one in the app's folder, before anything else is
//! written: [`FILE`], one word, how the app was served last ([`Home`]). A copy of the
//! folder carries it along.
//!
//! **A folder without a mark** is from before 0.19, and is judged by what only a node of
//! a cluster leaves: the spool of its files, made at each start; or beside a database the
//! note of where in the bucket it is (`.replica`, versions before the spool too) or a copy
//! that a restore from the bucket set aside. With one of them the node goes on as it always
//! did. With none, and data, the folder counts as the only copy: a wrong guess costs a
//! refused start, the other way round the data.
//!
//! **A removal** takes the folder away in one step, under a name no app has, and only then
//! its files ([`remove`]): one cut short would else leave data without what tells whose it
//! was. The next start on the folder finishes it ([`finish_removal`]).

use std::io;
use std::path::{Path, PathBuf};

use wasmkeep_storage::private;

/// The mark, in the app's folder.
const FILE: &str = ".served";

/// In the folder of an app that is a trial ([`crate::apps::Trial`]). What a trial may not do
/// is said by its deploy, which a start without a bucket never reads.
const TRIAL: &str = ".trial";

/// How an app was served from its folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Home {
    /// By a node of a cluster: the bucket has the data, or decides about it.
    Cluster,
    /// A deployed version, alone (`--app` without `--node-id`): the data is only here,
    /// and goes when that app is deleted, created again or restored.
    Deployed,
    /// Without a bucket: the data is only here, and nothing in a bucket is about it.
    Alone,
    /// Without a cluster, by whatever command, after a node of one: the bucket has the
    /// data as it was then, and what was written since is only here.
    Left,
}

impl Home {
    fn word(self) -> &'static str {
        match self {
            Self::Cluster => "cluster\n",
            Self::Deployed => "deployed alone\n",
            Self::Alone => "alone\n",
            Self::Left => "alone, after a cluster\n",
        }
    }
}

/// What the mark in `app_dir` says. A word this version does not know is taken for
/// [`Home::Alone`], which keeps the folder.
fn marked(app_dir: &Path) -> io::Result<Option<Home>> {
    match std::fs::read(app_dir.join(FILE)) {
        Ok(body) => Ok(Some(
            [Home::Cluster, Home::Deployed, Home::Left]
                .into_iter()
                .find(|home| home.word().as_bytes() == body)
                .unwrap_or(Home::Alone),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// How `app_dir` was served last, by its mark, or by what it holds without one.
fn home(app_dir: &Path) -> io::Result<Home> {
    if let Some(home) = marked(app_dir)? {
        return Ok(home);
    }
    let joined = app_dir.join(crate::blobs::SPOOL).is_dir()
        || any_file(&app_dir.join("actors"), &of_a_cluster)?;
    Ok(if joined { Home::Cluster } else { Home::Alone })
}

/// Whether only a node with a bucket makes a file of this name beside a database.
fn of_a_cluster(name: &str) -> bool {
    use wasmkeep_storage::files::{REPLACED, SIDECAR};
    name.ends_with(SIDECAR) || name.contains(&format!(".db{REPLACED}"))
}

/// Whether `app_dir` holds an actor's database or file.
fn holds_data(app_dir: &Path) -> io::Result<bool> {
    Ok(any_file(&app_dir.join("actors"), &|_| true)?
        || any_file(&app_dir.join("blobs"), &|_| true)?)
}

/// Whether a file whose name `is` wanted lies anywhere under `dir`.
fn any_file(dir: &Path, is: &dyn Fn(&str) -> bool) -> io::Result<bool> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            if any_file(&entry.path(), is)? {
                return Ok(true);
            }
        } else if is(&entry.file_name().to_string_lossy()) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn unread(app_dir: &Path, e: &io::Error) -> String {
    format!(
        "reading {} to know whether its data is in a bucket: {e}",
        app_dir.display()
    )
}

/// What `dir` holds and what to do, for a start with a bucket that does not take it.
fn refusal(dir: &Path, home: Home) -> String {
    let dir = dir.display();
    if home == Home::Left {
        return format!(
            "{dir} was a cluster node's and was served without its cluster since: what was \
             written then is only there, and in no bucket. Nothing there was changed. Move that \
             directory out of the data directory and start again, or give another --data-dir: \
             the node then restores the app's actors from the bucket, as they were in the \
             cluster. Keep the directory if you need what was written since"
        );
    }
    format!(
        "{dir} holds data of an app that was served without a cluster, and that data is in no \
         bucket: this start would not take it along. Nothing there was changed. Go on without a \
         cluster, as before (`wasmkeep serve --project`), or give another --data-dir: the app \
         then begins with what the bucket has, and an app that is new there begins empty \
         (docs/deploy/single-node.md, step 5)"
    )
}

/// Before a start with a cluster touches `app_dir`.
///
/// # Errors
/// It holds data that never was in a bucket, for the operator; or it cannot be read.
pub fn before_a_cluster(app_dir: &Path) -> Result<(), String> {
    let home = home(app_dir).map_err(|e| unread(app_dir, &e))?;
    match holds_data(app_dir) {
        Ok(true) if home != Home::Cluster => Err(refusal(app_dir, home)),
        Ok(_) => Ok(()),
        Err(e) => Err(unread(app_dir, &e)),
    }
}

/// Before `app_dir` is removed because of what a bucket says of the app (`why`).
///
/// # Errors
/// It holds data that this bucket's app never wrote; or it cannot be read.
pub(crate) fn before_removal(app_dir: &Path, why: &str) -> Result<(), String> {
    let home = home(app_dir).map_err(|e| unread(app_dir, &e))?;
    match holds_data(app_dir) {
        Ok(true) if matches!(home, Home::Alone | Home::Left) => Err(format!(
            "{why}, and nothing was removed: {}. Data of the app in the bucket, served with \
             --app and without --node-id by a version before 0.19, looks the same: remove the \
             directory yourself if that is what it is",
            refusal(app_dir, home)
        )),
        Ok(_) => Ok(()),
        Err(e) => Err(unread(app_dir, &e)),
    }
}

/// Where the folder of an app waits for its removal: beside it, so that a rename takes it
/// there. No app's folder begins with a dot (`encode_segment`).
fn going(app_dir: &Path) -> PathBuf {
    let mut name = std::ffi::OsString::from(".removing.");
    name.push(app_dir.file_name().unwrap_or_default());
    app_dir.with_file_name(name)
}

/// Removes `app_dir`, if it is there. A process that ends in the middle leaves nothing in
/// its place, and what is left goes with the next start.
pub(crate) fn remove(app_dir: &Path) -> io::Result<()> {
    clear(app_dir)?;
    let going = going(app_dir);
    match std::fs::rename(app_dir, &going) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        renamed => renamed?,
    }
    if let Some(parent) = app_dir.parent() {
        std::fs::File::open(parent)?.sync_all()?;
    }
    std::fs::remove_dir_all(going)
}

/// Removes what a removal of `app_dir` that was cut short left beside it. Not being able to
/// keeps no app from starting.
pub(crate) fn finish_removal(app_dir: &Path) {
    if let Err(e) = clear(app_dir) {
        tracing::warn!(
            dir = %going(app_dir).display(),
            error = %e,
            "what is left of a folder this node had to remove stays: remove it yourself"
        );
    }
}

fn clear(app_dir: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(going(app_dir)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        done => done,
    }
}

/// Keeps the folder of a trial and that of the app itself apart, before a start touches
/// `app_dir`: the data of a trial is served by nothing that may call out.
///
/// # Errors
/// The folder is the other's, for the operator; or it cannot be read or marked.
pub(crate) fn keep_trials_apart(app_dir: &Path, trial: bool) -> Result<(), String> {
    let mark = app_dir.join(TRIAL);
    let dir = app_dir.display();
    let marked = mark.try_exists().map_err(|e| unread(app_dir, &e))?;
    if marked == trial {
        return Ok(());
    }
    if marked {
        return Err(format!(
            "{dir} holds the data of a trial, and this start is not one: it could call out and \
             fire alarms with that data. Nothing there was changed. Give another --data-dir, or \
             remove that directory if you are done with the trial"
        ));
    }
    if holds_data(app_dir).map_err(|e| unread(app_dir, &e))? {
        return Err(format!(
            "{dir} holds data of the app itself, and this start is a trial of it. Nothing there \
             was changed. Give the trial a --data-dir of its own"
        ));
    }
    let made = || {
        private::create_dir_all(app_dir)?;
        private::create_anew(&mark)?.sync_all()?;
        std::fs::File::open(app_dir)?.sync_all()
    };
    made().map_err(|e: io::Error| format!("marking {dir} as a trial's: {e}"))
}

/// Leaves the mark of a start in `app_dir`, before it writes anything there. Data that was
/// only there stays that: a deployed version served over it does not make it the bucket's.
/// And a cluster's stays known as one.
pub(crate) fn mark(app_dir: &Path, now: Home) -> io::Result<()> {
    let was = marked(app_dir)?;
    if was == Some(now) {
        return Ok(());
    }
    let before = home(app_dir)?;
    let now = match (now, before) {
        (Home::Cluster, _) => now,
        _ if !holds_data(app_dir)? => now,
        (_, Home::Cluster | Home::Left) => Home::Left,
        (Home::Deployed, Home::Alone) => Home::Alone,
        _ => now,
    };
    if was == Some(now) {
        return Ok(());
    }
    if now == Home::Left {
        tracing::warn!(
            dir = %app_dir.display(),
            "a node of a cluster kept this data, and this start has none: what is written from \
             now on is only here, and a start with the cluster refuses this directory"
        );
    }
    private::create_dir_all(app_dir)?;
    let temporary = app_dir.join(format!("{FILE}.tmp"));
    let mut file = private::create_anew(&temporary)?;
    io::Write::write_all(&mut file, now.word().as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&temporary, app_dir.join(FILE))?;
    std::fs::File::open(app_dir)?.sync_all()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn write(dir: &Path, file: &str) {
        let at = dir.join(file);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::write(at, b"x").unwrap();
    }

    const DB: &str = "actors/counter/hello.db";

    #[test]
    fn what_was_served_without_a_cluster_is_refused_to_one_and_kept() {
        for (mark_of, removed) in [(Home::Alone, false), (Home::Deployed, true)] {
            for data in [DB, "blobs/0/counter/ab/1/f"] {
                let dir = tempfile::tempdir().unwrap();
                let app = dir.path();
                mark(app, mark_of).unwrap();
                // Nothing kept there yet: a cluster may begin.
                before_a_cluster(app).unwrap();
                before_removal(app, "deleted").unwrap();
                write(app, data);
                let why = before_a_cluster(app).unwrap_err();
                assert!(why.contains(&app.display().to_string()), "{why}");
                assert!(
                    why.contains("--project") && why.contains("--data-dir"),
                    "{why}"
                );
                assert_eq!(
                    before_removal(app, "deleted").is_ok(),
                    removed,
                    "{mark_of:?}"
                );
            }
        }
    }

    #[test]
    fn a_trial_and_the_app_itself_never_take_each_others_folder() {
        let dir = tempfile::tempdir().unwrap();
        let (live, trial) = (dir.path().join("live"), dir.path().join("trial"));
        // Before there is any data, either may begin; a trial says so at once.
        keep_trials_apart(&live, false).unwrap();
        assert!(!live.exists());
        keep_trials_apart(&trial, true).unwrap();
        for app in [&live, &trial] {
            let why = keep_trials_apart(&trial, false).unwrap_err();
            assert!(why.contains("holds the data of a trial"), "{why}");
            write(app, DB);
        }
        let why = keep_trials_apart(&live, true).unwrap_err();
        assert!(why.contains("of its own"), "{why}");
        assert!(!live.join(TRIAL).exists());
        keep_trials_apart(&live, false).unwrap();
        keep_trials_apart(&trial, true).unwrap();
        // It goes with the folder.
        remove(&trial).unwrap();
        keep_trials_apart(&trial, false).unwrap();
    }

    /// From before the mark: what only a cluster's node leaves tells.
    #[test]
    fn a_folder_without_a_mark_is_judged_by_what_it_holds() {
        let empty = tempfile::tempdir().unwrap();
        before_a_cluster(&empty.path().join("none")).unwrap();
        let alone = tempfile::tempdir().unwrap();
        write(alone.path(), DB);
        write(alone.path(), ".blob-link-key");
        assert!(before_a_cluster(alone.path()).is_err());
        assert!(before_removal(alone.path(), "restored").is_err());
        // Joined later, or always in one; with an actor whose first upload never was.
        std::fs::create_dir(alone.path().join(".blob-spool")).unwrap();
        before_a_cluster(alone.path()).unwrap();
        before_removal(alone.path(), "restored").unwrap();
        // A copy of its files alone, without empty directories.
        let copied = tempfile::tempdir().unwrap();
        write(copied.path(), DB);
        write(copied.path(), "actors/other/a.db.replica");
        before_a_cluster(copied.path()).unwrap();
    }

    #[test]
    fn the_last_start_decides_and_a_deployed_version_adopts_no_data() {
        let dir = tempfile::tempdir().unwrap();
        let app = dir.path();
        mark(app, Home::Cluster).unwrap();
        write(app, DB);
        before_a_cluster(app).unwrap();
        // Served without its cluster since, by whatever command: what was written then is
        // only here, and the rest in the bucket.
        for now in [Home::Alone, Home::Deployed, Home::Alone] {
            mark(app, now).unwrap();
            let why = before_a_cluster(app).unwrap_err();
            assert!(why.contains("was a cluster node's"), "{why}");
            assert!(before_removal(app, "deleted").is_err());
        }
        let alone = tempfile::tempdir().unwrap();
        mark(alone.path(), Home::Alone).unwrap();
        write(alone.path(), DB);
        mark(alone.path(), Home::Deployed).unwrap();
        assert!(before_removal(alone.path(), "deleted").is_err());
        // A word of a later version keeps the folder.
        std::fs::write(app.join(FILE), "elsewhere\n").unwrap();
        assert!(before_a_cluster(app).is_err());
        assert!(!app.join(format!("{FILE}.tmp")).exists());
    }
}
