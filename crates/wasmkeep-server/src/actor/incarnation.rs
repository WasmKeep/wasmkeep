//! The actor's incarnation (ADR 0049, amendment of 2026-12-22): the value
//! two headers carry on calls between actors, read from the database once
//! per hold and kept in memory, never read per call.

use wasmkeep_cluster::incarnation::{
    COUNTED_KEY, LEGACY, LIFE_KEY, RESTORES_KEY, life_of, restores_of, uncounted,
};

use super::*;

/// The value `<scope>.<n>` of life `life` (`None`: one that names none) of
/// an actor of the app at `epoch`, after `restores` operator restores. The
/// scope is 16 hex digits of a hash of the epoch and the life.
pub(crate) fn value(epoch: &str, life: Option<&str>, restores: u64) -> String {
    use sha2::{Digest, Sha256};
    let life = life.unwrap_or(LEGACY);
    let hash = Sha256::digest(format!("wasmkeep-incarnation 1\n{epoch}\n{life}"));
    format!("{}.{restores}", hex(&hash[..8]))
}

/// A new life id: 16 random bytes, in lowercase hex.
pub(super) fn new_life() -> Result<String, String> {
    let half = || crate::blobs::random_id().map_err(|e| format!("{e:?}"));
    Ok(half()? + &half()?)
}

/// What a database says of the actor's incarnation.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Found {
    /// Nothing yet: no `on-init` recorded and no life named.
    None,
    Value(Arc<str>),
    /// Its last operator restore, this one, was not counted: a new life
    /// begins ([`ActorState::begin_life_after_uncounted`]).
    Uncounted(String),
}

/// The last operator restore of `db`, by its marker, and whether nothing
/// counted it. One read for an actor never restored.
fn last_restore(db: &mut ActorDb) -> Result<Option<(String, bool)>, wasmkeep_storage::SqlError> {
    let Some(marker) = db.meta(OPERATOR_RESTORE_KEY)?.filter(|m| !m.is_empty()) else {
        return Ok(None);
    };
    let counted = db.meta(COUNTED_KEY)?;
    let uncounted = uncounted(Some(&marker), counted.as_deref()).is_some();
    Ok(Some((marker, uncounted)))
}

/// The operator restore of `db` that nothing counted, if any.
fn uncounted_restore(db: &mut ActorDb) -> Result<Option<String>, wasmkeep_storage::SqlError> {
    Ok(last_restore(db)?.and_then(|(marker, uncounted)| uncounted.then_some(marker)))
}

fn read(epoch: &str, db: &mut ActorDb) -> Result<Found, String> {
    read_with_restore(epoch, db).map(|(found, _)| found)
}

/// [`read`], and the last operator restore ([`last_restore`]) of a life that
/// has one.
fn read_with_restore(
    epoch: &str,
    db: &mut ActorDb,
) -> Result<(Found, Option<(String, bool)>), String> {
    let failed = |e| format!("reading the incarnation: {e}");
    let life = db.meta(LIFE_KEY).map_err(failed)?;
    let life = life_of(life.as_deref())?;
    if life.is_none() && db.meta(INIT_VERSION_KEY).map_err(failed)?.is_none() {
        return Ok((Found::None, None));
    }
    let restore = last_restore(db).map_err(failed)?;
    if let Some((marker, true)) = &restore {
        return Ok((Found::Uncounted(marker.clone()), restore));
    }
    let restores = db.meta(RESTORES_KEY).map_err(failed)?;
    let restores = restores_of(restores.as_deref())?;
    let value = value(epoch, life, restores).into();
    Ok((Found::Value(value), restore))
}

/// Records in `db` that `on-init` succeeded for component `version`. The
/// first record of a new life draws its id, in the same statement, and
/// notes the operator restore a delete carried over as counted: it was the
/// ended life's. A redeploy, or a database that names its life, draws
/// nothing. Returns the incarnation as committed.
pub(super) fn record_init(
    epoch: &str,
    db: &mut ActorDb,
    version: &str,
) -> Result<Option<Arc<str>>, String> {
    let failed = |e| format!("recording on-init: {e}");
    let first = db.meta(INIT_VERSION_KEY).map_err(failed)?.is_none()
        && db.meta(LIFE_KEY).map_err(failed)?.is_none();
    if first {
        let life = new_life()?;
        let carried = uncounted_restore(db).map_err(failed)?;
        let mut metas = vec![(INIT_VERSION_KEY, version), (LIFE_KEY, life.as_str())];
        metas.extend(carried.as_deref().map(|marker| (COUNTED_KEY, marker)));
        db.set_metas(&metas)
    } else {
        db.set_meta(INIT_VERSION_KEY, version)
    }
    .map_err(failed)?;
    match read(epoch, db)? {
        Found::Value(value) => Ok(Some(value)),
        found => Err(format!("on-init recorded, and the database says {found:?}")),
    }
}

/// Counts in `db` the restore `mark` of the whole app that left it as it is,
/// unless it does already: as [`ActorState::begin_life_after_uncounted`]
/// counts one, a new life and not one more, since the backup can name a count
/// that was given. `false`: the actor had ended before the backup and has no
/// life that anybody could hold numbers of; the next one draws its own.
pub(super) fn count_whole_app(db: &mut ActorDb, mark: &str) -> Result<bool, String> {
    let failed = |e| format!("counting a restore of the whole app: {e}");
    if db.meta(LIFE_KEY).map_err(failed)?.is_none()
        && db.meta(INIT_VERSION_KEY).map_err(failed)?.is_none()
    {
        return Ok(false);
    }
    if db.meta(OPERATOR_RESTORE_KEY).map_err(failed)?.as_deref() != Some(mark) {
        let life = new_life()?;
        db.set_metas(&[
            (OPERATOR_RESTORE_KEY, mark),
            (COUNTED_KEY, mark),
            (LIFE_KEY, &life),
            (RESTORES_KEY, "1"),
        ])
        .map_err(failed)?;
    }
    Ok(true)
}

/// What a hold learned of its database's incarnation.
#[derive(Debug, Clone)]
pub(super) struct Known {
    /// The hold's generation; `None` on a node without a bucket.
    hold: Option<u64>,
    pub(super) value: Option<Arc<str>>,
    /// The operator restore found uncounted, until a new life is recorded.
    uncounted: Option<String>,
    /// The last operator restore, and whether nothing counted it, until
    /// this hold found that the actor need not wait for it any more
    /// (ADR 0058, section 1.2).
    restore: Option<(String, bool)>,
}

impl ActorState {
    /// Reads the incarnation from `db` unless this hold already has: a WASI
    /// 0.3 class makes an instance per event. Another hold's is not this
    /// one's, and a delete or a replacement under this hold forgets it.
    pub(super) fn learn_incarnation(&mut self, db: &mut ActorDb) -> Result<(), String> {
        let hold = self.hold_generation();
        if self
            .incarnation
            .as_ref()
            .is_some_and(|k| k.hold == hold && k.value.is_some())
        {
            return Ok(());
        }
        let (found, restore) = read_with_restore(&self.epoch, db)?;
        let (value, uncounted) = match found {
            Found::None => (None, None),
            Found::Value(value) => (Some(value), None),
            Found::Uncounted(marker) => (None, Some(marker)),
        };
        if restore.is_none() {
            // Once per hold: a life that no restore made.
            self.forget_wait();
        }
        self.incarnation = Some(Known {
            hold,
            value,
            uncounted,
            restore,
        });
        Ok(())
    }

    /// The restore of the whole app that put this actor back, by its mark, if
    /// nothing was written since: the head is the one the restore left.
    pub(super) async fn put_back(&mut self) -> Option<String> {
        let slot = self.replica().cloned()?;
        let replica = slot.lock().await;
        replica.put_back().map(str::to_owned)
    }

    /// The database counts it now: what this hold uploads from here on has that.
    pub(super) async fn put_back_counted(&mut self) {
        if let Some(slot) = self.replica().cloned() {
            slot.lock().await.put_back_counted();
        }
    }

    /// Counts the restore of the whole app in this hold's database, whose
    /// changes are captured from here on: before anything else is written, so
    /// that no upload of this hold ends in a head that hides the restore and
    /// lacks the count. In the bucket before the actor runs
    /// ([`Self::begin_life_after_uncounted`]).
    pub(super) async fn count_put_back(&mut self, db: &mut ActorDb) -> Result<(), String> {
        let Some(mark) = self.put_back().await else {
            return Ok(());
        };
        if count_whole_app(db, &mark)? {
            self.uncounted_here = self.hold_generation();
        }
        self.put_back_counted().await;
        Ok(())
    }

    /// The restore this hold's database names, and whether nothing counted
    /// it, while the actor may have to wait for it.
    pub(super) fn last_restore(&self) -> Option<(String, bool)> {
        self.incarnation.as_ref()?.restore.clone()
    }

    /// The actor need not wait, or no longer: not asked again of this hold.
    pub(super) fn restore_waited(&mut self) {
        if let Some(known) = self.incarnation.as_mut() {
            known.restore = None;
        }
    }

    /// A node before 0.18 restored this actor and counted nothing: begins a
    /// new life, once, before any guest code of this hold runs. A new life
    /// and not one more on the count: the snapshot it was restored from may
    /// name an earlier life or count, so any value made from it may have
    /// been given before. In the bucket before this returns, so that the
    /// restored actor never speaks under a value a failover takes back. Its
    /// count starts at 1: `.0` says "never restored" (ADR 0058, section 1.1).
    pub(super) async fn begin_life_after_uncounted(&mut self) -> Result<(), String> {
        let Some(marker) = self.incarnation.as_ref().and_then(|k| k.uncounted.clone()) else {
            // One that this hold counted already, and may not have uploaded.
            let hold = self.hold_generation();
            if hold.is_some() && self.uncounted_here == hold {
                self.upload_new_life().await?;
                self.uncounted_here = None;
            }
            return Ok(());
        };
        let live = self.live.as_mut().ok_or("actor not ready")?;
        let life = new_life()?;
        let epoch = Arc::clone(&self.epoch);
        let found = with_db(&mut live.store, move |db| {
            db.set_metas(&[
                (LIFE_KEY, &life),
                (RESTORES_KEY, "1"),
                (COUNTED_KEY, &marker),
            ])
            .map_err(|e| format!("recording a new life: {e}"))?;
            read(&epoch, db)
        })
        .await
        .map_err(|e| format!("{e:#}"))??;
        self.upload_new_life().await?;
        let Found::Value(value) = found else {
            return Err(format!(
                "a new life recorded, and the database says {found:?}"
            ));
        };
        self.set_incarnation(Some(value));
        Ok(())
    }

    /// A life that this hold began after a restore is as durable as any write,
    /// or the hold is given up.
    async fn upload_new_life(&mut self) -> Result<(), String> {
        if self.batched_replica().is_some() {
            let deadline = self.upload_deadline().await;
            if self.flush_to_acknowledged_head(Some(deadline)).await != Some(Barrier::Flushed) {
                self.abandon("a new life after an uncounted restore was not acknowledged");
            }
        } else {
            self.replicate().await;
        }
        // Given up: the next event restores the actor and begins again.
        if self.live.is_none() || (self.cluster.is_some() && self.held.is_none()) {
            return Err("recording a new life after an uncounted restore: not uploaded".into());
        }
        Ok(())
    }

    /// The incarnation `on-init`'s record left, once it is committed.
    pub(super) fn set_incarnation(&mut self, value: Option<Arc<str>>) {
        let hold = self.hold_generation();
        self.incarnation = Some(Known {
            hold,
            value,
            uncounted: None,
            restore: None,
        });
    }

    /// The actor's life ends here: the next one's incarnation is not this
    /// one's, and it waits for no restore.
    pub(super) fn end_incarnation(&mut self) {
        self.incarnation = None;
        self.forget_wait();
    }

    /// The incarnation the running event has, if any.
    pub(super) fn incarnation(&self) -> Option<Arc<str>> {
        self.incarnation.as_ref()?.value.clone()
    }

    /// Tells the actor its own incarnation, on a call from an actor: the
    /// host's word only, whatever the request carried.
    pub(super) fn stamp_incarnation<B>(&self, req: &mut Request<B>) {
        let headers = req.headers_mut();
        headers.remove(crate::cluster::INCARNATION);
        let from_actor = headers
            .get(crate::cluster::CALLER)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split('/').nth(1).is_some_and(|c| c != FRONT_CLASS));
        if from_actor
            && let Some(value) = self.incarnation()
            && let Ok(value) = hyper::header::HeaderValue::from_str(&value)
        {
            headers.insert(crate::cluster::INCARNATION, value);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    /// The exact text SDKs and other nodes compare.
    #[test]
    fn the_incarnation_is_these_bytes() {
        let epoch = crate::blobs::epoch(None, None);
        assert_eq!(epoch, "6e340b9cffb37a98");
        let life = "00112233445566778899aabbccddeeff";
        let value = |life, n| value(&epoch, life, n);
        assert_eq!(value(None, 0), "5cfd423c7b5ef146.0");
        assert_eq!(value(Some(life), 2), "28527025b80eec5e.2");
        assert_eq!(
            super::value("other", None, 0).split_once('.').unwrap().1,
            "0"
        );
        assert_ne!(super::value("other", None, 0), value(None, 0));
    }

    fn open(dir: &std::path::Path) -> ActorDb {
        Storage::new(
            wasmkeep_storage::StorageConfig::new(dir),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            },
        )
        .open("c", "a")
        .unwrap()
    }

    #[test]
    fn only_the_first_record_of_a_life_draws() {
        let tmp = tempfile::tempdir().unwrap();
        let mut db = open(tmp.path());
        assert_eq!(read("e", &mut db).unwrap(), Found::None);
        let first = record_init("e", &mut db, "v1").unwrap().unwrap();
        let life = db.meta(LIFE_KEY).unwrap().unwrap();
        assert_eq!(*first, *value("e", Some(&life), 0));
        // A redeploy.
        assert_eq!(record_init("e", &mut db, "v2").unwrap().unwrap(), first);
        assert_eq!(db.meta(LIFE_KEY).unwrap(), Some(life));
        assert_eq!(db.meta(INIT_VERSION_KEY).unwrap().unwrap(), "v2");
    }

    #[test]
    fn a_database_from_before_reads_the_legacy_life_across_a_redeploy() {
        let tmp = tempfile::tempdir().unwrap();
        let mut db = open(tmp.path());
        db.set_meta(INIT_VERSION_KEY, "v1").unwrap();
        let before: Arc<str> = value("e", None, 0).into();
        assert_eq!(read("e", &mut db).unwrap(), Found::Value(before.clone()));
        assert_eq!(record_init("e", &mut db, "v2").unwrap().unwrap(), before);
        assert_eq!(db.meta(LIFE_KEY).unwrap(), None);
    }

    /// A restore marker nothing counted ends the value; one a delete
    /// carried over does not trouble the life after it.
    #[test]
    fn an_uncounted_restore_is_found_and_one_a_delete_carried_is_not() {
        let tmp = tempfile::tempdir().unwrap();
        let mut db = open(tmp.path());
        db.set_meta(OPERATOR_RESTORE_KEY, "5 b").unwrap();
        // Deleted, not used since: nothing to say, nothing to write.
        assert_eq!(read("e", &mut db).unwrap(), Found::None);
        let first = record_init("e", &mut db, "v1").unwrap().unwrap();
        assert_eq!(read("e", &mut db).unwrap(), Found::Value(first));
        db.set_meta(OPERATOR_RESTORE_KEY, "6 c").unwrap();
        assert_eq!(
            read("e", &mut db).unwrap(),
            Found::Uncounted("6 c".to_owned())
        );
    }
}
