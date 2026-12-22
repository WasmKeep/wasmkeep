//! The actor's incarnation (ADR 0049, amendment of 2026-12-22): the value
//! two headers carry on calls between actors, read from the database once
//! per hold and kept in memory, never read per call.

use wasmkeep_cluster::incarnation::{LEGACY, LIFE_KEY, RESTORES_KEY, life_of, restores_of};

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

/// The incarnation of the open database `db`, or `None` while it has none:
/// no `on-init` recorded and no life named.
fn read(epoch: &str, db: &mut ActorDb) -> Result<Option<Arc<str>>, String> {
    let failed = |e| format!("reading the incarnation: {e}");
    let life = db.meta(LIFE_KEY).map_err(failed)?;
    let life = life_of(life.as_deref())?;
    if life.is_none() && db.meta(INIT_VERSION_KEY).map_err(failed)?.is_none() {
        return Ok(None);
    }
    let restores = db.meta(RESTORES_KEY).map_err(failed)?;
    let restores = restores_of(restores.as_deref())?;
    Ok(Some(value(epoch, life, restores).into()))
}

/// Records in `db` that `on-init` succeeded for component `version`. The
/// first record of a new life draws its id, in the same statement; a
/// redeploy, or a database that names its life, draws nothing. Returns the
/// incarnation as committed.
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
        db.set_metas(&[(INIT_VERSION_KEY, version), (LIFE_KEY, &life)])
    } else {
        db.set_meta(INIT_VERSION_KEY, version)
    }
    .map_err(failed)?;
    read(epoch, db)
}

/// What a hold learned of its database's incarnation.
#[derive(Debug, Clone)]
pub(super) struct Known {
    /// The hold's generation; `None` on a node without a bucket.
    hold: Option<u64>,
    pub(super) value: Option<Arc<str>>,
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
        let value = read(&self.epoch, db)?;
        self.incarnation = Some(Known { hold, value });
        Ok(())
    }

    /// The incarnation `on-init`'s record left, once it is committed.
    pub(super) fn set_incarnation(&mut self, value: Option<Arc<str>>) {
        let hold = self.hold_generation();
        self.incarnation = Some(Known { hold, value });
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
        assert_eq!(read("e", &mut db).unwrap(), None);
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
        let before = read("e", &mut db).unwrap().unwrap();
        assert_eq!(*before, *value("e", None, 0));
        assert_eq!(record_init("e", &mut db, "v2").unwrap().unwrap(), before);
        assert_eq!(db.meta(LIFE_KEY).unwrap(), None);
    }
}
