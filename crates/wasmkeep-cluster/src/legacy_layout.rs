//! What is left of the layout before 0.4.0
//! ([ADR 0022](../../../docs/adr/0022-app-owned-state-and-the-one-time-migration.md)):
//! the keys that say that a tenant's actors are still in it, and one token, an
//! app's `current` token `3` ([`ROOTED_TOKEN`]).
//!
//! `wasmkeep cluster migrate`, up to 0.8.x, moved a bucket's actor state from
//! the bare layout (`<family>/<tenant>/<tail>`, [`Family::bare`]) into each
//! app's root, and wrote a tenant's commit. The old keys may still be there
//! beside it: copies, and a tombstone over each ownership record. No reader
//! lists or decodes them. A version up to 0.19 refused to start on a tenant
//! with old keys and no commit, so an app that is finalized there has none
//! that matter: they are looked for only in an app that is not
//! ([`crate::upgrade::too_old`]).

#[cfg(feature = "object-store")]
use crate::{lease::BucketError, object_store::ObjectStoreBucket, state_root::Family};

/// A tenant's commit, `cluster/migrated/<tenant>`: from it on, the roots
/// are the truth for the tenant.
pub const COMMIT_PREFIX: &str = "cluster/migrated/";
/// The third token of an app's `current` once its state is rooted.
pub const ROOTED_TOKEN: &str = "3";
/// The families whose bare keys mean the tenant was not migrated. Moves
/// are left out: they are transient, and an old `actor move` may still
/// write one.
#[cfg(feature = "object-store")]
const BARE_FAMILIES: [Family; 4] = [
    Family::History,
    Family::Owners,
    Family::Leases,
    Family::Alarms,
];

/// Where `tenant` has actor state in the layout before 0.4.0 that was not
/// migrated, if it has any.
///
/// # Errors
/// The bucket did not answer.
#[cfg(feature = "object-store")]
pub async fn unmigrated(
    bucket: &ObjectStoreBucket,
    tenant: &str,
) -> Result<Option<String>, BucketError> {
    use crate::lease::Bucket as _;
    for family in BARE_FAMILIES {
        let base = format!("{}/{tenant}", family.bare());
        if bucket.any_key(&base).await? {
            let commit = bucket.get(&format!("{COMMIT_PREFIX}{tenant}")).await?;
            return Ok(commit.is_none().then(|| format!("{base}/")));
        }
    }
    Ok(None)
}

#[cfg(all(test, feature = "object-store"))]
mod tests {
    use super::*;
    use crate::store::Store as _;

    #[tokio::test]
    async fn old_keys_without_the_tenants_commit_are_found() {
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let b = ObjectStoreBucket::new(store.clone(), "wk");
        let other = ObjectStoreBucket::new(store, "other");
        // Keys of another prefix, or a move, do not count.
        other.put("owners/acme/c/n", b"x".to_vec()).await.unwrap();
        b.put("control/move/acme/c/6e/node-b", b"x".to_vec())
            .await
            .unwrap();
        assert_eq!(unmigrated(&b, "acme").await, Ok(None));
        for (key, found) in [
            ("actors/acme/c/n/wal/1.ltx", "actors/acme/"),
            ("owners/acme/c/n", "owners/acme/"),
            ("leases/acme/c/n", "leases/acme/"),
            ("alarms/acme/0001/c.t/6e/1-ab", "alarms/acme/"),
        ] {
            b.put(key, b"x".to_vec()).await.unwrap();
            assert_eq!(unmigrated(&b, "acme").await, Ok(Some(found.into())));
            assert_eq!(unmigrated(&b, "other").await, Ok(None));
            b.delete(key).await.unwrap();
        }
        // Migrated: what is left of it is no state.
        b.put("owners/acme/c/n", b"wasmkeep-owner moved\n".to_vec())
            .await
            .unwrap();
        b.put(&format!("{COMMIT_PREFIX}acme"), b"x".to_vec())
            .await
            .unwrap();
        assert_eq!(unmigrated(&b, "acme").await, Ok(None));
    }
}
