//! Whether a copy of a secrets key, kept elsewhere, still opens the app's data keys, and
//! when that was last tried ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 7). Whoever loses the key loses the app's state and every backup of it, so a
//! copy that nobody ever tried is as good as none.
//!
//! A try leaves an object beside `state-keys/`, `state-keys-tried/<secrets key id>`: its
//! time, the bucket's, is when. It holds nothing secret and nothing relies on it but what
//! `state status` says.

use super::*;

/// What such an object holds, for a person: nothing reads it.
const TRIED: &[u8] = b"tried\n";

/// What a copy of a secrets key opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tried {
    /// The id of the secrets key that the copy holds.
    pub id: String,
    /// The data keys that it opened.
    pub opens: Vec<u64>,
    /// Those that are not wrapped under it: another secrets key opens them.
    pub other: Vec<u64>,
}

impl StateKeys {
    /// Opens with `copy` alone every data key that is wrapped under it, the one in use
    /// among them, and leaves the date.
    ///
    /// # Errors
    /// One does not open, or the one in use is not wrapped under it: that copy would not
    /// save the app. [`StateKeyError::Missing`]: the app has no data key.
    pub async fn try_copy(&self, copy: &SecretsKey) -> Result<Tried, StateKeyError> {
        let current = self.current().await?.ok_or(StateKeyError::Missing(0))?;
        let mut tried = Tried {
            id: copy.id().to_owned(),
            opens: Vec::new(),
            other: Vec::new(),
        };
        let copy = std::slice::from_ref(copy);
        for (number, listed) in self.list().await? {
            let ours = listed.under.contains(&tried.id);
            if !ours && number != current.number {
                // One without any copy was never in use.
                if !listed.under.is_empty() {
                    tried.other.push(number);
                }
                continue;
            }
            self.read(copy, number).await?;
            tried.opens.push(number);
        }
        // The line too: it is proven by the key that it names.
        self.read_current(copy).await?;
        let at = self.tried_path(&tried.id);
        let put = self.store.put(&at, PutPayload::from_static(TRIED)).await;
        put.map_err(self.failed("write"))?;
        Ok(tried)
    }

    /// When a copy of the secrets key `id` last opened the app's data keys (Unix ms, the
    /// bucket's clock); `None`: never, as far as the bucket knows.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn last_tried(&self, id: &str) -> Result<Option<u64>, StateKeyError> {
        match self.store.head(&self.tried_path(id)).await {
            Ok(meta) => Ok(u64::try_from(meta.last_modified.timestamp_millis()).ok()),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(self.failed("read")(e)),
        }
    }

    fn tried_path(&self, id: &str) -> StorePath {
        StorePath::from(format!("{}-tried/{id}", self.base()))
    }
}
