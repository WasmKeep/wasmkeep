//! Whether credentials may read where an app's data keys are, asked before
//! anything depends on it: whoever encrypts an app needs every node of it to
//! read there. Until then a node that may not serves the app as before.

use super::*;

/// A right on the app's data keys folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Right {
    /// Read an object by its name.
    Get,
    /// List the folder. Without it S3 denies the read of an object that is not
    /// there, so that `Get` cannot be told apart.
    List,
}

impl Right {
    /// The right, and S3's name for it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Get => "GET (s3:GetObject)",
            Self::List => "LIST (s3:ListBucket)",
        }
    }
}

/// What the credentials lack to read an app's data keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rights {
    /// What was denied. Empty: they may read there.
    pub denied: Vec<Right>,
    /// The folder, from the top of the bucket, with a slash after it.
    pub folder: String,
}

impl Rights {
    /// Which right is missing where, in words; `None`: none is. `bucket` goes
    /// before the folder, `s3://BUCKET/` for one.
    #[must_use]
    pub fn missing(&self, bucket: &str) -> Option<String> {
        let at = format!("{bucket}{}", self.folder);
        Some(match self.denied.as_slice() {
            [] => return None,
            [one] => format!("the credentials lack {} on {at}", one.name()),
            _ => format!(
                "the credentials lack {} on {at}, and maybe {}: without the first, the bucket \
                 denies the read of an object that is not there too",
                Right::List.name(),
                Right::Get.name()
            ),
        })
    }
}

impl StateKeys {
    /// Asks for `current`, and for the first name in the folder. An object that
    /// is absent is an answer; so is an empty folder. Reads only.
    ///
    /// # Errors
    /// The bucket gave no answer, for another reason than a denial.
    pub async fn rights(&self) -> Result<Rights, StateKeyError> {
        let folder = StorePath::from(self.base());
        let mut denied = Vec::new();
        let mut settle = |right, error: Option<object_store::Error>| match error {
            None | Some(object_store::Error::NotFound { .. }) => Ok(()),
            Some(object_store::Error::PermissionDenied { .. }) => {
                denied.push(right);
                Ok(())
            }
            Some(e) => Err(self.failed("read")(e)),
        };
        settle(Right::Get, self.store.get(&self.path(CURRENT)).await.err())?;
        let listed = self.store.list(Some(&folder)).try_next().await;
        settle(Right::List, listed.err())?;
        Ok(Rights {
            denied,
            folder: format!("{}/", self.base()),
        })
    }
}
