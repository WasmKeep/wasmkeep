//! Whether credentials may read where an app's data keys are, asked before
//! anything depends on it: whoever encrypts an app needs every node of it to
//! read there. Until then a node that may not serves the app as before.

use super::*;
use crate::sealed::{Form, SealedError};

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

    /// How the app stands for a command that is about to write into it, whose
    /// credentials may not read its data keys folder. An app that was ever
    /// encrypted says so in its upgrade floor too, before anything else does
    /// ([`Self::mark`]); one of its history that is encrypted says it by itself.
    /// Without a floor nothing says that it never was, once it has history (a
    /// restore sets the floor before it copies any). Reads only.
    ///
    /// # Errors
    /// The bucket gave no answer, for another reason than a denial.
    pub async fn unread(&self) -> Result<Unread, StateKeyError> {
        let app = format!("{}/{}", self.tenant, self.app);
        let Some(missing) = self.rights().await?.missing("") else {
            return Ok(Unread::Unknown(format!(
                "whether {app} is encrypted in the bucket is not known: the credentials may read \
                 how it is now, and could not a moment ago. Run the command again"
            )));
        };
        let sealed = |by: &str| {
            Unread::Sealed(format!(
                "{app} is encrypted in the bucket, or a command began to encrypt it: {by} says \
                 so. {missing}"
            ))
        };
        let unknown = |why: &str| {
            Unread::Unknown(format!(
                "whether {app} is encrypted in the bucket is not known: {missing}, and {why}"
            ))
        };
        let floor = match self.marked_record().await? {
            Some(Marked::Sealed) => return Ok(sealed("its upgrade floor")),
            Some(Marked::Unclear) => {
                return Ok(unknown(
                    "its upgrade floor, which tells it too, cannot be read",
                ));
            }
            Some(Marked::Never) => true,
            None => false,
        };
        Ok(match self.sample().await? {
            Some((
                object,
                Ok(Form::Sealed { .. }) | Err(SealedError::LaterForm(_) | SealedError::CutShort(_)),
            )) => sealed(&object),
            Some(_) if !floor => {
                unknown("it has history and no upgrade floor, which would tell it too")
            }
            _ => Unread::Never(missing.clone()),
        })
    }
}

/// What a command knows of an app whose data keys folder it may not read
/// ([`StateKeys::unread`]). Each has what to say of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unread {
    /// It was never encrypted: its history is written as before. What the
    /// credentials lack.
    Never(String),
    /// It is encrypted, or was about to be.
    Sealed(String),
    /// Nobody can tell.
    Unknown(String),
}

impl Unread {
    /// What to warn of before history is written in the clear into `app`, which
    /// was never encrypted.
    ///
    /// # Errors
    /// Why none may be.
    pub fn plain(self, app: &str) -> Result<String, String> {
        match self {
            Self::Never(missing) => Ok(format!(
                "{missing}. {app} was never encrypted, by its upgrade floor, so it is restored as \
                 before. Give them before you encrypt it: a restore is refused from then on"
            )),
            Self::Sealed(why) | Self::Unknown(why) => Err(why),
        }
    }
}
