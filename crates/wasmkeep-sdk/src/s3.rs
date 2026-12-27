//! An external bucket through a named S3 connection.
//! A lost write may have succeeded. Check the object before trying again.

use crate::front::bindings::wasmkeep::connect::s3 as wit;
pub use crate::front::bindings::wasmkeep::connect::types::ConnectError;
pub use wit::{
    BucketError, ByteRange, DownloadOptions, Entry, Error, GetOptions, Info, ListOptions, Object,
    Options, Page, PutOptions, UploadOptions,
};

impl Error {
    /// The same spelling in every SDK.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Conflict => "conflict",
            Self::Bucket(_) => "bucket",
            Self::Connect(e) => match e {
                ConnectError::NotAllowed(_) => "not-allowed",
                ConnectError::Unavailable(_) => "unavailable",
                ConnectError::UnknownOutcome(_) => "unknown-outcome",
                ConnectError::Timeout => "timeout",
                ConnectError::TooLarge => "too-large",
            },
        }
    }
    pub fn is_safe_to_retry(&self) -> bool {
        matches!(self, Self::Connect(ConnectError::Unavailable(_)))
    }
    pub fn is_unknown_outcome(&self) -> bool {
        matches!(
            self,
            Self::Connect(ConnectError::UnknownOutcome(_) | ConnectError::Timeout)
        )
    }
}

#[allow(clippy::derivable_impls)] // The type is generated.
impl Default for Options {
    fn default() -> Self {
        Self { timeout_ms: None }
    }
}
#[allow(clippy::derivable_impls)] // The type is generated.
impl Default for GetOptions {
    fn default() -> Self {
        Self {
            range: None,
            timeout_ms: None,
        }
    }
}
#[allow(clippy::derivable_impls)] // The type is generated.
impl Default for ListOptions {
    fn default() -> Self {
        Self {
            after: None,
            limit: None,
            timeout_ms: None,
        }
    }
}
#[allow(clippy::derivable_impls)] // The type is generated.
impl Default for PutOptions {
    fn default() -> Self {
        Self {
            content_type: None,
            if_absent: false,
            if_match: None,
            timeout_ms: None,
        }
    }
}
impl PutOptions {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn content_type(mut self, value: impl Into<String>) -> Self {
        self.content_type = Some(value.into());
        self
    }
    pub fn if_absent(mut self) -> Self {
        self.if_absent = true;
        self
    }
    pub fn if_match(mut self, etag: impl Into<String>) -> Self {
        self.if_match = Some(etag.into());
        self
    }
}
#[allow(clippy::derivable_impls)] // The type is generated.
impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            content_type: None,
            content_disposition: None,
            seconds: None,
            timeout_ms: None,
        }
    }
}
impl UploadOptions {
    pub fn new(size: u64, content_type: impl Into<String>) -> Self {
        Self {
            size,
            content_type: content_type.into(),
            seconds: None,
            timeout_ms: None,
        }
    }
}

/// Metadata, or None for a missing key.
pub fn head(binding: &str, key: &str) -> Result<Option<Info>, Error> {
    head_with(binding, key, &Options::default())
}
pub fn head_with(binding: &str, key: &str, options: &Options) -> Result<Option<Info>, Error> {
    wit::head(binding, key, *options)
}
/// A whole object, up to 16 MiB.
pub fn get(binding: &str, key: &str) -> Result<Option<Object>, Error> {
    get_with(binding, key, &GetOptions::default())
}
/// A range starts at a byte offset. The size in info is the whole size.
pub fn get_with(binding: &str, key: &str, options: &GetOptions) -> Result<Option<Object>, Error> {
    wit::get(binding, key, *options)
}
/// Store an object. Returns its ETag when available.
pub fn put(
    binding: &str,
    key: &str,
    body: &[u8],
    options: &PutOptions,
) -> Result<Option<String>, Error> {
    wit::put(binding, key, body, options)
}
pub fn delete(binding: &str, key: &str) -> Result<(), Error> {
    delete_with(binding, key, &Options::default())
}
pub fn delete_with(binding: &str, key: &str, options: &Options) -> Result<(), Error> {
    wit::delete(binding, key, *options)
}
/// Pass the page's next key as after to continue.
pub fn list(binding: &str, prefix: &str, options: &ListOptions) -> Result<Page, Error> {
    wit::list(binding, prefix, options)
}
pub fn link_download(binding: &str, key: &str, options: &DownloadOptions) -> Result<String, Error> {
    wit::link_download(binding, key, options)
}
pub fn link_upload(binding: &str, key: &str, options: &UploadOptions) -> Result<String, Error> {
    wit::link_upload(binding, key, options)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_is_explicit() {
        let lost = Error::Connect(ConnectError::UnknownOutcome("lost".into()));
        assert_eq!(lost.kind(), "unknown-outcome");
        assert!(lost.is_unknown_outcome());
        assert!(!lost.is_safe_to_retry());
        assert!(Error::Connect(ConnectError::Unavailable("busy".into())).is_safe_to_retry());
        assert!(!Error::Conflict.is_safe_to_retry());
        assert!(PutOptions::new().if_absent().if_absent);
    }
}
