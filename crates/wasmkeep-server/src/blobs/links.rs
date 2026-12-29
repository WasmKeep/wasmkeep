//! Links (ADR 0030, section 4): URLs a browser downloads a file from, or
//! uploads one new file to, without the app's code.
//!
//! A download is presigned on a bucket whose start proof passed (SigV4,
//! signed by the bucket for the link endpoint), else a node link. An upload
//! is always a node link: `object_store` refuses to sign `content-length`,
//! so a presigned PUT could not bind the size the app allowed. A node link
//! is `<base>/_wasmkeep/blobs/v1/<token>` ([`super::token`]); its base comes
//! from configuration only (`blob-link-base`, else the app's first
//! hostname, else `public-advertise`), never from a request.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use object_store::signer::{SignedUrlOptions, Signer};
use ring::hmac;
use wasmkeep_wit::wasmkeep::actor::blobs::BlobError;

use super::token::{Grant, Sealed, Token};
use super::{Namespace, now_ms};

/// A download link's default life.
pub(crate) const DOWNLOAD_SECS: u32 = 300;
/// An upload link's default life.
pub(crate) const UPLOAD_SECS: u32 = 900;
/// Any link's longest life.
pub(crate) const MAX_SECS: u32 = 3_600;
/// Links one event may make.
pub(crate) const PER_EVENT: u32 = 1_000;
/// A download file name's longest, in bytes, once cleaned.
const MAX_FILENAME: usize = 255;
/// The path node links are served at, on the public port.
pub const NODE_LINK_PATH: &str = "/_wasmkeep/blobs/v1/";

/// How an app runtime makes links, given by the process: whether downloads
/// are presigned (the start proof passed), and the base of node links.
#[derive(Debug, Clone, Default)]
pub struct LinkSettings {
    /// Signs downloads for the link endpoint; `None`: node links only.
    pub presigner: Option<Presigner>,
    /// `scheme://authority` of node links (`blob-link-base`, else
    /// `https://` and the app's first hostname, else `public-advertise`).
    /// `None`: no node links.
    pub base: Option<String>,
}

/// What signs downloads for the link endpoint, once its start proof passed. The
/// proof may still run while the node starts (ADR 0030, section 4): a link asked for
/// before its result waits for it, so none is ever made on trust.
#[derive(Debug, Clone)]
pub struct Presigner(tokio::sync::watch::Receiver<Option<Option<Arc<dyn Signer>>>>);

impl Presigner {
    /// One whose proof passed.
    #[must_use]
    pub fn proven(signer: Arc<dyn Signer>) -> Self {
        crate::metrics::blob_links_mode(true);
        Self(tokio::sync::watch::channel(Some(Some(signer))).1)
    }

    /// One whose `proof` runs now, on `runtime`: `None` if it fails, and node links
    /// are used.
    pub fn proving(
        runtime: &tokio::runtime::Handle,
        proof: impl Future<Output = Option<Arc<dyn Signer>>> + Send + 'static,
    ) -> Self {
        let (tell, result) = tokio::sync::watch::channel(None);
        runtime.spawn(async move {
            let signer = proof.await;
            crate::metrics::blob_links_mode(signer.is_some());
            let _ = tell.send(Some(signer));
        });
        Self(result)
    }

    /// The signer, once the proof ended: `None` if it did not pass, or ended with no
    /// result.
    pub async fn signer(&self) -> Option<Arc<dyn Signer>> {
        let mut result = self.0.clone();
        let ended = result.wait_for(Option::is_some).await.ok()?;
        ended.clone().flatten()
    }
}

/// Checks a `blob-link-base`: `http://` or `https://`, an authority, and
/// nothing else (no user, path, query or fragment). Returns it without a
/// trailing `/`.
///
/// # Errors
/// Why it is not one.
pub fn check_base(base: &str) -> Result<String, String> {
    let bad = || {
        format!(
            "{base:?} is not a link base: give `https://HOST[:PORT]`, with no path, query or user"
        )
    };
    let rest = base
        .strip_prefix("https://")
        .or_else(|| base.strip_prefix("http://"))
        .ok_or_else(bad)?;
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    // The whole authority: a host, then at most a port of 1 to 65,535.
    let whole = !authority.contains('_')
        && crate::http::apps::split_authority(authority)
            .is_some_and(|(_, port)| port.is_none_or(|p| p.parse::<u16>().is_ok_and(|p| p != 0)));
    if !whole {
        return Err(bad());
    }
    Ok(base.strip_suffix('/').unwrap_or(base).to_owned())
}

/// Where the MAC key of node links comes from.
pub(crate) enum MacSource {
    /// Derived from the cluster secret once it is loaded.
    Cluster(Arc<crate::cluster::Cluster>),
    /// The node's own key file (a node without a bucket).
    Key(hmac::Key),
    /// No key: node links are refused.
    None(String),
}

/// An app runtime's links.
pub(crate) struct Links {
    pub(crate) tenant: String,
    pub(crate) app: String,
    pub(crate) epoch: String,
    pub(crate) settings: LinkSettings,
    mac: MacSource,
    derived: OnceLock<hmac::Key>,
    /// The keys of the links of an app whose files are encrypted ([`Sealed`]).
    sealed: Sealed,
}

impl std::fmt::Debug for Links {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Links")
            .field("app", &format!("{}/{}", self.tenant, self.app))
            .field("presigned", &self.settings.presigner.is_some())
            .field("base", &self.settings.base)
            .finish_non_exhaustive()
    }
}

impl Links {
    pub(crate) fn new(
        tenant: &str,
        app: &str,
        epoch: &str,
        settings: LinkSettings,
        mac: MacSource,
    ) -> Self {
        // With one, its proof says.
        if settings.presigner.is_none() {
            crate::metrics::blob_links_mode(false);
        }
        Self {
            tenant: tenant.to_owned(),
            app: app.to_owned(),
            epoch: epoch.to_owned(),
            settings,
            mac,
            derived: OnceLock::new(),
            sealed: Sealed::new(Vec::new()),
        }
    }

    /// The same links, those of an app whose files are encrypted signed and checked under
    /// `keys`: one for each secrets key of the node.
    pub(crate) fn with_sealed(mut self, keys: Sealed) -> Self {
        self.sealed = keys;
        self
    }

    /// The keys of the links of an app whose files are encrypted, if the node has a
    /// secrets key.
    pub(crate) fn sealed(&self) -> Result<&Sealed, String> {
        if self.sealed.is_empty() {
            return Err(
                "the app's files are encrypted, and this node has no secrets key to sign a \
                 link to one with (--secrets-key)"
                    .into(),
            );
        }
        Ok(&self.sealed)
    }

    /// The MAC key of this app runtime's node links, if it has one: from
    /// the cluster secret this node already loaded (never fetched here),
    /// or the node's key file. A rotated secret takes effect at restart.
    pub(crate) fn key(&self) -> Result<&hmac::Key, String> {
        if let Some(k) = self.derived.get() {
            return Ok(k);
        }
        match &self.mac {
            MacSource::Key(k) => Ok(k),
            MacSource::None(why) => Err(why.clone()),
            MacSource::Cluster(c) => {
                let secret = c
                    .loaded_secret()
                    .ok_or("the cluster secret is not loaded yet")?;
                let key = super::token::mac_key(secret.as_bytes(), &self.tenant, &self.app)
                    .ok_or("the node-link key cannot be derived")?;
                Ok(self.derived.get_or_init(|| key))
            }
        }
    }

    fn base(&self) -> Result<&str, BlobError> {
        self.settings.base.as_deref().ok_or_else(|| {
            BlobError::Unavailable(
                "node links need a base: set blob-link-base (or a hostname, or --advertise)".into(),
            )
        })
    }

    /// A node link for `grant` on `ns`'s `key`, alive `secs`. `encrypted`: the app's
    /// files are, so the link is signed under the node's secrets keys, never under what
    /// the bucket holds.
    pub(crate) fn node_link(
        &self,
        ns: &Namespace,
        key: &str,
        secs: u32,
        grant: Grant,
        encrypted: bool,
    ) -> Result<(String, u64), BlobError> {
        let base = self.base()?;
        let expires_at_ms = now_ms() + u64::from(secs) * 1_000;
        let token = Token {
            tenant: self.tenant.clone(),
            app: self.app.clone(),
            epoch: self.epoch.clone(),
            namespace: ns.rel().to_owned(),
            key: key.to_owned(),
            expires_at_ms,
            grant,
        };
        let spelled = if encrypted {
            let keys = self.sealed().map_err(BlobError::Unavailable)?;
            let spelled = token.seal_under(keys);
            spelled.ok_or_else(|| BlobError::Unavailable("the link cannot be signed".into()))?
        } else {
            token.seal(self.key().map_err(BlobError::Unavailable)?)
        };
        Ok((format!("{base}{NODE_LINK_PATH}{spelled}"), expires_at_ms))
    }

    /// A presigned download of `path`, overriding every header the object
    /// was stored with (section 4).
    pub(crate) async fn presigned_download(
        &self,
        signer: &Arc<dyn Signer>,
        path: &object_store::path::Path,
        secs: u32,
        disposition: &str,
        content_type: &str,
    ) -> Result<String, BlobError> {
        let options = SignedUrlOptions::new().with_query([
            ("response-content-disposition", disposition.to_owned()),
            ("response-content-type", content_type.to_owned()),
            ("response-cache-control", format!("private, max-age={secs}")),
            ("response-content-encoding", "identity".to_owned()),
        ]);
        signer
            .signed_url_opts(
                object_store::signer::Method::GET,
                path,
                Duration::from_secs(u64::from(secs)),
                &options,
            )
            .await
            .map(|u| u.to_string())
            .map_err(|e| BlobError::Unavailable(format!("signing the link: {e}")))
    }
}

/// The node's own node-link secret, without a bucket: 32 random bytes in
/// `<app dir>/.blob-link-key`, made once (mode 0600) and kept, so links
/// outlive a restart. A new key is written whole to a file of its own and
/// then linked into place, never replacing a file there: of two starts at
/// once, one key wins and both read it, checked alike.
///
/// # Errors
/// The file cannot be read or made, or is not 32 bytes.
pub(crate) fn local_key(app_dir: &std::path::Path) -> Result<Vec<u8>, String> {
    local_key_with(app_dir, |from, to| std::fs::hard_link(from, to))
}

/// [`local_key`], linking with `link`.
fn local_key_with(
    app_dir: &std::path::Path,
    link: impl Fn(&std::path::Path, &std::path::Path) -> std::io::Result<()>,
) -> Result<Vec<u8>, String> {
    use ring::rand::SecureRandom as _;
    let path = app_dir.join(".blob-link-key");
    remove_stale_temporaries(app_dir);
    if let Some(k) = read_key(&path)? {
        return Ok(k);
    }
    let mut k = vec![0u8; 32];
    ring::rand::SystemRandom::new()
        .fill(&mut k)
        .map_err(|_| "no randomness".to_owned())?;
    std::fs::create_dir_all(app_dir).map_err(|e| e.to_string())?;
    let id = super::random_id().map_err(|_| "no randomness".to_owned())?;
    let tmp = app_dir.join(format!(".blob-link-key.{id}.tmp"));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let write = |at: &std::path::Path| {
        options.open(at).and_then(|mut f| {
            use std::io::Write as _;
            f.write_all(&k).and_then(|()| f.sync_all())
        })
    };
    // A hard link, unlike a rename, never replaces a file already there.
    let linked = write(&tmp).and_then(|()| link(&tmp, &path));
    let _ = std::fs::remove_file(&tmp);
    let exists = std::io::ErrorKind::AlreadyExists;
    let linked = match linked {
        // Refused for another reason (a file system without hard links),
        // with no key there yet: written in place, where a start that
        // reads it half-written refuses it (32 bytes, checked).
        Err(e) if e.kind() != exists && !path.exists() => {
            tracing::debug!(error = %e, "no hard link for the node-link key: writing it in place");
            write(&path)
        }
        // Refused, but another start's key is there: that one is read.
        Err(e) if e.kind() != exists => Err(std::io::Error::new(exists, e)),
        other => other,
    };
    match linked {
        Ok(()) => {
            if let Ok(dir) = std::fs::File::open(app_dir) {
                let _ = dir.sync_all();
            }
            Ok(k)
        }
        // Made meanwhile by another start: read that one.
        Err(e) if e.kind() == exists => {
            read_key(&path)?.ok_or_else(|| format!("{} vanished as it was made", path.display()))
        }
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// Removes the temporary key files of starts that stopped midway: older
/// than a minute, so never one another start is writing now.
fn remove_stale_temporaries(app_dir: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(app_dir) else {
        return;
    };
    for e in entries.flatten() {
        let name = e.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !(name.starts_with(".blob-link-key.") && name.ends_with(".tmp")) {
            continue;
        }
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > std::time::Duration::from_secs(60));
        if old {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// The key file at `path`, if there is one: a regular file (opened
/// without blocking, checked on the open file), readable by its owner
/// only, of 32 bytes. It signs every node link of the app, so one its
/// group or others can read is refused, as the secrets key is.
fn read_key(path: &std::path::Path) -> Result<Option<Vec<u8>>, String> {
    let shown = path.display();
    let (file, meta) = match crate::fds::open_regular(path) {
        Ok(opened) => opened,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{shown}: {e}")),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(format!(
                "{shown} is open to its group or others (mode {:o}); it signs node links \
                 (chmod 600 FILE)",
                mode & 0o777
            ));
        }
    }
    let not_32 = || format!("{shown} is not 32 bytes");
    if meta.len() != 32 {
        return Err(not_32());
    }
    match crate::fds::read_at_most(file, 32) {
        Ok(Some(k)) if k.len() == 32 => Ok(Some(k)),
        Ok(_) => Err(not_32()),
        Err(e) => Err(format!("{shown}: {e}")),
    }
}

/// A link's life in seconds: `given`, or `default`, within 1 to 3,600.
pub(crate) fn life(given: Option<u32>, default: u32) -> Result<u32, BlobError> {
    match given.unwrap_or(default) {
        s @ 1..=MAX_SECS => Ok(s),
        s => Err(BlobError::NotAllowed(format!(
            "a link lives 1 to {MAX_SECS} seconds, not {s}"
        ))),
    }
}

/// Whether a browser may be told to show a file of `content_type` rather
/// than download it (section 8): images it cannot run, audio, video and
/// plain text; never HTML, SVG, PDF or XML.
pub(crate) fn inline_safe(content_type: &str) -> bool {
    let essence = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    matches!(
        essence.as_str(),
        "image/png" | "image/jpeg" | "image/gif" | "image/webp" | "image/avif" | "text/plain"
    ) || essence
        .split_once('/')
        .is_some_and(|(t, s)| matches!(t, "audio" | "video") && !s.is_empty())
}

/// A download's name: what the app gave, else the key's last segment,
/// without `"`, `\`, `/`, CR, LF or control characters, at most 255 bytes.
pub(crate) fn filename(given: Option<&str>, key: &str) -> String {
    let raw = given.unwrap_or_else(|| key.rsplit('/').next().unwrap_or(key));
    let mut out = String::new();
    for c in raw.chars() {
        if c.is_control() || matches!(c, '"' | '\\' | '/') {
            continue;
        }
        if out.len() + c.len_utf8() > MAX_FILENAME {
            break;
        }
        out.push(c);
    }
    if out.trim().is_empty() {
        key.rsplit('/').next().unwrap_or("file").to_owned()
    } else {
        out
    }
}

/// `Content-Disposition` for a download (RFC 6266): `inline`, or an
/// attachment with an ASCII fallback and the UTF-8 name.
pub(crate) fn disposition(inline: bool, name: &str) -> String {
    if inline {
        return "inline".into();
    }
    let ascii: String = name
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_ascii_control() {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::new();
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(&b) {
            encoded.push(char::from(b));
        } else {
            encoded.push_str(&format!("%{b:02X}"));
        }
    }
    format!("attachment; filename=\"{ascii}\"; filename*=UTF-8''{encoded}")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code
    use super::*;

    #[test]
    fn only_types_a_browser_cannot_run_are_shown_inline() {
        for t in [
            "image/png",
            "IMAGE/JPEG",
            "image/webp",
            "text/plain; charset=utf-8",
            "audio/ogg",
            "video/mp4",
        ] {
            assert!(inline_safe(t), "{t}");
        }
        for t in [
            "text/html",
            "image/svg+xml",
            "application/pdf",
            "text/xml",
            "application/xhtml+xml",
            "application/javascript",
            "text/plain2",
            "audio",
            "application/octet-stream",
        ] {
            assert!(!inline_safe(t), "{t}");
        }
    }

    #[test]
    fn download_names_are_cleaned_and_encoded() {
        assert_eq!(filename(None, "a/b/photo.jpg"), "photo.jpg");
        assert_eq!(filename(Some("a\"b\\c/d\r\ne\u{7}.txt"), "k"), "abcde.txt");
        assert_eq!(filename(Some("\"/\\"), "x/k"), "k");
        assert_eq!(filename(Some(&"é".repeat(200)), "k").len(), 254);
        assert_eq!(
            disposition(false, "Été 1.jpg"),
            "attachment; filename=\"_t_ 1.jpg\"; filename*=UTF-8''%C3%89t%C3%A9%201.jpg"
        );
        assert_eq!(disposition(true, "x"), "inline");
    }

    #[test]
    fn lives_are_bounded() {
        assert!(matches!(life(None, DOWNLOAD_SECS), Ok(300)));
        assert!(matches!(life(Some(3_600), DOWNLOAD_SECS), Ok(3_600)));
        assert!(life(Some(0), UPLOAD_SECS).is_err());
        assert!(life(Some(3_601), UPLOAD_SECS).is_err());
    }

    #[test]
    fn a_key_file_is_always_32_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let k = local_key(tmp.path()).unwrap();
        assert_eq!(k.len(), 32);
        assert_eq!(local_key(tmp.path()).unwrap(), k, "kept across starts");
        for short in [
            &b""[..],
            &[7u8; 31][..],
            &[7u8; 33][..],
            &[7u8; 1 << 20][..],
        ] {
            std::fs::write(tmp.path().join(".blob-link-key"), short).unwrap();
            assert!(local_key(tmp.path()).is_err(), "{} bytes", short.len());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_key_file_others_can_read_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let k = local_key(tmp.path()).unwrap();
        let path = tmp.path().join(".blob-link-key");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        for mode in [0o640, 0o604, 0o620, 0o644] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let e = local_key(tmp.path()).unwrap_err();
            assert!(e.contains("chmod 600"), "{e}");
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
        assert_eq!(local_key(tmp.path()).unwrap(), k);
    }

    /// A FIFO or a directory named as the key file is refused at once,
    /// never waited on and never replaced.
    #[cfg(unix)]
    #[test]
    fn a_key_file_that_is_not_a_file_is_refused_without_blocking() {
        let tmp = tempfile::tempdir().unwrap();
        crate::fds::fifo::make(&tmp.path().join(".blob-link-key"));
        let dir = tmp.path().to_owned();
        let read = crate::fds::fifo::within_seconds(move || local_key(&dir).is_err());
        assert_eq!(read, Some(true), "the read blocked, or took the FIFO");
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join(".blob-link-key")).unwrap();
        assert!(local_key(tmp.path()).is_err());
    }

    /// A key file as a start writes it: readable by its owner only.
    fn write_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
        use std::io::Write as _;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(path)?.write_all(bytes)
    }

    fn no_links(_: &std::path::Path, _: &std::path::Path) -> std::io::Result<()> {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    }

    #[test]
    fn without_hard_links_a_key_is_still_made_and_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let k = local_key_with(tmp.path(), no_links).unwrap();
        assert_eq!(k.len(), 32);
        assert_eq!(local_key_with(tmp.path(), no_links).unwrap(), k);
        let names: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, [".blob-link-key"]);
    }

    #[test]
    fn a_key_made_meanwhile_is_read_when_the_link_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let theirs = [9u8; 32];
        // Another start publishes its key, then this one's link is
        // refused (a file system without hard links).
        let k = local_key_with(tmp.path(), |_, to| {
            write_private(to, &theirs)?;
            no_links(to, to)
        })
        .unwrap();
        assert_eq!(k, theirs);
    }

    #[test]
    fn a_stale_temporary_key_file_is_removed() {
        let tmp = tempfile::tempdir().unwrap();
        let stale = tmp.path().join(".blob-link-key.0123456789abcdef.tmp");
        let fresh = tmp.path().join(".blob-link-key.fedcba9876543210.tmp");
        std::fs::write(&stale, [1u8; 32]).unwrap();
        std::fs::write(&fresh, [2u8; 32]).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(600))
            .unwrap();
        local_key(tmp.path()).unwrap();
        assert!(!stale.exists(), "left by a start that stopped midway");
        assert!(fresh.exists(), "maybe another start's, under way");
    }

    #[test]
    fn starts_at_once_agree_on_one_whole_key() {
        for _ in 0..200 {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("app");
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let (dir, barrier) = (dir.clone(), std::sync::Arc::clone(&barrier));
                    std::thread::spawn(move || {
                        barrier.wait();
                        local_key(&dir)
                    })
                })
                .collect();
            let keys: Vec<Vec<u8>> = threads
                .into_iter()
                .map(|t| t.join().unwrap().unwrap())
                .collect();
            assert!(
                keys.iter().all(|k| k.len() == 32 && *k == keys[0]),
                "every start reads the one whole key"
            );
            let names: Vec<_> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            assert_eq!(names, [".blob-link-key"], "no temporary file is left");
        }
    }

    #[test]
    fn a_base_is_a_scheme_and_an_authority() {
        assert_eq!(
            check_base("https://shop.example.com/").unwrap(),
            "https://shop.example.com"
        );
        assert_eq!(
            check_base("http://10.0.0.1:8080").unwrap(),
            "http://10.0.0.1:8080"
        );
        for good in [
            "https://[::1]:8443",
            "https://[::1]",
            "https://shop.example.com.:443",
            "http://localhost:65535",
        ] {
            assert_eq!(check_base(good).unwrap(), good);
        }
        for bad in [
            "shop.example.com",
            "ftp://x",
            "https://",
            "https://x/p",
            "https://u@x",
            "https://x?q",
            "https://x#f",
            "https://:",
            "https://:80",
            "https://x:",
            "https://x:0",
            "https://x:65536",
            "https://x:80:90",
            "https://x:http",
            "https://[",
            "https://[]",
            "https://[::1]junk",
            "https://[::1]:",
            "https://[x]",
            "https://.",
            "https://x..y",
            "https://x_y",
            "https://x y",
            "https:///",
            "https://x//",
        ] {
            assert!(check_base(bad).is_err(), "{bad}");
        }
    }
}
