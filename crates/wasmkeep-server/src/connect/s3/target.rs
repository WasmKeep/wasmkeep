//! Where a binding goes, and as whom:
//! `s3://KEY_ID:SECRET@HOST[:PORT]/BUCKET[/PREFIX]?region=REGION[&style=path|host]`, and
//! `s3+http://` for plain HTTP, which the connection policy accepts inside a range that the
//! operator opened only.
//!
//! No URL library reads it: an AWS secret holds `/` and `+` as they are. It is split by hand,
//! at the last `@`, and the key id and the secret are taken as they stand. What follows the
//! `@` is decoded, so a prefix that holds one writes `%40`.

use std::fmt;

use crate::secrets::{self, SecretsError};

/// A secret access key. Nothing prints it.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Secret(zeroize::Zeroizing<String>);

impl Secret {
    pub(super) fn new(text: &str) -> Self {
        Self(zeroize::Zeroizing::new(text.to_owned()))
    }

    /// For signing, and for looking for it in a text that is to be logged.
    pub(super) fn reveal(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// How a request names its bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Style {
    /// `https://HOST/BUCKET/KEY`: every server has it.
    Path,
    /// `https://BUCKET.HOST/KEY`.
    Host,
}

/// A bucket, or a prefix of one, and the credentials for it. Its `Debug` shows no part of it,
/// as that of the other connections' URLs.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Target {
    pub(super) plain: bool,
    /// What is connected to and named in `host`: with [`Style::Host`], the bucket's own name.
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) bucket: String,
    /// Empty, or it ends with `/`: a binding for `a/b` does not reach `a/bc`.
    pub(super) prefix: String,
    pub(super) style: Style,
    pub(super) region: String,
    pub(super) key_id: String,
    pub(super) secret: Secret,
}

impl fmt::Debug for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Target(..)")
    }
}

fn word(text: &str, longest: usize, also: &[u8]) -> bool {
    (1..=longest).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || also.contains(&b))
}

impl Target {
    /// Reads a binding's URL.
    ///
    /// # Errors
    /// Names `binding` and a reason from a fixed list, never a part of the URL.
    pub(super) fn parse(binding: &str, url: &str) -> Result<Self, SecretsError> {
        let refuse =
            |why: &str| SecretsError::BadConnection(format!("connection {binding}: the URL {why}"));
        let (plain, rest) = if let Some(rest) = url.strip_prefix("s3://") {
            (false, rest)
        } else if let Some(rest) = url.strip_prefix("s3+http://") {
            (true, rest)
        } else {
            return Err(refuse("is not an s3:// or s3+http:// URL"));
        };
        let Some((who, place)) = rest.rsplit_once('@') else {
            return Err(refuse("has no key id and secret before an `@`"));
        };
        // One in the secret, or in the prefix, would make another host of what follows it.
        if who.contains('@') {
            return Err(refuse(
                "has more than one `@`: no secret holds one, and in the prefix write %40",
            ));
        }
        let Some((key_id, secret)) = who.split_once(':') else {
            return Err(refuse("has no secret: write KEY_ID:SECRET@"));
        };
        if !word(key_id, 128, b"-_") {
            return Err(refuse("has a key id that is not letters and digits"));
        }
        if secret.is_empty() || !secret.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(refuse("has a secret that is empty or not printable"));
        }

        if place.contains('#') {
            return Err(refuse("has a fragment"));
        }
        let (place, query) = place.split_once('?').unwrap_or((place, ""));
        let Some((host, path)) = place.split_once('/') else {
            return Err(refuse("names no bucket"));
        };
        let (host, port) = secrets::host_and_port(host, &refuse)?;
        let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
        if bucket.len() < 3 || !word(bucket, 63, b".-_") || bucket.contains("..") {
            return Err(refuse("names a bucket that is no bucket's name"));
        }
        let mut prefix =
            secrets::decoded(prefix).ok_or_else(|| refuse("has a prefix that does not decode"))?;
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        if super::key::climbs(&prefix) || prefix.len() > 512 {
            return Err(refuse(
                "has a prefix with `.` or `..` in it, or a too long one",
            ));
        }

        let (mut region, mut style) = (None, None);
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let twice = match name {
                "region" => region.replace(value).is_some(),
                "style" => style
                    .replace(match value {
                        "path" => Style::Path,
                        "host" => Style::Host,
                        _ => return Err(refuse("has a style other than path or host")),
                    })
                    .is_some(),
                _ => return Err(refuse("has an unknown parameter")),
            };
            if twice {
                return Err(refuse("gives a parameter twice"));
            }
        }
        let Some(region) = region.filter(|region| word(region, 64, b"-")) else {
            return Err(refuse("names no region: add ?region=..."));
        };
        let style = style.unwrap_or(Style::Path);
        let host = match style {
            Style::Path => host.to_owned(),
            Style::Host => {
                if host.parse::<std::net::IpAddr>().is_ok() {
                    return Err(refuse("has style=host with an address for a host"));
                }
                // A wildcard certificate covers one label.
                if !word(bucket, 63, b"-") {
                    return Err(refuse(
                        "has style=host with a `.` or `_` in the bucket's name",
                    ));
                }
                format!("{bucket}.{host}")
            }
        };
        Ok(Self {
            plain,
            host,
            port: port.unwrap_or(if plain { 80 } else { 443 }),
            bucket: bucket.to_owned(),
            prefix,
            style,
            region: region.to_owned(),
            key_id: key_id.to_owned(),
            secret: Secret::new(secret),
        })
    }

    /// The `host` header, which is signed: with the port unless it is the scheme's own, as
    /// each client and server writes it.
    pub(super) fn authority(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        match (self.plain, self.port) {
            (true, 80) | (false, 443) => host,
            (_, port) => format!("{host}:{port}"),
        }
    }

    /// The path of the bucket itself.
    pub(super) fn bucket_path(&self) -> String {
        match self.style {
            Style::Path => format!("/{}", self.bucket),
            Style::Host => "/".to_owned(),
        }
    }

    /// The path of an object, encoded: what is signed, and what is sent.
    pub(super) fn object_path(&self, key: &super::key::Key) -> String {
        match self.style {
            Style::Path => format!("/{}/{}", self.bucket, key.encoded()),
            Style::Host => format!("/{}", key.encoded()),
        }
    }
}
