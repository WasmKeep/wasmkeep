//! AWS signature version 4, for a request that this node sends and for a link that a browser
//! uses. Its tests are the examples of the S3 documentation, and `object_store`'s signer.

use std::fmt::Write as _;

use ring::hmac;
use sha2::{Digest as _, Sha256};

use super::key::{Key, encode};
use super::target::Target;

/// The longest that a link lives.
pub(super) const LONGEST_LINK: u32 = 3_600;

/// A moment as signatures write it, `20130524T000000Z`.
pub(super) struct Moment(String);

impl Moment {
    /// Seconds since 1970.
    pub(super) fn at(seconds: u64) -> Self {
        let (year, month, day) = super::answer::civil(seconds / 86_400);
        let of_day = seconds % 86_400;
        let (hour, minute, second) = (of_day / 3_600, of_day / 60 % 60, of_day % 60);
        Self(format!(
            "{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z"
        ))
    }

    pub(super) fn text(&self) -> &str {
        &self.0
    }

    fn day(&self) -> &str {
        self.0.split('T').next().unwrap_or_default()
    }

    /// What the signature is good for: one day, one region, S3.
    fn scope(&self, target: &Target) -> String {
        format!("{}/{}/s3/aws4_request", self.day(), target.region)
    }
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

pub(super) fn sha256(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// A query in canonical form: each name and value encoded, in the order of the encoded names.
/// This is what is signed, and what is sent.
pub(super) fn query(pairs: &[(&str, &str)]) -> String {
    let mut encoded: Vec<_> = pairs
        .iter()
        .map(|(name, value)| (encode(name, false), encode(value, false)))
        .collect();
    encoded.sort();
    let pairs: Vec<_> = encoded.iter().map(|(n, v)| format!("{n}={v}")).collect();
    pairs.join("&")
}

/// What is signed of a request. The names of the headers are lowercase and sorted.
pub(super) struct Request<'a> {
    pub(super) method: &'a str,
    pub(super) path: &'a str,
    pub(super) query: &'a str,
    pub(super) headers: &'a [(&'a str, String)],
    pub(super) payload: &'a str,
}

fn names(headers: &[(&str, String)]) -> String {
    let names: Vec<_> = headers.iter().map(|(name, _)| *name).collect();
    names.join(";")
}

fn signature(target: &Target, at: &Moment, request: &Request<'_>) -> String {
    let headers = request
        .headers
        .iter()
        .fold(String::new(), |mut out, (n, v)| {
            // Runs of spaces count as one.
            let value: Vec<_> = v.split(' ').filter(|part| !part.is_empty()).collect();
            let _ = writeln!(out, "{n}:{}", value.join(" "));
            out
        });
    let canonical = format!(
        "{}\n{}\n{}\n{headers}\n{}\n{}",
        request.method,
        request.path,
        request.query,
        names(request.headers),
        request.payload
    );
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        at.text(),
        at.scope(target),
        sha256(canonical.as_bytes())
    );
    let mac = |key: &[u8], text: &str| {
        let key = hmac::Key::new(hmac::HMAC_SHA256, key);
        hmac::sign(&key, text.as_bytes())
    };
    let first = zeroize::Zeroizing::new(format!("AWS4{}", target.secret.reveal()));
    let day = mac(first.as_bytes(), at.day());
    let region = mac(day.as_ref(), &target.region);
    let service = mac(region.as_ref(), "s3");
    let key = mac(service.as_ref(), "aws4_request");
    hex(mac(key.as_ref(), &to_sign).as_ref())
}

/// The `authorization` header.
pub(super) fn authorization(target: &Target, at: &Moment, request: &Request<'_>) -> String {
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        target.key_id,
        at.scope(target),
        names(request.headers),
        signature(target, at, request)
    )
}

/// The one request that a link allows. There is no other: a link never signs a part of an
/// upload, an access list or anything else that S3 has beside its objects.
#[derive(Debug)]
pub(super) enum Link<'a> {
    /// `GET`, with these two headers of the answer if the app sets them.
    Download {
        content_type: Option<&'a str>,
        content_disposition: Option<&'a str>,
    },
    /// `PUT`, of a body of this size and type. It writes over what is there.
    Upload { size: u64, content_type: &'a str },
}

/// A URL that allows `link` on `key`, under the binding's prefix, for `seconds`. The uploader
/// has to send `content-type` as it was given; the browser sends the length by itself.
///
/// Whether a provider holds an upload to the signed length is its own doing: the binding has
/// to say so before this is asked for one.
pub(super) fn presigned(
    target: &Target,
    at: &Moment,
    key: &str,
    link: &Link<'_>,
    seconds: u32,
) -> Result<String, &'static str> {
    if !(1..=LONGEST_LINK).contains(&seconds) {
        return Err("a link lives for 1 to 3,600 seconds");
    }
    signed(target, at, key, link, seconds)
}

/// [`presigned`], for as long as is asked: the documentation's example lives for a day.
#[cfg(test)]
pub(super) fn presigned_for_a_day(
    target: &Target,
    at: &Moment,
    key: &str,
    link: &Link<'_>,
) -> Result<String, &'static str> {
    signed(target, at, key, link, 86_400)
}

fn signed(
    target: &Target,
    at: &Moment,
    key: &str,
    link: &Link<'_>,
    seconds: u32,
) -> Result<String, &'static str> {
    let key = Key::under(&target.prefix, key)?;
    let plain = |text: &str| !text.is_empty() && text.bytes().all(|b| (b' '..=b'~').contains(&b));
    let authority = target.authority();
    let mut headers = vec![("host", authority.clone())];
    let mut extra = Vec::new();
    let method = match link {
        Link::Download {
            content_type,
            content_disposition,
        } => {
            for (name, value) in [
                ("response-content-type", content_type),
                ("response-content-disposition", content_disposition),
            ] {
                let Some(value) = value else { continue };
                if !plain(value) {
                    return Err("a header of the answer is printable ASCII");
                }
                extra.push((name, *value));
            }
            "GET"
        }
        Link::Upload { size, content_type } => {
            if !plain(content_type) {
                return Err("an upload needs its content type, printable ASCII");
            }
            headers.push(("content-length", size.to_string()));
            headers.push(("content-type", (*content_type).to_owned()));
            headers.sort();
            "PUT"
        }
    };
    let credential = format!("{}/{}", target.key_id, at.scope(target));
    let (names, seconds) = (names(&headers), seconds.to_string());
    let mut pairs = vec![
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
        ("X-Amz-Credential", credential.as_str()),
        ("X-Amz-Date", at.text()),
        ("X-Amz-Expires", seconds.as_str()),
        ("X-Amz-SignedHeaders", names.as_str()),
    ];
    pairs.extend(extra);
    let (path, query) = (target.object_path(&key), query(&pairs));
    let request = Request {
        method,
        path: &path,
        query: &query,
        headers: &headers,
        payload: "UNSIGNED-PAYLOAD",
    };
    let signature = signature(target, at, &request);
    let scheme = if target.plain { "http" } else { "https" };
    Ok(format!(
        "{scheme}://{authority}{path}?{query}&X-Amz-Signature={signature}"
    ))
}
