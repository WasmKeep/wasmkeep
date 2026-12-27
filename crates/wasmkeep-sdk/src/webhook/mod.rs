//! Verify a webhook on the host before parsing the body. A successful
//! check does not prevent replay. Deduplicate by signed event ID.
use crate::front::bindings::wasmkeep::actor::webhook as wit;
use crate::headers::Headers;
pub use wit::{Format, Reason, Verified};

/// Pass the raw body, all header occurrences and one to eight secrets.
/// For the two timed formats, `None` allows 300 seconds either way.
/// Log only the reason. Send the caller a bare 401 on failure.
pub fn verify(
    body: &[u8],
    headers: &Headers,
    secrets: &[String],
    format: &Format,
    tolerance: Option<u32>,
) -> Result<Verified, Reason> {
    wit::verify(body, &fields(headers), secrets, format, tolerance)
}

fn fields(headers: &Headers) -> Vec<(String, Vec<u8>)> {
    headers
        .iter()
        .map(|(k, v)| (k.into(), v.as_bytes().to_vec()))
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn vector_headers_and_reasons() {
        let reasons = [
            Reason::NoSignature,
            Reason::Malformed,
            Reason::NoMatch,
            Reason::TooOld,
            Reason::TooFarInTheFuture,
            Reason::BadSecret,
        ];
        for line in include_str!("verify-vectors.txt").lines().skip(1) {
            let data: Vec<_> = line.split('|').collect();
            let headers: Headers = data[3]
                .split_terminator(';')
                .map(|p| p.split_once(':').unwrap())
                .collect();
            let pairs = fields(&headers);
            let encoded = pairs
                .iter()
                .map(|(k, v)| format!("{k}:{}", str::from_utf8(v).unwrap()))
                .collect::<Vec<_>>()
                .join(";");
            assert_eq!(encoded, data[3]);
            if data[7] != "ok" {
                assert!(reasons.iter().any(|r| r.name() == data[7]));
            }
        }
    }
}
