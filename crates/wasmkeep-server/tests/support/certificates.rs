//! Certificates for the HTTPS port, made on the spot.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;

/// A self-signed P-256 certificate for `names`, valid from `days.0` to `days.1` days from
/// now, and its key, both PEM.
pub(crate) fn made(names: &[&str], days: (i64, i64)) -> (String, String) {
    made_for(names, (days.0 * 86_400, days.1 * 86_400))
}

/// [`made`], from and to so many seconds from now.
#[allow(dead_code)] // not every test crate's
pub(crate) fn made_for(names: &[&str], valid: (i64, i64)) -> (String, String) {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let names: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
    let mut params = rcgen::CertificateParams::new(names).unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let at = |seconds: i64| {
        let at = i64::try_from(now.as_secs()).unwrap() + seconds;
        rcgen::date_time_ymd(1970, 1, 1) + Duration::from_secs(at.try_into().unwrap())
    };
    (params.not_before, params.not_after) = (at(valid.0), at(valid.1));
    let cert = params.self_signed(&key).unwrap();
    (
        pem("CERTIFICATE", cert.der()),
        pem("PRIVATE KEY", &key.serialize_der()),
    )
}

pub(crate) fn pem(what: &str, der: &[u8]) -> String {
    let text = base64::engine::general_purpose::STANDARD.encode(der);
    let lines: Vec<&str> = text
        .as_bytes()
        .chunks(64)
        .map(|l| std::str::from_utf8(l).unwrap())
        .collect();
    format!(
        "-----BEGIN {what}-----\n{}\n-----END {what}-----\n",
        lines.join("\n")
    )
}
