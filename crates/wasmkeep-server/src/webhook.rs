//! One verifier for actors and fronts. The guest cannot supply the clock.
use Reason::{BadSecret, Malformed, NoSignature};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use hmac::{Hmac, KeyInit, Mac};
use sha2_11::Sha256;
use wasmkeep_wit::wasmkeep::actor::webhook::{Format, Reason, Verified};

macro_rules! impl_webhook_host {
    ($host:ty) => {
        impl wasmkeep_wit::wasmkeep::actor::webhook::Host for $host {
            async fn verify(
                &mut self,
                body: Vec<u8>,
                headers: Vec<(String, Vec<u8>)>,
                secrets: Vec<String>,
                scheme: wasmkeep_wit::wasmkeep::actor::webhook::Format,
                tolerance: Option<u32>,
            ) -> wasmtime::Result<
                Result<
                    wasmkeep_wit::wasmkeep::actor::webhook::Verified,
                    wasmkeep_wit::wasmkeep::actor::webhook::Reason,
                >,
            > {
                crate::webhook::verify_apart(body, headers, secrets, scheme, tolerance).await
            }
        }
    };
}
pub(crate) use impl_webhook_host;

type Tag = [u8; 32];
type Headers = [(String, Vec<u8>)];

fn header<'a>(headers: &'a Headers, name: &str) -> Result<Option<&'a str>, Reason> {
    if name.is_empty() {
        return Err(Malformed);
    }
    let mut values = headers
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(name));
    let Some((_, value)) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() || !value.is_ascii() {
        return Err(Malformed);
    }
    Ok(Some(str::from_utf8(value).map_err(|_| Malformed)?))
}

fn hex(text: &str) -> Result<Tag, Reason> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Malformed);
    }
    let mut tag = [0; 32];
    for (i, byte) in tag.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).map_err(|_| Malformed)?;
    }
    Ok(tag)
}

#[derive(Default)]
struct Signed<'a> {
    id: Option<&'a str>,
    time: Option<&'a str>,
    tags: Vec<Tag>,
}

fn parse<'a>(headers: &'a Headers, scheme: &Format) -> Result<Signed<'a>, Reason> {
    let mut signed = Signed::default();
    match scheme {
        Format::Hex(name) => {
            let sig = header(headers, name)?.ok_or(NoSignature)?;
            signed
                .tags
                .push(hex(sig.strip_prefix("sha256=").ok_or(Malformed)?)?);
        }
        Format::Timestamped(name) => {
            let sig = header(headers, name)?.ok_or(NoSignature)?;
            // Count other schemes toward the limit too.
            for (i, entry) in sig.split(',').enumerate() {
                if i > 16 {
                    return Err(Malformed);
                }
                let (key, value) = entry.split_once('=').ok_or(Malformed)?;
                match key {
                    "t" if signed.time.is_none() => signed.time = Some(value),
                    "t" | "" => return Err(Malformed),
                    "v1" => signed.tags.push(hex(value)?),
                    _ => {}
                }
            }
            if signed.time.is_none() {
                return Err(Malformed);
            }
        }
        Format::Standard => {
            let id = header(headers, "webhook-id")?;
            let time = header(headers, "webhook-timestamp")?;
            let sig = header(headers, "webhook-signature")?.ok_or(NoSignature)?;
            signed.id = Some(
                id.filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic()))
                    .ok_or(Malformed)?,
            );
            signed.time = Some(time.ok_or(Malformed)?);
            for (i, entry) in sig.split(' ').filter(|s| !s.is_empty()).enumerate() {
                if i >= 16 {
                    return Err(Malformed);
                }
                let (key, value) = entry.split_once(',').ok_or(Malformed)?;
                if key.is_empty() {
                    return Err(Malformed);
                }
                if key == "v1" {
                    if value.len() != 44 {
                        return Err(Malformed);
                    }
                    let tag = STANDARD.decode(value).map_err(|_| Malformed)?;
                    signed.tags.push(tag.try_into().map_err(|_| Malformed)?);
                }
            }
        }
    }
    if signed.tags.is_empty() {
        return Err(NoSignature);
    }
    Ok(signed)
}

/// What is hashed on the thread that serves other apps too: some tens of microseconds.
const HERE: usize = 64 * 1024;

/// [`verify`] by the host's clock. A large body, or many secrets, is hashed on a thread of
/// its own: up to 8 times 16 MiB, which no CPU budget of the guest counts.
pub(crate) async fn verify_apart(
    body: Vec<u8>,
    headers: Vec<(String, Vec<u8>)>,
    secrets: Vec<String>,
    scheme: Format,
    tolerance: Option<u32>,
) -> wasmtime::Result<Result<Verified, Reason>> {
    let small = body.len().saturating_mul(secrets.len()) <= HERE;
    let work = move || {
        let now = crate::alarm::now_ms() / 1000;
        verify(&body, &headers, &secrets, &scheme, tolerance, now)
    };
    if small {
        return Ok(work());
    }
    Ok(tokio::task::spawn_blocking(work).await?)
}

pub(crate) fn verify(
    body: &[u8],
    headers: &Headers,
    secrets: &[String],
    scheme: &Format,
    tolerance: Option<u32>,
    now: u64,
) -> Result<Verified, Reason> {
    if body.len() as u64 > crate::MAX_BODY_BYTES {
        return Err(Malformed);
    }
    if !(1..=8).contains(&secrets.len()) || secrets.iter().any(String::is_empty) {
        return Err(BadSecret);
    }
    let signed = parse(headers, scheme)?;
    let timestamp = signed
        .time
        .map(|text| {
            if !text.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Malformed);
            }
            text.parse::<u64>().map_err(|_| Malformed)
        })
        .transpose()?;

    let mut matched = false;
    for secret in secrets {
        let decoded;
        let key = if matches!(scheme, Format::Standard) {
            decoded = STANDARD
                .decode(secret.strip_prefix("whsec_").unwrap_or(secret))
                .map_err(|_| BadSecret)?;
            if decoded.is_empty() {
                return Err(BadSecret);
            }
            decoded.as_slice()
        } else {
            secret.as_bytes()
        };
        let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| BadSecret)?;
        // Sign the original spelling, including any leading zeroes.
        for field in [signed.id, signed.time].into_iter().flatten() {
            mac.update(field.as_bytes());
            mac.update(b".");
        }
        mac.update(body);
        // Hash the body once per key. Never stop at the first match.
        for tag in &signed.tags {
            matched |= mac.clone().verify_slice(tag).is_ok();
        }
    }
    if !matched {
        return Err(Reason::NoMatch);
    }
    if let Some(t) = timestamp
        && t.abs_diff(now) > u64::from(tolerance.unwrap_or(300))
    {
        return Err(if t < now {
            Reason::TooOld
        } else {
            Reason::TooFarInTheFuture
        });
    }
    Ok(Verified {
        id: signed.id.map(str::to_owned),
        timestamp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_missing_keys_and_bodies_past_the_event_limit() {
        let format = Format::Hex("x-sig".into());
        assert!(matches!(
            verify(b"", &[], &[], &format, None, 0),
            Err(BadSecret)
        ));
        let oversized = vec![0; usize::try_from(crate::MAX_BODY_BYTES).unwrap() + 1];
        assert!(matches!(
            verify(&oversized, &[], &["test".into()], &format, None, 0),
            Err(Malformed)
        ));
    }

    #[tokio::test]
    async fn a_large_body_is_answered_as_a_small_one() {
        for size in [10, HERE + 1] {
            let body = vec![b'x'; size];
            let mut mac = Hmac::<Sha256>::new_from_slice(b"test").unwrap();
            mac.update(&body);
            let tag: String = (mac.finalize().into_bytes().iter())
                .map(|b| format!("{b:02x}"))
                .collect();
            let ask = |secret: &str| {
                let headers = vec![("x-sig".to_owned(), format!("sha256={tag}").into_bytes())];
                let scheme = Format::Hex("X-Sig".into());
                verify_apart(body.clone(), headers, vec![secret.into()], scheme, None)
            };
            assert!(ask("test").await.unwrap().is_ok(), "{size}");
            let other = ask("other").await.unwrap();
            assert!(matches!(other, Err(Reason::NoMatch)), "{size}");
        }
    }

    #[test]
    fn shared_vectors() {
        let cases = include_str!("../../wasmkeep-sdk/src/webhook/verify-vectors.txt");
        for line in cases.lines().skip(1) {
            let fields = line.split('|').collect::<Vec<_>>();
            let [
                name,
                form,
                raw,
                pairs,
                keys,
                now,
                tolerance,
                result,
                id,
                time,
            ] = fields[..]
            else {
                panic!("bad vector")
            };
            let body = (0..raw.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            let headers = pairs
                .split_terminator(';')
                .map(|pair| {
                    let (k, v) = pair.split_once(':').unwrap();
                    (k.to_owned(), v.as_bytes().to_vec())
                })
                .collect::<Vec<_>>();
            let secrets = keys.split(';').map(str::to_owned).collect::<Vec<_>>();
            let scheme = match form {
                "hex" => Format::Hex("x-sig".into()),
                "timestamped" => Format::Timestamped("x-sig".into()),
                "standard" => Format::Standard,
                _ => panic!("bad format"),
            };
            let answer = verify(
                &body,
                &headers,
                &secrets,
                &scheme,
                tolerance.parse().ok(),
                now.parse().unwrap(),
            );
            match answer {
                Ok(v) => {
                    assert_eq!(result, "ok", "{name}");
                    assert_eq!(v.id.as_deref().unwrap_or_default(), id, "{name}");
                    assert_eq!(v.timestamp, time.parse().ok(), "{name}");
                }
                Err(reason) => assert_eq!(reason.name(), result, "{name}"),
            }
        }
    }
}
