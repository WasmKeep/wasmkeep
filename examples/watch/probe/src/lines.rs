//! Servers that speak first: mail and SSH. One greeting, TLS where the check
//! asks for it, and a goodbye. No log-in and no message, ever.

use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use watch_checks::{Check, Kind, Tls as When};

use crate::net::{Policy, Stream, Tls, connect, refusal};
use crate::{Checked, Found, Trouble};

/// The longest answer read, all its lines together.
const MAX: usize = 16 * 1024;

fn cut(e: &std::io::Error) -> Trouble {
    Trouble::Down(refusal(e))
}

/// Reads one line, byte by byte: what follows a STARTTLS answer belongs to
/// TLS, and must not be taken.
async fn line(stream: &mut Box<dyn Stream>) -> Result<String, Trouble> {
    let mut line = Vec::new();
    loop {
        let byte = stream.read_u8().await.map_err(|e| cut(&e))?;
        if byte == b'\n' {
            return Ok(String::from_utf8_lossy(&line).trim_end().to_owned());
        }
        line.push(byte);
        if line.len() > MAX {
            return Err(Trouble::down("a line without end"));
        }
    }
}

async fn say(stream: &mut Box<dyn Stream>, words: &str) -> Result<(), Trouble> {
    stream
        .write_all(words.as_bytes())
        .await
        .map_err(|e| cut(&e))?;
    stream.flush().await.map_err(|e| cut(&e))
}

/// An SMTP answer: its lines, if it starts with `code`.
async fn smtp(stream: &mut Box<dyn Stream>, code: &str) -> Result<Vec<String>, Trouble> {
    let mut lines = Vec::new();
    loop {
        let line = line(stream).await?;
        let more = line.as_bytes().get(3) == Some(&b'-');
        if !line.starts_with(code) {
            return Err(Trouble::Down(format!(
                "answered {:?}",
                line.chars().take(3).collect::<String>()
            )));
        }
        lines.push(line);
        if !more {
            return Ok(lines);
        }
        if lines.len() > 100 {
            return Err(Trouble::down("an answer without end"));
        }
    }
}

/// One line that must start with `wanted`.
async fn expect(stream: &mut Box<dyn Stream>, wanted: &str) -> Result<(), Trouble> {
    if line(stream).await?.starts_with(wanted) {
        return Ok(());
    }
    Err(Trouble::down("did not greet as it should"))
}

pub async fn check(check: &Check, policy: &Policy, tls: &Tls) -> Checked {
    let host = check.host.as_deref().unwrap_or_default();
    let port = check.port.unwrap_or_default();
    let tcp = connect(host, port, policy).await?;
    let me = tcp.local_addr().map(|a| a.ip()).map_err(|e| cut(&e))?;
    let mut stream: Box<dyn Stream> = Box::new(tcp);
    if check.kind == Kind::Tcp {
        let _ = stream.shutdown().await;
        return Ok(Found {
            detail: "accepts connections".into(),
            cert_until: None,
        });
    }
    let when = check.tls.unwrap_or(When::None);
    let mut cert_until = None;
    if check.kind == Kind::Tls || when == When::Implicit {
        (stream, cert_until) = tls.start(host, stream).await?;
    }
    let goodbye = match check.kind {
        Kind::Tls => "",
        Kind::Ssh => {
            // A server may say other lines before its name.
            let mut tries = 0;
            while !line(&mut stream).await?.starts_with("SSH-") {
                tries += 1;
                if tries > 20 {
                    return Err(Trouble::down("did not greet as SSH"));
                }
            }
            // Without a name of ours, some servers log an attack.
            "SSH-2.0-wasmkeep_watch\r\n"
        }
        Kind::Smtp => {
            smtp(&mut stream, "220").await?;
            if when == When::Starttls {
                let me = match me {
                    std::net::IpAddr::V4(ip) => format!("[{ip}]"),
                    std::net::IpAddr::V6(ip) => format!("[IPv6:{ip}]"),
                };
                say(&mut stream, &format!("EHLO {me}\r\n")).await?;
                let offers = smtp(&mut stream, "250").await?;
                if !offers.iter().any(|l| {
                    l.get(4..)
                        .is_some_and(|w| w.eq_ignore_ascii_case("STARTTLS"))
                }) {
                    return Err(Trouble::down("does not offer STARTTLS"));
                }
                say(&mut stream, "STARTTLS\r\n").await?;
                smtp(&mut stream, "220").await?;
            }
            "QUIT\r\n"
        }
        Kind::Imap => {
            expect(&mut stream, "* OK").await?;
            if when == When::Starttls {
                say(&mut stream, "a STARTTLS\r\n").await?;
                expect(&mut stream, "a OK").await?;
            }
            "b LOGOUT\r\n"
        }
        Kind::Pop3 => {
            expect(&mut stream, "+OK").await?;
            if when == When::Starttls {
                say(&mut stream, "STLS\r\n").await?;
                expect(&mut stream, "+OK").await?;
            }
            "QUIT\r\n"
        }
        _ => return Err(Trouble::unable("not a kind this makes")),
    };
    if when == When::Starttls {
        (stream, cert_until) = tls.start(host, stream).await?;
    }
    // The server is up: how the goodbye goes changes nothing.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        let _ = stream.write_all(goodbye.as_bytes()).await;
        let _ = stream.flush().await;
        if goodbye.ends_with("QUIT\r\n") || goodbye.ends_with("LOGOUT\r\n") {
            let mut rest = Vec::new();
            let _ = (&mut stream).take(MAX as u64).read_to_end(&mut rest).await;
        }
        let _ = stream.shutdown().await;
    })
    .await;
    Ok(Found {
        detail: if check.kind == Kind::Tls {
            "TLS works".into()
        } else {
            "greets".into()
        },
        cert_until,
    })
}
