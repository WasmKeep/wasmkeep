//! Questions to one name server: one UDP packet, one answer.

use tokio::net::UdpSocket;
use watch_checks::{Check, Kind, RECORDS};

use crate::net::{Policy, refusal, resolve};
use crate::{Checked, Found, Trouble};

const PORT: u16 = 53;
const SOA: u16 = 6;

/// What a name server said.
#[derive(Debug, PartialEq)]
pub struct Said {
    /// Records of the type asked for.
    pub records: usize,
    /// The serial number, if they are SOA records.
    pub serial: Option<u32>,
}

/// A question for `name`, with recursion desired (a resolver needs it, an
/// authoritative server ignores it).
pub fn question(id: u16, name: &str, record: u16) -> Option<Vec<u8>> {
    let mut packet = Vec::with_capacity(64);
    packet.extend(id.to_be_bytes());
    packet.extend([1, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
    for label in name.trim_end_matches('.').split('.') {
        let length = u8::try_from(label.len())
            .ok()
            .filter(|l| (1..64).contains(l))?;
        packet.push(length);
        packet.extend(label.as_bytes());
    }
    packet.push(0);
    packet.extend(record.to_be_bytes());
    packet.extend([0, 1]);
    Some(packet)
}

fn u16_at(p: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_be_bytes(p.get(at..at + 2)?.try_into().ok()?))
}

/// The place after a name, compressed or not.
fn skip_name(p: &[u8], mut at: usize) -> Option<usize> {
    loop {
        match *p.get(at)? {
            0 => return Some(at + 1),
            l if l & 0xc0 == 0xc0 => return Some(at + 2),
            l if l < 64 => at += 1 + usize::from(l),
            _ => return None,
        }
    }
}

/// Reads an answer. `Err` is what is wrong with it, in words.
pub fn answer(packet: &[u8], record: u16) -> Result<Said, String> {
    read(packet, record).unwrap_or_else(|| Err("an answer that is not DNS".into()))
}

fn read(p: &[u8], record: u16) -> Option<Result<Said, String>> {
    let flags = u16_at(p, 2)?;
    match flags & 0xf {
        0 => {}
        2 => return Some(Err("answers SERVFAIL".into())),
        3 => return Some(Err("answers that the name does not exist".into())),
        5 => return Some(Err("refuses the question".into())),
        code => return Some(Err(format!("answers error {code}"))),
    }
    let mut at = 12;
    for _ in 0..u16_at(p, 4)? {
        at = skip_name(p, at)? + 4;
    }
    let mut said = Said {
        records: 0,
        serial: None,
    };
    for _ in 0..u16_at(p, 6)? {
        at = skip_name(p, at)?;
        let kind = u16_at(p, at)?;
        let length = usize::from(u16_at(p, at + 8)?);
        let data = at + 10;
        if kind == record {
            said.records += 1;
            if kind == SOA {
                let serial = skip_name(p, skip_name(p, data)?)?;
                let bytes = p.get(serial..serial + 4)?;
                said.serial = Some(u32::from_be_bytes(bytes.try_into().ok()?));
            }
        }
        at = data + length;
    }
    // A large answer comes cut: the server answers, which is the question.
    if said.records == 0 && flags & 0x200 != 0 {
        said.records = 1;
    }
    Some(Ok(said))
}

/// Asks one server.
pub async fn ask(
    server: &str,
    port: u16,
    name: &str,
    record: u16,
    policy: &Policy,
) -> Result<Said, Trouble> {
    let address = resolve(server, port, policy).await?[0];
    let any = if address.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let failed = |e: std::io::Error| Trouble::Down(refusal(&e));
    let socket = UdpSocket::bind(any).await.map_err(failed)?;
    // Connected: only this server's packets come in.
    socket.connect(address).await.map_err(failed)?;
    let id = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), name) as u16;
    let packet = question(id, name, record).ok_or_else(|| Trouble::unable("not a name"))?;
    socket.send(&packet).await.map_err(failed)?;
    let mut buffer = [0u8; 4096];
    loop {
        let n = socket.recv(&mut buffer).await.map_err(failed)?;
        if n >= 12 && buffer[..2] == id.to_be_bytes() {
            return answer(&buffer[..n], record).map_err(Trouble::Down);
        }
    }
}

pub async fn check(check: &Check, policy: &Policy) -> Checked {
    check_on(check, policy, PORT).await
}

/// [`check`], on another port: for tests.
pub async fn check_on(check: &Check, policy: &Policy, port: u16) -> Checked {
    let name = check.ask.as_deref().unwrap_or_default();
    let servers = check.servers.as_deref().unwrap_or_default();
    if check.kind == Kind::Dns {
        let wanted = check.record.as_deref().unwrap_or("A");
        let record = RECORDS.iter().find(|(n, _)| *n == wanted);
        let record = record.map_or(1, |(_, number)| *number);
        let said = ask(&servers[0], port, name, record, policy).await?;
        if said.records == 0 {
            return Err(Trouble::Down(format!("has no {wanted} record")));
        }
        return Ok(Found {
            detail: format!("{} {wanted}", said.records),
            cert_until: None,
        });
    }
    let mut serials = Vec::new();
    for (i, server) in servers.iter().enumerate() {
        // The place in the list, not the name: it goes into alerts.
        let which = |why: String| format!("server {} of {}: {why}", i + 1, servers.len());
        let limit = std::time::Duration::from_secs(5);
        match tokio::time::timeout(limit, ask(server, port, name, SOA, policy)).await {
            Ok(Ok(Said {
                serial: Some(s), ..
            })) => serials.push(s),
            Ok(Ok(_)) => return Err(Trouble::Down(which("does not hold the zone".into()))),
            Ok(Err(Trouble::Down(why))) => return Err(Trouble::Down(which(why))),
            Ok(Err(unable)) => return Err(unable),
            Err(_) => return Err(Trouble::Down(which("no answer in time".into()))),
        }
    }
    if serials.windows(2).any(|w| w[0] != w[1]) {
        let all: Vec<String> = serials.iter().map(u32::to_string).collect();
        return Err(Trouble::Down(format!(
            "the servers do not agree: {}",
            all.join(", ")
        )));
    }
    Ok(Found {
        detail: format!("{} servers, serial {}", serials.len(), serials[0]),
        cert_until: None,
    })
}
