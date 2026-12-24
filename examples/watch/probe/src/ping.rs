//! An echo request without rights: Linux gives ordinary users an ICMP socket
//! when `net.ipv4.ping_group_range` has their group (systemd sets it so for
//! everyone). Without it the check is "cannot", never "down".

use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use watch_checks::Check;

use crate::net::{Policy, refusal, resolve};
use crate::{Checked, Found, Trouble};

/// Up to this many packets, a second apart: one lost is not a machine down.
const PACKETS: u8 = 3;

fn echo(v4: bool, sequence: u8) -> Vec<u8> {
    let mut packet = vec![if v4 { 8 } else { 128 }, 0, 0, 0, 0, 0, 0, sequence];
    packet.extend(b"wasmkeep-watch");
    // The kernel sets the identifier and, on these sockets, the checksum.
    packet
}

pub async fn check(check: &Check, policy: &Policy) -> Checked {
    let host = check.host.as_deref().unwrap_or_default();
    let address = resolve(host, 0, policy).await?[0];
    let v4 = address.is_ipv4();
    let (domain, protocol) = if v4 {
        (Domain::IPV4, Protocol::ICMPV4)
    } else {
        (Domain::IPV6, Protocol::ICMPV6)
    };
    let socket = Socket::new(domain, Type::DGRAM, Some(protocol))
        .map_err(|_| Trouble::unable("this probe may not ping (net.ipv4.ping_group_range)"))?;
    let failed = |e: std::io::Error| Trouble::Down(refusal(&e));
    socket.set_nonblocking(true).map_err(failed)?;
    let socket = UdpSocket::from_std(socket.into()).map_err(failed)?;
    socket.connect(address).await.map_err(failed)?;
    let reply = if v4 { 0 } else { 129 };
    let mut buffer = [0u8; 512];
    for sequence in 1..=PACKETS {
        socket.send(&echo(v4, sequence)).await.map_err(failed)?;
        let wait = async {
            loop {
                match socket.recv(&mut buffer).await {
                    Ok(n) if n >= 8 && buffer[0] == reply => return Ok(()),
                    Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
        };
        match tokio::time::timeout(Duration::from_secs(1), wait).await {
            Ok(Ok(())) => {
                return Ok(Found {
                    detail: "answers".into(),
                    cert_until: None,
                });
            }
            Ok(Err(e)) => return Err(failed(e)),
            Err(_) => {}
        }
    }
    Err(Trouble::down("no answer to 3 echo requests"))
}
