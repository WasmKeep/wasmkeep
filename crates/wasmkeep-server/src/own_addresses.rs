//! Whether an address is one of this machine's: whether what the node sends
//! to it stays on the machine.
//!
//! The kernel is asked at each use, with a UDP socket that sends nothing,
//! so an address added or moved while the node runs (a floating address, a
//! new IPv6 prefix) counts at once, a range routed to the machine counts
//! whole, and the answer costs the same few microseconds whatever the size
//! of the routing tables. Listing the addresses instead would miss such a
//! range, and listing the routes takes seconds on a machine with many.
//! (A netlink socket would answer too, but the systemd unit of
//! `docs/deploy/single-node.md` refuses it, with `RestrictAddressFamilies`.)

use std::io;
use std::net::{IpAddr, UdpSocket};

use rustix::io::Errno;

/// A port to connect the sockets to; nothing is sent there.
const DISCARD: u16 = 9;

/// Whether `ip` is this machine's, in this network namespace.
///
/// # Errors
/// The kernel did not say (no file descriptor left, a policy that forbids
/// the question): the caller must not take the address for another's.
pub(crate) fn is_local(ip: IpAddr) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    if ip.is_ipv6() {
        return stays_on_loopback(ip);
    }
    can_send_from(ip)
}

/// Whether the machine can send from `ip`: it can bind a socket to it, and
/// then find a route with it as the source. The second step matters with
/// `net.ipv4.ip_nonlocal_bind`, which lets any address be bound (keepalived
/// setups use it), but not be a source. A subnet's broadcast address can be
/// bound too, but not connected to without `SO_BROADCAST`.
fn can_send_from(ip: IpAddr) -> io::Result<bool> {
    let socket = match UdpSocket::bind((ip, 0)) {
        Ok(socket) => socket,
        Err(e) => return elsewhere(e, &[Errno::ADDRNOTAVAIL, Errno::AFNOSUPPORT]),
    };
    match socket.connect((ip, DISCARD)) {
        Ok(()) => Ok(true),
        // Denied for being a broadcast address if that option lifts it;
        // else by a policy of the system's, which answers nothing.
        Err(e) if Errno::from_io_error(&e) == Some(Errno::ACCESS) => {
            socket.set_broadcast(true)?;
            socket.connect((ip, DISCARD)).map(|()| false)
        }
        Err(e) => elsewhere(e, &[Errno::NETUNREACH, Errno::HOSTUNREACH, Errno::INVAL]),
    }
}

/// Whether the route to the IPv6 address `ip` ends on this machine. Linux
/// cannot be asked as for IPv4: it does not let an address of a range
/// routed to the machine be bound, and with `net.ipv6.ip_nonlocal_bind` it
/// takes any address as a source. Three signs, any of which will do:
///
/// - The kernel picks an address of the machine's as the source of what is
///   sent to that same address. For a range routed to the machine it picks
///   another, hence the next two.
/// - All that stays on the machine goes through the loopback interface,
///   whose MTU (65,536) is one no network has: an IPv6 packet's length fits
///   16 bits. But the MTU may have been lowered, on the interface or the
///   route, and anyone who can send the machine an ICMPv6 Packet Too Big
///   lowers it for one address.
/// - A socket held to the loopback interface finds a route: one for a range
///   routed there (`local ... dev lo`), whatever its MTU. A kernel before
///   5.7 refuses to hold a socket so without privileges, and a sandbox may:
///   the first two signs are then all there is.
#[cfg(target_os = "linux")]
fn stays_on_loopback(ip: IpAddr) -> io::Result<bool> {
    // No way there: a connection would fail the same.
    const NO_ROUTE: [Errno; 5] = [
        Errno::NETUNREACH,
        Errno::HOSTUNREACH,
        Errno::ADDRNOTAVAIL,
        Errno::AFNOSUPPORT,
        Errno::INVAL,
    ];
    let any = (std::net::Ipv6Addr::UNSPECIFIED, 0);
    let route = UdpSocket::bind(any).and_then(|socket| {
        socket.connect((ip, DISCARD))?;
        Ok(socket)
    });
    let socket = match route {
        Ok(socket) => socket,
        Err(e) => return elsewhere(e, &NO_ROUTE),
    };
    if socket.local_addr()?.ip() == ip
        || rustix::net::sockopt::ipv6_mtu(&socket)? > u32::from(u16::MAX)
    {
        return Ok(true);
    }
    let socket = UdpSocket::bind(any)?;
    if socket2::SockRef::from(&socket)
        .bind_device(Some(b"lo"))
        .is_err()
    {
        return Ok(false);
    }
    match socket.connect((ip, DISCARD)) {
        Ok(()) => Ok(true),
        Err(e) => elsewhere(e, &NO_ROUTE),
    }
}

/// `Ok(false)` if `e` is one of the errors that say the address is not the
/// machine's, else `e`.
fn elsewhere(e: io::Error, not_ours: &[Errno]) -> io::Result<bool> {
    if Errno::from_io_error(&e).is_some_and(|errno| not_ours.contains(&errno)) {
        Ok(false)
    } else {
        Err(e)
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../tests/support/namespace.rs"]
mod namespace;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_machine_knows_its_loopback_address() {
        assert!(is_local(IpAddr::from([127, 0, 0, 1])).unwrap());
        assert!(!is_local(IpAddr::from([192, 0, 2, 1])).unwrap());
    }

    /// The kernel's answers on a machine with one network, `NET`, as its
    /// addresses, routes and settings change.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_kernel_tells_the_machines_addresses_from_the_others() {
        use super::namespace::{inside, ip};

        const OWN: [&str; 4] = ["5.5.5.5", "5.5.5.6", "2a01:4f8:1::5", "2a01:4f8:1::6"];
        const ROUTED_HERE: [&str; 4] = [
            "7.7.7.9",
            "7.7.8.9",
            "2a00:1450:4000::9",
            "2a00:1450:5000::9",
        ];
        const OTHERS: [&str; 4] = ["8.8.8.8", "5.5.5.7", "2606:4700::1111", "2a01:4f8:1::7"];
        fn check(when: &str, addresses: &[&str], local: bool) {
            for a in addresses {
                assert_eq!(is_local(a.parse().unwrap()).unwrap(), local, "{when}: {a}");
            }
        }

        if !inside("own_addresses::tests::the_kernel_tells_the_machines_addresses_from_the_others")
        {
            return;
        }
        check("no network", &OTHERS, false);
        ip("link add net0 type veth peer name net1");
        ip("link set net0 up");
        ip("link set net1 up");
        ip("addr add 5.5.5.5/24 dev net0");
        ip("addr add 2a01:4f8:1::5/64 dev net0 nodad");
        ip("route add default via 5.5.5.1");
        ip("-6 route add default via 2a01:4f8:1::1");
        check("one address", &[OWN[0], OWN[2]], true);
        check("one address", &[OWN[1], OWN[3]], false);
        // A second one in the same subnet, whose traffic leaves from the
        // first.
        ip("addr add 5.5.5.6/24 dev net0");
        ip("addr add 2a01:4f8:1::6/64 dev net0 nodad");
        check("an address added", &OWN, true);
        check("an address added", &OTHERS, false);

        check("before the ranges", &ROUTED_HERE, false);
        ip("route add local 7.7.7.0/24 dev lo");
        ip("route add local 7.7.8.0/24 dev net0");
        ip("-6 route add local 2a00:1450:4000::/64 dev lo");
        ip("-6 route add local 2a00:1450:5000::/64 dev net0");
        check("ranges routed here", &ROUTED_HERE, true);
        check("ranges routed here", &OTHERS, false);

        // A transparent proxy's table, for marked packets only.
        for family in ["-4", "-6"] {
            ip(&format!("{family} rule add fwmark 1 lookup 100"));
            ip(&format!(
                "{family} route add local default dev lo table 100"
            ));
        }
        check("a proxy's table", &OWN, true);
        check("a proxy's table", &OTHERS, false);

        // The ranges on loopback stay the machine's whatever their MTU.
        let on_loopback = &ROUTED_HERE[..3];
        ip("link set lo mtu 1500");
        check("loopback's MTU lowered", &OWN, true);
        check("loopback's MTU lowered", on_loopback, true);
        check("loopback's MTU lowered", &OTHERS, false);
        ip("link set lo mtu 65536");
        for mtu in ["mtu 1400", "mtu lock 1280"] {
            ip(&format!(
                "-6 route replace local 2a00:1450:4000::/64 dev lo {mtu}"
            ));
            check(mtu, on_loopback, true);
        }

        // The subnet's broadcast address: not ours, and not an error.
        check("broadcast", &["5.5.5.255"], false);

        // As large as an interface's MTU gets.
        ip("link set net1 mtu 65535");
        ip("link set net0 mtu 65535");
        check("the largest MTU", &OWN, true);
        check("the largest MTU", &OTHERS, false);

        for family in ["ipv4", "ipv6"] {
            let setting = format!("/proc/sys/net/{family}/ip_nonlocal_bind");
            std::fs::write(setting, "1").unwrap();
        }
        check("ip_nonlocal_bind", &OWN, true);
        check("ip_nonlocal_bind", &ROUTED_HERE, true);
        check("ip_nonlocal_bind", &OTHERS, false);

        // No descriptor left: no answer, rather than a wrong one.
        use rustix::process::{Resource, Rlimit, setrlimit};
        let none = Rlimit {
            current: Some(0),
            maximum: Some(0),
        };
        setrlimit(Resource::Nofile, none).unwrap();
        for a in [OWN, OTHERS].concat() {
            assert!(is_local(a.parse().unwrap()).is_err(), "{a}");
        }
    }

    /// Another host sends the machine an ICMPv6 Packet Too Big about an
    /// address of a range routed to it, and so lowers that route's MTU: the
    /// address is still the machine's.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_forged_packet_too_big_hides_no_address() {
        use super::namespace::{inside, ip};
        use std::process::Command;

        const NAME: &str = "own_addresses::tests::a_forged_packet_too_big_hides_no_address";
        const AS_THE_OTHER_HOST: &str = "WASMKEEP_TEST_SEND_PACKET_TOO_BIG";
        const TARGET: &str = "2a00:1450:4000::9";
        const NODE: &str = "2a01:4f8:1::5";

        if std::env::var_os(AS_THE_OTHER_HOST).is_some() {
            send_packet_too_big(NODE.parse().unwrap(), TARGET.parse().unwrap());
            return;
        }
        if !inside(NAME) {
            return;
        }
        // The other host is a namespace of its own at the end of a cable,
        // kept by a process that sleeps.
        let mut host = Command::new("unshare")
            .args(["--net", "sleep", "60"])
            // Or a failure would wait for it to close them.
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let netns = format!("/proc/{}/ns/net", host.id());
        let ours = std::fs::read_link("/proc/self/ns/net").unwrap();
        while std::fs::read_link(&netns).unwrap() == ours {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let on_host = |program: &std::ffi::OsStr, args: &[&str]| {
            let status = Command::new("nsenter")
                .arg(format!("--net={netns}"))
                .arg(program)
                .args(args)
                .env(AS_THE_OTHER_HOST, "1")
                .status();
            assert!(status.unwrap().success(), "{program:?} {args:?}");
        };
        ip("link add net0 type veth peer name net1");
        ip(&format!("link set net1 netns {}", host.id()));
        ip("link set net0 up");
        ip(&format!("addr add {NODE}/64 dev net0 nodad"));
        for args in [
            "link set net1 up",
            "addr add 2a01:4f8:1::1/64 dev net1 nodad",
        ] {
            on_host("ip".as_ref(), &args.split(' ').collect::<Vec<_>>());
        }
        ip("-6 route add default via 2a01:4f8:1::1");
        ip("-6 route add local 2a00:1450:4000::/64 dev lo");
        let route = || {
            let out = Command::new("ip")
                .args(["-6", "route", "get", TARGET])
                .output()
                .unwrap();
            String::from_utf8(out.stdout).unwrap()
        };
        let own = || is_local(TARGET.parse().unwrap()).unwrap();
        eprintln!("before the packet: own={} {}", own(), route());
        assert!(own());

        on_host(
            std::env::current_exe().unwrap().as_os_str(),
            &["--exact", "--nocapture", NAME],
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !route().contains("mtu 1280") {
            assert!(
                std::time::Instant::now() < deadline,
                "the packet changed nothing: {}",
                route()
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        eprintln!("after the packet: own={} {}", own(), route());
        // What a guest would reach, were the address not refused.
        let listener = std::net::TcpListener::bind("[::]:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::net::TcpStream::connect((TARGET, port)).unwrap();
        assert!(own());
        assert!(!is_local("2606:4700::1111".parse().unwrap()).unwrap());
        host.kill().unwrap();
        host.wait().unwrap();
    }

    /// A Packet Too Big to `node`, as if a ping of its own to `target` had
    /// met a link with an MTU of 1,280.
    #[cfg(target_os = "linux")]
    fn send_packet_too_big(node: std::net::Ipv6Addr, target: std::net::Ipv6Addr) {
        use rustix::net::{AddressFamily, SendFlags, SocketType, ipproto, sendto, socket};
        const ICMPV6: u8 = 58;
        // Type 2, code 0, a checksum the kernel fills in, the MTU.
        let mut packet = vec![2, 0, 0, 0];
        packet.extend(1280_u32.to_be_bytes());
        // The packet it is about: an IPv6 header, then an echo request.
        packet.extend([0x60, 0, 0, 0, 0, 8, ICMPV6, 64]);
        packet.extend(node.octets());
        packet.extend(target.octets());
        packet.extend([128, 0, 0, 0, 0, 1, 0, 1]);
        let raw = socket(AddressFamily::INET6, SocketType::RAW, Some(ipproto::ICMPV6)).unwrap();
        let to = std::net::SocketAddrV6::new(node, 0, 0, 0);
        assert_eq!(
            sendto(&raw, &packet, SendFlags::empty(), &to).unwrap(),
            packet.len()
        );
    }
}
