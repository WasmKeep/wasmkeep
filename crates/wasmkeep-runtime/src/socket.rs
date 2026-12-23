//! What a TCP socket still holds of the bytes written to it. Here because
//! the kernel is asked by an `ioctl` that needs `unsafe`.

use std::os::fd::BorrowedFd;

/// The bytes written to the TCP socket `fd` that its peer has not
/// acknowledged: waiting to be sent, or sent and unanswered. `None` where
/// it cannot be read: not Linux on x86-64, 64-bit Arm or RISC-V, or an
/// error.
///
/// Only for a connected TCP socket. A socket of another kind may answer too,
/// with a number that means something else (a Unix socket: the memory its
/// unread bytes hold).
pub fn unacknowledged(fd: BorrowedFd<'_>) -> Option<u64> {
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64"
        )
    ))]
    {
        use rustix::ioctl::{Getter, Opcode, ioctl};
        /// `SIOCOUTQ` (tcp(7)), in the kernel's generic numbering, which
        /// these architectures use.
        const SIOCOUTQ: Opcode = 0x5411;
        // SAFETY: `SIOCOUTQ` takes a pointer to an `int` and writes one there,
        // the output type given. On a descriptor of another kind the call
        // writes an `int` too (as `TIOCOUTQ`, the same number), or fails.
        let queued = unsafe { ioctl(fd, Getter::<SIOCOUTQ, std::ffi::c_int>::new()) };
        queued.ok().and_then(|n| u64::try_from(n).ok())
    }
    #[cfg(not(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64"
        )
    )))]
    {
        let _ = fd;
        None
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::{Read as _, Write as _};
    use std::os::fd::AsFd as _;

    use super::unacknowledged;

    #[test]
    fn it_counts_what_the_peer_has_not_acknowledged() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        assert_eq!(unacknowledged(server.as_fd()), Some(0));
        server.set_nonblocking(true).unwrap();
        // More than the peer's side holds unread.
        let mut written = 0u64;
        while let Ok(n) = server.write(&[0u8; 65_536]) {
            written += n as u64;
        }
        let queued = unacknowledged(server.as_fd()).unwrap();
        assert!(queued > 0 && queued < written, "{queued} of {written}");
        let mut taken = vec![0u8; usize::try_from(written).unwrap()];
        client.read_exact(&mut taken).unwrap();
        let started = std::time::Instant::now();
        while unacknowledged(server.as_fd()) != Some(0) {
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
            std::thread::yield_now();
        }
        let file = std::fs::File::open("/dev/null").unwrap();
        assert_eq!(unacknowledged(file.as_fd()), None);
    }
}
