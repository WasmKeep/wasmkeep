//! File descriptors: every resident actor keeps three open (its SQLite
//! database, write-ahead log and shared-memory index), every connection one.
//! A process starts with a soft limit (often 1,024) far below its hard limit;
//! these helpers raise it and size the caps to what fits.

/// Raises the soft limit on open files to the hard limit (capped at
/// `ceiling`), and returns the soft limit now in force; `None` if it cannot
/// be read (then nothing is sized from it).
pub fn raise_open_files_limit(ceiling: u64) -> Option<u64> {
    #[cfg(unix)]
    {
        use rustix::process::{Resource, getrlimit, setrlimit};
        let limit = getrlimit(Resource::Nofile);
        let soft = limit.current?;
        let target = limit.maximum.unwrap_or(ceiling).min(ceiling);
        if target > soft {
            let raised = rustix::process::Rlimit {
                current: Some(target),
                maximum: limit.maximum,
            };
            if setrlimit(Resource::Nofile, raised).is_ok() {
                return Some(target);
            }
        }
        Some(soft)
    }
    #[cfg(not(unix))]
    {
        let _ = ceiling;
        None
    }
}

/// Descriptors kept back for everything else: the listeners, the bucket and
/// node-to-node clients, outbound HTTP, logs, the compile cache.
pub const RESERVED: u64 = 256;
/// Descriptors one resident actor holds.
pub const PER_ACTOR: u64 = 3;

/// Connector sockets one app may hold (ADR 0032, section 8): its 8
/// bindings at 32 connections each, twice for the overlap of a URL
/// rotation. A connection in `closing` keeps its socket for its cancel.
pub const CONNECTOR_SOCKETS_PER_APP: u64 = 8 * 32 * 2;

/// Splits the descriptor `limit` between connector sockets (for `apps`
/// apps that may use connectors) and the rest: `(connector sockets, limit
/// left)`. The connectors take at most a quarter of what is left after
/// [`RESERVED`]; the process's connector budget is sized to what this
/// reserves, so the two never disagree.
pub fn connector_reserve(limit: u64, apps: usize) -> (u64, u64) {
    let wanted = CONNECTOR_SOCKETS_PER_APP.saturating_mul(apps as u64);
    let reserved = wanted.min(limit.saturating_sub(RESERVED) / 4);
    (reserved, limit - reserved)
}

/// Actor capacity within the instance pool with the default front slots
/// ([`default_front_requests`], roughly ten percent), while allowing a
/// one-instance pool.
pub fn resident_pool_limit(pool: usize) -> usize {
    resident_limit(pool, default_front_requests(pool))
}

/// The front requests a node runs at once by default (`--max-front-requests`,
/// ADR 0023): the tenth of the instance pool kept from actors, rounded up.
pub fn default_front_requests(pool: usize) -> usize {
    pool.div_ceil(10)
}

/// Resident actors within an instance pool of `pool` that keeps
/// `front_requests` slots for the front: the rest, at least 1. A larger
/// front takes room from actors, never from itself.
pub fn resident_limit(pool: usize, front_requests: usize) -> usize {
    pool.saturating_sub(front_requests).max(1)
}

/// Connections the cluster port (ADR 0011) holds at most: nodes keep a few
/// each, so this is far more than a cluster needs.
pub const CLUSTER_CONNECTIONS: usize = 1_024;

/// Admission caps derived from the soft descriptor limit. This is an
/// estimate: outbound HTTP and bucket pools are not governed by these caps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Budget {
    pub public_connections: usize,
    pub cluster_connections: usize,
    pub resident_actors: usize,
    pub socket_sessions: usize,
}

/// Default socket demand keeps a minimum share alongside actor storage.
/// Explicit socket demand shares the remaining capacity with actor storage.
pub fn budget(limit: u64, requested: Budget) -> Budget {
    budget_with_socket_priority(limit, requested, false)
}

/// Estimate admission capacity. At very low limits retain one requested
/// public/cluster connection and resident actor for degraded operation; the
/// caller must warn that the reserved descriptor headroom cannot be met.
pub fn budget_with_socket_priority(
    limit: u64,
    requested: Budget,
    explicit_sockets: bool,
) -> Budget {
    let mut left = limit.saturating_sub(RESERVED);
    let cluster = (requested.cluster_connections as u64).min((left / 8).max(1));
    left = left.saturating_sub(cluster);
    let public = (requested.public_connections as u64).min((left / 4).max(1));
    left = left.saturating_sub(public);
    let actor_share = if explicit_sockets {
        left / 2
    } else {
        let socket_floor = (requested.socket_sessions as u64).min(left / 4);
        left - socket_floor * 2
    };
    let mut actors = (requested.resident_actors as u64).min((actor_share / PER_ACTOR).max(1));
    let sockets =
        (requested.socket_sessions as u64).min(left.saturating_sub(actors * PER_ACTOR) / 2);
    actors += (requested.resident_actors as u64 - actors)
        .min(left.saturating_sub(actors * PER_ACTOR + sockets * 2) / PER_ACTOR);
    Budget {
        public_connections: public as usize,
        cluster_connections: cluster as usize,
        resident_actors: actors as usize,
        socket_sessions: sockets as usize,
    }
}

/// Why the socket sessions a node admits are fewer than were requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketClamp {
    /// Every requested session fits.
    None,
    /// Only the default request (`--max-sockets-per-node` not given) was cut:
    /// startup says so at INFO, with the effective number.
    Default,
    /// An explicit request was cut: startup warns.
    Requested,
}

/// What, if anything, cut the requested socket sessions down to the
/// effective ones (ADR 0037).
pub fn socket_clamp(requested: Budget, effective: Budget, explicit: bool) -> SocketClamp {
    if effective.socket_sessions >= requested.socket_sessions {
        SocketClamp::None
    } else if explicit {
        SocketClamp::Requested
    } else {
        SocketClamp::Default
    }
}

/// Opens a small file of secrets for reading, and checks on the open file
/// (the path cannot be swapped in between) that it is a regular file: the
/// open never blocks, even on a FIFO or a device, and never makes a terminal
/// the process's own. `Ok` with the file and its metadata.
///
/// # Errors
/// The open's, or `InvalidInput` for anything but a regular file.
pub(crate) fn open_regular(
    path: &std::path::Path,
) -> std::io::Result<(std::fs::File, std::fs::Metadata)> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt as _;
        // Bits of `int` flags: the cast keeps them.
        #[allow(clippy::cast_possible_wrap)]
        options.custom_flags((OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    Ok((file, meta))
}

/// Reads at most `max` bytes from `file`: `None` if it holds more.
///
/// # Errors
/// The read's.
pub(crate) fn read_at_most(file: std::fs::File, max: u64) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read as _;
    let mut bytes = Vec::new();
    file.take(max + 1).read_to_end(&mut bytes)?;
    Ok((bytes.len() as u64 <= max).then_some(bytes))
}

/// Test help: a FIFO at `path`, and `f`'s answer if it comes within five
/// seconds (`None`: it blocked).
#[cfg(test)]
pub(crate) mod fifo {
    #[cfg(unix)]
    pub(crate) fn make(path: &std::path::Path) {
        // mkfifo(1), not rustix: rustix has no mknodat or mkfifoat on macOS.
        let made = std::process::Command::new("mkfifo")
            .args(["-m", "600"])
            .arg(path)
            .status()
            .unwrap();
        assert!(made.success(), "mkfifo: {made}");
    }

    #[cfg(unix)]
    pub(crate) fn within_seconds<T: Send + 'static>(
        f: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx.recv_timeout(std::time::Duration::from_secs(5)).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The defaults of `wasmkeep serve` with an actor and a front: 1,000
    /// instances (100 front requests), 10,000 connections, 50,000 sockets.
    fn defaults(cluster_connections: usize) -> Budget {
        Budget {
            public_connections: 10_000,
            cluster_connections,
            resident_actors: resident_limit(1_000, default_front_requests(1_000)),
            socket_sessions: 50_000,
        }
    }

    #[test]
    fn the_default_sockets_at_65536_open_files_are_an_info_not_a_warning() {
        // (cluster connections, effective sessions): 25,778 on a cluster node.
        for (cluster, sessions) in [(0, 26_290), (CLUSTER_CONNECTIONS, 25_778)] {
            let requested = defaults(cluster);
            let effective = budget_with_socket_priority(65_536, requested, false);
            assert_eq!(effective.socket_sessions, sessions);
            // Everything but the sockets is granted in full.
            assert_eq!(
                Budget {
                    socket_sessions: requested.socket_sessions,
                    ..effective
                },
                requested
            );
            assert_eq!(
                socket_clamp(requested, effective, false),
                SocketClamp::Default
            );
            // The same cut from an explicit request still warns.
            assert_eq!(
                socket_clamp(requested, effective, true),
                SocketClamp::Requested
            );
        }
    }

    #[test]
    fn nothing_is_clamped_when_the_request_fits() {
        let requested = defaults(CLUSTER_CONNECTIONS);
        let effective = budget(1 << 20, requested);
        assert_eq!(socket_clamp(requested, effective, false), SocketClamp::None);
        assert_eq!(socket_clamp(requested, effective, true), SocketClamp::None);
    }

    #[test]
    fn default_sockets_keep_a_share_at_1024() {
        for (cluster_connections, actors) in [(0, 96), (1024, 84)] {
            let b = budget(
                1024,
                Budget {
                    public_connections: 10_000,
                    cluster_connections,
                    resident_actors: 900,
                    socket_sessions: 50_000,
                },
            );
            assert_eq!(b.resident_actors, actors);
            assert_eq!(
                b.socket_sessions,
                if cluster_connections == 0 { 144 } else { 126 }
            );
        }
    }

    #[test]
    fn default_sockets_preserve_small_actor_requests() {
        let b = budget(
            1024,
            Budget {
                public_connections: 10_000,
                resident_actors: 20,
                socket_sessions: 50_000,
                ..Default::default()
            },
        );
        assert_eq!(b.resident_actors, 20);
        assert_eq!(b.socket_sessions, 258);
    }

    #[test]
    fn exhausted_budget_keeps_minimum_services_without_sockets() {
        assert_eq!(budget(0, Budget::default()), Budget::default());
        let all = Budget {
            public_connections: 10,
            cluster_connections: 10,
            resident_actors: 10,
            socket_sessions: 10,
        };
        assert_eq!(
            budget(RESERVED, all),
            Budget {
                public_connections: 1,
                cluster_connections: 1,
                resident_actors: 1,
                socket_sessions: 0
            }
        );
    }

    #[test]
    fn budget_caps_fit_even_at_integer_extremes() {
        for limit in (0..4096).chain([u64::MAX]) {
            for want in [0, 1, 10, usize::MAX] {
                let requested = Budget {
                    public_connections: want,
                    cluster_connections: want,
                    resident_actors: want,
                    socket_sessions: want,
                };
                let b = budget(limit, requested);
                let used = b.public_connections as u128
                    + b.cluster_connections as u128
                    + 3 * b.resident_actors as u128
                    + 2 * b.socket_sessions as u128;
                assert!(used <= limit.saturating_sub(RESERVED).max(5) as u128);
                assert!(
                    b.public_connections <= want
                        && b.cluster_connections <= want
                        && b.resident_actors <= want
                        && b.socket_sessions <= want
                );
            }
        }
    }

    #[test]
    fn unused_shares_are_redistributed() {
        let requested = Budget {
            public_connections: 10_000,
            cluster_connections: 1024,
            resident_actors: 900,
            socket_sessions: 50_000,
        };
        assert_eq!(budget(1 << 20, requested), requested);
        let b = budget_with_socket_priority(1024, requested, true);
        assert_eq!(b.cluster_connections, 96);
        assert_eq!(b.public_connections, 168);
        assert_eq!(b.resident_actors, 84);
        assert_eq!(b.socket_sessions, 126);
        let b = budget(
            1024,
            Budget {
                socket_sessions: 0,
                ..requested
            },
        );
        assert_eq!(b.resident_actors, 168);
        let b = budget(
            1024,
            Budget {
                resident_actors: 0,
                ..requested
            },
        );
        assert_eq!(b.socket_sessions, 252);
    }

    #[test]
    fn small_instance_pools_keep_room_for_actor_calls() {
        for (pool, expected) in [
            (1, 1),
            (2, 1),
            (8, 7),
            (9, 8),
            (10, 9),
            (11, 9),
            (1000, 900),
        ] {
            assert_eq!(resident_pool_limit(pool), expected, "pool={pool}");
        }
        assert_eq!(
            resident_pool_limit(usize::MAX),
            usize::MAX - usize::MAX.div_ceil(10)
        );
    }

    #[test]
    fn connectors_take_at_most_a_quarter_of_what_is_left() {
        assert_eq!(connector_reserve(1 << 20, 2), (1024, (1 << 20) - 1024));
        assert_eq!(connector_reserve(1024, 4), (192, 832));
        assert_eq!(connector_reserve(100, 1), (0, 100));
        assert_eq!(connector_reserve(1 << 20, 0), (0, 1 << 20));
    }
}
