//! Where a PostgreSQL or MySQL binding's connections go when its URL lists
//! several hosts: the [`Endpoints`] of the `postgres` and `mysql` kinds.
//!
//! A MySQL session's role is read at its handshake from
//! `@@global.read_only` and `@@global.super_read_only`: a server with
//! either on is a standby here (a replica, a demoted primary), and a write
//! it refuses as read-only (errors 1290 and 1836) records it so, as
//! SQLSTATE 25006 does for PostgreSQL.
//!
//! - A binding that writes (the default) connects to the host that takes
//!   writes, as libpq's `target_session_attrs=read-write`: a session is
//!   kept only when its server is known to be neither a standby nor
//!   read-only ([`wire::Role`], read at the handshake). After a failover
//!   the old primary's connections break or are refused, and the next
//!   connection goes through the hosts again, the one last seen taking
//!   writes first.
//! - A `read-only` binding prefers a standby, as libpq's
//!   `prefer-standby`: the hosts are tried for a standby first, and a
//!   primary is taken only on a second round, once no standby answered.
//!   Its sessions are read-only whichever server they reach.
//! - With one host, any server that answers is kept, as before 0.15.
//!
//! An idle connection whose server was found read-only since (a write
//! refused with SQLSTATE 25006, or a status the server reported) is
//! closed by [`Endpoints::fit`], never reused, and so is every other idle
//! connection to that host. What the kind learns of each host orders the
//! hosts and closes idle connections; it never keeps one: every new
//! connection is judged by its own handshake, and every address is still
//! checked by the policy when it is connected to.

use std::collections::HashMap;
use std::sync::Mutex;

use super::endpoints::{Endpoints, Fit, Keys};
use super::pool::{Conn, Link, Work};
use super::wire;
use crate::secrets::{ConnectionUrl, Endpoint};

/// What a host was last seen as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    /// It took writes.
    Primary,
    /// A standby.
    Standby,
    /// Neither a standby nor taking writes (`default_transaction_read_only`
    /// on a primary).
    ReadOnly,
}

/// The `postgres` kind's choice of hosts for one pool.
pub(super) struct PgHosts {
    read_only: bool,
    /// The URL lists more than one host: each session's role is judged.
    several: bool,
    hosts: Vec<Endpoint>,
    /// What handshakes and later demotions tell us about each host.
    seen: Mutex<HashMap<Endpoint, Seen>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl PgHosts {
    pub(super) fn new(url: &ConnectionUrl, keys: &Keys) -> Self {
        Self {
            read_only: keys.read_only,
            several: url.hosts.len() > 1,
            hosts: url.hosts.clone(),
            seen: Mutex::default(),
        }
    }

    /// What a session's role says of its host.
    fn seen_as(role: wire::Role) -> Option<Seen> {
        match (role.standby, role.writable()) {
            (Some(true), _) => Some(Seen::Standby),
            (_, Some(true)) => Some(Seen::Primary),
            (Some(false), Some(false)) => Some(Seen::ReadOnly),
            _ => None,
        }
    }

    /// The order to try the hosts in: those last seen as what the binding
    /// wants first, then those not seen yet, then the rest, each group in
    /// the URL's order.
    fn ordered(&self) -> Vec<Endpoint> {
        let seen = lock(&self.seen);
        let wanted = if self.read_only {
            Seen::Standby
        } else {
            Seen::Primary
        };
        let rank = |at: &Endpoint| match seen.get(at) {
            Some(s) if *s == wanted => 0,
            None => 1,
            Some(_) => 2,
        };
        let mut hosts = self.hosts.clone();
        hosts.sort_by_key(rank);
        hosts
    }

    /// Whether a `read-only` binding takes a session on a primary, met at
    /// place `tried` of its connect's list: on the second round (the first
    /// found no standby), or when no other host of the list can be one.
    /// Judged from the connect's own place in its list, so concurrent
    /// connects never decide for each other.
    fn takes_primary(&self, at: &Endpoint, tried: usize) -> bool {
        if tried >= self.hosts.len() {
            return true;
        }
        let seen = lock(&self.seen);
        self.hosts
            .iter()
            .all(|h| h == at || matches!(seen.get(h), Some(Seen::Primary | Seen::ReadOnly)))
    }
}

fn role(conn: &Conn) -> Option<wire::Role> {
    match &conn.link {
        Link::Pg(c) => Some(c.role),
        Link::Mysql(c) => Some(c.role),
        Link::Redis(_) | Link::Nats(_) | Link::S3(_) => None,
    }
}

impl Endpoints for PgHosts {
    fn to_try(&self, _: &ConnectionUrl, _: &Work) -> Vec<Endpoint> {
        if !self.several {
            return self.hosts.clone();
        }
        let first = self.ordered();
        if !self.read_only {
            return first;
        }
        // A read-only binding: a second round for the primaries the first
        // passed over (`accept`), so a primary serves when no standby does.
        let mut both = first.clone();
        both.extend(first);
        both
    }

    fn accept(&self, conn: &Conn, tried: usize) -> bool {
        if !self.several {
            return true;
        }
        let Some(role) = role(conn) else {
            return false;
        };
        let seen = Self::seen_as(role);
        if let Some(s) = seen {
            lock(&self.seen).insert(conn.at.clone(), s);
        }
        if self.read_only {
            match seen {
                Some(Seen::Standby) => true,
                // A primary, or a server whose role is unknown (the probe
                // always tells it): only when no standby answered.
                _ => self.takes_primary(&conn.at, tried),
            }
        } else {
            seen == Some(Seen::Primary)
        }
    }

    fn observe(&self, conn: &Conn) {
        // A successful statement on an older session cannot undo a
        // demotion. Only a fresh handshake establishes a primary.
        if self.several
            && !self.read_only
            && let Some(r) = role(conn).filter(|r| r.writable() == Some(false))
            && let Some(s) = Self::seen_as(r)
        {
            lock(&self.seen).insert(conn.at.clone(), s);
        }
    }

    fn fit(&self, conn: &Conn, _: &Work) -> Fit {
        if !self.several || self.read_only {
            return Fit::Use;
        }
        // A binding that writes, over several hosts: a session whose server
        // stopped taking writes (a status it reported, a write refused
        // with 25006) is on the wrong host now, and so is every other
        // session to that host, whatever each saw so far.
        if role(conn).is_some_and(|r| r.writable() == Some(false)) {
            self.observe(conn);
            return Fit::Close;
        }
        match lock(&self.seen).get(&conn.at) {
            Some(Seen::Standby | Seen::ReadOnly) => Fit::Close,
            _ => Fit::Use,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::secrets::parse_connection_url;

    fn url(hosts: &str) -> ConnectionUrl {
        parse_connection_url(
            "main",
            &format!("postgres://u:p@{hosts}/db?sslmode=disable"),
        )
        .unwrap()
    }

    fn at(host: &str) -> Endpoint {
        url(host).hosts[0].clone()
    }

    const PRIMARY: wire::Role = wire::Role {
        standby: Some(false),
        read_only: Some(false),
    };
    const STANDBY: wire::Role = wire::Role {
        standby: Some(true),
        read_only: Some(true),
    };
    const READ_ONLY: wire::Role = wire::Role {
        standby: Some(false),
        read_only: Some(true),
    };
    const UNKNOWN: wire::Role = wire::Role {
        standby: None,
        read_only: None,
    };

    fn conn(host: &str, role: wire::Role) -> Conn {
        Conn {
            at: at(host),
            link: Link::Pg(wire::Conn::with_role(role)),
            heard: std::sync::Arc::default(),
            busy: None,
        }
    }

    fn query() -> Work {
        Work::Query(wasmkeep_wit::wasmkeep::connect::postgres::Statement {
            sql: "SELECT 1".into(),
            params: Vec::new(),
            rows: true,
        })
    }

    fn names(hosts: &[Endpoint]) -> Vec<String> {
        hosts.iter().map(|h| h.host.clone()).collect()
    }

    #[test]
    fn a_role_is_writable_only_when_known_to_be_neither_standby_nor_read_only() {
        assert_eq!(PRIMARY.writable(), Some(true));
        assert_eq!(STANDBY.writable(), Some(false));
        assert_eq!(READ_ONLY.writable(), Some(false));
        assert_eq!(UNKNOWN.writable(), None);
        // One part known is not enough to take writes; either says no.
        for (standby, read_only, writable) in [
            (Some(false), None, None),
            (None, Some(false), None),
            (Some(true), None, Some(false)),
            (None, Some(true), Some(false)),
        ] {
            let role = wire::Role { standby, read_only };
            assert_eq!(role.writable(), writable, "{role:?}");
        }
    }

    #[test]
    fn a_binding_that_writes_keeps_only_a_writable_session() {
        let u = url("a:5432,b:5432,c:5432");
        let hosts = PgHosts::new(&u, &Keys::default());
        assert_eq!(names(&hosts.to_try(&u, &query())), ["a", "b", "c"]);
        assert!(!hosts.accept(&conn("a", STANDBY), 0));
        assert!(!hosts.accept(&conn("b", READ_ONLY), 1));
        assert!(!hosts.accept(&conn("b", UNKNOWN), 1));
        assert!(hosts.accept(&conn("c", PRIMARY), 2));
        // The primary first next time, the hosts seen as not taking writes
        // last; the list is tried once.
        assert_eq!(names(&hosts.to_try(&u, &query())), ["c", "a", "b"]);
        // After a failover: `a` promoted, `c` gone read-only.
        assert!(hosts.accept(&conn("a", PRIMARY), 1));
        assert_eq!(hosts.fit(&conn("c", READ_ONLY), &query()), Fit::Close);
        assert_eq!(hosts.fit(&conn("c", STANDBY), &query()), Fit::Close);
        assert_eq!(names(&hosts.to_try(&u, &query())), ["a", "b", "c"]);
        assert_eq!(hosts.fit(&conn("a", PRIMARY), &query()), Fit::Use);
        assert_eq!(hosts.fit(&conn("a", UNKNOWN), &query()), Fit::Use);
        // Another session to `c`, opened while it was the primary and
        // unaware: closed too, by what the binding saw of `c`.
        assert_eq!(hosts.fit(&conn("c", PRIMARY), &query()), Fit::Close);
        // `c` taking writes again, judged at a handshake: kept.
        assert!(hosts.accept(&conn("c", PRIMARY), 2));
        assert_eq!(hosts.fit(&conn("c", PRIMARY), &query()), Fit::Use);
    }

    #[test]
    fn a_read_only_binding_prefers_a_standby_and_falls_back_to_a_primary() {
        let u = url("p:5432,s:5432");
        let keys = Keys {
            read_only: true,
            pooler: false,
            cluster: false,
            master: None,
            allow_connection: String::new(),
        };
        let hosts = PgHosts::new(&u, &keys);
        // Two rounds: a standby first, a primary on the second.
        assert_eq!(names(&hosts.to_try(&u, &query())), ["p", "s", "p", "s"]);
        assert!(!hosts.accept(&conn("p", PRIMARY), 0), "passed over");
        assert!(hosts.accept(&conn("s", STANDBY), 1));
        assert_eq!(names(&hosts.to_try(&u, &query())), ["s", "p", "s", "p"]);
        // The standby down: the primary is passed over on the first round,
        // taken on the second. Each connect by its own place in its list:
        // a concurrent connect's second round takes nothing for this one.
        assert!(!hosts.accept(&conn("p", PRIMARY), 1));
        assert!(hosts.accept(&conn("p", PRIMARY), 3));
        assert!(!hosts.accept(&conn("p", PRIMARY), 1));
        // A read-only binding's idle sessions are kept, on any server.
        assert_eq!(hosts.fit(&conn("p", PRIMARY), &query()), Fit::Use);
        assert_eq!(hosts.fit(&conn("s", STANDBY), &query()), Fit::Use);
        // Every host known to be a primary: no standby to wait for.
        let u = url("p:5432,q:5432");
        let hosts = PgHosts::new(&u, &keys);
        assert!(!hosts.accept(&conn("p", PRIMARY), 0), "q may be a standby");
        assert!(
            hosts.accept(&conn("q", PRIMARY), 1),
            "no host can be a standby"
        );
        assert!(
            hosts.accept(&conn("p", PRIMARY), 0),
            "both seen as primaries"
        );
    }

    #[test]
    fn one_host_keeps_any_server_that_answers() {
        for read_only in [false, true] {
            let u = url("a:5432");
            let hosts = PgHosts::new(
                &u,
                &Keys {
                    read_only,
                    pooler: false,
                    cluster: false,
                    master: None,
                    allow_connection: String::new(),
                },
            );
            assert_eq!(names(&hosts.to_try(&u, &query())), ["a"]);
            for role in [PRIMARY, STANDBY, READ_ONLY, UNKNOWN] {
                assert!(hosts.accept(&conn("a", role), 0), "{role:?}");
                assert_eq!(hosts.fit(&conn("a", role), &query()), Fit::Use);
            }
        }
    }
}
