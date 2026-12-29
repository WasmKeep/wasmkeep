//! Where a binding's connections go: the one choice a kind makes about
//! hosts, asked by the pool ([`super::pool`]).
//!
//! A binding's URL may list several hosts (`host1:5432,host2:5432`), and a
//! kind may learn others from its server (a cluster's shard primaries).
//! The pool keeps every connection of a binding, to whichever endpoint,
//! under the binding's one `pool` bound, and asks the binding's
//! [`Endpoints`]:
//!
//! - [`Endpoints::to_try`]: where a new connection for a call may go, in
//!   the order the connect tries them;
//! - [`Endpoints::accept`]: whether a connection just opened is on the
//!   right endpoint (a writable server, say), else the next is tried;
//! - [`Endpoints::fit`]: whether an idle connection serves a call, should
//!   stay idle for another, or is no longer on the right endpoint and is
//!   closed.
//!
//! A kind names endpoints and never opens a socket: every connection is
//! opened by the pool through [`super::ConnectPolicy::connect`], which
//! resolves the endpoint's name itself and checks every address it
//! connects to, whichever list or answer the endpoint came from.
//!
//! Redis and NATS keep the single-host behaviour through it: the URL's hosts in
//! order, the first that opens, and any idle connection for any call
//! ([`FirstThatConnects`]); in cluster mode each call goes to its slot's
//! primary ([`super::redis::cluster`]), in sentinel mode to the primary
//! the sentinels name ([`super::redis::sentinel`]). PostgreSQL and MySQL connect to the
//! host that takes writes, or prefer a standby for a `read-only` binding
//! ([`super::pg_hosts`]).

use std::sync::Arc;

use super::pool::{Conn, Work};
use super::redis::cluster::{Cluster, Topology};
use super::redis::sentinel::{Primary, Sentinel};
use crate::apps::{Connection, Pooler, RedisMode};
use crate::secrets::{ConnectionKind, ConnectionUrl, Endpoint};

/// What a binding's manifest line says of its sessions, beyond its caps
/// (`read-only`, `pooler`, `mode`): handed to its kind, and part of its pool's
/// identity, so a deploy that changes one builds a new pool.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Keys {
    /// `read-only`: a standby preferred, sessions read-only, `exec` and
    /// `batch` refused before anything is sent.
    pub(super) read_only: bool,
    /// `pooler = "transaction"`.
    pub(super) pooler: bool,
    /// `mode = "cluster"` (Redis): routed by slot, redirects followed.
    pub(super) cluster: bool,
    /// `mode = "sentinel"` (Redis): the name of the primary the URL's
    /// sentinels are asked for.
    pub(super) master: Option<Arc<str>>,
    /// `allow-connection` (#627): the pool dials under it, so a deploy
    /// that changes it builds a new pool (its idle connections, a known
    /// primary and a cluster's checked nodes are not carried over).
    pub(super) allow_connection: String,
}

impl Keys {
    pub(super) fn of(connection: &Connection) -> Self {
        Self {
            allow_connection: crate::apps::allow_connection_text(&connection.allow_connection),
            read_only: connection.read_only,
            pooler: connection.pooler == Some(Pooler::Transaction),
            cluster: connection.mode == Some(RedisMode::Cluster),
            master: connection
                .mode
                .as_ref()
                .and_then(RedisMode::master)
                .map(Arc::from),
        }
    }
}

/// What an idle connection is to one call ([`Endpoints::fit`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fit {
    /// It serves the call.
    Use,
    /// It serves other calls, not this one: it stays idle. When the pool
    /// is full such a connection is closed to make room only when the
    /// call's own endpoint has no connection to wait for (in use, or
    /// opening), when it sat idle a while, or when the call waited a while
    /// (#662): so a call to one endpoint is never starved by idle
    /// connections to another, and steady calls over several endpoints do
    /// not reopen connections.
    Skip,
    /// It is no longer on the right endpoint (a failover, a moved shard):
    /// closed, never reused.
    Close,
}

/// A binding's choice of endpoints, one per pool (a pool is one binding
/// and one URL), so a kind may keep what it learned (a topology, the last
/// writable host) for the pool's life.
pub(super) trait Endpoints: Send + Sync {
    /// Where a new connection for `work` may go, in the order to try them:
    /// the first that opens and that [`Self::accept`] takes is kept. The
    /// connect's timeout is shared between them. Empty: the call answers
    /// `unavailable` and nothing is opened.
    fn to_try(&self, url: &ConnectionUrl, work: &Work) -> Vec<Endpoint>;

    /// Whether `conn`, just opened and through its handshake, is on the
    /// right endpoint; `tried` is its endpoint's place in the list
    /// [`Self::to_try`] gave this connect (a kind that lists a host twice
    /// tells the rounds apart by it). Refused, it is closed and the next
    /// endpoint is tried. What it is judged by (a startup parameter, a
    /// role) is read in the kind's handshake: this runs no I/O.
    fn accept(&self, conn: &Conn, tried: usize) -> bool {
        let _ = (conn, tried);
        true
    }

    /// Whether the idle `conn` (its endpoint is [`Conn::at`]) serves
    /// `work`. Runs under the pool's lock: no I/O, only what the
    /// connection and the kind already know.
    fn fit(&self, conn: &Conn, work: &Work) -> Fit;

    /// Publish a change learned during a call, even if the session
    /// will be discarded without another checkout.
    fn observe(&self, _conn: &Conn) {}

    /// A Redis cluster binding's map (`mode = "cluster"`): its calls are
    /// routed by slot and follow redirects ([`super::redis::cluster`]),
    /// and its connections' handshakes keep the map up to date.
    fn cluster(&self) -> Option<&Arc<Topology>> {
        None
    }

    /// A Redis Sentinel binding's primary (`mode = "sentinel"`): asked of
    /// the sentinels before a call ([`super::redis::sentinel`]), and told
    /// by its connections when the server they reach is no longer it.
    fn sentinel(&self) -> Option<&Arc<Primary>> {
        None
    }
}

/// The hosts of the URL in order, the first that opens; any idle
/// connection serves any call. A URL of one host is today's connector.
pub(super) struct FirstThatConnects;

impl Endpoints for FirstThatConnects {
    fn to_try(&self, url: &ConnectionUrl, _: &Work) -> Vec<Endpoint> {
        url.hosts.clone()
    }

    fn fit(&self, _: &Conn, work: &Work) -> Fit {
        // A stale socket makes a write ambiguous. Always open a fresh one.
        if matches!(work, Work::S3(call) if call.writes()) {
            return Fit::Close;
        }
        Fit::Use
    }
}

/// A binding's [`Endpoints`], by its URL's kind and its keys: what a
/// kind's own change replaces.
pub(super) fn for_url(url: &ConnectionUrl, keys: Keys) -> Box<dyn Endpoints> {
    if url.kind == ConnectionKind::Redis
        && let Some(master) = keys.master
    {
        return Box::new(Sentinel::new(url, master));
    }
    match url.kind {
        ConnectionKind::Postgres | ConnectionKind::Mysql => {
            Box::new(super::pg_hosts::PgHosts::new(url, &keys))
        }
        ConnectionKind::Redis if keys.cluster => Box::new(Cluster::new(url)),
        // A NATS cluster's servers: the URL's in order, the first that
        // opens; the servers a server names are never followed.
        ConnectionKind::Redis | ConnectionKind::Nats | ConnectionKind::S3 => {
            Box::new(FirstThatConnects)
        }
    }
}
