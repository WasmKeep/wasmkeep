//! The port that takes clients from the internet itself, over TLS, where no proxy is in
//! front ([`Edge`]). It is for clients alone: other nodes come by the cluster port.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;

use super::{Arrival, ServeLimits, Served, serve_connection, stall};
use crate::https::Certificates;

/// The port for clients that come from the internet, beside the plain one.
#[derive(Debug, Default)]
pub struct Edge {
    /// HTTPS, with the certificates it shows.
    pub https: Option<(TcpSocket, Arc<Certificates>)>,
}

/// Time a client has to complete its handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a refused address is told in the log, at most.
const TELL_EVERY: Duration = Duration::from_secs(60);

/// The connections of each client address, of which none may hold more than its share.
#[derive(Debug)]
pub(super) struct Addresses {
    /// 0: no limit.
    most: usize,
    held: Mutex<HashMap<IpAddr, usize>>,
    /// When a refusal was told last, and the refusals since.
    told: Mutex<(Option<Instant>, u64)>,
}

/// A connection's place in its address's share, held while it takes requests. A WebSocket
/// gives it back at its upgrade, as it does its place on the port: the limits on sockets
/// count it from there.
#[derive(Debug)]
struct Place {
    of: Arc<Addresses>,
    address: IpAddr,
}

/// What counts as one client: an IPv4 address, or an IPv6 network of 64 bits.
fn client(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6((u128::from(v6) >> 64 << 64).into()),
        v4 => v4,
    }
}

impl Addresses {
    pub(super) fn new(most: usize) -> Self {
        Self {
            most,
            held: Mutex::default(),
            told: Mutex::default(),
        }
    }

    fn take(self: &Arc<Self>, address: IpAddr) -> Option<Place> {
        let address = client(address);
        let mut held = self.held.lock().unwrap_or_else(|p| p.into_inner());
        let of_it = held.entry(address).or_default();
        if self.most != 0 && *of_it >= self.most {
            return None;
        }
        *of_it += 1;
        Some(Place {
            of: Arc::clone(self),
            address,
        })
    }

    /// Tells a refusal, and how many there were since the last that was told.
    fn tell(&self, address: IpAddr) {
        let mut told = self.told.lock().unwrap_or_else(|p| p.into_inner());
        if told.0.is_some_and(|at| at.elapsed() < TELL_EVERY) {
            told.1 += 1;
            return;
        }
        let unsaid = std::mem::take(&mut told.1);
        told.0 = Some(Instant::now());
        crate::traces::warn!(
            address = %client(address),
            limit = self.most,
            also_refused = unsaid,
            "a client address has as many connections as one may hold; more are closed \
             (--max-connections-per-address)"
        );
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut held = self.of.held.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(n) = held.get_mut(&self.address) {
            *n -= 1;
            if *n == 0 {
                held.remove(&self.address);
            }
        }
    }
}

/// Takes connections from `listener` and gives each, with its place among `slots`, to
/// `serve`. Never returns.
pub(super) async fn accept_on(
    listener: &TcpListener,
    slots: &Arc<Semaphore>,
    connections: &mut JoinSet<()>,
    mut serve: impl FnMut(&mut JoinSet<()>, TcpStream, SocketAddr, OwnedSemaphorePermit),
) {
    let mut accept_errors = 0u32;
    loop {
        // Reap finished connection tasks so the set does not grow.
        while connections.try_join_next().is_some() {}
        // A slot first: at the cap, new clients wait in the backlog
        // instead of each taking a file descriptor.
        let Ok(slot) = Arc::clone(slots).acquire_owned().await else {
            return std::future::pending().await;
        };
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                // Per-connection accept errors (e.g. EMFILE) must not
                // kill the server, nor spin it: back off, and log the
                // first of a run and then every hundredth.
                if accept_errors.is_multiple_of(100) {
                    crate::traces::warn!(error = %e, "accept failed");
                }
                accept_errors = accept_errors.saturating_add(1);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        accept_errors = 0;
        // Responses are streamed in several writes (headers, chunks, the
        // final chunk); Nagle would hold the last one back for an ACK.
        if let Err(e) = stream.set_nodelay(true) {
            tracing::debug!(%peer, error = %e, "set_nodelay failed");
        }
        serve(connections, stream, peer, slot);
    }
}

/// The HTTPS port, listening.
pub(super) struct Https {
    pub(super) listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    addresses: Arc<Addresses>,
}

impl Https {
    pub(super) fn new(
        listener: TcpListener,
        certificates: &Arc<Certificates>,
        addresses: Arc<Addresses>,
    ) -> Result<Self, String> {
        Ok(Self {
            listener,
            acceptor: certificates.server_config()?.into(),
            addresses,
        })
    }

    /// Takes clients. Never returns.
    pub(super) async fn serve(
        &self,
        slots: &Arc<Semaphore>,
        connections: &mut JoinSet<()>,
        app: &Served,
        limits: &ServeLimits,
        stop: &watch::Receiver<bool>,
    ) {
        accept_on(
            &self.listener,
            slots,
            connections,
            |tasks, stream, peer, slot| {
                // Before the handshake, which is what costs.
                let Some(place) = self.addresses.take(peer.ip()) else {
                    crate::metrics::https_connection("address_full");
                    self.addresses.tell(peer.ip());
                    return;
                };
                let (acceptor, app, stop) = (self.acceptor.clone(), app.clone(), stop.clone());
                let head = limits.header_read_timeout;
                let stream = stall::WriteIdle::new(stream, limits.write_idle_timeout);
                tasks.spawn(async move {
                    let (_slot, _place) = (slot, place);
                    let shaken = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream));
                    let outcome = match shaken.await {
                        Ok(Ok(tls)) => {
                            crate::metrics::https_connection("ok");
                            return serve_connection(tls, app, Arrival::Https, head, stop, peer)
                                .await;
                        }
                        Ok(Err(e)) => {
                            tracing::debug!(%peer, error = %e, "HTTPS: handshake failed");
                            "failed"
                        }
                        Err(_) => "timed_out",
                    };
                    crate::metrics::https_connection(outcome);
                });
            },
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_has_its_share_and_gets_it_back() {
        let all = Arc::new(Addresses::new(2));
        let of = |ip: &str| all.take(ip.parse().unwrap());
        let (a, _b) = (of("192.0.2.1").unwrap(), of("192.0.2.1").unwrap());
        assert!(of("192.0.2.1").is_none());
        // The same client, as a socket for both families names it.
        assert!(of("::ffff:192.0.2.1").is_none());
        let other = of("192.0.2.2").unwrap();
        drop(a);
        let _again = of("192.0.2.1").unwrap();
        assert!(of("192.0.2.1").is_none());
        // One network of 64 bits is one client.
        let _six = (of("2001:db8::1").unwrap(), of("2001:db8::ff:2").unwrap());
        assert!(of("2001:db8::3").is_none());
        let next = of("2001:db8:0:1::1").unwrap();
        drop((other, next));
        assert_eq!(
            all.held.lock().unwrap().len(),
            2,
            "nothing is kept of those that went"
        );
        let none = Arc::new(Addresses::new(0));
        let many: Vec<_> = (0..1_000)
            .map(|_| none.take("192.0.2.1".parse().unwrap()))
            .collect();
        assert!(many.iter().all(Option::is_some), "0 is no limit");
    }
}
