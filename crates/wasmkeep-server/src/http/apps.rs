//! Several apps behind one process's ports (ADR 0038, section 6): the
//! public port routes by an explicit hostname table, the cluster port by
//! the app a hop names (checked against its signature by that app's
//! runtime). A connection on the public port belongs to the app of its
//! first request.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use hyper::body::Incoming;
use hyper::{Request, Response, StatusCode};
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

use super::{App, HEALTH_PATH, text_response};

/// Where an app's runtime is.
#[derive(Clone)]
pub(crate) enum SlotState {
    /// Not started yet, or being started again after a verdict: its
    /// hostnames answer 503 with `Retry-After`.
    Starting,
    /// Serving.
    Running(App),
    /// Its app was deleted (ADR 0028): 503 without `Retry-After`, for good.
    Deleted,
}

/// One app of the table.
pub(crate) struct AppSlot {
    /// `tenant/app`.
    pub(crate) name: String,
    state: RwLock<SlotState>,
    /// Its starts that failed so far.
    failed_starts: AtomicU64,
}

impl AppSlot {
    pub(crate) fn set(&self, state: SlotState) {
        *self.state.write().unwrap_or_else(|p| p.into_inner()) = state;
    }

    pub(crate) fn get(&self) -> SlotState {
        self.state.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Counts a start that failed.
    pub(crate) fn start_failed(&self) {
        self.failed_starts.fetch_add(1, Ordering::Relaxed);
    }
}

/// The apps of a process, by hostname and by name.
pub(crate) struct AppTable {
    pub(crate) slots: Vec<Arc<AppSlot>>,
    by_host: HashMap<String, usize>,
    by_name: HashMap<String, usize>,
    /// The public port's connections, shared between the apps (ADR 0038,
    /// section 8): a connection beyond an app's share is refused, never
    /// waited for.
    connections: Arc<crate::shares::Shares>,
    /// Those of the edge ports, apart: strangers there fill no app's part of the plain port.
    edge_connections: Arc<crate::shares::Shares>,
    members: Mutex<Vec<Option<[crate::shares::Member; 2]>>>,
}

/// The app a public connection belongs to (its first request's), with its
/// place in that app's share of connections, held while it lasts.
#[derive(Default)]
pub(crate) struct ConnectionApp(Mutex<Option<(usize, crate::shares::SharePermit)>>);

impl ConnectionApp {
    /// `response`, closing the connection after it if no app has admitted
    /// the connection yet: until then it holds a place on the public port
    /// that is in no app's share, so an answer given before admission (the
    /// process's health, a refused authority, an unknown host) never keeps
    /// it open.
    fn close_unless_admitted(
        &self,
        mut response: Response<HyperOutgoingBody>,
    ) -> Response<HyperOutgoingBody> {
        if self.0.lock().unwrap_or_else(|p| p.into_inner()).is_none() {
            response.headers_mut().insert(
                hyper::header::CONNECTION,
                hyper::header::HeaderValue::from_static("close"),
            );
        }
        response
    }
}

impl AppTable {
    /// Takes the connection for app `i`, or checks it is already that
    /// app's: `Err` with the answer that refuses it otherwise.
    pub(crate) fn admit_connection(
        &self,
        i: usize,
        connection: &ConnectionApp,
        edge: bool,
    ) -> Result<(), Box<Response<HyperOutgoingBody>>> {
        let connections = if edge {
            &self.edge_connections
        } else {
            &self.connections
        };
        let mut first = connection.0.lock().unwrap_or_else(|p| p.into_inner());
        match first.as_ref() {
            Some((app, _)) if *app != i => Err(Box::new(text_response(
                StatusCode::MISDIRECTED_REQUEST,
                "this connection belongs to another app's host\n",
            ))),
            Some(_) => Ok(()),
            None => {
                // Refused, never waited for: a connection is held long
                // (ADR 0038, section 8).
                let Some(place) = connections.try_acquire(&self.slots[i].name, 1) else {
                    let mut r = text_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "this app has all the connections it may hold now; retry\n",
                    );
                    r.headers_mut().insert(
                        hyper::header::CONNECTION,
                        hyper::header::HeaderValue::from_static("close"),
                    );
                    return Err(Box::new(r));
                };
                *first = Some((i, place));
                Ok(())
            }
        }
    }
}

impl AppTable {
    /// `apps`: each app's `tenant/app` and normalized hostnames (checked
    /// unique by the node file).
    pub(crate) fn new(apps: &[(String, Vec<String>)], max_connections: usize) -> Self {
        let mut by_host = HashMap::new();
        let mut by_name = HashMap::new();
        let mut slots = Vec::new();
        for (i, (name, hosts)) in apps.iter().enumerate() {
            for h in hosts {
                by_host.insert(h.clone(), i);
            }
            by_name.insert(name.clone(), i);
            slots.push(Arc::new(AppSlot {
                name: name.clone(),
                state: RwLock::new(SlotState::Starting),
                failed_starts: AtomicU64::new(0),
            }));
        }
        let shares = |most: usize| Arc::new(crate::shares::Shares::new(most as u64));
        let connections = shares(max_connections);
        let edge_connections = shares(super::edge::places(max_connections.max(1)));
        let members = Mutex::new(
            apps.iter()
                .map(|(name, _)| Some([connections.join(name), edge_connections.join(name)]))
                .collect(),
        );
        Self {
            slots,
            by_host,
            by_name,
            connections,
            edge_connections,
            members,
        }
    }

    /// The app `i` is gone for good (deleted): its share of connections is
    /// given back to the others.
    pub(crate) fn release_app(&self, i: usize) {
        if let Some(m) = self
            .members
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(i)
        {
            m.take();
        }
    }

    /// Every app of the process, running or not, for the metrics page.
    pub(crate) fn runs(&self) -> Vec<crate::metrics::AppRun> {
        self.slots
            .iter()
            .map(|s| crate::metrics::AppRun {
                name: s.name.clone(),
                up: matches!(s.get(), SlotState::Running(_)),
                failed_starts: s.failed_starts.load(Ordering::Relaxed),
            })
            .collect()
    }

    /// The names of those that do not run now.
    pub(crate) fn not_running(&self) -> Vec<String> {
        let runs = self.runs().into_iter();
        runs.filter(|r| !r.up).map(|r| r.name).collect()
    }

    /// Every app running now.
    pub(crate) fn running(&self) -> Vec<App> {
        self.slots
            .iter()
            .filter_map(|s| match s.get() {
                SlotState::Running(app) => Some(app),
                _ => None,
            })
            .collect()
    }

    /// A request on the public port: the authority rules, then the app its
    /// host names. Every `x-wasmkeep-*` header is removed first: on this
    /// port every request is a client's (ADR 0038, section 5).
    pub(crate) async fn route_public(
        &self,
        mut req: Request<Incoming>,
        connection: &ConnectionApp,
        edge: bool,
        sent: &mut super::ByteCounter,
    ) -> Response<HyperOutgoingBody> {
        strip_node_headers(req.headers_mut());
        let get = matches!(*req.method(), hyper::Method::GET | hyper::Method::HEAD);
        if req.uri().path() == HEALTH_PATH && get {
            return connection.close_unless_admitted(text_response(StatusCode::OK, "ok\n"));
        }
        let host = match authority(&req) {
            Ok(host) => host,
            Err(status) => {
                return connection.close_unless_admitted(text_response(status, refusal(status)));
            }
        };
        let Some(&i) = self.by_host.get(&host) else {
            return connection.close_unless_admitted(text_response(
                StatusCode::MISDIRECTED_REQUEST,
                "unknown host\n",
            ));
        };
        if let Err(refused) = self.admit_connection(i, connection, edge) {
            return *refused;
        }
        self.serve(i, req, sent).await
    }

    /// A request on the cluster port: the app its hop names, once (its
    /// runtime checks the name against the hop's signature).
    pub(crate) async fn route_cluster(
        &self,
        req: Request<Incoming>,
    ) -> Response<HyperOutgoingBody> {
        let get = matches!(*req.method(), hyper::Method::GET | hyper::Method::HEAD);
        if req.uri().path() == HEALTH_PATH && get {
            return text_response(StatusCode::OK, "ok\n");
        }
        // Every hop between nodes carries its proof with several apps (ADR
        // 0038, section 5): a node call's signature or a forward's.
        if !carries_proof(req.headers()) {
            tracing::warn!("a request on the cluster port with no node's proof refused");
            return crate::cluster::unavailable("a hop must carry its proof\n");
        }
        let mut names = req.headers().get_all(crate::cluster::APP).iter();
        let (Some(name), None) = (names.next(), names.next()) else {
            tracing::warn!("a hop naming no app, or two, refused");
            return crate::cluster::unavailable("a hop must name its app once\n");
        };
        let Some(&i) = name.to_str().ok().and_then(|n| self.by_name.get(n)) else {
            tracing::warn!(app = ?name, "a hop for an app this process does not serve refused");
            return crate::cluster::unavailable("this process does not serve that app\n");
        };
        self.serve(i, req, &mut None).await
    }

    /// The running app a hop names, if it names one this process serves.
    pub(crate) fn app_of_hop(&self, headers: &hyper::HeaderMap) -> Option<App> {
        let mut names = headers.get_all(crate::cluster::APP).iter();
        let (Some(name), None) = (names.next(), names.next()) else {
            return None;
        };
        let i = *name.to_str().ok().and_then(|n| self.by_name.get(n))?;
        match self.slots[i].get() {
            SlotState::Running(app) => Some(app),
            SlotState::Starting | SlotState::Deleted => None,
        }
    }

    async fn serve(
        &self,
        i: usize,
        req: Request<Incoming>,
        sent: &mut super::ByteCounter,
    ) -> Response<HyperOutgoingBody> {
        match self.slots[i].get() {
            SlotState::Running(app) => app.route(req, sent).await,
            SlotState::Starting => crate::cluster::unavailable("this app is starting; retry\n"),
            SlotState::Deleted => {
                text_response(StatusCode::SERVICE_UNAVAILABLE, "this app was deleted\n")
            }
        }
    }
}

/// Whether a request carries a node's proof: a node call's signature, or a
/// forward's signed client identity.
pub(crate) fn carries_proof(headers: &hyper::HeaderMap) -> bool {
    headers.contains_key(crate::cluster::INTERNAL) || headers.contains_key(crate::cluster::ADMITTED)
}

fn refusal(status: StatusCode) -> &'static str {
    if status == StatusCode::MISDIRECTED_REQUEST {
        "a request needs a Host\n"
    } else {
        "a request needs exactly one Host, matching its target\n"
    }
}

/// Removes every `x-wasmkeep-*` request header, and those that many a library takes for one:
/// with `_` for `-`.
pub(crate) fn strip_node_headers(headers: &mut hyper::HeaderMap) {
    let names: Vec<hyper::header::HeaderName> = headers
        .keys()
        .filter(|n| n.as_str().replace('_', "-").starts_with("x-wasmkeep-"))
        .cloned()
        .collect();
    for n in names {
        headers.remove(n);
    }
}

/// The request's authority, normalized (ADR 0038, section 6): exactly one
/// `Host` on HTTP/1.1 (400 otherwise), 421 on HTTP/1.0 without one; a
/// target in absolute form must name the same authority (400). `Forwarded`
/// and `X-Forwarded-Host` are ignored.
pub(crate) fn authority<B>(req: &Request<B>) -> Result<String, StatusCode> {
    let mut hosts = req.headers().get_all(hyper::header::HOST).iter();
    let host = match (hosts.next(), hosts.next()) {
        (Some(h), None) => h.to_str().map_err(|_| StatusCode::BAD_REQUEST)?,
        (None, _) if req.version() == hyper::Version::HTTP_10 => {
            return Err(StatusCode::MISDIRECTED_REQUEST);
        }
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let host = normalize(host).ok_or(StatusCode::BAD_REQUEST)?;
    if let Some(target) = req.uri().authority() {
        let target = normalize(target.as_str()).ok_or(StatusCode::BAD_REQUEST)?;
        if target != host {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    Ok(host)
}

/// An authority split strictly into its host and its port, or `None`.
/// The host is an IPv6 literal in brackets (kept with them) or a name:
/// dot-separated labels of letters, digits, `-`, `_` and `~` (URI
/// unreserved characters), maybe with a
/// trailing dot. The port follows the host's end after one `:` and is
/// digits only, maybe none (HTTP's `port = *DIGIT`). Anything else is
/// refused rather than read past: user information, a second `:`,
/// characters after an IPv6 literal's bracket, an empty host or label.
pub(crate) fn split_authority(authority: &str) -> Option<(&str, Option<&str>)> {
    let (host, port) = if authority.starts_with('[') {
        let end = authority.find(']')? + 1;
        let (host, rest) = authority.split_at(end);
        host[1..end - 1].parse::<std::net::Ipv6Addr>().ok()?;
        match rest {
            "" => (host, None),
            rest => (host, Some(rest.strip_prefix(':')?)),
        }
    } else {
        let (host, port) = match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        };
        let labels = host.strip_suffix('.').unwrap_or(host);
        let named = !labels.is_empty()
            && labels.split('.').all(|label| {
                !label.is_empty()
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'~'))
            });
        if !named {
            return None;
        }
        (host, port)
    };
    port.is_none_or(|p| p.bytes().all(|b| b.is_ascii_digit()))
        .then_some((host, port))
}

/// `host[:port]` lowercase, without its port and a trailing dot; `None`
/// unless [`split_authority`] takes it.
pub(crate) fn normalize(authority: &str) -> Option<String> {
    let (host, _) = split_authority(authority)?;
    Some(host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(version: hyper::Version, target: &str, hosts: &[&str]) -> Request<()> {
        let mut b = Request::builder().version(version).uri(target);
        for h in hosts {
            b = b.header(hyper::header::HOST, *h);
        }
        b.body(()).unwrap()
    }

    #[test]
    fn the_authority_is_taken_once_and_strictly() {
        const HTTP_10: hyper::Version = hyper::Version::HTTP_10;
        const HTTP_11: hyper::Version = hyper::Version::HTTP_11;
        assert_eq!(
            authority(&req(HTTP_11, "/", &["Shop.Test.:8080"])),
            Ok("shop.test".into())
        );
        assert_eq!(
            authority(&req(HTTP_11, "/", &[])),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            authority(&req(HTTP_11, "/", &["a.test", "b.test"])),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            authority(&req(HTTP_10, "/", &[])),
            Err(StatusCode::MISDIRECTED_REQUEST)
        );
        assert_eq!(
            authority(&req(HTTP_11, "http://b.test/x", &["a.test"])),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            authority(&req(HTTP_11, "http://A.test:80/x", &["a.test"])),
            Ok("a.test".into())
        );
        assert_eq!(
            authority(&req(HTTP_11, "/", &["[::1]:8080"])),
            Ok("[::1]".into())
        );
        assert_eq!(
            authority(&req(HTTP_11, "/", &["u@a.test"])),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            authority(&req(HTTP_11, "/", &["[::1]junk"])),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            authority(&req(HTTP_11, "http://[::1]:80/", &["[::1]junk"])),
            Err(StatusCode::BAD_REQUEST)
        );
        let mut forwarded = req(HTTP_11, "/", &["a.test"]);
        forwarded
            .headers_mut()
            .insert("x-forwarded-host", "b.test".parse().unwrap());
        assert_eq!(authority(&forwarded), Ok("a.test".into()));
    }

    #[test]
    fn an_authority_is_read_whole_or_refused() {
        for (given, host) in [
            ("shop.test", "shop.test"),
            ("Shop.Test.:8080", "shop.test"),
            ("shop.test:", "shop.test"),
            ("127.0.0.1:80", "127.0.0.1"),
            ("[::1]", "[::1]"),
            ("[::1]:8080", "[::1]"),
            ("[::FFFF:10.0.0.1]:1", "[::ffff:10.0.0.1]"),
            ("db_1", "db_1"),
            ("Shop~1.test", "shop~1.test"),
        ] {
            assert_eq!(normalize(given).as_deref(), Some(host), "{given:?}");
        }
        for bad in [
            // After an IPv6 literal's bracket: nothing, or a port.
            "[::1]junk",
            "[::1]:80x",
            "[::1]]",
            "[::1].",
            "[::1]:80:90",
            "[::1]shop.test",
            // Not an IPv6 literal inside the brackets.
            "[]",
            "[::1",
            "[shop.test]",
            "[fe80::1%25eth0]",
            "[v1.x]",
            // A second colon, or a port that is not digits.
            "a:b:80",
            "::1",
            "shop.test:80:80",
            "shop.test:http",
            "shop.test:-1",
            // No host, or an empty label.
            "",
            ":80",
            ".",
            "..",
            ".shop.test",
            "shop..test",
            "shop.test..",
            // Characters a name does not have.
            "u@shop.test",
            "shop test",
            "shop.test\t",
            " shop.test",
            "shop%2etest",
            "shop.test/",
            "shop!.test",
        ] {
            assert_eq!(normalize(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn every_configurable_hostname_is_its_own_authority() {
        let long_label = "a".repeat(63);
        let long_name = [
            &*"b".repeat(63),
            &*"c".repeat(63),
            &*"d".repeat(63),
            &*"e".repeat(61),
        ]
        .join(".");
        for name in [
            "shop.test",
            "localhost",
            "xn--bcher-kva.example",
            "1.2.3.4",
            "123",
            "a-b.c-d",
            long_label.as_str(),
            long_name.as_str(),
        ] {
            assert_eq!(normalize(name).as_deref(), Some(name), "{name}");
            assert_eq!(normalize(&format!("{name}:443")).as_deref(), Some(name));
            assert_eq!(normalize(&format!("{name}.")).as_deref(), Some(name));
        }
    }

    /// Every short string over the characters that matter: what the parser
    /// takes, HTTP's own authority parser takes too, with the same host.
    #[test]
    fn an_accepted_authority_is_one_http_reads_alike() {
        const ALPHABET: &[u8] = b"a.:[]1-@%";
        let mut accepted = 0;
        let mut word = Vec::new();
        for len in 1..=6usize {
            let mut digits = vec![0usize; len];
            'words: loop {
                word.clear();
                word.extend(digits.iter().map(|&d| ALPHABET[d]));
                let text = std::str::from_utf8(&word).unwrap();
                if let Some((host, port)) = split_authority(text) {
                    accepted += 1;
                    let theirs: hyper::http::uri::Authority = text
                        .parse()
                        .unwrap_or_else(|e| panic!("{text:?} taken here, refused by http: {e}"));
                    assert_eq!(theirs.host(), host, "{text:?}");
                    assert_eq!(
                        theirs.port().map(|p| p.as_str().to_owned()),
                        port.filter(|p| !p.is_empty()).map(str::to_owned),
                        "{text:?}"
                    );
                }
                for d in digits.iter_mut().rev() {
                    *d += 1;
                    if *d < ALPHABET.len() {
                        continue 'words;
                    }
                    *d = 0;
                }
                break;
            }
        }
        assert!(accepted > 1_000, "only {accepted} accepted");
    }

    #[test]
    fn a_connection_beyond_an_apps_share_is_refused_never_waited_for() {
        let table = AppTable::new(
            &[
                ("acme/shop".to_owned(), vec!["shop.test".to_owned()]),
                ("acme/blog".to_owned(), vec!["blog.test".to_owned()]),
            ],
            4,
        );
        // Parts of 2, floors of 1: shop takes all but blog's floor.
        let shop: Vec<ConnectionApp> = (0..4).map(|_| ConnectionApp::default()).collect();
        let taken = shop
            .iter()
            .filter(|c| table.admit_connection(0, c, false).is_ok())
            .count();
        assert_eq!(taken, 3);
        // A second request on an admitted connection takes nothing more.
        assert!(table.admit_connection(0, &shop[0], false).is_ok());
        // Another app's host on it: 421.
        let r = table.admit_connection(1, &shop[0], false).unwrap_err();
        assert_eq!(r.status(), StatusCode::MISDIRECTED_REQUEST);
        // Blog gets its floor at once; the refusals are 503s.
        let blog = ConnectionApp::default();
        assert!(table.admit_connection(1, &blog, false).is_ok());
        let more = ConnectionApp::default();
        let r = table.admit_connection(1, &more, false).unwrap_err();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        // A closed connection gives its place back.
        drop(shop);
        assert!(table.admit_connection(1, &more, false).is_ok());
    }

    #[test]
    fn a_deleted_app_gives_its_share_of_connections_back() {
        let table = AppTable::new(
            &[
                ("acme/shop".to_owned(), vec!["shop.test".to_owned()]),
                ("acme/blog".to_owned(), vec!["blog.test".to_owned()]),
            ],
            4,
        );
        let held: Vec<ConnectionApp> = (0..4).map(|_| ConnectionApp::default()).collect();
        assert_eq!(
            held.iter()
                .filter(|c| table.admit_connection(0, c, false).is_ok())
                .count(),
            3
        );
        table.release_app(1);
        let more = ConnectionApp::default();
        assert!(
            table.admit_connection(0, &more, false).is_ok(),
            "blog's floor is free now"
        );
    }

    #[test]
    fn a_hop_with_no_proof_is_refused() {
        let mut h = hyper::HeaderMap::new();
        h.insert(crate::cluster::APP, "acme/shop".parse().unwrap());
        assert!(!carries_proof(&h));
        let mut signed = h.clone();
        signed.insert(crate::cluster::INTERNAL, "v4 1 a b c".parse().unwrap());
        assert!(carries_proof(&signed));
        let mut forwarded = h;
        forwarded.insert(crate::cluster::ADMITTED, "v4 1 a b c".parse().unwrap());
        assert!(carries_proof(&forwarded));
    }

    /// Strangers on the HTTPS port fill what an app has there, and leave it its part of the
    /// plain port, where its health is asked.
    #[test]
    fn a_full_edge_leaves_an_app_its_part_of_the_plain_port() {
        let table = AppTable::new(&[("acme/shop".into(), vec!["shop.test".into()])], 20);
        let mut held = Vec::new();
        loop {
            let connection = ConnectionApp::default();
            if table.admit_connection(0, &connection, true).is_err() {
                break;
            }
            held.push(connection);
        }
        assert_eq!(held.len(), 18, "of 20, some are kept for the plain port");
        let plain = ConnectionApp::default();
        assert!(table.admit_connection(0, &plain, false).is_ok());
    }

    #[test]
    fn node_headers_are_stripped() {
        let mut h = hyper::HeaderMap::new();
        for n in [
            "x-wasmkeep-internal",
            "x-wasmkeep-app",
            "x-wasmkeep-sender",
            "x-other",
        ] {
            h.insert(
                hyper::header::HeaderName::from_static(n),
                "1".parse().unwrap(),
            );
        }
        strip_node_headers(&mut h);
        assert_eq!(h.len(), 1);
        assert!(h.contains_key("x-other"));
    }
}
