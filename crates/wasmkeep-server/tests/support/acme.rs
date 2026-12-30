//! An ACME authority made up in memory, behind the client's HTTP trait: RFC 8555 with
//! HTTP-01, and renewal information (RFC 9773). No network.
//!
//! It is strict where a mistake of ours would else show at a real one only: a request is
//! signed by its account's key, for its own address, with a nonce given out and not used
//! yet; a CSR is signed by its own key and asks for the order's names; an order is
//! finalized once.
#![allow(dead_code)] // not all of it in every test crate

use std::collections::{BTreeMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use instant_acme::{BodyWrapper, BytesResponse, Error, HttpClient};
use ring::signature::{ECDSA_P256_SHA256_ASN1, ECDSA_P256_SHA256_FIXED, UnparsedPublicKey};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use super::certificates::pem;

/// Where one is, unless it is told ([`Authority::found_at`]).
const AT: &str = "https://authority.test";

/// What is asked of an authority, each at an address of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Step {
    Directory,
    Nonce,
    Account,
    NewOrder,
    /// How an order stands.
    Order,
    Authorization,
    /// To check a name now.
    Challenge,
    Finalize,
    Certificate,
    Renewal,
}

impl Step {
    pub(crate) const ALL: [Self; 10] = [
        Self::Directory,
        Self::Nonce,
        Self::Account,
        Self::NewOrder,
        Self::Order,
        Self::Authorization,
        Self::Challenge,
        Self::Finalize,
        Self::Certificate,
        Self::Renewal,
    ];

    fn path(self) -> &'static str {
        match self {
            Self::Directory => "directory",
            Self::Nonce => "nonce",
            Self::Account => "account",
            Self::NewOrder => "new-order",
            Self::Order => "order",
            Self::Authorization => "authorization",
            Self::Challenge => "challenge",
            Self::Finalize => "finalize",
            Self::Certificate => "certificate",
            Self::Renewal => "renewal",
        }
    }
}

/// What goes wrong at one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// It is answered with an error of this type (`rateLimited`), and nothing is done.
    Refused(&'static str),
    /// The same, without its type: as what stands before an authority says it.
    Untyped(u16),
    /// It is done, and answered with an error of this type, as a request that comes twice.
    DoneAndRefused(&'static str),
    /// It is done, and the reply is lost.
    ReplyLost,
    /// It is done, and no reply ever comes, nor an end of the connection.
    Silence,
    /// The client comes on a fault of its own.
    Panic,
}

/// What an authority issues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Issues {
    /// What was ordered.
    Good,
    /// A certificate for a key that is not the one of the CSR.
    OtherKey,
    OtherName,
    /// One that ended a day ago.
    Expired,
    /// The first half of the chain's text.
    HalfOfIt,
}

/// How an authority behaves.
#[derive(Debug, Clone)]
pub(crate) struct Behaviour {
    pub(crate) issues: Issues,
    /// Its clock, in seconds since 1970.
    pub(crate) now: i64,
    /// How long a certificate is valid, in seconds.
    pub(crate) lifetime: i64,
    /// How often an order that was finalized is still `processing` when it is asked for.
    pub(crate) processing: usize,
    /// An account need not show again that a name is its own, as at Let's Encrypt: an order
    /// for it is `ready` from the start.
    pub(crate) remembers: bool,
    /// The window in which it asks for a renewal, in seconds since 1970.
    pub(crate) window: (i64, i64),
    /// When to ask for that again, in seconds. A real one may leave it out.
    pub(crate) retry_after: Option<u64>,
    /// When to ask for an order again, in seconds.
    pub(crate) order_after: Option<u64>,
    /// What its directory says instead of the address of one thing.
    pub(crate) misnames: Option<(&'static str, &'static str)>,
}

/// A certificate that was issued.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Issued {
    pub(crate) names: Vec<String>,
    /// What its renewal information is asked by.
    pub(crate) id: String,
    /// The id of the one it was ordered in place of.
    pub(crate) replaces: Option<String>,
    /// When, by its clock.
    pub(crate) at: i64,
    chain: String,
}

type Answer = Pin<Box<dyn Future<Output = Option<String>> + Send>>;
/// `GET http://<name>/.well-known/acme-challenge/<token>`: the body of a 200.
type Fetch = Box<dyn Fn(String, String) -> Answer + Send + Sync>;

type Clock = Box<dyn Fn() -> i64 + Send>;

/// The authority. A clone is the same one.
#[derive(Clone)]
pub(crate) struct Authority {
    state: Arc<Mutex<State>>,
    fetch: Arc<Fetch>,
}

struct State {
    /// Where it is.
    at: String,
    behaviour: Behaviour,
    faults: Vec<(Step, Fault)>,
    asked: BTreeMap<Step, usize>,
    given: u64,
    nonces: HashSet<String>,
    /// The public key of each account, an uncompressed point.
    accounts: Vec<Vec<u8>>,
    /// The account and the name of each check that went well.
    shown: HashSet<(usize, String)>,
    /// When a check failed.
    failed: Vec<i64>,
    /// Its clock, if it is not [`Behaviour::now`].
    clock: Option<Clock>,
    orders: Vec<Ordered>,
    issued: Vec<Issued>,
    issuer: rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
}

struct Ordered {
    account: usize,
    names: Vec<Name>,
    replaces: Option<String>,
    processing: usize,
    certificate: Option<usize>,
}

struct Name {
    name: String,
    token: String,
    /// `pending`, `valid` or `invalid`.
    status: &'static str,
}

/// An error as an authority words it: its type and its HTTP status.
type Refusal = (&'static str, u16);
/// A status, the body, and the headers beside the nonce.
type Reply = Result<(u16, String, Vec<(&'static str, String)>), Refusal>;

const MALFORMED: Refusal = ("malformed", 400);

impl Authority {
    /// One that checks a name by `fetch`, which is given the name and the token.
    pub(crate) fn new(fetch: impl Fn(String, String) -> Answer + Send + Sync + 'static) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        let now = i64::try_from(now.as_secs()).unwrap();
        let mut params = rcgen::CertificateParams::new(vec![]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.distinguished_name = rcgen::DistinguishedName::new();
        let name = rcgen::DnType::CommonName;
        params.distinguished_name.push(name, "Made-up authority");
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let state = State {
            at: AT.into(),
            behaviour: Behaviour {
                issues: Issues::Good,
                now,
                lifetime: 90 * 86_400,
                processing: 0,
                remembers: true,
                window: (now + 60 * 86_400, now + 62 * 86_400),
                retry_after: Some(6 * 3_600),
                order_after: None,
                misnames: None,
            },
            faults: Vec::new(),
            asked: BTreeMap::new(),
            given: 0,
            nonces: HashSet::new(),
            accounts: Vec::new(),
            shown: HashSet::new(),
            failed: Vec::new(),
            clock: None,
            orders: Vec::new(),
            issued: Vec::new(),
            issuer: rcgen::CertifiedIssuer::self_signed(params, key).unwrap(),
        };
        Self {
            state: Arc::new(Mutex::new(state)),
            fetch: Arc::new(Box::new(fetch)),
        }
    }

    /// Where the directory is of one that was not told where it is.
    pub(crate) fn directory() -> String {
        format!("{AT}/directory")
    }

    /// The same, at another address: `https://ca.test`.
    pub(crate) fn found_at(self, at: &str) -> Self {
        self.state().at = at.to_owned();
        self
    }

    /// The same, on a port of this machine: the address of its directory. A nonce is asked
    /// for with HEAD, whose answer has no body.
    pub(crate) async fn listens(self) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("http://{}", listener.local_addr().unwrap());
        let here = self.found_at(&at);
        let base = at.clone();
        let one = move |mut tcp: tokio::net::TcpStream| {
            let (here, base) = (here.clone(), base.clone());
            async move {
                let mut said = Vec::new();
                let (head, body) = loop {
                    tcp.read_buf(&mut said).await.ok().filter(|n| *n > 0)?;
                    let end = said.windows(4).position(|w| w == b"\r\n\r\n");
                    let Some(end) = end else { continue };
                    let head = String::from_utf8(said[..end].to_vec()).unwrap();
                    let length = head.lines().find_map(|line| {
                        let (name, value) = line.split_once(": ")?;
                        let is = name.eq_ignore_ascii_case("content-length");
                        is.then(|| value.parse::<usize>().unwrap())
                    });
                    let length = length.unwrap_or(0);
                    if said.len() >= end + 4 + length {
                        break (head, said.split_off(end + 4));
                    }
                };
                let mut first = head.split(' ');
                let (method, path) = (first.next()?, first.next()?);
                let request = http::Request::builder()
                    .method(method)
                    .uri(format!("{base}{path}"))
                    .body(BodyWrapper::from(body))
                    .unwrap();
                let mut answer = here.request(request).await.ok()?;
                let body = answer.body.into_bytes().await.unwrap();
                let status = answer.parts.status.as_u16();
                let length = body.len();
                let mut said = format!("HTTP/1.1 {status} x\r\nContent-Length: {length}\r\n");
                for (name, value) in &answer.parts.headers {
                    said += &format!("{name}: {}\r\n", value.to_str().unwrap());
                }
                said += "Connection: close\r\n\r\n";
                tcp.write_all(said.as_bytes()).await.ok()?;
                if method != "HEAD" {
                    tcp.write_all(&body).await.ok()?;
                }
                Some(())
            }
        };
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                tokio::spawn(one(tcp));
            }
        });
        format!("{at}/directory")
    }

    /// What a client trusts that takes its certificates.
    pub(crate) fn root(&self) -> String {
        self.state().issuer.pem()
    }

    /// The client's way to it.
    pub(crate) fn http(&self) -> Box<dyn HttpClient> {
        Box::new(self.clone())
    }

    pub(crate) fn behave(&self, change: impl FnOnce(&mut Behaviour)) {
        change(&mut self.state().behaviour);
    }

    /// `fault` at the next request for `step`; given twice, at the next two.
    pub(crate) fn fail(&self, step: Step, fault: Fault) {
        self.state().faults.push((step, fault));
    }

    /// How often it was asked for `step`, faults included.
    pub(crate) fn asked(&self, step: Step) -> usize {
        self.state().asked.get(&step).copied().unwrap_or(0)
    }

    pub(crate) fn accounts(&self) -> usize {
        self.state().accounts.len()
    }

    pub(crate) fn orders(&self) -> usize {
        self.state().orders.len()
    }

    /// Names that it checked and did not find to be the account's.
    pub(crate) fn failed_checks(&self) -> usize {
        self.state().failed.len()
    }

    /// When those were.
    pub(crate) fn failed_at(&self) -> Vec<i64> {
        self.state().failed.clone()
    }

    /// Goes by `clock`, in seconds since 1970.
    pub(crate) fn by_clock(&self, clock: impl Fn() -> i64 + Send + 'static) {
        self.state().clock = Some(Box::new(clock));
    }

    /// Knows no order any more, as after a week.
    pub(crate) fn forget_orders(&self) {
        for order in &mut self.state().orders {
            order.account = usize::MAX;
        }
    }

    pub(crate) fn issued(&self) -> Vec<Issued> {
        self.state().issued.clone()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    async fn answer(self, req: http::Request<BodyWrapper<Bytes>>) -> Result<BytesResponse, Error> {
        let (parts, body) = req.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        let url = parts.uri.to_string();
        let at = self.state().at.clone();
        let path = url.strip_prefix(&at).unwrap().trim_start_matches('/');
        let (first, rest) = path.split_once('/').unwrap_or((path, ""));
        let step = Step::ALL.into_iter().find(|s| s.path() == first).unwrap();
        let fault = {
            let mut state = self.state();
            *state.asked.entry(step).or_default() += 1;
            let at = state.faults.iter().position(|(of, _)| *of == step);
            at.map(|at| state.faults.remove(at).1)
        };
        let reply = match fault {
            Some(Fault::Panic) => panic!("made up"),
            Some(Fault::Refused(kind)) => Err((kind, 400)),
            Some(Fault::Untyped(status)) => Err(("", status)),
            _ => self.act(step, rest, &url, &body).await,
        };
        match fault {
            Some(Fault::ReplyLost) => return Err(Error::Other("the connection ended".into())),
            Some(Fault::Silence) => std::future::pending().await,
            _ => {}
        }
        let reply = match fault {
            Some(Fault::DoneAndRefused(kind)) => reply.and(Err((kind, 400))),
            _ => reply,
        };
        let (status, body, headers) = reply.unwrap_or_else(|(kind, status)| {
            let mut problem = json!({ "detail": "made up", "status": status });
            if !kind.is_empty() {
                problem["type"] = json!(format!("urn:ietf:params:acme:error:{kind}"));
            }
            (status, problem.to_string(), vec![])
        });
        let mut response = http::Response::builder()
            .status(status)
            .header("Replay-Nonce", self.state().nonce());
        for (name, value) in headers {
            response = response.header(name, value);
        }
        Ok(response.body(Full::new(Bytes::from(body))).unwrap().into())
    }

    async fn act(&self, step: Step, rest: &str, url: &str, body: &[u8]) -> Reply {
        match step {
            Step::Directory => {
                let state = self.state();
                let of = |s: Step| state.address(s);
                let mut all = json!({
                    "newNonce": of(Step::Nonce),
                    "newAccount": of(Step::Account),
                    "newOrder": of(Step::NewOrder),
                    "renewalInfo": of(Step::Renewal),
                    "meta": { "termsOfService": format!("{}/terms", state.at) },
                });
                if let Some((what, at)) = state.behaviour.misnames {
                    all[what] = json!(at);
                }
                return Ok((200, all.to_string(), vec![]));
            }
            Step::Nonce => return Ok((200, String::new(), vec![])),
            // Asked without an account.
            Step::Renewal => return self.state().renewal(rest),
            _ => {}
        }
        let (account, payload) = self.state().signed(step, url, body)?;
        let numbers: Vec<usize> = rest.split('-').filter_map(|n| n.parse().ok()).collect();
        match (step, numbers.as_slice()) {
            (Step::Account, _) => {
                let made = payload["new"].as_bool() == Some(true);
                let at = self.state().address(step);
                let headers = vec![("Location", format!("{at}/{account}"))];
                let status = if made { 201 } else { 200 };
                Ok((status, json!({ "status": "valid" }).to_string(), headers))
            }
            (Step::NewOrder, _) => self.state().new_order(account, &payload),
            (Step::Order, &[n]) => self.state().order(account, n, true),
            (Step::Authorization, &[n, i]) => self.state().authorization(account, n, i),
            (Step::Challenge, &[n, i]) => self.check(account, n, i).await,
            (Step::Finalize, &[n]) => self.state().finalize(account, n, &payload),
            (Step::Certificate, &[n]) => self.state().certificate(account, n),
            _ => Err(MALFORMED),
        }
    }

    /// Asks for the answer to a challenge, and judges it.
    async fn check(&self, account: usize, n: usize, i: usize) -> Reply {
        let (name, token, want) = {
            let mut state = self.state();
            let want = thumbprint(&state.accounts[account]);
            let of = state.of(account, n)?.names.get(i).ok_or(MALFORMED)?;
            if of.status != "pending" {
                return Err(MALFORMED);
            }
            (
                of.name.clone(),
                of.token.clone(),
                format!("{}.{want}", of.token),
            )
        };
        let said = (self.fetch)(name.clone(), token).await;
        let good = said.is_some_and(|said| said.trim_end() == want);
        let mut state = self.state();
        if good {
            state.shown.insert((account, name));
        } else {
            let now = state.now();
            state.failed.push(now);
        }
        let at = state.address(Step::Challenge);
        let of = &mut state.orders[n].names[i];
        of.status = if good { "valid" } else { "invalid" };
        // As a real one, whose check takes a while: the client learns the end of it from the
        // order.
        let mut said = challenge(&at, n, i, of);
        said["status"] = json!("processing");
        Ok((200, said.to_string(), vec![]))
    }
}

impl HttpClient for Authority {
    fn request(
        &self,
        req: http::Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = Result<BytesResponse, Error>> + Send>> {
        Box::pin(self.clone().answer(req))
    }
}

impl State {
    fn address(&self, step: Step) -> String {
        format!("{}/{}", self.at, step.path())
    }

    fn now(&self) -> i64 {
        let clock = self.clock.as_ref();
        clock.map_or(self.behaviour.now, |clock| clock())
    }

    fn nonce(&mut self) -> String {
        self.given += 1;
        let nonce = B64.encode(format!("nonce {}", self.given));
        self.nonces.insert(nonce.clone());
        nonce
    }

    /// The account that signed `body` for `url`, and what it says. A new account is made,
    /// and `new` said of it.
    fn signed(&mut self, step: Step, url: &str, body: &[u8]) -> Result<(usize, Value), Refusal> {
        let body: Value = serde_json::from_slice(body).map_err(|_| MALFORMED)?;
        let part = |name: &str| body[name].as_str().ok_or(MALFORMED);
        let (protected, payload) = (part("protected")?, part("payload")?);
        let read = |text: &str| B64.decode(text).map_err(|_| MALFORMED);
        let header: Value = serde_json::from_slice(&read(protected)?).map_err(|_| MALFORMED)?;
        let nonce = header["nonce"].as_str().ok_or(MALFORMED)?;
        if !self.nonces.remove(nonce) {
            return Err(("badNonce", 400));
        }
        if header["url"] != url || header["alg"] != "ES256" {
            return Err(("unauthorized", 403));
        }
        let accounts = format!("{}/", self.address(Step::Account));
        let known = header["kid"].as_str().map(|kid| {
            let n = kid.strip_prefix(&accounts);
            let n = n.and_then(|n| n.parse::<usize>().ok());
            n.filter(|n| *n < self.accounts.len())
                .ok_or(("accountDoesNotExist", 400))
        });
        let known = known.transpose()?;
        let point = match known {
            Some(n) => self.accounts[n].clone(),
            // A key of its own is for the first request of an account alone.
            None if step != Step::Account => return Err(MALFORMED),
            None => {
                let of = |name: &str| read(header["jwk"][name].as_str().ok_or(MALFORMED)?);
                [vec![4], of("x")?, of("y")?].concat()
            }
        };
        let signature = read(part("signature")?)?;
        UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, &point)
            .verify(format!("{protected}.{payload}").as_bytes(), &signature)
            .map_err(|_| ("unauthorized", 403))?;
        let mut said = match payload {
            "" => Value::Null,
            payload => serde_json::from_slice(&read(payload)?).map_err(|_| MALFORMED)?,
        };
        if let Some(n) = known {
            return Ok((n, said));
        }
        if let Some(n) = self.accounts.iter().position(|a| *a == point) {
            return Ok((n, said));
        }
        if said["onlyReturnExisting"] == true {
            return Err(("accountDoesNotExist", 400));
        }
        if said["termsOfServiceAgreed"] != true {
            return Err(("userActionRequired", 403));
        }
        said["new"] = json!(true);
        self.accounts.push(point);
        Ok((self.accounts.len() - 1, said))
    }

    fn of(&mut self, account: usize, n: usize) -> Result<&mut Ordered, Refusal> {
        let order = self.orders.get_mut(n).ok_or(MALFORMED)?;
        if order.account != account {
            return Err(("unauthorized", 403));
        }
        Ok(order)
    }

    fn new_order(&mut self, account: usize, payload: &Value) -> Reply {
        let asked = payload["identifiers"].as_array().ok_or(MALFORMED)?;
        let mut names = Vec::new();
        for one in asked {
            let name = one["value"].as_str().filter(|_| one["type"] == "dns");
            let name = name.ok_or(("unsupportedIdentifier", 400))?.to_owned();
            let shown = self.shown.contains(&(account, name.clone()));
            names.push(Name {
                token: B64.encode(Sha256::digest(self.nonce())),
                status: if shown && self.behaviour.remembers {
                    "valid"
                } else {
                    "pending"
                },
                name,
            });
        }
        let replaces = payload["replaces"].as_str().map(str::to_owned);
        if let Some(id) = &replaces {
            if !self.issued.iter().any(|i| i.id == *id) {
                return Err(MALFORMED);
            }
            // RFC 9773, section 5.
            if self.issued.iter().any(|i| i.replaces.as_ref() == Some(id)) {
                return Err(("alreadyReplaced", 409));
            }
        }
        self.orders.push(Ordered {
            account,
            names,
            replaces,
            processing: self.behaviour.processing,
            certificate: None,
        });
        let n = self.orders.len() - 1;
        let (_, body, _) = self.order(account, n, false)?;
        let at = format!("{}/{n}", self.address(Step::Order));
        Ok((201, body, vec![("Location", at)]))
    }

    fn order(&mut self, account: usize, n: usize, asked: bool) -> Reply {
        let [of, finalize, certificate] =
            [Step::Authorization, Step::Finalize, Step::Certificate].map(|s| self.address(s));
        let after = self.behaviour.order_after.map(|s| s.to_string());
        let order = self.of(account, n)?;
        let status = match order.certificate {
            Some(_) if order.processing > 0 => {
                order.processing -= usize::from(asked);
                "processing"
            }
            Some(_) => "valid",
            None if order.names.iter().any(|n| n.status == "invalid") => "invalid",
            None if order.names.iter().all(|n| n.status == "valid") => "ready",
            None => "pending",
        };
        let names = order.names.iter();
        let identifiers: Vec<Value> = names
            .map(|n| json!({ "type": "dns", "value": n.name }))
            .collect();
        let authorizations: Vec<String> = (0..order.names.len())
            .map(|i| format!("{of}/{n}-{i}"))
            .collect();
        let mut said = json!({
            "status": status,
            "identifiers": identifiers,
            "authorizations": authorizations,
            "finalize": format!("{finalize}/{n}"),
        });
        if let Some(id) = &order.replaces {
            said["replaces"] = json!(id);
        }
        if status == "valid" {
            said["certificate"] = json!(format!("{certificate}/{}", order.certificate.unwrap()));
        }
        if status == "invalid" {
            let kind = "urn:ietf:params:acme:error:unauthorized";
            said["error"] = json!({ "type": kind, "detail": "the answer was not there" });
        }
        let headers = after.map(|s| ("Retry-After", s)).into_iter().collect();
        Ok((200, said.to_string(), headers))
    }

    fn authorization(&mut self, account: usize, n: usize, i: usize) -> Reply {
        let at = self.address(Step::Challenge);
        let of = self.of(account, n)?.names.get(i).ok_or(MALFORMED)?;
        let mut dns = challenge(&at, n, i, of);
        dns["type"] = json!("dns-01");
        let said = json!({
            "status": of.status,
            "identifier": { "type": "dns", "value": of.name },
            "challenges": [dns, challenge(&at, n, i, of)],
        });
        Ok((200, said.to_string(), vec![]))
    }

    fn finalize(&mut self, account: usize, n: usize, payload: &Value) -> Reply {
        let order = self.of(account, n)?;
        let ready = order.names.iter().all(|n| n.status == "valid");
        if !ready || order.certificate.is_some() {
            return Err(("orderNotReady", 403));
        }
        let mut names: Vec<String> = order.names.iter().map(|n| n.name.clone()).collect();
        let replaces = order.replaces.clone();
        let csr = payload["csr"].as_str().and_then(|c| B64.decode(c).ok());
        let csr = csr.as_deref().and_then(asked_for);
        let (point, mut wanted) = csr.ok_or(("badCSR", 400))?;
        names.sort();
        wanted.sort();
        if names != wanted {
            return Err(("badCSR", 400));
        }
        let issued = self.issue(point, names, replaces);
        self.issued.push(issued);
        self.orders[n].certificate = Some(self.issued.len() - 1);
        self.order(account, n, false)
    }

    fn issue(&self, point: Vec<u8>, names: Vec<String>, replaces: Option<String>) -> Issued {
        let Behaviour {
            issues, lifetime, ..
        } = self.behaviour;
        let now = self.now();
        let on_it = match issues {
            Issues::OtherName => vec!["other.test".to_owned()],
            _ => names.clone(),
        };
        let point = match issues {
            Issues::OtherKey => {
                let other = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
                other.public_key_raw().to_vec()
            }
            _ => point,
        };
        let from = match issues {
            Issues::Expired => now - lifetime - 86_400,
            _ => now - 3_600,
        };
        let mut params = rcgen::CertificateParams::new(on_it).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        let epoch = rcgen::date_time_ymd(1970, 1, 1);
        let at = |seconds: i64| epoch + Duration::from_secs(seconds.try_into().unwrap());
        (params.not_before, params.not_after) = (at(from), at(from + lifetime));
        let mut serial = vec![0x5a];
        serial.extend(u32::try_from(self.issued.len()).unwrap().to_be_bytes());
        params.serial_number = Some(rcgen::SerialNumber::from_slice(&serial));
        params.use_authority_key_identifier_extension = true;
        let leaf = params.signed_by(&Point(point), &self.issuer).unwrap();
        let signer = rcgen::CertificateParams::default().key_identifier(self.issuer.key());
        let mut chain = pem("CERTIFICATE", leaf.der()) + &pem("CERTIFICATE", self.issuer.der());
        if issues == Issues::HalfOfIt {
            chain.truncate(chain.len() / 2);
        }
        Issued {
            names,
            id: format!("{}.{}", B64.encode(signer), B64.encode(serial)),
            replaces,
            at: now,
            chain,
        }
    }

    fn certificate(&mut self, account: usize, n: usize) -> Reply {
        let mut orders = self.orders.iter();
        let ours = orders.any(|o| o.account == account && o.certificate == Some(n));
        if !ours {
            return Err(("unauthorized", 403));
        }
        Ok((200, self.issued[n].chain.clone(), vec![]))
    }

    fn renewal(&self, id: &str) -> Reply {
        if !self.issued.iter().any(|i| i.id == id) {
            return Err(MALFORMED);
        }
        let (start, end) = self.behaviour.window;
        let window = json!({ "start": stamp(start), "end": stamp(end) });
        let again = self.behaviour.retry_after.map(|s| s.to_string());
        let headers = again.map(|s| ("Retry-After", s)).into_iter().collect();
        let said = json!({ "suggestedWindow": window });
        Ok((200, said.to_string(), headers))
    }
}

fn challenge(at: &str, n: usize, i: usize, of: &Name) -> Value {
    json!({
        "type": "http-01",
        "url": format!("{at}/{n}-{i}"),
        "token": of.token,
        "status": of.status,
    })
}

/// An account key's thumbprint (RFC 7638), of its uncompressed point.
fn thumbprint(point: &[u8]) -> String {
    let (x, y) = (B64.encode(&point[1..33]), B64.encode(&point[33..]));
    let key = format!(r#"{{"crv":"P-256","kty":"EC","x":"{x}","y":"{y}"}}"#);
    B64.encode(Sha256::digest(key))
}

/// A public key without its private half.
struct Point(Vec<u8>);

impl rcgen::PublicKeyData for Point {
    fn der_bytes(&self) -> &[u8] {
        &self.0
    }

    fn algorithm(&self) -> &'static rcgen::SignatureAlgorithm {
        &rcgen::PKCS_ECDSA_P256_SHA256
    }
}

/// The P-256 key and the DNS names that a CSR (RFC 2986) asks a certificate for, if that key
/// signed it.
fn asked_for(csr: &[u8]) -> Option<(Vec<u8>, Vec<String>)> {
    let (_, csr, _) = der(csr)?;
    let (_, info, rest) = der(csr)?;
    let signed = &csr[..csr.len() - rest.len()];
    let (_, _, rest) = der(rest)?; // the algorithm
    let (_, signature, _) = der(rest)?;
    let (_, _, rest) = der(info)?; // the version
    let (_, _, rest) = der(rest)?; // the subject
    let (_, key, rest) = der(rest)?;
    let (_, _, bits) = der(key)?;
    let (_, point, _) = der(bits)?;
    // A bit string begins with how many bits its last byte has too many.
    let (point, signature) = (point.get(1..)?, signature.get(1..)?);
    UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, point)
        .verify(signed, signature)
        .ok()?;
    let mut names = Vec::new();
    let (_, mut attributes, _) = der(rest)?;
    while !attributes.is_empty() {
        let (_, attribute, rest) = der(attributes)?;
        attributes = rest;
        let (_, _, values) = der(attribute)?;
        let (_, value, _) = der(values)?;
        let (_, mut extensions, _) = der(value)?;
        while !extensions.is_empty() {
            let (_, extension, rest) = der(extensions)?;
            extensions = rest;
            let (_, id, value) = der(extension)?;
            // subjectAltName
            if id != [0x55, 0x1d, 0x11] {
                continue;
            }
            let value = der(value).map_or(value, |v| if v.0 == 1 { v.2 } else { value }); // critical
            let (_, value, _) = der(value)?;
            let (_, mut of, _) = der(value)?;
            while !of.is_empty() {
                let (kind, name, rest) = der(of)?;
                of = rest;
                names.push((kind == 0x82).then(|| String::from_utf8(name.to_vec()).ok())??);
            }
        }
    }
    Some((point.to_vec(), names))
}

/// The tag and the contents of the DER element at the start of `input`, and what follows it.
fn der(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = match first {
        0..=0x7f => (usize::from(first), rest),
        0x81 | 0x82 => {
            let (len, rest) = rest.split_at_checked(usize::from(first - 0x80))?;
            (len.iter().fold(0, |n, b| n << 8 | usize::from(*b)), rest)
        }
        _ => return None,
    };
    let (contents, rest) = rest.split_at_checked(len)?;
    Some((tag, contents, rest))
}

/// `2027-03-01T12:00:00Z`.
fn stamp(seconds: i64) -> String {
    let since = Duration::from_secs(seconds.try_into().unwrap());
    let at = rcgen::date_time_ymd(1970, 1, 1) + since;
    format!(
        "{}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        at.year(),
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second()
    )
}
