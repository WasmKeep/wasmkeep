//! The front (ADR 0023): an app's stateless `wasi:http` component, run in
//! a fresh instance per request, for every path outside `/actor/` and
//! `/_wasmkeep/`. It is linked with all of WASI 0.2 (inert), `wasi:http`
//! under the node's egress policy, and `actors` and `env`: it calls the
//! node's actors as an inside caller, `<tenant>/_front/main`, and reads its
//! own values.
//!
//! What is per node (the slots, the calls waiting on each actor, the
//! limits, the egress policy, the log, the node's values) is kept apart
//! from what is per version (the linked component and the values it reads,
//! [`FrontVersion`]), so that a version can be swapped under it without
//! resetting the slots.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::{Request, Response, StatusCode};
use wasmkeep_runtime::{ActorAddress, CpuBudgetExceeded, Runtime};
use wasmkeep_wit::wasmkeep::actor::actors::{
    self, CallError, Request as CallRequest, Response as CallResponse,
};
use wasmkeep_wit::wasmkeep::actor::{calls, env};
use wasmtime::component::{Component, HasSelf, Linker, ResourceTable};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::p2::bindings::ProxyPre;
use wasmtime_wasi_http::p2::bindings::http::types::Scheme;
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpCtxView, WasiHttpView};

use crate::actor::{BodyBudget, FRONT_CLASS, FRONT_NAME, refuse_batch};
use crate::http::{CappedBody, text_response};
use crate::metrics::METRICS;
use crate::{ActorService, Error};

/// What the front keeps of its wall for itself: a call gives up while this
/// much of the request's wall remains, so the front can still answer.
pub(crate) const CALL_MARGIN: Duration = Duration::from_secs(5);

/// The front's CPU budget per request by default (`--front-cpu-budget-ms`).
pub const DEFAULT_CPU_BUDGET: Duration = Duration::from_millis(50);

/// The failure a call from the front gets past the per-actor bound.
const BUSY: &str = "front busy: too many front requests waiting on this actor";

/// The failure a call from the front gets past the node's bound (ADR 0025).
const BUSY_NODE: &str = "front busy: too many front calls waiting on this node";

/// Per-request host state stored in the Wasmtime `Store`.
///
/// Guests get no stdio, environment, arguments or preopened directories:
/// capabilities are granted explicitly, never inherited from the host.
pub(crate) struct FrontHost {
    wasi: WasiCtx,
    http: WasiHttpCtx,
    /// Outbound HTTP under the egress policy. Before `table`, as it is
    /// dropped: a request still being sent is cut before its body, which the
    /// table holds, closes and could pass for a whole one.
    egress: crate::egress::EgressHooks,
    table: ResourceTable,
    /// The node's actors, which the front's calls reach; `None` on a node
    /// without actors (every call fails `invalid-address`).
    actors: Option<ActorService>,
    /// The tenant of the front's caller value and `self-address`.
    tenant: String,
    /// Its app's metric labels ([`crate::metrics::app_labels`]).
    app: Arc<str>,
    /// The front's values (`env.get`).
    env: Arc<crate::env::Vars>,
    /// When the request's wall runs out.
    deadline: tokio::time::Instant,
    /// Calls from the node's fronts waiting on each actor.
    waits: Arc<Waits>,
    /// How many of them one actor, and the node, may have.
    bounds: Bounds,
    /// The front's files (ADR 0030): its own namespace, `_front/main`.
    blob: crate::blobs::host::Caller,
    /// The request's PostgreSQL transaction across calls (ADR 0032,
    /// section 6), rolled back when the request's store goes.
    pg_tx: crate::connect::pg_tx::EventTransactions,
}

crate::blobs::host::impl_blobs_host!(FrontHost);
crate::webhook::impl_webhook_host!(FrontHost);
crate::egress::http_stream::impl_http_stream_host!(FrontHost);
crate::connect::pg_tx::impl_pg_transactions_host!(FrontHost);

impl crate::connect::pg_tx::TxHost for FrontHost {
    fn tx_table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }

    fn tx_event(&mut self) -> &mut crate::connect::pg_tx::EventTransactions {
        &mut self.pg_tx
    }

    /// As [`Self::connect`]: class `_front`, given up with the request's
    /// margin left.
    fn tx_caller(
        &self,
    ) -> Result<
        (
            Option<Arc<crate::connect::AppConnectors>>,
            String,
            tokio::time::Instant,
        ),
        crate::connect::Failure,
    > {
        let now = tokio::time::Instant::now();
        let deadline = self
            .deadline
            .saturating_duration_since(now)
            .checked_sub(CALL_MARGIN)
            .map_or(now, |left| now + left);
        let connectors = self.actors.as_ref().map(ActorService::connectors);
        Ok((connectors, FRONT_CLASS.to_owned(), deadline))
    }
}

impl WasiView for FrontHost {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for FrontHost {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.egress,
        }
    }
}

impl FrontHost {
    /// A front holds no actor's state, so nothing of it waits for a write
    /// (ADR 0067, section 2): the host functions it shares with an actor
    /// ask here as they ask an actor's host.
    #[expect(clippy::unused_async, reason = "the same call as an actor's host has")]
    pub(crate) async fn leaving(
        &mut self,
        _: &'static str,
        _: &'static str,
    ) -> wasmtime::Result<()> {
        Ok(())
    }
}

impl FrontHost {
    /// When a call starting now must give up (ADR 0023): while the margin
    /// of the request's wall remains, or after the actors' call limit,
    /// whichever comes first. `None`: less than the margin is left, so a
    /// call fails at once with `timeout`.
    fn call_deadline(&self, service: &ActorService) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        let left = self.deadline.saturating_duration_since(now);
        let limit = left.checked_sub(CALL_MARGIN).filter(|l| !l.is_zero())?;
        Some(now + limit.min(service.call_wall()))
    }

    /// One call, as `actors.call` makes it and as each entry of a
    /// `calls.call-many` does: counted in the per-actor bound while it
    /// waits, given up at `deadline`, its response taken from `budget`.
    async fn entry(
        service: &ActorService,
        waits: &Arc<Waits>,
        bounds: Bounds,
        address: String,
        request: CallRequest,
        deadline: Option<tokio::time::Instant>,
        budget: &BodyBudget,
    ) -> Result<CallResponse, CallError> {
        let target = service.front_target(&address)?;
        let Some(deadline) = deadline else {
            return Err(CallError::Timeout);
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(CallError::Timeout);
        }
        let waiting = Waits::enter(waits, &target, bounds);
        if tokio::time::Instant::now() >= deadline {
            return Err(CallError::Timeout);
        }
        let _waiting = waiting.map_err(|busy| CallError::Failed(busy.into()))?;
        service.front_call(target, request, deadline, budget).await
    }
}

/// Counts a call's outcome in `wasmkeep_front_calls_total`. Every other
/// failure (invalid-address, reentrant, too-large) is `failed`.
fn count(app: &str, result: &Result<CallResponse, CallError>) {
    let outcome = match result {
        Ok(_) => "ok",
        Err(CallError::Timeout) => "timeout",
        Err(CallError::Failed(m)) if m == BUSY || m == BUSY_NODE => "busy",
        Err(_) => "failed",
    };
    crate::metrics::front_call(app, outcome);
}

impl actors::Host for FrontHost {
    async fn call(
        &mut self,
        address: String,
        request: CallRequest,
    ) -> wasmtime::Result<Result<CallResponse, CallError>> {
        let result = match self.actors.clone() {
            None => Err(CallError::InvalidAddress("no such actor class".into())),
            Some(service) => {
                let deadline = self.call_deadline(&service);
                let budget = BodyBudget::one();
                Self::entry(
                    &service,
                    &self.waits,
                    self.bounds,
                    address,
                    request,
                    deadline,
                    &budget,
                )
                .await
            }
        };
        count(&self.app, &result);
        Ok(result)
    }

    async fn self_address(&mut self) -> wasmtime::Result<actors::ActorAddress> {
        Ok(actors::ActorAddress {
            tenant: self.tenant.clone(),
            class: FRONT_CLASS.to_owned(),
            name: FRONT_NAME.to_owned(),
        })
    }
}

impl calls::Host for FrontHost {
    /// ADR 0025: every entry is an `actors.call` from the front, all
    /// started at once, under the deadline a call starting now would have
    /// and one response budget; each counts in the per-actor bound and in
    /// the metrics as a call.
    async fn call_many(
        &mut self,
        calls: Vec<(String, CallRequest)>,
    ) -> wasmtime::Result<Vec<Result<CallResponse, CallError>>> {
        if let Some(refused) = refuse_batch(&calls) {
            // Refused as a whole, before any call: counted once, however
            // long the list a guest sent.
            if let Some(first) = refused.first() {
                count(&self.app, first);
            }
            return Ok(refused);
        }
        let results = if let Some(service) = self.actors.clone() {
            let deadline = self.call_deadline(&service);
            let budget = BodyBudget::one();
            let (waits, bounds) = (&self.waits, self.bounds);
            let entries = calls.into_iter().map(|(address, request)| {
                Self::entry(&service, waits, bounds, address, request, deadline, &budget)
            });
            futures_util::future::join_all(entries).await
        } else {
            calls
                .iter()
                .map(|_| Err(CallError::InvalidAddress("no such actor class".into())))
                .collect()
        };
        results.iter().for_each(|r| count(&self.app, r));
        Ok(results)
    }
}

impl env::Host for FrontHost {
    async fn get(&mut self, name: String) -> wasmtime::Result<Option<String>> {
        // The front is no actor: the host has nothing to say of it
        // (ADR 0058, section 1.1).
        Ok((!name.starts_with(crate::env::HOST_PREFIX))
            .then(|| self.env.get(&name).cloned())
            .flatten())
    }
}

use wasmkeep_wit::wasmkeep::connect::postgres as pg;

impl wasmkeep_wit::wasmkeep::connect::types::Host for FrontHost {}

impl FrontHost {
    /// One connector call of the front (ADR 0032, section 5): as class
    /// `_front`, on its app's pools, given up with the request's margin
    /// left. A front has no hold and is not checked for one.
    async fn connect(
        &mut self,
        binding: &str,
        work: crate::connect::pool::Work,
        options: &pg::Options,
    ) -> Result<crate::connect::pool::Answer, pg::Error> {
        // Not on a binding whose connection this request holds for a
        // transaction (ADR 0032, section 6).
        self.pg_tx
            .check_plain_call(binding)
            .map_err(crate::connect::Failure::into_wit)?;
        let now = tokio::time::Instant::now();
        let deadline = self
            .deadline
            .saturating_duration_since(now)
            .checked_sub(CALL_MARGIN)
            .map_or(now, |left| now + left);
        let connectors = self.actors.as_ref().map(ActorService::connectors);
        crate::connect::call(connectors, FRONT_CLASS, deadline, binding, work, options).await
    }
}

impl FrontHost {
    /// One Redis call of the front: as [`Self::connect`].
    async fn connect_redis(
        &mut self,
        binding: &str,
        work: crate::connect::pool::Work,
        options: &wit_redis::Options,
    ) -> Result<crate::connect::pool::Answer, crate::connect::Failure> {
        let now = tokio::time::Instant::now();
        let deadline = self
            .deadline
            .saturating_duration_since(now)
            .checked_sub(CALL_MARGIN)
            .map_or(now, |left| now + left);
        let connectors = self.actors.as_ref().map(ActorService::connectors);
        crate::connect::call_redis(connectors, FRONT_CLASS, deadline, binding, work, options).await
    }
}

use wasmkeep_wit::wasmkeep::connect::redis as wit_redis;

use wasmkeep_wit::wasmkeep::connect::mysql as wit_mysql;

impl FrontHost {
    /// One MySQL call of the front: as [`Self::connect`].
    async fn connect_mysql(
        &mut self,
        binding: &str,
        call: crate::connect::mysql::Call,
        options: &wit_mysql::Options,
    ) -> Result<crate::connect::mysql::Answer, wit_mysql::Error> {
        let now = tokio::time::Instant::now();
        let deadline = self
            .deadline
            .saturating_duration_since(now)
            .checked_sub(CALL_MARGIN)
            .map_or(now, |left| now + left);
        let connectors = self.actors.as_ref().map(ActorService::connectors);
        crate::connect::call_mysql(connectors, FRONT_CLASS, deadline, binding, call, options).await
    }
}

impl wit_mysql::Host for FrontHost {
    async fn query(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<wit_mysql::Value>,
        options: wit_mysql::Options,
    ) -> wasmtime::Result<Result<wit_mysql::Rows, wit_mysql::Error>> {
        let call = crate::connect::mysql::Call::Query(wit_mysql::Statement {
            sql,
            params,
            rows: true,
        });
        Ok(self
            .connect_mysql(&binding, call, &options)
            .await
            .map(crate::connect::mysql::rows))
    }

    async fn exec(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<wit_mysql::Value>,
        options: wit_mysql::Options,
    ) -> wasmtime::Result<Result<wit_mysql::Changed, wit_mysql::Error>> {
        let call = crate::connect::mysql::Call::Exec(wit_mysql::Statement {
            sql,
            params,
            rows: false,
        });
        Ok(self
            .connect_mysql(&binding, call, &options)
            .await
            .map(crate::connect::mysql::changed))
    }

    async fn batch(
        &mut self,
        binding: String,
        statements: Vec<wit_mysql::Statement>,
        options: wit_mysql::Options,
    ) -> wasmtime::Result<Result<Vec<wit_mysql::Outcome>, wit_mysql::Error>> {
        let call = crate::connect::mysql::Call::Batch(statements);
        Ok(self
            .connect_mysql(&binding, call, &options)
            .await
            .map(crate::connect::mysql::outcomes))
    }
}

use wasmkeep_wit::wasmkeep::connect::nats as wit_nats;

impl FrontHost {
    /// One NATS call of the front: as [`Self::connect`].
    async fn connect_nats(
        &mut self,
        binding: &str,
        call: crate::connect::nats::Call,
        timeout_ms: Option<u32>,
    ) -> Result<crate::connect::nats::Answer, wit_nats::Error> {
        let now = tokio::time::Instant::now();
        let deadline = self
            .deadline
            .saturating_duration_since(now)
            .checked_sub(CALL_MARGIN)
            .map_or(now, |left| now + left);
        let connectors = self.actors.as_ref().map(ActorService::connectors);
        crate::connect::call_nats(connectors, FRONT_CLASS, deadline, binding, call, timeout_ms)
            .await
    }

    pub(crate) async fn connect_s3(
        &mut self,
        binding: &str,
        call: crate::connect::s3::Call,
        timeout_ms: Option<u32>,
    ) -> Result<crate::connect::s3::Answer, wasmkeep_wit::wasmkeep::connect::s3::Error> {
        let now = tokio::time::Instant::now();
        let deadline = self
            .deadline
            .saturating_duration_since(now)
            .checked_sub(CALL_MARGIN)
            .map_or(now, |left| now + left);
        let connectors = self.actors.as_ref().map(ActorService::connectors);
        crate::connect::s3::call(connectors, FRONT_CLASS, deadline, binding, call, timeout_ms).await
    }
}

impl wit_nats::Host for FrontHost {
    async fn publish(
        &mut self,
        binding: String,
        subject: String,
        headers: Vec<wit_nats::Header>,
        payload: Vec<u8>,
        options: wit_nats::PublishOptions,
    ) -> wasmtime::Result<Result<Option<wit_nats::Ack>, wit_nats::Error>> {
        let call = crate::connect::nats::Call::Publish {
            message: crate::connect::nats::Message {
                subject,
                headers,
                payload,
            },
            jetstream: options.jetstream,
        };
        Ok(self
            .connect_nats(&binding, call, options.timeout_ms)
            .await
            .map(crate::connect::nats::published))
    }

    async fn request(
        &mut self,
        binding: String,
        subject: String,
        headers: Vec<wit_nats::Header>,
        payload: Vec<u8>,
        options: wit_nats::RequestOptions,
    ) -> wasmtime::Result<Result<wit_nats::Reply, wit_nats::Error>> {
        let call = crate::connect::nats::Call::Request(crate::connect::nats::Message {
            subject,
            headers,
            payload,
        });
        Ok(self
            .connect_nats(&binding, call, options.timeout_ms)
            .await
            .map(crate::connect::nats::reply))
    }
}

impl wit_redis::Host for FrontHost {
    async fn command(
        &mut self,
        binding: String,
        args: Vec<Vec<u8>>,
        options: wit_redis::Options,
    ) -> wasmtime::Result<Result<wit_redis::Reply, wit_redis::Error>> {
        let work = crate::connect::pool::Work::Command(args);
        Ok(self
            .connect_redis(&binding, work, &options)
            .await
            .map(crate::connect::reply)
            .map_err(crate::connect::Failure::into_redis))
    }

    async fn pipeline(
        &mut self,
        binding: String,
        commands: Vec<Vec<Vec<u8>>>,
        options: wit_redis::Options,
    ) -> wasmtime::Result<
        Result<
            Vec<Result<wit_redis::Reply, String>>,
            wasmkeep_wit::wasmkeep::connect::types::ConnectError,
        >,
    > {
        let work = crate::connect::pool::Work::Pipeline(commands);
        Ok(self
            .connect_redis(&binding, work, &options)
            .await
            .map(crate::connect::replies)
            .map_err(crate::connect::Failure::into_connect))
    }

    async fn atomic(
        &mut self,
        binding: String,
        commands: Vec<Vec<Vec<u8>>>,
        options: wit_redis::Options,
    ) -> wasmtime::Result<
        Result<
            Vec<Result<wit_redis::Reply, String>>,
            wasmkeep_wit::wasmkeep::connect::types::ConnectError,
        >,
    > {
        let work = crate::connect::pool::Work::Atomic(commands);
        Ok(self
            .connect_redis(&binding, work, &options)
            .await
            .map(crate::connect::replies)
            .map_err(crate::connect::Failure::into_connect))
    }
}

impl pg::Host for FrontHost {
    async fn query(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<pg::Value>,
        options: pg::Options,
    ) -> wasmtime::Result<Result<pg::Rows, pg::Error>> {
        let work = crate::connect::pool::Work::Query(crate::connect::statement(sql, params, true));
        Ok(self
            .connect(&binding, work, &options)
            .await
            .map(crate::connect::rows))
    }

    async fn exec(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<pg::Value>,
        options: pg::Options,
    ) -> wasmtime::Result<Result<u64, pg::Error>> {
        let work = crate::connect::pool::Work::Exec(crate::connect::statement(sql, params, false));
        Ok(self
            .connect(&binding, work, &options)
            .await
            .map(crate::connect::changed))
    }

    async fn batch(
        &mut self,
        binding: String,
        statements: Vec<pg::Statement>,
        options: pg::Options,
    ) -> wasmtime::Result<Result<Vec<pg::Outcome>, pg::Error>> {
        let work = crate::connect::pool::Work::Batch(statements);
        Ok(self
            .connect(&binding, work, &options)
            .await
            .map(crate::connect::outcomes))
    }
}

/// Calls from the fronts of a node waiting on each actor, for the
/// per-actor bound, and in all, for the node's bound (ADR 0025). An entry
/// goes at zero: names come from URLs.
#[derive(Debug, Default)]
struct Waits(Mutex<WaitCounts>);

#[derive(Debug, Default)]
struct WaitCounts {
    per_actor: HashMap<ActorAddress, usize>,
    total: usize,
}

/// The bounds a front's call waits under.
#[derive(Debug, Clone, Copy)]
struct Bounds {
    /// Calls waiting on one actor (a quarter of the slots, ADR 0023).
    per_actor: usize,
    /// Calls waiting from the node's fronts in all: the slots, as many as
    /// one call per request allows, so that batches (ADR 0025) hold no
    /// more of the actors' instances than single calls could.
    per_node: usize,
}

impl Waits {
    /// One more call waiting on `target`, unless a bound is reached: then
    /// the failure the call gets.
    fn enter(
        waits: &Arc<Self>,
        target: &ActorAddress,
        bounds: Bounds,
    ) -> Result<Waiting, &'static str> {
        let mut counts = waits.0.lock().unwrap_or_else(|p| p.into_inner());
        if counts.total >= bounds.per_node {
            return Err(BUSY_NODE);
        }
        let n = counts.per_actor.entry(target.clone()).or_default();
        if *n >= bounds.per_actor {
            if *n == 0 {
                counts.per_actor.remove(target);
            }
            return Err(BUSY);
        }
        *n += 1;
        counts.total += 1;
        Ok(Waiting {
            waits: Arc::clone(waits),
            target: target.clone(),
        })
    }
}

/// A call counted in [`Waits`] until dropped.
struct Waiting {
    waits: Arc<Waits>,
    target: ActorAddress,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut counts = self.waits.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(n) = counts.per_actor.get_mut(&self.target) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.per_actor.remove(&self.target);
            }
            counts.total = counts.total.saturating_sub(1);
        }
    }
}

/// A slot held while one front instance lives; the gauge counts them.
struct Slot(
    #[allow(dead_code, reason = "held for its drop")] tokio::sync::OwnedSemaphorePermit,
    /// Its app's place in the process's front reservations (ADR 0038).
    #[allow(dead_code, reason = "held for its drop")]
    Option<crate::shares::SharePermit>,
);

impl Slot {
    fn new(
        permit: tokio::sync::OwnedSemaphorePermit,
        share: Option<crate::shares::SharePermit>,
    ) -> Self {
        METRICS
            .front_slots_in_use
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self(permit, share)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        METRICS
            .front_slots_in_use
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// One version of a front: its component, linked and pre-instantiated, and
/// the values it reads. Built with no lock held ([`FrontVersion::link`]),
/// then put in place with [`HttpComponent::set_version`], or by the actor
/// service with the classes of a deployed version.
pub(crate) struct FrontVersion {
    pre: ProxyPre<FrontHost>,
    /// What `env.get` reads: the three layers merged.
    env: Arc<crate::env::Vars>,
    /// The version's deployed configuration, kept so a secrets change can
    /// rebuild `env` without a deploy (ADR 0016).
    pub(crate) config: Arc<crate::env::Vars>,
    /// Names `env` must hold (`--front-requires`): while one is missing,
    /// the front is not instantiated.
    pub(crate) requires: Arc<std::collections::BTreeSet<String>>,
    /// Whether a missing required name was already logged for these
    /// values (once, not per request).
    warned: Arc<std::sync::atomic::AtomicBool>,
}

/// The actor world's exports, which a front never has: a component with
/// one is an actor given as a front by mistake (ADR 0023).
const ACTOR_EXPORTS: [&str; 5] = [
    "on-init",
    "on-alarm",
    "on-websocket-open",
    "on-websocket-message",
    "on-websocket-close",
];

impl FrontVersion {
    /// Links `component` against the front linker: WASI 0.2 (inert),
    /// `wasi:http`, `actors` and `env`; checks that it exports the incoming
    /// handler and none of the actor world's `on-*` functions. A component
    /// importing anything else (an actor's `storage`, say) does not link.
    pub(crate) fn link(
        runtime: &Runtime,
        component: &Component,
        env: Arc<crate::env::Vars>,
    ) -> Result<Self, Error> {
        let ty = component.component_type();
        if let Some((name, _)) = ty
            .exports(runtime.engine())
            .find(|(name, _)| ACTOR_EXPORTS.contains(name))
        {
            return Err(Error::NotAFront(format!(
                "it exports {name}, an actor's function: give actors with --actor CLASS=PATH"
            )));
        }
        // The front's WASI 0.3 linker is not built (ADR 0048, section 9).
        if let Some((name, _)) = ty
            .imports(runtime.engine())
            .chain(ty.exports(runtime.engine()))
            .find(|(name, _)| wasmkeep_runtime::is_wasi_0_3(name))
        {
            return Err(Error::NotAFront(format!(
                "it imports or exports {name}: a front built for WASI 0.3 is not supported yet \
                 (only actor classes, docs/build/wasi-0-3.md); build the front for WASI 0.2"
            )));
        }
        let mut linker = Linker::<FrontHost>::new(runtime.engine());
        wasmtime_wasi::p2::add_to_linker_async(&mut linker).map_err(Error::linker)?;
        wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker)
            .map_err(Error::linker)?;
        // Interface by interface: the world's own `add_to_linker` would
        // define `wasi:io` again, which `blobs` uses and WASI linked above.
        {
            use wasmkeep_wit::wasmkeep::actor::{actors, blobs, calls, env};
            fn get(h: &mut FrontHost) -> &mut FrontHost {
                h
            }
            actors::add_to_linker::<FrontHost, HasSelf<FrontHost>>(&mut linker, get)
                .map_err(Error::linker)?;
            calls::add_to_linker::<FrontHost, HasSelf<FrontHost>>(&mut linker, get)
                .map_err(Error::linker)?;
            env::add_to_linker::<FrontHost, HasSelf<FrontHost>>(&mut linker, get)
                .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::actor::webhook::add_to_linker::<FrontHost, HasSelf<FrontHost>>(
                &mut linker,
                get,
            )
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::actor::http_stream::add_to_linker::<
                FrontHost,
                HasSelf<FrontHost>,
            >(&mut linker, get)
            .map_err(Error::linker)?;
            blobs::add_to_linker::<FrontHost, HasSelf<FrontHost>>(&mut linker, get)
                .map_err(Error::linker)?;
            // Connectors (ADR 0032): the app's connections listed for
            // `_front`.
            wasmkeep_wit::wasmkeep::connect::types::add_to_linker::<FrontHost, HasSelf<FrontHost>>(
                &mut linker,
                get,
            )
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::connect::postgres::add_to_linker::<
                FrontHost,
                HasSelf<FrontHost>,
            >(&mut linker, get)
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::connect::redis::add_to_linker::<FrontHost, HasSelf<FrontHost>>(
                &mut linker,
                get,
            )
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::connect::mysql::add_to_linker::<FrontHost, HasSelf<FrontHost>>(
                &mut linker,
                get,
            )
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::connect::nats::add_to_linker::<FrontHost, HasSelf<FrontHost>>(
                &mut linker,
                get,
            )
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::connect::s3::add_to_linker::<FrontHost, HasSelf<FrontHost>>(
                &mut linker,
                get,
            )
            .map_err(Error::linker)?;
            wasmkeep_wit::wasmkeep::connect::postgres_transactions::add_to_linker::<
                FrontHost,
                HasSelf<FrontHost>,
            >(&mut linker, get)
            .map_err(Error::linker)?;
        }
        let instance_pre = runtime
            .instantiate_pre(&linker, component)
            .map_err(Error::not_http)?;
        let pre =
            ProxyPre::new(instance_pre).map_err(|e| Error::not_http(e.into_boxed_dyn_error()))?;
        Ok(Self {
            pre,
            env,
            config: Arc::default(),
            requires: Arc::default(),
            warned: Arc::default(),
        })
    }

    /// This version with these values: `env` (the three layers merged),
    /// the deployed `config` it was built from, and the names it requires.
    /// A missing name is logged again.
    pub(crate) fn with_values(
        &self,
        env: Arc<crate::env::Vars>,
        config: Arc<crate::env::Vars>,
        requires: Arc<std::collections::BTreeSet<String>>,
    ) -> Self {
        Self {
            pre: self.pre.clone(),
            env,
            config,
            requires,
            warned: Arc::default(),
        }
    }

    /// What `env.get` reads.
    pub(crate) fn env(&self) -> &Arc<crate::env::Vars> {
        &self.env
    }

    /// Whether a required name is not set; the first time, logs which
    /// (names only, never to the client: the port faces the public).
    fn unconfigured(&self) -> bool {
        let missing: Vec<&str> = self
            .requires
            .iter()
            .filter(|n| !self.env.contains_key(*n))
            .map(String::as_str)
            .collect();
        if missing.is_empty() {
            return false;
        }
        if !self.warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            crate::traces::error!(actor = FRONT_CLASS, variables = %missing.join(", "), "required values are not set: the front answers 503 (set them with `wasmkeep secrets set --front NAME`, or stop requiring them (`requires` in wasmkeep.toml, or `--front-requires` without a project file))");
        }
        true
    }
}

/// Checks that `component` is a valid front, without serving it: that it
/// links (see [`FrontVersion::link`]) and instantiates once against the
/// front linker, its start functions run (ADR 0023). What `wasmkeep
/// deploy --front` checks before it writes anything. It runs without
/// values: required names do not hold it back, and a front must
/// instantiate before they are set.
///
/// # Errors
/// Why it is not one.
pub(crate) async fn validate(runtime: &Runtime, component: &Component) -> Result<(), Error> {
    let front = HttpComponent::new(runtime.clone(), component)?;
    let Some(version) = front.current() else {
        return Ok(());
    };
    front.instantiate(&version).await.map_err(|e| {
        // The cause, without the backtrace lines around it.
        Error::NotAFront(format!(
            "it does not instantiate against the front linker (a start function \
                 trapped, or it needs more than a node's limits): {}",
            e.root_cause()
        ))
    })
}

/// Where a node keeps the front its deployed version brings: `None`
/// while the version has none (requests answer 404). Shared by the actor
/// service, which swaps it with the classes, and the [`HttpComponent`]
/// serving it.
pub(crate) type FrontSlot = Arc<RwLock<Option<Arc<FrontVersion>>>>;

/// Front selected together with ingress policies under the class publication lock.
#[derive(Clone)]
pub(crate) struct IngressFront(pub(crate) Option<Arc<FrontVersion>>);

/// A deployed version's front, as a node loads it (ADR 0023): the
/// compiled component, its deployed configuration and the names it
/// requires. Its `Debug` shows names, never a value.
#[derive(Clone)]
pub struct DeployedFront {
    /// The compiled component.
    pub component: Component,
    /// Its deployed plain configuration (`--front-config`).
    pub config: crate::env::Vars,
    /// The names it requires among its values (`--front-requires`).
    pub requires: std::collections::BTreeSet<String>,
}

impl std::fmt::Debug for DeployedFront {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeployedFront")
            .field("config", &self.config.keys().collect::<Vec<_>>())
            .field("requires", &self.requires)
            .finish_non_exhaustive()
    }
}

/// The front: a `wasi:http/proxy` component (any plain one is a valid
/// front), with the node's limits. Each request gets a fresh instance.
/// Cheap to clone; clones share the slots and the version.
#[derive(Clone)]
pub struct HttpComponent {
    runtime: Runtime,
    /// The version requests start on; one in flight keeps its own.
    /// `None` while the deployed version has no front: 404.
    version: FrontSlot,
    egress: Arc<crate::egress::EgressPolicy>,
    /// Where instances' stdout and stderr go.
    guest_log: crate::guest_log::GuestLog,
    /// Wall-clock limit per request, including streaming the response
    /// and waiting on I/O (a slow client must not hold an instance).
    pub(crate) wall: Duration,
    /// CPU time per request (`--front-cpu-budget-ms`).
    cpu_budget: Duration,
    /// Requests running at once (`--max-front-requests`).
    slots: Arc<tokio::sync::Semaphore>,
    max_requests: usize,
    /// Calls waiting on each actor, for the per-actor bound.
    waits: Arc<Waits>,
    /// The bound on the WARN lines of failed requests.
    warns: Arc<crate::warn_limit::WarnLimit>,
    /// The process's front reservations shared between its apps, and this
    /// front's app (ADR 0038, section 8): a request beyond the app's share
    /// is refused as busy, never waited for.
    pub(crate) share: Option<(Arc<crate::shares::Shares>, Arc<str>)>,
}

impl std::fmt::Debug for HttpComponent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpComponent")
            .field("max_requests", &self.max_requests)
            .finish_non_exhaustive()
    }
}

impl HttpComponent {
    /// Links `component` as a front (see [`FrontVersion::link`]): WASI
    /// 0.2 and `wasi:http`, plus `actors` and `env`.
    pub fn new(runtime: Runtime, component: &Component) -> Result<Self, Error> {
        let version = FrontVersion::link(&runtime, component, Arc::default())?;
        let pool = usize::try_from(runtime.max_instances()).unwrap_or(usize::MAX);
        // Alone on its node, the front has the whole pool, as before it had
        // its own slots; beside actors, size it (`with_max_requests`).
        let max_requests = pool.max(1);
        Ok(Self {
            runtime,
            version: Arc::new(RwLock::new(Some(Arc::new(version)))),
            egress: Arc::default(),
            guest_log: crate::guest_log::GuestLog::default(),
            wall: Duration::from_secs(30),
            cpu_budget: DEFAULT_CPU_BUDGET,
            slots: Arc::new(tokio::sync::Semaphore::new(max_requests)),
            max_requests,
            waits: Arc::default(),
            warns: crate::warn_limit::WarnLimit::new("front request failed"),
            share: None,
        })
    }

    /// The front of the version `actors` follows (`serve --app`, ADR
    /// 0023): none until a deployed version brings one, then each version's
    /// as the service swaps it in with the classes. The slots and the
    /// counters stay across versions.
    pub fn deployed(actors: &ActorService) -> Self {
        let runtime = actors.runtime().clone();
        let pool = usize::try_from(runtime.max_instances()).unwrap_or(usize::MAX);
        let max_requests = crate::fds::default_front_requests(pool).max(1);
        Self {
            runtime,
            version: actors.front_slot(),
            egress: {
                let mut policy = crate::egress::EgressPolicy::default();
                policy.trial = actors.is_trial();
                Arc::new(policy)
            },
            guest_log: crate::guest_log::GuestLog::default(),
            wall: Duration::from_secs(30),
            cpu_budget: DEFAULT_CPU_BUDGET,
            slots: Arc::new(tokio::sync::Semaphore::new(max_requests)),
            max_requests,
            waits: Arc::default(),
            warns: crate::warn_limit::WarnLimit::new("front request failed"),
            share: None,
        }
    }

    /// This front's app's place in the process's front reservations, if it
    /// shares them: `Err` when the app is past its share.
    pub(crate) fn take_share(&self) -> Result<Option<crate::shares::SharePermit>, ()> {
        match &self.share {
            None => Ok(None),
            Some((shares, app)) => shares.try_acquire(app, 1).map(Some).ok_or(()),
        }
    }

    /// Lets the component's outbound HTTP reach what `policy` allows (by
    /// default: public addresses only).
    #[must_use]
    pub fn with_egress(mut self, mut policy: crate::egress::EgressPolicy) -> Self {
        policy.trial |= self.egress.trial;
        self.egress = Arc::new(policy);
        self
    }

    /// Logs what the component prints within `log`'s limits (by default
    /// [`crate::guest_log::DEFAULT_RATE`] lines a second per instance).
    #[must_use]
    pub fn with_guest_log(mut self, log: crate::guest_log::GuestLog) -> Self {
        self.guest_log = log;
        self
    }

    /// The front's CPU time per request (by default
    /// [`DEFAULT_CPU_BUDGET`]), apart from the actors' budget.
    #[must_use]
    pub fn with_cpu_budget(mut self, budget: Duration) -> Self {
        self.cpu_budget = budget;
        self
    }

    /// Front requests running at once on this node (at least 1; by default
    /// the whole instance pool, for a node without actors). Past it a
    /// request gets 503 with `Retry-After: 1`, without an instance. Beside
    /// actors, give this and the actor service the same number
    /// ([`crate::ActorConfig::max_front_requests`], by default
    /// [`crate::fds::default_front_requests`]), so the slots are always
    /// free in the pool.
    #[must_use]
    pub fn with_max_requests(mut self, n: usize) -> Self {
        let n = n.max(1);
        self.max_requests = n;
        self.slots = Arc::new(tokio::sync::Semaphore::new(n));
        self
    }

    /// The front's values from this node (`--front-env`), read with
    /// `env.get`, for a front given on the command line. A deployed front
    /// takes them from [`crate::ActorConfig::front_env`] instead, merged
    /// over its deployed configuration and secrets.
    #[must_use]
    pub fn with_env(self, vars: crate::env::Vars) -> Self {
        {
            let mut version = self.version.write().unwrap_or_else(|p| p.into_inner());
            if let Some(v) = version.as_ref() {
                *version = Some(Arc::new(v.with_values(
                    Arc::new(vars),
                    Arc::clone(&v.config),
                    Arc::clone(&v.requires),
                )));
            }
        }
        self
    }

    /// Whether a front is in place (a deployed version may have none).
    pub fn has_version(&self) -> bool {
        self.version
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }

    /// Front requests running at once at most.
    pub fn max_requests(&self) -> usize {
        self.max_requests
    }

    fn current(&self) -> Option<Arc<FrontVersion>> {
        self.version
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn host(&self, actors: Option<&ActorService>, env: Arc<crate::env::Vars>) -> FrontHost {
        FrontHost {
            wasi: self.guest_log.wasi(
                actors.map_or_else(
                    || "default/default".to_owned(),
                    |a| {
                        let id = a.metrics_identity();
                        format!("{}/{}", id.tenant, id.app)
                    },
                ),
                FRONT_CLASS.to_owned(),
            ),
            http: crate::guest_tables::http_ctx(),
            table: crate::guest_tables::resource_table(),
            egress: crate::egress::EgressHooks::new(Arc::clone(&self.egress)),
            tenant: actors.map_or_else(|| "default".to_owned(), |a| a.tenant().to_owned()),
            app: front_app(actors),
            actors: actors.cloned(),
            env,
            deadline: tokio::time::Instant::now() + self.wall,
            waits: Arc::clone(&self.waits),
            bounds: Bounds {
                per_actor: (self.max_requests / 4).max(1),
                per_node: self.max_requests,
            },
            blob: crate::blobs::host::Caller::new(
                actors.and_then(ActorService::blobs),
                crate::blobs::Namespace::front(),
                crate::blobs::host::Gate::Free,
            ),
            pg_tx: crate::connect::pg_tx::EventTransactions::default(),
        }
    }

    /// Creates and drops one instance without calling it: proves the
    /// component instantiates (start functions, pool capacity) and is the
    /// per-request instantiation cost, minus the request itself.
    pub async fn instantiate_once(&self) -> Result<(), Error> {
        let Some(version) = self.current() else {
            return Ok(());
        };
        self.instantiate(&version)
            .await
            .map_err(|e| Error::not_http(e.into_boxed_dyn_error()))
    }

    /// The check `serve` makes at start: [`Self::instantiate_once`], unless
    /// there is nothing to check or it would not say what requests see.
    /// `Ok(false)`: not checked, because no version brings a front, or
    /// because the front is unconfigured (a required value not set, or the
    /// app's secrets, from `actors`, not open): requests do not run it
    /// then (503), and instantiating it without its values would test
    /// something else (ADR 0023).
    pub async fn check_instantiates(&self, actors: Option<&ActorService>) -> Result<bool, Error> {
        let Some(version) = self.current() else {
            return Ok(false);
        };
        if version.unconfigured() || actors.is_some_and(ActorService::secrets_blocked) {
            return Ok(false);
        }
        self.instantiate(&version)
            .await
            .map(|()| true)
            .map_err(|e| Error::not_http(e.into_boxed_dyn_error()))
    }

    async fn instantiate(&self, version: &FrontVersion) -> wasmtime::Result<()> {
        let mut store = self.runtime.new_async_store_with_budget(
            self.host(None, Arc::clone(&version.env)),
            self.cpu_budget,
        );
        tokio::time::timeout(self.wall, version.pre.instantiate_async(&mut store))
            .await
            .map_err(|_| {
                wasmtime::format_err!(
                    "front validation exceeded the {:?} wall-clock limit; retry",
                    self.wall
                )
            })?
            .map(drop)
    }

    /// Handles one request in a fresh instance, without the node's actors.
    /// Guest failures (traps, no response set) become a 500 response,
    /// never an error for the caller.
    pub async fn handle(&self, req: Request<Incoming>) -> Response<HyperOutgoingBody> {
        self.serve(req, None).await
    }

    /// Handles one request, its calls reaching `actors`.
    pub(crate) async fn serve<B>(
        &self,
        mut req: Request<B>,
        actors: Option<&ActorService>,
    ) -> Response<HyperOutgoingBody>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        let started = Instant::now();
        // Counted under the front's app (ADR 0038, section 9).
        let app = front_app(actors);
        // The version admitted with its policy, even if a deploy has since landed.
        let pinned = req.extensions_mut().remove::<IngressFront>();
        let selected = if actors.is_some_and(|a| Arc::ptr_eq(&self.version, &a.front_slot())) {
            pinned.map_or_else(|| self.current(), |s| s.0)
        } else {
            self.current()
        };
        let Some(version) = selected else {
            return text_response(StatusCode::NOT_FOUND, "not found\n");
        };
        // A required value not set, or the app's secrets not open: not
        // instantiated, and nothing said to the client of why (ADR 0023).
        if version.unconfigured() || actors.is_some_and(ActorService::secrets_blocked) {
            outcome(&app, "unconfigured");
            return unavailable("this node cannot serve the app now; retry\n");
        }
        // Past its slots, the front is not instantiated.
        let Ok(permit) = Arc::clone(&self.slots).try_acquire_owned() else {
            outcome(&app, "busy");
            return busy();
        };
        let Ok(share) = self.take_share() else {
            outcome(&app, "busy");
            return busy();
        };
        let slot = Slot::new(permit, share);
        strip_wasmkeep_headers(req.headers_mut());
        // A channel's `sub` (ADR 0050): a request the host built, never a
        // client's (the extension cannot come from the wire).
        let sub = req.extensions_mut().remove::<crate::channels::SubRequest>();
        // A WebSocket upgrade: kept aside, for a hand-off (ADR 0027), and
        // marked for the front after the strip, so only the host sets it.
        let mut upgrade = match sub {
            Some(_) => None,
            None => Upgrade::take(&mut req),
        };
        // A client's handshake offering channels, on a node that has them
        // on: the front may accept it as a channel socket (ADR 0050).
        let offered = upgrade
            .as_ref()
            .is_some_and(|u| crate::channels::offered(&u.headers));
        let channels = offered && actors.is_some_and(|a| a.channel_limits().on());
        if offered && !channels {
            crate::metrics::channel_handshake("off");
        }
        let peer = req.extensions().get::<crate::http::PeerAddress>().copied();
        let mark = if sub.is_some() {
            Some("channel")
        } else if channels {
            Some("channels")
        } else {
            upgrade.as_ref().map(|_| "websocket")
        };
        if let Some(mark) = mark {
            req.headers_mut().insert(
                crate::cluster::UPGRADE_MARK,
                hyper::header::HeaderValue::from_static(mark),
            );
        }
        let head = req.method() == hyper::Method::HEAD;
        let took = Arc::clone(&app);
        let observe = move || crate::metrics::front_request_took(&took, started.elapsed());
        // A channel socket records the deploy that accepted it, not the one
        // serving when it is set up: a deploy landing while this version
        // runs then tells the socket `going`, as one landing later would.
        let accepted_by = Arc::clone(&version.config);
        match self.try_handle(req, actors, slot, version).await {
            Ok((mut response, running)) => {
                // wasmtime-wasi-http lets a guest set any status: never an
                // upgrade, nor any other informational answer. Dropping
                // `running` stops the instance.
                if response.status().is_informational() {
                    if self.warns.allow(&app, "no_response") {
                        crate::traces::warn!(
                            status = response.status().as_u16(),
                            "front answered with an informational status"
                        );
                    }
                    running.abort.silence();
                    drop(running);
                    outcome(&app, "no_response");
                    observe();
                    return internal_error();
                }
                // A `sub`'s answer: the front's hand-off opens the
                // channel's leg; any other answer refuses it, its status
                // and `Retry-After` kept, its body not read.
                if let Some(sub) = sub {
                    let handoff = HandOff::read(response.headers());
                    running.abort.silence();
                    drop(running);
                    observe();
                    return match (handoff, actors) {
                        (Ok(Some(to)), Some(actors)) => {
                            outcome(&app, "handoff");
                            // One channel per actor on a socket, claimed
                            // before anything is opened.
                            if !sub.0.claim(&to.class, &to.name) {
                                let mut r = text_response(
                                    StatusCode::CONFLICT,
                                    "the socket has a channel on this actor\n",
                                );
                                r.headers_mut().insert(
                                    hyper::header::RETRY_AFTER,
                                    hyper::header::HeaderValue::from_static("1"),
                                );
                                return r;
                            }
                            let Ok(mut leg) = Request::builder()
                                .method(hyper::Method::GET)
                                .uri(&to.path)
                                .body(())
                            else {
                                return internal_error();
                            };
                            *leg.headers_mut() = sub.0.headers.clone();
                            if let Some(peer) = sub.0.peer {
                                leg.extensions_mut().insert(peer);
                            }
                            if sub.0.charged {
                                leg.extensions_mut().insert(crate::cluster::IngressCharged);
                            }
                            leg.extensions_mut().insert(sub);
                            actors.hand_off(&to.class, &to.name, leg).await
                        }
                        (Ok(Some(_)), None) => {
                            text_response(StatusCode::NOT_FOUND, "no such actor class\n")
                        }
                        (Err(why), _) => {
                            if self.warns.allow(&app, "no_response") {
                                crate::traces::warn!(
                                    reason = why,
                                    "front answered a broken hand-off"
                                );
                            }
                            outcome(&app, "no_response");
                            internal_error()
                        }
                        (Ok(None), _) => {
                            outcome(&app, "ok");
                            let mut r = text_response(response.status(), "");
                            if let Some(a) = response.headers().get(hyper::header::RETRY_AFTER) {
                                r.headers_mut()
                                    .insert(hyper::header::RETRY_AFTER, a.clone());
                            }
                            r
                        }
                    };
                }
                // A handshake marked `channels`: the front's accept makes it
                // a channel socket; a hand-off is a broken answer; anything
                // else is the client's answer, with no protocol selected.
                if channels && let Some(actors) = actors {
                    let handoff = HandOff::read(response.headers());
                    let accept = crate::channels::Accept::read(response.headers());
                    match (handoff, accept) {
                        (Ok(None), Ok(None)) => crate::metrics::channel_handshake("refused"),
                        (Ok(None), Ok(Some(accept))) => {
                            running.abort.silence();
                            drop(running);
                            observe();
                            // A draining node takes no new channel socket
                            // (ADR 0050, section 8): only where the front
                            // would have accepted one.
                            if actors.channels_draining() {
                                outcome(&app, "ok");
                                crate::metrics::channel_handshake("draining");
                                let mut r = unavailable("node draining; reconnect\n");
                                r.headers_mut().insert(
                                    hyper::header::RETRY_AFTER,
                                    hyper::header::HeaderValue::from_static("1"),
                                );
                                return r;
                            }
                            outcome(&app, "handoff");
                            let Some(upgrade) = upgrade.take() else {
                                return internal_error();
                            };
                            let Some(key) = upgrade
                                .headers
                                .get(hyper::header::SEC_WEBSOCKET_KEY)
                                .cloned()
                            else {
                                return internal_error();
                            };
                            // Only the service's own front is compared with
                            // its deploys; another front has none.
                            let deploy = if Arc::ptr_eq(&self.version, &actors.front_slot()) {
                                Some(accepted_by)
                            } else {
                                actors.front_deploy()
                            };
                            let handshake = crate::channels::socket_handshake(
                                &upgrade.headers,
                                accept,
                                peer,
                                actors,
                                deploy,
                            );
                            return crate::channels::accept_socket(
                                &key,
                                upgrade.on_upgrade,
                                self.clone(),
                                actors.clone(),
                                handshake,
                            );
                        }
                        (handoff, accept) => {
                            let why = handoff
                                .err()
                                .or(accept.err())
                                .unwrap_or("a hand-off answered to a channel handshake");
                            if self.warns.allow(&app, "no_response") {
                                crate::traces::warn!(
                                    reason = why,
                                    "front answered a broken channel accept"
                                );
                            }
                            running.abort.silence();
                            drop(running);
                            outcome(&app, "no_response");
                            observe();
                            return internal_error();
                        }
                    }
                }
                // Honoured only on an upgrade the host marked.
                if let Some(upgrade) = upgrade.filter(|_| !channels) {
                    match HandOff::read(response.headers()) {
                        Ok(None) => {}
                        Ok(Some(to)) => {
                            // Its slot goes back now: the socket opens
                            // without the front's instance.
                            running.abort.silence();
                            drop(running);
                            drop(response);
                            outcome(&app, "handoff");
                            observe();
                            return match actors {
                                Some(actors) => match upgrade.request(&to.path) {
                                    Some(req) => actors.hand_off(&to.class, &to.name, req).await,
                                    None => internal_error(),
                                },
                                None => {
                                    text_response(StatusCode::NOT_FOUND, "no such actor class\n")
                                }
                            };
                        }
                        Err(why) => {
                            if self.warns.allow(&app, "no_response") {
                                crate::traces::warn!(
                                    reason = why,
                                    "front answered a broken hand-off"
                                );
                            }
                            running.abort.silence();
                            drop(running);
                            outcome(&app, "no_response");
                            observe();
                            return internal_error();
                        }
                    }
                }
                strip_wasmkeep_headers(response.headers_mut());
                // From here the instance's own end says how the request
                // went: a cut while the body streams is not `ok`.
                let Running {
                    mut abort,
                    answers,
                    sent,
                } = running;
                let _ = sent.send(());
                // The client has its whole answer once the declared length
                // went out, or at once when the answer has no body: hyper
                // may then drop the body without reading it to its end.
                let status = response.status();
                let left = if head
                    || status == StatusCode::NO_CONTENT
                    || status == StatusCode::NOT_MODIFIED
                {
                    Some(0)
                } else {
                    response
                        .headers()
                        .get(hyper::header::CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                };
                if left == Some(0) {
                    abort.disarm();
                }
                response.map(|body| {
                    Timed {
                        inner: body,
                        observe: Some(Box::new(observe)),
                        abort,
                        run: answers,
                        left,
                    }
                    .boxed_unsync()
                })
            }
            Err(e) => {
                // The pool had no instance (it keeps the front's slots, so
                // this is brief): as busy as no slot.
                if e.downcast_ref::<wasmtime::PoolConcurrencyLimitError>()
                    .is_some()
                {
                    outcome(&app, "busy");
                    observe();
                    if self.warns.allow(&app, "busy") {
                        crate::traces::warn!(
                            error = %crate::warn_limit::error_chain(&e),
                            "front request: no instance free"
                        );
                    }
                    return busy();
                }
                let reason = reason(&e);
                outcome(&app, reason);
                observe();
                if self.warns.allow(&app, reason) {
                    log_table_full(&e);
                    crate::traces::warn!(
                        reason,
                        error = %crate::warn_limit::error_chain(&e),
                        "front request failed"
                    );
                }
                internal_error()
            }
        }
    }

    async fn try_handle<B>(
        &self,
        req: Request<B>,
        actors: Option<&ActorService>,
        slot: Slot,
        version: Arc<FrontVersion>,
    ) -> wasmtime::Result<(Response<HyperOutgoingBody>, Running)>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        let mut req = req;
        let mut trace = crate::traces::Span::child("front");
        trace.inject(&mut req);
        let usage = crate::metrics::usage::for_service(actors);
        let mut host = self.host(actors, Arc::clone(&version.env));
        host.egress = host.egress.with_usage(usage);
        let (mut store, meter) = self.runtime.new_counted_async_store(
            host,
            self.cpu_budget,
            Arc::clone(&usage.front_ns),
        );
        let (sender, receiver) = tokio::sync::oneshot::channel();
        // The client's trailers lose the host's range as its headers did.
        let req = req.map(|body| body.map_frame(strip_wasmkeep_trailers as fn(_) -> _));
        let req = store
            .data_mut()
            .http()
            .new_incoming_request(Scheme::Http, CappedBody::of(req))?;
        let out = store.data_mut().http().new_response_outparam(sender)?;
        let pre = version.pre.clone();
        // Said once the response went to the client: the instance's end is
        // then the request's outcome. Dropped otherwise.
        let (sent, was_sent) = tokio::sync::oneshot::channel::<()>();
        // Whoever counts the request first: the instance's end, or the
        // client leaving before the end of its answer.
        let counted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let counts = Arc::clone(&counted);
        let app = front_app(actors);
        let its_app = Arc::clone(&app);
        let warns = Arc::clone(&self.warns);

        // The guest may keep streaming the body after it has set the
        // response, so it runs in its own task, which holds the slot for as
        // long as the instance lives.
        let wall = self.wall;
        let (ending, answers) = crate::http::ending::Run::begins();
        let task = tokio::task::spawn(async move {
            trace
                .run(async move {
                    let _slot = slot;
                    // Dropped with this future, so before the store.
                    let run = async {
                        let ending = ending;
                        let proxy = pre.instantiate_async(&mut store).await?;
                        proxy
                            .wasi_http_incoming_handler()
                            .call_handle(&mut store, req, out)
                            .await?;
                        ending.ended_well();
                        Ok(())
                    };
                    // Past the wall the instance is dropped, which also ends a
                    // response still streaming.
                    let result = tokio::time::timeout(wall, run)
                        .await
                        .unwrap_or_else(|_| Err(WallExceeded(wall).into()));
                    // Its guest work, instantiation included, whatever its end
                    // (not when the client left first: the task is aborted then).
                    if crate::traces::recording() {
                        crate::traces::attribute("cpu_seconds", meter.used().as_secs_f64());
                        crate::traces::attribute(
                            "outcome",
                            result.as_ref().map_or_else(|e| reason(e), |_| "ok"),
                        );
                    }
                    crate::metrics::front_request_work(&app, meter.used(), meter.fuel_used(&store));
                    drop(store);
                    if was_sent.await.is_ok()
                        && !counts.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        match &result {
                            Ok(()) => outcome(&app, "ok"),
                            Err(e) => {
                                let reason = reason(e);
                                outcome(&app, reason);
                                if warns.allow(&app, reason) {
                                    log_table_full(e);
                                    crate::traces::warn!(
                                        reason,
                                        error = %crate::warn_limit::error_chain(e),
                                        "front request failed after its response began"
                                    );
                                }
                            }
                        }
                    }
                    result
                })
                .await
        });
        // A client that leaves before the answer stops the instance, and
        // frees its slot.
        let abort = AbortOnDrop {
            task: Some(task.abort_handle()),
            app: its_app,
            counted,
        };

        let Ok(received) = tokio::time::timeout(wall, receiver).await else {
            abort.silence();
            return Err(WallExceeded(wall).into());
        };
        // Every failure below is counted by the caller.
        match received {
            Ok(Ok(response)) => Ok((
                answers.answer(response),
                Running {
                    abort,
                    sent,
                    answers,
                },
            )),
            Ok(Err(code)) => {
                abort.silence();
                Err(NoResponse(format!("guest answered an error: {code}")).into())
            }
            // The sender was dropped with the store: the guest returned or
            // trapped without setting a response.
            Err(_) => {
                abort.silence();
                drop(sent);
                let cause = match task.await {
                    Ok(Ok(())) => NoResponse("guest returned without a response".into()).into(),
                    Ok(Err(e)) => e,
                    Err(join) => join.into(),
                };
                Err(cause.context("guest did not set a response"))
            }
        }
    }
}

/// The front's answer naming the actor a WebSocket goes to (ADR 0027).
pub(crate) const HANDOFF_CLASS: &str = "x-wasmkeep-handoff-class";
/// The name, percent-encoded.
pub(crate) const HANDOFF_NAME: &str = "x-wasmkeep-handoff-name";
/// The path and query `on-websocket-open` sees.
pub(crate) const HANDOFF_PATH: &str = "x-wasmkeep-handoff-path";

/// A client's WebSocket upgrade to the front, kept aside while the front
/// runs: its headers and the connection's upgrade.
struct Upgrade {
    headers: hyper::HeaderMap,
    on_upgrade: hyper::upgrade::OnUpgrade,
}

impl Upgrade {
    /// Takes the upgrade from `req` if it is a WebSocket upgrade (the test
    /// an `/actor/` upgrade uses), after its `x-wasmkeep-` headers went.
    fn take<B>(req: &mut Request<B>) -> Option<Self> {
        crate::websocket::handshake_key(req.method(), req.version(), req.headers())?;
        let on_upgrade = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>()?;
        Some(Self {
            headers: req.headers().clone(),
            on_upgrade,
        })
    }

    /// The upgrade as a request for `path`, to open on an actor.
    fn request(self, path: &str) -> Option<Request<()>> {
        let mut req = Request::builder()
            .method(hyper::Method::GET)
            .uri(path)
            .body(())
            .ok()?;
        *req.headers_mut() = self.headers;
        req.extensions_mut().insert(self.on_upgrade);
        Some(req)
    }
}

/// Where the front hands a WebSocket (ADR 0027).
#[derive(Debug, PartialEq, Eq)]
struct HandOff {
    class: String,
    name: String,
    path: String,
}

impl HandOff {
    /// The hand-off a front's answer names: `None` without any of its
    /// headers, `Err` when they are not each there once and valid.
    fn read(headers: &hyper::HeaderMap) -> Result<Option<Self>, &'static str> {
        let fields = [HANDOFF_CLASS, HANDOFF_NAME, HANDOFF_PATH];
        if fields.iter().all(|f| !headers.contains_key(*f)) {
            return Ok(None);
        }
        let one = |name: &str| {
            let mut values = headers.get_all(name).iter();
            match (values.next(), values.next()) {
                (Some(v), None) => v.to_str().map_err(|_| "a hand-off header is not text"),
                (None, _) => Err("a hand-off header is missing"),
                (Some(_), Some(_)) => Err("a hand-off header is repeated"),
            }
        };
        let class = one(HANDOFF_CLASS)?.to_owned();
        let name = crate::http::percent_decode(one(HANDOFF_NAME)?)
            .ok_or("the hand-off name is not percent-encoded UTF-8")?;
        let path = one(HANDOFF_PATH)?;
        let valid = path.starts_with('/')
            && path
                .parse::<hyper::http::uri::PathAndQuery>()
                .is_ok_and(|p| p.as_str() == path);
        if !valid {
            return Err("the hand-off path is not a path and query starting with /");
        }
        Ok(Some(Self {
            class,
            name,
            path: path.to_owned(),
        }))
    }
}

/// The metric labels of the front's app: its actors' app, or the implicit
/// app on a node that serves only a front.
fn front_app(actors: Option<&ActorService>) -> Arc<str> {
    actors.map_or_else(
        || crate::metrics::app_labels("default", crate::cluster::IMPLICIT_APP_NAME),
        ActorService::app_labels,
    )
}

/// Counts one front request ([`crate::metrics::Metrics::front_requests`]).
fn outcome(app: &str, o: &str) {
    crate::metrics::front_request(app, o);
}

/// A line of its own when the front trapped on its resource table's cap,
/// so an operator tells it apart from a bug in the front.
fn log_table_full(e: &wasmtime::Error) {
    if crate::guest_tables::is_table_full(e) {
        crate::traces::warn!(
            cap = crate::MAX_GUEST_RESOURCES,
            "front request trapped: it held as many host resources as a store allows"
        );
    }
}

/// Why an instance failed, as an outcome: its budget, its wall, an end
/// without an answer (`no_response`), or anything else that stopped it
/// (`trap`: a trap, or a host call's error it did not handle).
fn reason(e: &wasmtime::Error) -> &'static str {
    if e.downcast_ref::<CpuBudgetExceeded>().is_some() {
        "cpu_budget"
    } else if e.downcast_ref::<WallExceeded>().is_some() {
        "wall"
    } else if e.downcast_ref::<NoResponse>().is_some() {
        "no_response"
    } else {
        "trap"
    }
}

/// The guest ended without an answer the host could send, and without
/// trapping: it returned with none, or set an error as its response.
#[derive(Debug)]
struct NoResponse(String);

impl std::fmt::Display for NoResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NoResponse {}

/// 503, `Retry-After: 1`: no slot or no instance for the front.
fn busy() -> Response<HyperOutgoingBody> {
    unavailable("this node is busy; retry\n")
}

/// 503 with `Retry-After: 1` and `text`.
fn unavailable(text: &str) -> Response<HyperOutgoingBody> {
    let mut r = text_response(StatusCode::SERVICE_UNAVAILABLE, text);
    r.headers_mut().insert(
        hyper::header::RETRY_AFTER,
        hyper::header::HeaderValue::from_static("1"),
    );
    r
}

/// A front instance whose response is on its way: stopped when this is
/// dropped before the response ends.
struct Running {
    abort: AbortOnDrop,
    answers: crate::http::ending::Answers,
    sent: tokio::sync::oneshot::Sender<()>,
}

/// Aborts a front instance's task when dropped, unless disarmed, and
/// counts the request as `client_gone` unless it was counted already.
struct AbortOnDrop {
    task: Option<tokio::task::AbortHandle>,
    /// The front's app, for its count.
    app: Arc<str>,
    /// Set by whoever counts the request first.
    counted: Arc<std::sync::atomic::AtomicBool>,
}

impl AbortOnDrop {
    /// The client has its whole answer: the instance may finish on its
    /// own, up to its wall, and counts the request when it ends.
    fn disarm(&mut self) {
        self.task = None;
    }

    /// The caller counts the request: still aborted when dropped.
    fn silence(&self) {
        self.counted
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            if !self.counted.swap(true, std::sync::atomic::Ordering::AcqRel) {
                outcome(&self.app, "client_gone");
            }
        }
    }
}

/// A front request ran past its wall.
#[derive(Debug)]
struct WallExceeded(Duration);

impl std::fmt::Display for WallExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "request ran past {:?}", self.0)
    }
}

impl std::error::Error for WallExceeded {}

/// A body frame with the host's `x-wasmkeep-` range removed from its
/// trailers (ADR 0023).
pub(crate) fn strip_wasmkeep_trailers(
    mut frame: hyper::body::Frame<Bytes>,
) -> hyper::body::Frame<Bytes> {
    if let Some(trailers) = frame.trailers_mut() {
        strip_wasmkeep_headers(trailers);
    }
    frame
}

/// Removes every header of the host's `x-wasmkeep-` range (ADR 0023).
pub(crate) fn strip_wasmkeep_headers(headers: &mut hyper::HeaderMap) {
    let names: Vec<hyper::header::HeaderName> = headers
        .keys()
        .filter(|n| crate::actor::is_wasmkeep_header(n.as_str()))
        .cloned()
        .collect();
    for name in names {
        headers.remove(name);
    }
}

fn internal_error() -> Response<HyperOutgoingBody> {
    text_response(StatusCode::INTERNAL_SERVER_ERROR, "internal server error\n")
}

/// A response body that records the request's duration once its last
/// byte went out (or the client left), removes the host's range from the
/// guest's trailers, and stops the instance if the client leaves before
/// the end. The end is the body's last frame, its trailers, or its
/// declared length sent (wasmtime's body never says it ended on its own).
struct Timed {
    inner: HyperOutgoingBody,
    observe: Option<Box<dyn FnOnce() + Send>>,
    abort: AbortOnDrop,
    run: crate::http::ending::Answers,
    /// Bytes of the declared `Content-Length` not sent yet.
    left: Option<u64>,
}

impl Timed {
    /// The client has its whole answer.
    fn ended(&mut self) {
        self.abort.disarm();
        if let Some(observe) = self.observe.take() {
            observe();
        }
    }
}

impl Drop for Timed {
    fn drop(&mut self) {
        if let Some(observe) = self.observe.take() {
            observe();
        }
    }
}

impl hyper::body::Body for Timed {
    type Data = Bytes;
    type Error = <HyperOutgoingBody as hyper::body::Body>::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        let polled = std::pin::Pin::new(&mut self.inner).poll_frame(cx);
        match polled {
            std::task::Poll::Ready(None) => self.ended(),
            // The guest was stopped: its end is the request's outcome.
            std::task::Poll::Ready(Some(Err(_))) if self.run.cut() => self.abort.disarm(),
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if frame.is_trailers() {
                    let frame = strip_wasmkeep_trailers(frame);
                    self.ended();
                    return std::task::Poll::Ready(Some(Ok(frame)));
                }
                if let (Some(left), Some(data)) = (self.left, frame.data_ref()) {
                    let left = left.saturating_sub(data.len() as u64);
                    self.left = Some(left);
                    if left == 0 {
                        self.ended();
                    }
                }
                return std::task::Poll::Ready(Some(Ok(frame)));
            }
            _ => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod share_tests {
    /// ADR 0038, section 8: the fronts of two apps share the process's
    /// front reservations; one past its share is refused, the other keeps
    /// its floor.
    #[test]
    fn a_front_past_its_apps_share_is_refused() {
        let runtime = wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig {
            max_instances: 8,
            ..wasmkeep_runtime::RuntimeConfig::default()
        })
        .unwrap();
        let shares = std::sync::Arc::new(crate::shares::Shares::new(4));
        let _m = [shares.join("a/a"), shares.join("b/b")];
        let front = |app: &str| {
            let mut f = super::HttpComponent {
                runtime: runtime.clone(),
                version: std::sync::Arc::default(),
                egress: std::sync::Arc::default(),
                guest_log: crate::guest_log::GuestLog::default(),
                wall: std::time::Duration::from_secs(1),
                cpu_budget: super::DEFAULT_CPU_BUDGET,
                slots: std::sync::Arc::new(tokio::sync::Semaphore::new(8)),
                max_requests: 8,
                waits: std::sync::Arc::default(),
                warns: crate::warn_limit::WarnLimit::new("front request failed"),
                share: None,
            };
            f.share = Some((std::sync::Arc::clone(&shares), std::sync::Arc::from(app)));
            f
        };
        let (a, b) = (front("a/a"), front("b/b"));
        let held: Vec<_> = (0..4).filter_map(|_| a.take_share().ok()).collect();
        assert_eq!(held.len(), 3, "a stops at b's floor");
        let floor = b.take_share().unwrap();
        assert!(floor.is_some(), "b gets its floor at once");
        assert!(b.take_share().is_err(), "the reservations are all taken");
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    #[tokio::test]
    async fn front_deadline_includes_admission_wait() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = crate::test_runtime();
        let wasm = crate::guests::build_guest("tests/guests/test-actor", "test_actor");
        let component = crate::guests::compile(&runtime, &wasm);
        let service = ActorService::new(
            runtime,
            crate::ActorConfig::new(dir.path()),
            vec![("t".into(), component, wasm)],
        )
        .unwrap();
        let waits = Arc::new(Waits::default());
        let bounds = Bounds {
            per_node: 1,
            per_actor: 1,
        };
        let call = async |method: &str, deadline| {
            let request = CallRequest {
                method: method.into(),
                path: "/plain".into(),
                headers: vec![],
                body: vec![],
            };
            FrontHost::entry(
                &service,
                &waits,
                bounds,
                "t/room".into(),
                request,
                deadline,
                &BodyBudget::one(),
            )
            .await
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let held = waits.clone();
        let holder = std::thread::spawn(move || {
            let _lock = held.0.lock().unwrap();
            tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(200));
        });
        rx.recv().unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
        let result = call("POST", Some(deadline)).await;
        holder.join().unwrap();
        assert!(matches!(result, Err(CallError::Timeout)), "{result:?}");
        assert_eq!(service.resident(), 0);
        let read = call(
            "GET",
            Some(tokio::time::Instant::now() + Duration::from_secs(5)),
        )
        .await
        .unwrap();
        assert_eq!(read.body, b"0\n");
    }

    /// Links as a front, traps in its start function.
    const TRAPPING_FRONT: &str = r#"(component
        (import "wasi:http/types@0.2.0" (instance $types
            (export "incoming-request" (type (sub resource)))
            (export "response-outparam" (type (sub resource)))))
        (alias export $types "incoming-request" (type $req))
        (alias export $types "response-outparam" (type $out))
        (core module $m
            (func $start unreachable)
            (start $start)
            (func (export "handle") (param i32 i32)))
        (core instance $i (instantiate $m))
        (func $handle (param "request" (own $req)) (param "response-out" (own $out))
            (canon lift (core func $i "handle")))
        (instance $h (export "handle" (func $handle)))
        (export "wasi:http/incoming-handler@0.2.0" (instance $h)))"#;

    #[tokio::test]
    async fn activation_deadline_bounds_front_validation() {
        let runtime = crate::test_runtime();
        let wasm = wat::parse_str(include_str!("../tests/support/activation.wat")).unwrap();
        let component = runtime.compile(&wasm).unwrap();
        let mut front = HttpComponent::new(runtime, &component).unwrap();
        front.wall = Duration::from_millis(50);
        let result = tokio::time::timeout(Duration::from_secs(2), front.check_instantiates(None))
            .await
            .expect("front validation did not terminate");
        let error = result.unwrap_err();
        let cause = std::error::Error::source(&error).unwrap().to_string();
        assert!(cause.contains("wall-clock"), "{cause}");
        assert!(cause.contains("retry"), "{cause}");
    }

    /// At start, a front whose required values are not set is not
    /// instantiated to test it: it would run without them, while requests
    /// would not run it at all (503).
    #[tokio::test]
    async fn the_start_check_waits_for_required_values() {
        let runtime = crate::test_runtime();
        let wasm = wat::parse_str(TRAPPING_FRONT).unwrap();
        let component = runtime.compile(&wasm).unwrap();
        let front = HttpComponent::new(runtime, &component).unwrap();
        // Configured (nothing required): checked, and it fails.
        assert!(front.check_instantiates(None).await.is_err());
        // A required name not set: not checked.
        {
            let mut slot = front.version.write().unwrap();
            let v = slot.as_ref().unwrap();
            *slot = Some(Arc::new(v.with_values(
                Arc::default(),
                Arc::default(),
                Arc::new(["SESSION_KEY".to_owned()].into()),
            )));
        }
        assert!(!front.check_instantiates(None).await.unwrap());
        // Set: checked again.
        let front = front.with_env(crate::env::parse("SESSION_KEY=k").unwrap());
        assert!(front.check_instantiates(None).await.is_err());
        // No version: nothing to check.
        let none = HttpComponent {
            version: Arc::default(),
            ..front
        };
        assert!(!none.check_instantiates(None).await.unwrap());
    }

    /// The log line for an unset required value says how to set it and how
    /// to stop requiring it either way the app is deployed: `requires` in
    /// a project file (beside which `deploy --front-requires` is refused),
    /// or the flag without one.
    #[test]
    fn the_unset_values_line_works_with_and_without_a_project_file() {
        #[derive(Clone, Default)]
        struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Logs {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let runtime = crate::test_runtime();
        let wasm = wat::parse_str(TRAPPING_FRONT).unwrap();
        let component = runtime.compile(&wasm).unwrap();
        let front = HttpComponent::new(runtime, &component).unwrap();
        let version = front.current().unwrap().with_values(
            Arc::default(),
            Arc::default(),
            Arc::new(["SESSION_KEY".to_owned()].into()),
        );
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || assert!(version.unconfigured()));
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(text.contains("required values are not set"), "{text}");
        assert!(
            text.contains("set them with `wasmkeep secrets set --front NAME`, or stop requiring them (`requires` in wasmkeep.toml, or `--front-requires` without a project file)"),
            "{text}"
        );
        assert!(!text.contains("--front-requires ''"), "{text}");
    }

    /// Every name of the range goes, in any case, every value of it;
    /// names that only look alike stay.
    fn handoff_headers(pairs: &[(&str, &str)]) -> hyper::HeaderMap {
        let mut h = hyper::HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                hyper::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                hyper::header::HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    /// A front that ends without an answer is told apart from one that
    /// trapped, also when it trapped before answering (the same context).
    #[test]
    fn a_failure_is_a_trap_or_an_end_without_an_answer() {
        let context = "guest did not set a response";
        let returned: wasmtime::Error =
            NoResponse("guest returned without a response".into()).into();
        assert_eq!(reason(&returned), "no_response");
        let returned = returned.context(context);
        assert_eq!(reason(&returned), "no_response");
        assert_eq!(
            crate::warn_limit::error_chain(&returned),
            "guest did not set a response: guest returned without a response"
        );
        let trapped: wasmtime::Error = wasmtime::Trap::UnreachableCodeReached.into();
        assert_eq!(reason(&trapped.context(context)), "trap");
        assert_eq!(reason(&wasmtime::format_err!("a host call failed")), "trap");
        let late: wasmtime::Error = WallExceeded(Duration::from_secs(30)).into();
        assert_eq!(reason(&late.context(context)), "wall");
        for o in ["trap", "no_response", "wall", "cpu_budget"] {
            assert!(crate::metrics::FRONT_REQUEST_OUTCOMES.contains(&o), "{o}");
        }
    }

    #[test]
    fn a_hand_off_is_three_headers_each_once() {
        let full = [
            (HANDOFF_CLASS, "room"),
            (HANDOFF_NAME, "lobby%201%2Fa%25%C3%A9"),
            (HANDOFF_PATH, "/ws?user=alice"),
        ];
        assert_eq!(
            HandOff::read(&handoff_headers(&full)),
            Ok(Some(HandOff {
                class: "room".into(),
                name: "lobby 1/a%\u{e9}".into(),
                path: "/ws?user=alice".into(),
            }))
        );
        assert_eq!(
            HandOff::read(&handoff_headers(&[("x-other", "1")])),
            Ok(None)
        );
        // Missing, repeated, badly encoded, or a path that is not one.
        for broken in [
            &full[..2],
            &[full[0], full[1], full[2], (HANDOFF_CLASS, "other")][..],
            &[full[0], (HANDOFF_NAME, "bad%zz"), full[2]][..],
            &[full[0], (HANDOFF_NAME, "%ff"), full[2]][..],
            &[full[0], full[1], (HANDOFF_PATH, "ws")][..],
            &[full[0], full[1], (HANDOFF_PATH, "http://elsewhere/ws")][..],
            &[full[0], full[1], (HANDOFF_PATH, "/a b")][..],
        ] {
            assert!(
                HandOff::read(&handoff_headers(broken)).is_err(),
                "{broken:?}"
            );
        }
    }

    #[test]
    fn strip_wasmkeep_headers_removes_the_whole_range() {
        let mut headers = hyper::HeaderMap::new();
        for (k, v) in [
            ("x-wasmkeep-caller", "default/admin/root"),
            ("X-WasmKeep-Internal", "v4 0 0 0 0"),
            ("x-wasmkeep-future", "a"),
            ("x-wasmkeep-future", "b"),
            ("x-wasmkeep-kv-expect", "none"),
            ("x-wasmkeepers", "kept"),
            ("x-other", "kept"),
            ("wasmkeep-caller", "kept"),
        ] {
            headers.append(
                hyper::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        strip_wasmkeep_headers(&mut headers);
        let mut left: Vec<&str> = headers
            .keys()
            .map(hyper::header::HeaderName::as_str)
            .collect();
        left.sort_unstable();
        assert_eq!(left, ["wasmkeep-caller", "x-other", "x-wasmkeepers"]);
    }

    /// Trailers lose the range; data frames pass as they are.
    #[test]
    fn trailers_lose_the_range() {
        let mut trailers = hyper::HeaderMap::new();
        trailers.insert("x-wasmkeep-node", "forged".parse().unwrap());
        trailers.insert("x-other", "kept".parse().unwrap());
        let frame = strip_wasmkeep_trailers(hyper::body::Frame::trailers(trailers));
        let trailers = frame.into_trailers().unwrap();
        assert_eq!(trailers.len(), 1);
        assert_eq!(trailers["x-other"], "kept");
        let data = strip_wasmkeep_trailers(hyper::body::Frame::data(Bytes::from_static(b"x")));
        assert_eq!(data.into_data().unwrap(), Bytes::from_static(b"x"));
    }
}
