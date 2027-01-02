//! Actor classes: a compiled component with its access rules,
//! configuration and required values.

use super::*;

/// One actor class: a component implementing the `wasmkeep:actor/actor` world.
#[derive(Clone)]
pub(super) struct ActorClass {
    pub(super) pre: InstancePre<ActorHost>,
    // The codeless placeholder serves many class names and cannot cache labels.
    pub(super) metrics: Option<crate::metrics::ClassMetrics>,
    /// SHA-256 of the component bytes; `on-init` reruns when it changes.
    pub(super) version: String,
    /// The deploy sequence this class was swapped in under (0: not from
    /// `wasmkeep deploy`). An event takes it with the class, so the code it
    /// runs and the sequence it records always agree (ADR 0008).
    pub(super) seq: u64,
    /// The access rules it was deployed with (ADR 0013). An event decides
    /// access with the rules of the class it took, never the node's.
    pub(super) rules: Arc<crate::access::AccessRules>,
    /// Its values for `env.get`: the deployed configuration with this
    /// node's `--env` values over it.
    pub(super) env: Arc<crate::env::Vars>,
    /// Names its values must hold (ADR 0016, `requires`): without one, its
    /// events are refused.
    pub(super) requires: Arc<std::collections::BTreeSet<String>>,
    /// Whether a missing required name was already logged for this class
    /// version (once, not per event).
    pub(super) warned: Arc<std::sync::atomic::AtomicBool>,
    /// How its plain writes reach the bucket (ADR 0034, section 1), as
    /// deployed. A hold takes it when it is acquired and changes it only
    /// at a `Flushed` barrier ([`super::held::Held::switch_writes`]).
    pub(super) writes: crate::apps::Writes,
    /// The class whose actor of the same name this class's actor wakes
    /// apart from (ADR 0041, amendment of 2026-11-22): the class the
    /// version's `apart` entry pairs it with, or the built-in pair's other
    /// class when the version has both and says nothing
    /// ([`wasmkeep_cluster::placement::Asked::companion`]).
    pub(super) apart: Option<String>,
    /// Whether this class's actors wake spread over the live nodes (ADR
    /// 0040, amendment of 2026-11-22): what the version's `spread` entry
    /// says, or the broadcast SDKs' edge when the version has the room
    /// and its pusher and says nothing
    /// ([`wasmkeep_cluster::placement::Asked::spreads`]).
    pub(super) spread: bool,
}

/// A component that has nothing: the header alone.
const NO_CODE: &[u8] = b"\0asm\x0d\0\x01\0";

/// The actors of classes that are not deployed any more, for which a job of the node's
/// own runs now ([ADR 0051], section 7). Without one, the mailbox of such an actor finds
/// no class and makes no state. An event that comes meanwhile is told what it is told of
/// any class that went ([`ActorState::refresh_class`]), and an alarm stays.
///
/// [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md
#[derive(Default)]
pub(super) struct Codeless {
    actors: std::sync::Mutex<HashMap<ActorAddress, usize>>,
    class: std::sync::OnceLock<Option<Arc<ActorClass>>>,
}

impl Codeless {
    /// Lets `address` have a state, until what this gives is dropped.
    pub(super) fn admit(self: &Arc<Self>, address: &ActorAddress) -> CodelessJob {
        *self.actors().entry(address.clone()).or_insert(0) += 1;
        CodelessJob(Arc::clone(self), address.clone())
    }

    fn actors(&self) -> std::sync::MutexGuard<'_, HashMap<ActorAddress, usize>> {
        self.actors.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The class that `address` has for its job, if there is one.
    pub(super) fn class_of(
        &self,
        runtime: &Runtime,
        address: &ActorAddress,
    ) -> Option<Arc<ActorClass>> {
        if !self.actors().contains_key(address) {
            return None;
        }
        let class = self.class.get_or_init(|| {
            let made = runtime.compile(NO_CODE).map_err(|e| e.to_string());
            let made = made.and_then(|component| {
                let linker = Linker::<ActorHost>::new(runtime.engine());
                let pre = linker.instantiate_pre(&component);
                pre.map_err(|e| format!("{e:#}"))
            });
            match made {
                Ok(pre) => Some(Arc::new(ActorClass {
                    pre,
                    version: "none".into(),
                    seq: 0,
                    rules: Arc::default(),
                    env: Arc::default(),
                    requires: Arc::default(),
                    warned: Arc::default(),
                    metrics: None,
                    writes: crate::apps::Writes::Strict,
                    apart: None,
                    spread: false,
                })),
                Err(error) => {
                    tracing::error!(%error, "a class without code could not be made");
                    None
                }
            }
        });
        class.clone()
    }
}

/// See [`Codeless::admit`].
pub(super) struct CodelessJob(Arc<Codeless>, ActorAddress);

impl Drop for CodelessJob {
    fn drop(&mut self) {
        let mut actors = self.0.actors();
        if let Some(n) = actors.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                actors.remove(&self.1);
            }
        }
    }
}

/// The actor `address` is kept apart from, by `class` (ADR 0041,
/// amendment of 2026-11-22): the same name in the companion class.
pub(super) fn companion_of(class: &ActorClass, address: &ActorAddress) -> Option<ActorAddress> {
    ActorAddress::new(address.tenant(), class.apart.as_deref()?, address.name()).ok()
}

impl ActorClass {
    /// The first required name its values lack, if any.
    /// A value set to the empty string counts as set.
    pub(super) fn missing_required(&self, class: &str) -> Option<&str> {
        let mut missing = self
            .requires
            .iter()
            .filter(|n| !self.env.contains_key(*n))
            .map(String::as_str);
        let first = missing.next()?;
        if !self.warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            let all: Vec<&str> = std::iter::once(first).chain(missing).collect();
            tracing::error!(%class, variables = %all.join(", "), "required values are not set: the class refuses its events ({})", unset_values_hint(class));
        }
        Some(first)
    }
}

/// How to set a class's unset required values, or stop requiring them,
/// for the log line saying they are not set.
fn unset_values_hint(class: &str) -> String {
    format!(
        "set them with `wasmkeep secrets set --class {class} NAME`, or stop requiring them \
         (`requires` in wasmkeep.toml, or `--requires {class}=` without a project file)"
    )
}

/// The linker every actor class is linked against.
pub(super) fn actor_linker(runtime: &Runtime) -> Result<Linker<ActorHost>, Error> {
    let mut linker = Linker::<ActorHost>::new(runtime.engine());
    wasmtime_wasi::p2::add_to_linker_async(&mut linker).map_err(Error::linker)?;
    wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker).map_err(Error::linker)?;
    own_http(&mut linker).map_err(Error::linker)?;
    // Interface by interface: the world's own `add_to_linker` would define
    // `wasi:io` again, which `blobs` uses and WASI already linked above.
    {
        use wasmkeep_wit::wasmkeep::actor::{
            actors, alarms, blobs, calls, env, storage, types, websockets,
        };
        fn get(h: &mut ActorHost) -> &mut ActorHost {
            h
        }
        types::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        storage::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        alarms::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        actors::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        calls::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        websockets::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        env::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::actor::webhook::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::actor::http_stream::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        blobs::add_to_linker::<ActorHost, HasSelf<ActorHost>>(&mut linker, get)
            .map_err(Error::linker)?;
        // Connectors (ADR 0032): linked for every class; a component that
        // imports nothing from the package is unaffected.
        wasmkeep_wit::wasmkeep::connect::types::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::connect::postgres::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::connect::redis::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::connect::mysql::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::connect::nats::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::connect::s3::add_to_linker::<ActorHost, HasSelf<ActorHost>>(
            &mut linker,
            get,
        )
        .map_err(Error::linker)?;
        wasmkeep_wit::wasmkeep::connect::postgres_transactions::add_to_linker::<
            ActorHost,
            HasSelf<ActorHost>,
        >(&mut linker, get)
        .map_err(Error::linker)?;
    }
    Ok(linker)
}

/// The functions of WASI HTTP that the host links itself, over the
/// library's, by the names that the library links them under (ADR 0067).
/// A component built for an earlier 0.2 release is linked to the same
/// functions. Each does its part and then hands on to the library's.
///
/// - Where the guest sets its answer (section 1): under a gated hold a
///   boundary is marked there, so the answer waits for the commits before
///   it and for no later one. Without it a gated answer would still be
///   held, until the next boundary. And the event waits there for the room
///   of its answer, if it has too little.
/// - Where the guest sends a request of its own (section 2): the actor's
///   commits are in the bucket first.
/// - Where it takes that request's body, and where a body ends: while a
///   body is open the guest can write into it through `wasi:io/streams`,
///   which waits for nothing, so each commit is in the bucket before the
///   guest runs on.
fn own_http(linker: &mut Linker<ActorHost>) -> wasmtime::Result<()> {
    use wasmkeep_wit::ways_out::{
        ANSWER_SET, BODY_FINISH, HANDLE, REQUEST_BODY, WASI_HTTP_OUTGOING, WASI_HTTP_TYPES,
    };
    use wasmtime::StoreContextMut;
    use wasmtime::component::Resource;
    use wasmtime_wasi_http::p2::bindings::http::outgoing_handler::Host as _;
    use wasmtime_wasi_http::p2::bindings::http::types::{
        ErrorCode, HostOutgoingBody as _, HostOutgoingRequest as _, HostResponseOutparam as _,
        RequestOptions, Trailers,
    };
    use wasmtime_wasi_http::p2::body::HostOutgoingBody;
    use wasmtime_wasi_http::p2::types::{
        HostFutureIncomingResponse, HostOutgoingRequest, HostOutgoingResponse, HostResponseOutparam,
    };
    type Set = (
        Resource<HostResponseOutparam>,
        Result<Resource<HostOutgoingResponse>, ErrorCode>,
    );
    type Handle = (
        Resource<HostOutgoingRequest>,
        Option<Resource<RequestOptions>>,
    );
    type Finish = (Resource<HostOutgoingBody>, Option<Resource<Trailers>>);
    linker.allow_shadowing(true);
    let mut types = linker.instance(WASI_HTTP_TYPES)?;
    types.func_wrap_async(
        ANSWER_SET,
        |mut store: StoreContextMut<'_, ActorHost>, (out, response): Set| {
            // An instance can survive a mode change. Start functions and
            // each event get the current hold's gate, even after a move.
            if store.data().gate().is_none() {
                return Box::new(async move { store.data_mut().http().set(out, response) });
            }
            Box::new(async move {
                let host = store.data_mut();
                host.answer_set().await;
                let response = host.room_to_answer(response).await;
                host.http().set(out, response)
            })
        },
    )?;
    types.func_wrap_async(
        REQUEST_BODY,
        |mut store: StoreContextMut<'_, ActorHost>,
         (request,): (Resource<HostOutgoingRequest>,)| {
            Box::new(async move {
                let host = store.data_mut();
                host.leaving(WASI_HTTP_TYPES, REQUEST_BODY).await?;
                let body = host.http().body(request)?;
                if let Ok(body) = &body {
                    host.body_opened(body.rep());
                }
                Ok((body,))
            })
        },
    )?;
    types.func_wrap(
        BODY_FINISH,
        |mut store: StoreContextMut<'_, ActorHost>, (body, trailers): Finish| {
            let host = store.data_mut();
            host.body_finished(body.rep());
            let mut http = host.http();
            Ok((match http.finish(body, trailers) {
                Ok(()) => Ok(()),
                Err(e) => Err(e.downcast()?),
            },))
        },
    )?;
    linker.instance(WASI_HTTP_OUTGOING)?.func_wrap_async(
        HANDLE,
        |mut store: StoreContextMut<'_, ActorHost>, (request, options): Handle| {
            Box::new(async move {
                let host = store.data_mut();
                host.leaving(WASI_HTTP_OUTGOING, HANDLE).await?;
                let mut http = host.http();
                Ok((match http.handle(request, options) {
                    Ok(response) => Ok::<Resource<HostFutureIncomingResponse>, ErrorCode>(response),
                    Err(e) => Err(e.downcast()?),
                },))
            })
        },
    )?;
    linker.allow_shadowing(false);
    Ok(())
}

pub(super) type Classes = Arc<std::sync::RwLock<HashMap<String, Arc<ActorClass>>>>;

pub(super) fn read_lock<T>(lock: &std::sync::RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|p| p.into_inner())
}

pub(super) fn read(
    classes: &Classes,
) -> std::sync::RwLockReadGuard<'_, HashMap<String, Arc<ActorClass>>> {
    classes.read().unwrap_or_else(|p| p.into_inner())
}

/// Links and validates one class: the component must implement the
/// `wasmkeep:actor/actor` exports (lifecycle hooks and the HTTP handler).
pub(super) fn build_class(
    runtime: &Runtime,
    linker: &Linker<ActorHost>,
    tenant: &str,
    name: &str,
    component: &Component,
    bytes: &[u8],
) -> Result<ActorClass, Error> {
    ActorAddress::application(tenant, name, "x")
        .map_err(|e| Error::InvalidClass(name.to_owned(), e.to_string()))?;
    link_class(runtime, linker, name, component, bytes)
}

pub(super) fn link_class(
    runtime: &Runtime,
    linker: &Linker<ActorHost>,
    name: &str,
    component: &Component,
    bytes: &[u8],
) -> Result<ActorClass, Error> {
    // The world is chosen from the component alone (ADR 0048, section 1).
    let wasi3 = super::wasi3::targets(runtime.engine(), component);
    let wasi3_linker;
    let linker = if wasi3 {
        if let Some(why) = super::wasi3::refused(runtime, component) {
            return Err(Error::Wasi03Refused(name.to_owned(), why));
        }
        wasi3_linker = super::wasi3::linker(runtime)?;
        &wasi3_linker
    } else {
        linker
    };
    let pre = runtime
        .instantiate_pre(linker, component)
        .map_err(|e| Error::NotAnActor(name.to_owned(), Box::new(e)))?;
    ActorCorePre::new(pre.clone())
        .map_err(|e| Error::NotAnActor(name.to_owned(), e.into_boxed_dyn_error()))?;
    if wasi3 {
        super::wasi3::check_exports(&pre)
            .map_err(|e| Error::NotAnActor(name.to_owned(), e.into_boxed_dyn_error()))?;
    } else {
        ProxyPre::new(pre.clone())
            .map_err(|e| Error::NotAnActor(name.to_owned(), e.into_boxed_dyn_error()))?;
    }
    Ok(ActorClass {
        pre,
        version: hex(&Sha256::digest(bytes)),
        seq: 0,
        rules: Arc::default(),
        env: Arc::default(),
        requires: Arc::default(),
        warned: Arc::default(),
        metrics: Some(Default::default()),
        writes: crate::apps::Writes::Strict,
        apart: None,
        spread: false,
    })
}

/// A class's mode of writes (ADR 0034, section 1): batched or
/// `peer-held` (ADR 0046) if the version says so, else strict.
pub(super) fn writes_of(
    batched: &std::collections::BTreeSet<String>,
    peer_held: &std::collections::BTreeSet<String>,
    gated: &std::collections::BTreeSet<String>,
    class: &str,
) -> crate::apps::Writes {
    if batched.contains(class) {
        crate::apps::Writes::Batched
    } else if peer_held.contains(class) {
        crate::apps::Writes::PeerHeld
    } else if gated.contains(class) {
        crate::apps::Writes::Gated
    } else {
        crate::apps::Writes::Strict
    }
}

/// The mode a class runs with, from the one it was given. A deploy refuses
/// `gated` for a component of WASI 0.3 (ADR 0067, "Beside 0.26": its answer
/// takes a path that has no gate), so only a class given to the node itself
/// can ask for it: that one runs strict, where the answer to a plain write
/// does not wait for its upload, and the node says so.
pub(super) fn runnable_writes(
    class: &ActorClass,
    name: &str,
    writes: crate::apps::Writes,
) -> crate::apps::Writes {
    if writes == crate::apps::Writes::Gated
        && super::wasi3::targets(class.pre.engine(), class.pre.component())
    {
        crate::traces::warn!(class = %crate::logging::named(name), "writes = \"gated\" needs a component of WASI 0.2: this class is built for WASI 0.3 and runs strict");
        return crate::apps::Writes::Strict;
    }
    writes
}

/// `class`'s values, by name, last wins: the deployed configuration, the
/// app's secrets (ADR 0016), the node's `--env` values. A name set in more
/// than one is logged (never its value).
pub(super) fn class_env(
    node: &crate::env::ActorEnv,
    class: &str,
    deployed: Option<&crate::env::Vars>,
    secrets: Option<&crate::env::Vars>,
) -> Arc<crate::env::Vars> {
    merge_values(class, node.for_class(class), deployed, secrets)
}

/// The front's values (ADR 0023), from the same three layers as a class's:
/// its deployed configuration, the app's `_front` secrets, the node's
/// `--front-env`.
pub(super) fn front_env(
    node: &Arc<crate::env::Vars>,
    deployed: &crate::env::Vars,
    secrets: &crate::secrets::SecretSet,
) -> Arc<crate::env::Vars> {
    merge_values(
        FRONT_CLASS,
        Arc::clone(node),
        (!deployed.is_empty()).then_some(deployed),
        secrets.class(FRONT_CLASS),
    )
}

/// Links a deployed version's front (no lock held) with its values.
pub(super) fn front_version(
    runtime: &Runtime,
    deployed: &crate::front::DeployedFront,
    node: &Arc<crate::env::Vars>,
    secrets: &crate::secrets::SecretSet,
) -> Result<crate::front::FrontVersion, Error> {
    let linked = crate::front::FrontVersion::link(runtime, &deployed.component, Arc::default())?;
    Ok(front_values(&linked, deployed, node, secrets))
}

/// `linked` with the values `deployed` and the node give it.
pub(super) fn front_values(
    linked: &crate::front::FrontVersion,
    deployed: &crate::front::DeployedFront,
    node: &Arc<crate::env::Vars>,
    secrets: &crate::secrets::SecretSet,
) -> crate::front::FrontVersion {
    linked.with_values(
        front_env(node, &deployed.config, secrets),
        Arc::new(deployed.config.clone()),
        Arc::new(deployed.requires.clone()),
    )
}

/// `scope`'s values by name, last wins: `deployed`, `secrets`, `local`.
fn merge_values(
    class: &str,
    local: Arc<crate::env::Vars>,
    deployed: Option<&crate::env::Vars>,
    secrets: Option<&crate::env::Vars>,
) -> Arc<crate::env::Vars> {
    if deployed.is_none() && secrets.is_none() {
        return local;
    }
    let mut out = deployed.cloned().unwrap_or_default();
    for (name, value) in secrets.into_iter().flatten() {
        if out.contains_key(name) {
            tracing::warn!(%class, variable = %name, "a secret overrides the deployed configuration");
        }
        out.insert(name.clone(), value.clone());
    }
    for (name, value) in local.iter() {
        if secrets.is_some_and(|s| s.contains_key(name)) {
            tracing::warn!(%class, variable = %name, "this node's --env value overrides the app's secret");
        } else if out.contains_key(name) {
            tracing::warn!(%class, variable = %name, "this node's --env value overrides the deployed configuration");
        }
        out.insert(name.clone(), value.clone());
    }
    if let Some(deployed) = deployed {
        crate::apps::hold::keep(deployed, &mut out);
    }
    Arc::new(out)
}

#[cfg(test)]
mod tests {
    /// A node's own value, or a secret, adds to the hold of sharded maps that was deployed,
    /// and never takes it away: every node holds what the deploy holds.
    #[test]
    fn no_node_takes_a_deployed_hold_away() {
        use crate::apps::hold::HOLD;
        let vars = |value: &str| crate::env::Vars::from([(HOLD.to_owned(), value.to_owned())]);
        let merged = |local: &str, deployed: &str, secret: Option<&str>| {
            let (local, secret) = (std::sync::Arc::new(vars(local)), secret.map(vars));
            super::merge_values("kv", local, Some(&vars(deployed)), secret.as_ref())[HOLD].clone()
        };
        assert_eq!(merged("", "users", None), "users");
        assert_eq!(merged("carts", "users", Some("")), "carts,users");
        assert_eq!(merged("carts", "*", None), "*,carts");
        assert_eq!(merged("users", "users", None), "users");
        assert_eq!(merged("carts", "", None), "carts");
    }

    /// A class named batched runs batched (ADR 0034, section 15), one named
    /// `peer-held` acknowledges on a witness (ADR 0046); never one not
    /// named.
    #[test]
    fn only_a_named_class_runs_batched() {
        use crate::apps::Writes;
        let named: std::collections::BTreeSet<String> = ["rooms".to_owned()].into();
        let held: std::collections::BTreeSet<String> = ["counter".to_owned()].into();
        let gated = std::collections::BTreeSet::from(["ledger".to_owned()]);
        let of = |class| super::writes_of(&named, &held, &gated, class);
        assert_eq!(of("rooms"), Writes::Batched);
        assert_eq!(of("counter"), Writes::PeerHeld);
        assert_eq!(of("ledger"), Writes::Gated);
        assert_eq!(of("other"), Writes::Strict);
    }

    /// A class's unset required values: how to set them, and how to stop
    /// requiring them with a project file (beside which `deploy
    /// --requires` is refused) or without one.
    #[test]
    fn the_unset_values_hint_works_with_and_without_a_project_file() {
        assert_eq!(
            super::unset_values_hint("rooms"),
            "set them with `wasmkeep secrets set --class rooms NAME`, or stop requiring them \
             (`requires` in wasmkeep.toml, or `--requires rooms=` without a project file)"
        );
    }
}
