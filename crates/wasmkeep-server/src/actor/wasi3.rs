//! Actor classes built for WASI 0.3, an experimental world (ADR 0048 and
//! its amendment of 2026-12-05; docs/wasi-0-3.md).
//!
//! A class targets WASI 0.3 when its component imports or exports any
//! `wasi:*@0.3.*` interface; it is then linked with [`linker`], which only
//! a node that opted in offers (`serve --experimental-wasi-0-3`). The rules
//! of the 0.2 world hold: one event at a time, in arrival order; the
//! event's wall and CPU budget; outbound HTTP through the same egress
//! check (`wasmtime-wasi-http`'s 0.3 client sends through the store's
//! [`crate::egress::EgressHooks`], as the 0.2 one does).
//!
//! Work a guest leaves pending when its event ends never runs (ADR 0048,
//! section 4). Drop the store if any call's task group is still live.

use std::sync::atomic::{AtomicUsize, Ordering};
use wasmtime::component::{TaskGroupHook, TaskGroupId};

use super::*;

use wasmtime_wasi_http::p3::bindings::{Service, ServicePre};

/// The `wasi:*@0.3.*` interfaces the 0.3 linker provides, without their
/// version: those whose 0.2 counterpart a guest can use (ADR 0048, section
/// 8). Not `wasi:sockets` nor `wasi:filesystem`: a component importing an
/// interface of 0.3 that is not here is refused by name when its class is
/// built.
const PROVIDED: &[&str] = &[
    "wasi:cli/environment",
    "wasi:cli/exit",
    "wasi:cli/stdin",
    "wasi:cli/stdout",
    "wasi:cli/stderr",
    "wasi:cli/terminal-input",
    "wasi:cli/terminal-output",
    "wasi:cli/terminal-stdin",
    "wasi:cli/terminal-stdout",
    "wasi:cli/terminal-stderr",
    "wasi:clocks/types",
    "wasi:clocks/monotonic-clock",
    "wasi:clocks/system-clock",
    "wasi:random/random",
    "wasi:random/insecure",
    "wasi:random/insecure-seed",
    "wasi:http/types",
    "wasi:http/client",
];

/// Whether `component` targets WASI 0.3: it imports or exports any
/// `wasi:*@0.3.*` interface (ADR 0048, section 1), read from its type.
pub(super) fn targets(engine: &wasmtime::Engine, component: &Component) -> bool {
    let ty = component.component_type();
    ty.imports(engine)
        .any(|(name, _)| wasmkeep_runtime::is_wasi_0_3(name))
        || ty
            .exports(engine)
            .any(|(name, _)| wasmkeep_runtime::is_wasi_0_3(name))
}

/// The first `wasi:*@0.3.*` import of `component` the 0.3 linker does not
/// provide ([`PROVIDED`]), if any.
fn unprovided(engine: &wasmtime::Engine, component: &Component) -> Option<String> {
    component
        .component_type()
        .imports(engine)
        .map(|(name, _)| name)
        .find(|name| {
            wasmkeep_runtime::is_wasi_0_3(name) && {
                let bare = name.split_once('@').map_or(*name, |(bare, _)| bare);
                !PROVIDED.contains(&bare)
            }
        })
        .map(str::to_owned)
}

/// Why a class that targets WASI 0.3 cannot be built on this runtime:
/// the node did not opt in, or the component imports an interface of 0.3
/// the linker does not provide. `None`: it may be linked with [`linker`].
pub(super) fn refused(runtime: &Runtime, component: &Component) -> Option<String> {
    let engine = runtime.engine();
    if !runtime.wasi_0_3() {
        // Compiling already refuses such a component on an engine without
        // the opt-in; this is the same refusal for one compiled elsewhere.
        let name = component
            .component_type()
            .imports(engine)
            .chain(component.component_type().exports(engine))
            .map(|(name, _)| name.to_owned())
            .find(|name| wasmkeep_runtime::is_wasi_0_3(name))
            .unwrap_or_default();
        return Some(wasmkeep_runtime::Error::Wasi03NotEnabled { name }.to_string());
    }
    unprovided(engine, component).map(|name| {
        format!(
            "the component imports `{name}`, which WasmKeep does not provide to WASI 0.3 \
             components (docs/wasi-0-3.md: no wasi:sockets nor wasi:filesystem at 0.3)"
        )
    })
}

/// The linker of a class that targets WASI 0.3: everything the 0.2 linker
/// has (Rust's standard library on `wasm32-wasip2` still imports 0.2's
/// `wasi:cli`, and `blobs` uses 0.2's `wasi:io`), plus the interfaces of
/// [`PROVIDED`], one by one.
pub(super) fn linker(runtime: &Runtime) -> Result<Linker<ActorHost>, Error> {
    let mut linker = actor_linker(runtime)?;
    wasmtime_wasi::p3::cli::add_to_linker(&mut linker).map_err(Error::linker)?;
    wasmtime_wasi::p3::clocks::add_to_linker(&mut linker).map_err(Error::linker)?;
    wasmtime_wasi::p3::random::add_to_linker(&mut linker).map_err(Error::linker)?;
    wasmtime_wasi_http::p3::add_to_linker(&mut linker).map_err(Error::linker)?;
    Ok(linker)
}

/// Checks that a WASI 0.3 class exports `wasi:http/handler@0.3.0`.
pub(super) fn check_exports(pre: &InstancePre<ActorHost>) -> Result<(), wasmtime::Error> {
    ServicePre::new(pre.clone()).map(|_| ())
}

/// One counter per store. Wasmtime finishes a group only after the root,
/// its transitive subtasks and their guest handles are gone. A thread
/// switch says nothing about completion. Store access serializes callbacks
/// with the event boundary, so the counter needs no ordering fence.
#[derive(Clone, Default)]
pub(super) struct Groups(Arc<AtomicUsize>);

impl Groups {
    pub(super) fn install(store: &mut Store<ActorHost>) -> Self {
        let groups = Self::default();
        store.task_group_hook(groups.clone());
        groups
    }
}

impl TaskGroupHook for Groups {
    fn handle_start(&mut self, _: TaskGroupId) -> wasmtime::Result<()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn handle_enter(&mut self, _: TaskGroupId) -> wasmtime::Result<()> {
        Ok(())
    }

    fn handle_exit(&mut self, _: TaskGroupId) -> wasmtime::Result<()> {
        Ok(())
    }

    fn handle_finish(&mut self, _: TaskGroupId) -> wasmtime::Result<()> {
        self.0.fetch_sub(1, Ordering::Relaxed);
        Ok(())
    }
}

/// An instance's HTTP export: 0.2's `incoming-handler`, or 0.3's
/// `handler`.
pub(super) enum Handler {
    /// WASI 0.2.
    P2(Proxy),
    /// WASI 0.3 and its outstanding task groups.
    P3(Service, Groups),
}

impl Handler {
    /// The export of `instance`, with task tracking for WASI 0.3.
    pub(super) fn new(
        store: &mut Store<ActorHost>,
        instance: &wasmtime::component::Instance,
        groups: Option<Groups>,
    ) -> wasmtime::Result<Self> {
        Ok(if let Some(groups) = groups {
            Self::P3(Service::new(store, instance)?, groups)
        } else {
            Self::P2(Proxy::new(store, instance)?)
        })
    }

    /// Whether reusing this instance could resume an earlier event.
    pub(super) fn pending(&self) -> bool {
        matches!(self, Self::P3(_, groups) if groups.0.load(Ordering::Relaxed) != 0)
    }
}

/// One request through a WASI 0.3 `wasi:http/handler`, driven in the
/// store's concurrent loop until the response is complete: the guest
/// writes the body after `handle` has returned, from a task of the same
/// event (ADR 0048, section 4). The body is read whole, at most
/// [`crate::http::MAX_BODY_BYTES`], before the response goes out.
pub(super) async fn serve<B>(
    store: &mut Store<ActorHost>,
    service: &Service,
    req: Request<B>,
) -> wasmtime::Result<Response<HyperOutgoingBody>>
where
    B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
    B::Error: Into<wasmtime_wasi_http::Error>,
{
    use http_body_util::BodyExt;
    let body = crate::http::CappedBody::of(req);
    let (request, io) = {
        let hooks = store.data_mut().http().hooks;
        wasmtime_wasi_http::p3::Request::from_http(hooks, body)
    };
    store
        .run_concurrent(async move |accessor| {
            let response = match service.handle(accessor, request).await? {
                Ok(response) => response,
                Err(code) => wasmtime::bail!("guest error code: {code:?}"),
            };
            let response = accessor.with(|mut s| response.into_http(&mut s, io))?;
            let (parts, body) = response.into_parts();
            let limit = usize::try_from(crate::http::MAX_BODY_BYTES).unwrap_or(usize::MAX);
            let bytes = http_body_util::Limited::new(body, limit)
                .collect()
                .await
                .map_err(|e| wasmtime::format_err!("response body: {e}"))?
                .to_bytes();
            let body = http_body_util::Full::new(bytes)
                .map_err(|never| match never {})
                .boxed_unsync();
            Ok(Response::from_parts(parts, body))
        })
        .await?
}

impl ActorState {
    /// [`ActorState::request`] for an instance whose handler is WASI
    /// 0.3's. The event is cut at its wall like any other; it ends when the
    /// response is complete. Unfinished groups force a discard
    /// ([`ActorState::finish`]).
    pub(super) async fn request_wasi3<B>(
        &mut self,
        req: Request<B>,
        response_tx: oneshot::Sender<Outcome<B>>,
    ) -> Option<super::routing::Ended>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        let Some(live) = self.live.as_mut() else {
            let _ = response_tx.send(Outcome::Failed("actor not ready".into()));
            return None;
        };
        let Handler::P3(service, _) = &live.proxy else {
            let _ = response_tx.send(Outcome::Failed("actor not ready".into()));
            return None;
        };
        let outcome = serve(&mut live.store, service, req);
        let mut ended = None;
        let result = match limit(self.limits.wall, self.held.as_ref(), outcome).await {
            Ok(Ok(response)) => {
                let _ = response_tx.send(Outcome::Served(response));
                Ok(())
            }
            Ok(Err(e)) => {
                log_table_full(&self.app_name, &self.address, "fetch", &e);
                let e = format!("{e:#}");
                let _ = response_tx.send(Outcome::Failed(e.clone()));
                Err(e)
            }
            // Its sender is dropped unanswered: the caller learns why from
            // what this returns (#814).
            Err(cut) => {
                ended = Some(super::routing::Ended::Cut(cut));
                Err(format!("event {cut}"))
            }
        };
        if let Err(e) = &result {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %crate::logging::text(e), "guest trapped; instance discarded");
        }
        self.finish_event(result.is_err()).await;
        ended
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    fn runtime() -> Runtime {
        Runtime::new(&wasmkeep_runtime::RuntimeConfig {
            max_instances: 4,
            experimental_wasi_0_3: true,
            ..wasmkeep_runtime::RuntimeConfig::default()
        })
        .unwrap()
    }

    use super::*;

    /// The front's 0.3 linker is not built (ADR 0048, section 9): a front
    /// that imports or exports a 0.3 interface is refused by name, even on
    /// a node that opted in.
    #[tokio::test]
    async fn a_front_built_for_wasi_0_3_is_refused() {
        let runtime = runtime();
        for wat in [
            r#"(component (import "wasi:cli/stdout@0.3.0" (instance)))"#,
            r#"(component (instance $i) (export "wasi:http/handler@0.3.0" (instance $i)))"#,
        ] {
            let component = runtime.compile(&wat::parse_str(wat).unwrap()).unwrap();
            let e = crate::front::validate(&runtime, &component)
                .await
                .unwrap_err()
                .to_string();
            assert!(e.contains("@0.3.0") && e.contains("WASI 0.3"), "{e}");
        }
    }

    /// The allow-list is what the linker provides: each listed interface
    /// links (an empty instance type is met by any instance of that name).
    #[test]
    fn every_provided_interface_links() {
        let runtime = runtime();
        let linker = linker(&runtime).unwrap();
        for name in PROVIDED {
            let wat = format!(r#"(component (import "{name}@0.3.0" (instance)))"#);
            let component = runtime.compile(&wat::parse_str(&wat).unwrap()).unwrap();
            assert!(unprovided(runtime.engine(), &component).is_none(), "{name}");
            linker.instantiate_pre(&component).unwrap_or_else(|e| {
                panic!("{name}: {e:#}");
            });
        }
    }

    /// Every `wasmkeep:*` interface a deploy accepts
    /// ([`wasmkeep_wit::LINKED_INTERFACES`]) is linked for actor classes.
    #[test]
    fn every_listed_wasmkeep_interface_links() {
        let runtime = runtime();
        let linker = actor_linker(&runtime).unwrap();
        for name in wasmkeep_wit::LINKED_INTERFACES {
            let wat = format!(r#"(component (import "{name}" (instance)))"#);
            let component = runtime.compile(&wat::parse_str(&wat).unwrap()).unwrap();
            linker.instantiate_pre(&component).unwrap_or_else(|e| {
                panic!("{name}: {e:#}");
            });
        }
    }
}
