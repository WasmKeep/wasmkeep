//! `wasmkeep dev` with a project file (ADR 0026): the app as a deployed
//! version runs on a node (its front, classes, rules, configuration and
//! required names), with local values from `[dev] env`. Builds at start,
//! then rebuilds what `watch` names and reloads the whole app when a
//! component or configuration file changes.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::dev::fingerprint;

use anyhow::Context as _;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, DeployedFront, HttpComponent};

use crate::project::{self, Project};

pub(crate) struct Options {
    pub(crate) listen: std::net::SocketAddr,
    pub(crate) data_dir: PathBuf,
    pub(crate) poll: Duration,
    pub(crate) egress: wasmkeep_server::EgressPolicy,
    pub(crate) guest_log: wasmkeep_server::GuestLog,
    pub(crate) no_huge_pages: bool,
    /// Run classes built for WASI 0.3 (`--experimental-wasi-0-3`).
    pub(crate) experimental_wasi_0_3: bool,
}

/// The app as compiled from disk: what a reload swaps in.
pub(crate) struct Loaded {
    pub(crate) classes: Vec<(String, wasmtime::component::Component, Vec<u8>)>,
    pub(crate) config: BTreeMap<String, wasmkeep_server::env::Vars>,
    pub(crate) front: Option<DeployedFront>,
}

/// Reads the project's components and configuration, compiling each
/// component with `compile`.
pub(crate) fn load(
    project: &Project,
    compile: impl Fn(&[u8]) -> anyhow::Result<wasmtime::component::Component>,
) -> anyhow::Result<Loaded> {
    let parts = project::read_parts(project, &mut |w| tracing::warn!("{w}"))?;
    let mut config = parts.config;
    let front_config = config.remove(crate::FRONT_SCOPE).unwrap_or_default();
    let mut classes = Vec::new();
    for (name, wasm) in parts.classes {
        let component = compile(&wasm).with_context(|| format!("compiling class {name}"))?;
        classes.push((name, component, wasm));
    }
    let front = match (parts.front, &project.front) {
        (Some(wasm), Some(item)) => Some(DeployedFront {
            component: compile(&wasm).context("compiling the front")?,
            config: front_config,
            requires: item.requires.clone(),
        }),
        _ => None,
    };
    Ok(Loaded {
        classes,
        config,
        front,
    })
}

/// The local values (`[dev] env`): read if named, or if the default
/// `.env.local` exists. They reach the front and every class.
fn local_values(project: &Project) -> anyhow::Result<wasmkeep_server::env::Vars> {
    if !project.dev.env_named && !project.dev.env.exists() {
        return Ok(wasmkeep_server::env::Vars::new());
    }
    let (vars, warning) = wasmkeep_server::env::read_local_file(&project.dev.env)
        .map_err(|e| anyhow::anyhow!("[dev] env: {e}"))?;
    if let Some(warning) = warning {
        tracing::warn!("[dev] env: {warning}");
    }
    tracing::info!(file = %project.dev.env.display(), values = vars.len(), "local values loaded");
    Ok(vars)
}

pub(crate) fn rules(project: &Project) -> anyhow::Result<wasmkeep_server::AccessRules> {
    let mut rules = wasmkeep_server::AccessRules::default();
    for (name, class) in &project.classes {
        rules
            .replace(name, &class.access)
            .map_err(|e| anyhow::anyhow!("class {name}: {e}"))?;
    }
    Ok(rules)
}

/// The classes whose writes the file makes `mode` (batched, ADR 0034, or
/// `peer-held`, ADR 0046): on one node the mode changes nothing (a single
/// node has no witness), and it is carried as a deploy carries it.
fn with_mode(
    project: &Project,
    mode: wasmkeep_server::apps::Writes,
) -> std::collections::BTreeSet<String> {
    project
        .classes
        .iter()
        .filter(|(_, c)| c.writes == mode)
        .map(|(n, _)| n.clone())
        .collect()
}

pub(crate) fn batched(project: &Project) -> std::collections::BTreeSet<String> {
    with_mode(project, wasmkeep_server::apps::Writes::Batched)
}

fn peer_held(project: &Project) -> std::collections::BTreeSet<String> {
    with_mode(project, wasmkeep_server::apps::Writes::PeerHeld)
}

fn gated(project: &Project) -> std::collections::BTreeSet<String> {
    with_mode(project, wasmkeep_server::apps::Writes::Gated)
}

pub(crate) fn requires(project: &Project) -> BTreeMap<String, std::collections::BTreeSet<String>> {
    project
        .classes
        .iter()
        .filter(|(_, c)| !c.item.requires.is_empty())
        .map(|(n, c)| (n.clone(), c.item.requires.clone()))
        .collect()
}

/// WebSockets `wasmkeep dev` asks for, as a node's default.
const DEV_SOCKETS: usize = 50_000;

/// What `wasmkeep dev` serves, from the open-files `limit` (if known) and
/// the instance pool: the connectors' sockets first, then the rest sized as
/// a node sizes it ([`wasmkeep_server::fds::budget`]).
#[derive(Debug, PartialEq, Eq)]
struct DevBudget {
    connector_sockets: u64,
    public_connections: usize,
    resident_actors: usize,
    front_requests: usize,
    socket_sessions: usize,
}

fn dev_budget(limit: Option<u64>, pool: usize) -> DevBudget {
    let front = wasmkeep_server::fds::default_front_requests(pool).max(1);
    let requested = wasmkeep_server::fds::Budget {
        public_connections: wasmkeep_server::ServeLimits::default().max_connections,
        cluster_connections: 0,
        resident_actors: wasmkeep_server::fds::resident_limit(pool, front),
        socket_sessions: DEV_SOCKETS,
    };
    let Some(limit) = limit else {
        return DevBudget {
            connector_sockets: wasmkeep_server::fds::CONNECTOR_SOCKETS_PER_APP,
            public_connections: requested.public_connections,
            resident_actors: requested.resident_actors,
            front_requests: front,
            socket_sessions: requested.socket_sessions,
        };
    };
    let (connector_sockets, rest) = wasmkeep_server::fds::connector_reserve(limit, 1);
    let effective = wasmkeep_server::fds::budget(rest, requested);
    DevBudget {
        connector_sockets,
        public_connections: effective.public_connections.max(1),
        resident_actors: effective.resident_actors.max(1),
        // A front request holds a client connection: no more than those.
        front_requests: front.min(effective.public_connections).max(1),
        socket_sessions: effective.socket_sessions,
    }
}

/// Files `wasmkeep dev` never serves as assets: the `[dev] env` and
/// `[dev] connections` files.
fn dev_never(project: &Project) -> Vec<&std::path::Path> {
    project::never_published(project)
}

/// What the dev listener admits: the budget's public connections, not the
/// node default.
fn dev_serve_limits(sized: &DevBudget) -> wasmkeep_server::ServeLimits {
    wasmkeep_server::ServeLimits {
        max_connections: sized.public_connections,
        ..wasmkeep_server::ServeLimits::default()
    }
}

/// Scans the assets `local` serves, the `never` files protected first.
/// `local` keeps every file it has seen at those paths (each held open)
/// and refuses it on each read, so an asset replaced by a link to one
/// between scans is not served either. A file replaced at one of those
/// paths during the scan is protected too, and the scan runs again.
pub(crate) fn dev_scan(
    local: &wasmkeep_server::assets::Local,
    rules: &wasmkeep_server::assets::Index,
    never: &[&std::path::Path],
) -> anyhow::Result<crate::assets::Scan> {
    let protect = || -> anyhow::Result<usize> {
        for path in never {
            local.protect(path).with_context(|| {
                format!(
                    "{}: cannot read it to keep it out of the assets",
                    path.display()
                )
            })?;
        }
        Ok(local.protected().len())
    };
    for _ in 0..3 {
        let before = protect()?;
        let scan = crate::assets::scan_dev_at_excluding(
            &local.directory()?,
            rules.clone(),
            &local.protected(),
        )?;
        if protect()? == before {
            return Ok(scan);
        }
    }
    anyhow::bail!("a [dev] env or connections file kept changing during the asset scan")
}

pub(crate) fn run(mut project: Project, options: Options) -> anyhow::Result<()> {
    if !project.jobs.is_empty() {
        tracing::warn!(
            "Local development does not run scheduled jobs; deploy the project to run them."
        );
    }
    // Connections (ADR 0032): the URLs file read and checked.
    let urls = match &project.dev.connections {
        Some(path) => crate::serve::read_connections_file(path)?,
        None => BTreeMap::new(),
    };
    if options.no_huge_pages {
        crate::huge_pages(crate::HugePages::Off);
    }
    let builds = first_builds(&project)?;
    if let Some(assets) = &mut project.assets {
        assets.dir = assets.dir.canonicalize().context("assets directory")?;
    }
    // Taken before the first load and the first assets scan: a change made
    // since is seen by the first poll.
    let seen = Seen {
        builds,
        inputs: fingerprint(inputs(&project).iter().map(PathBuf::as_path)),
        assets: project.assets.as_ref().map(|a| asset_fingerprint(&a.dir)),
    };
    let rt = wasmkeep_cli::serving_runtime()?;
    let _entered = rt.enter();
    let runtime = Runtime::new(&RuntimeConfig {
        experimental_wasi_0_3: options.experimental_wasi_0_3,
        ..RuntimeConfig::default()
    })?;
    let loaded = load(&project, |wasm| Ok(runtime.compile(wasm)?))?;
    let local = local_values(&project)?;
    let rules = rules(&project)?;

    wasmkeep_cli::prepare_data_root(&options.data_dir)?;
    let mut config = ActorConfig::new(&options.data_dir);
    config.tenant = project.tenant.clone();
    config.app = project.name.clone();
    config.egress = options.egress.clone();
    // Connections (ADR 0032): `wasmkeep dev` reaches a database on this
    // machine over plain TCP (loopback is opened), and public ones over
    // verified TLS; any other private address is refused, as on a node
    // without `--allow-connection`.
    // Its connector sockets come off the open-files limit first, and what
    // is left sizes what it serves, as on a node.
    let pool = usize::try_from(runtime.max_instances()).unwrap_or(usize::MAX);
    let sized = dev_budget(wasmkeep_server::fds::raise_open_files_limit(1 << 20), pool);
    config.connect =
        wasmkeep_server::connect::ConnectPolicy::allowing(crate::serve::dev_connection_ranges())
            .with_sockets(sized.connector_sockets);
    config.mailbox.max_resident = config.mailbox.max_resident.min(sized.resident_actors);
    config.socket_budget = wasmkeep_server::SocketBudget::new(DEV_SOCKETS, sized.socket_sessions);
    config.connection_urls = urls;
    config.connections = project.connections.clone();
    config.guest_log = options.guest_log.clone();
    let mut env = wasmkeep_server::ActorEnv::default();
    for name in project.classes.keys() {
        env.extend(name, local.clone());
    }
    config.env = env;
    config.front_env = local;
    config.access = rules.clone();
    config.config = loaded.config.clone();
    config.requires = requires(&project);
    config.batched = batched(&project);
    config.peer_held = peer_held(&project);
    config.gated = gated(&project);
    config.limits = project.limits.clone();
    config.front = loaded.front.clone();
    config.local_assets = project
        .assets
        .as_ref()
        .map(|assets| {
            let local = wasmkeep_server::assets::Local::new(&assets.dir, assets.rules.clone())?;
            let scan = dev_scan(&local, &assets.rules, &dev_never(&project))?;
            scan.log();
            local.replace(scan.bundle.index);
            Ok::<_, anyhow::Error>(local)
        })
        .transpose()?;
    let local_assets = config.local_assets.clone();
    let front_requests = sized.front_requests;
    config.max_front_requests = Some(front_requests);
    // The one before may still be ending.
    rt.block_on(wasmkeep_server::data_lock::hold_soon(
        &options.data_dir,
        &config.tenant,
        &config.app,
    ))?;
    let service = ActorService::new(runtime, config, loaded.classes)?;
    let front = HttpComponent::deployed(&service)
        .with_egress(options.egress)
        .with_guest_log(options.guest_log)
        .with_max_requests(front_requests);
    let app = wasmkeep_server::App {
        front: Some(front),
        actors: Some(service.clone()),
    };

    rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind(options.listen)
            .await
            .map_err(|e| crate::bind_error(e, options.listen, "--listen"))?;
        let addr = listener.local_addr()?;
        tracing::info!("listening on http://{addr}");
        tracing::info!(
            app = %format!("{}/{}", project.tenant, project.name),
            file = %project.path.display(),
            "running the project file"
        );
        if project.front.is_some() {
            tracing::info!("serving the front at http://{addr}/");
        }
        for (name, class) in &project.classes {
            tracing::info!(
                "serving {name} at http://{addr}/actor/{name}/<name>/ (access {})",
                class.access
            );
        }
        tracing::info!(
            "watching for changes (Ctrl-C to stop; restart to read {} or {} again)",
            project::FILE_NAME,
            project.dev.env.display()
        );
        let watcher = tokio::spawn(watch(
            project,
            seen,
            service.clone(),
            rules,
            options.poll,
            local_assets,
        ));
        let served = wasmkeep_server::serve_with(
            listener,
            app,
            async {
                crate::stop_signal().await;
                tracing::info!("shutting down");
            },
            dev_serve_limits(&sized),
        )
        .await;
        watcher.abort();
        served.map_err(anyhow::Error::from)
    })
}

type Fingerprint = u64;

fn asset_fingerprint(root: &Path) -> Fingerprint {
    fingerprint([root])
}

/// What a reload reads: every component and configuration file. The local
/// values are read at start only.
fn inputs(project: &Project) -> Vec<PathBuf> {
    project::items(project)
        .into_iter()
        .flat_map(|(_, item)| std::iter::once(item.component.clone()).chain(item.config.clone()))
        .collect()
}

/// Each item's `watch` fingerprint.
fn watched(project: &Project) -> Vec<Fingerprint> {
    project::items(project)
        .into_iter()
        .map(|(_, item)| fingerprint(item.watch.iter().map(PathBuf::as_path)))
        .collect()
}

/// What the watcher keeps between polls: each item's `watch` fingerprint
/// as it was when its build started, and the items whose last build
/// failed.
struct Builds {
    seen: Vec<Fingerprint>,
    failed: std::collections::BTreeSet<usize>,
    assets_seen: Vec<u64>,
    assets_failed: bool,
}

impl Builds {
    fn new(project: &Project) -> Self {
        Self {
            seen: watched(project),
            assets_seen: project
                .assets
                .as_ref()
                .map(|a| a.watch.iter().map(|p| asset_fingerprint(p)).collect())
                .unwrap_or_default(),
            assets_failed: false,
            failed: std::collections::BTreeSet::new(),
        }
    }

    /// Runs `build` for each item whose `watch` paths changed since its
    /// last build started: an edit saved while a build runs is a change
    /// for the next poll, so it is built too (a build must not write under
    /// its own `watch` paths). Returns whether every item's last build
    /// succeeded: a failure holds the reload until that item builds, so a
    /// mix of old and new parts never loads.
    fn poll(
        &mut self,
        project: &Project,
        mut build: impl FnMut(&str, &str) -> anyhow::Result<()>,
    ) -> bool {
        if let Some(assets) = &project.assets {
            let now: Vec<_> = assets.watch.iter().map(|p| asset_fingerprint(p)).collect();
            if now != self.assets_seen {
                self.assets_seen = now;
                if let Some(cmd) = &assets.build {
                    self.assets_failed = match build("assets", cmd) {
                        Ok(()) => false,
                        Err(e) => {
                            tracing::warn!(error = %e, "assets build failed");
                            true
                        }
                    };
                }
            }
        }
        let now = watched(project);
        for (i, (what, item)) in project::items(project).into_iter().enumerate() {
            if item.watch.is_empty() || now[i] == self.seen[i] {
                continue;
            }
            self.seen[i] = now[i];
            let Some(cmd) = &item.build else {
                continue;
            };
            tracing::info!("change detected in {what}, rebuilding");
            match build(&what, cmd) {
                Ok(()) => {
                    self.failed.remove(&i);
                }
                Err(e) => {
                    self.failed.insert(i);
                    tracing::warn!(error = %format!("{e:#}"), "build failed; still serving the previous version");
                }
            }
        }
        self.failed.is_empty() && !self.assets_failed
    }
}

/// Runs every item's build once, the `watch` fingerprints taken before it
/// starts: an edit saved during the first build is a change for the first
/// poll, so it is built too.
fn first_builds(project: &Project) -> anyhow::Result<Builds> {
    let builds = Builds::new(project);
    project::run_builds(project)?;
    Ok(builds)
}

/// What the watcher starts from, taken before the first build, load and
/// assets scan.
struct Seen {
    builds: Builds,
    inputs: Fingerprint,
    assets: Option<Fingerprint>,
}

/// Polls each item's `watch` paths (a change runs its build) and the
/// inputs (a change reloads the app). A failed build or reload keeps the
/// previous version serving.
async fn watch(
    project: Project,
    seen: Seen,
    service: ActorService,
    rules: wasmkeep_server::AccessRules,
    poll: Duration,
    local_assets: Option<std::sync::Arc<wasmkeep_server::assets::Local>>,
) {
    let Seen {
        mut builds,
        inputs: mut seen_inputs,
        assets: mut assets_seen,
    } = seen;
    let requires = requires(&project);
    let mut seq = 1;
    loop {
        tokio::time::sleep(poll).await;
        let built = tokio::task::block_in_place(|| {
            builds.poll(&project, |what, cmd| {
                project::run_build(&project.dir, what, cmd)
            })
        });
        if let (Some(assets), Some(local)) = (&project.assets, &local_assets) {
            let now = Some(asset_fingerprint(&assets.dir));
            if now != assets_seen {
                assets_seen = now;
                match tokio::task::block_in_place(|| {
                    dev_scan(local, &assets.rules, &dev_never(&project))
                }) {
                    Ok(scan) => {
                        scan.log();
                        local.replace(scan.bundle.index);
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "assets directory unavailable");
                        local.replace(assets.rules.clone());
                    }
                }
            }
        }
        // Not seen while a build has failed: the reload comes once every
        // changed item builds.
        let inputs_now = fingerprint(inputs(&project).iter().map(PathBuf::as_path));
        if inputs_now == seen_inputs || !built {
            continue;
        }
        seen_inputs = inputs_now;
        let runtime = service.runtime().clone();
        let p = project.clone();
        let loaded =
            tokio::task::spawn_blocking(move || load(&p, |wasm| Ok(runtime.compile(wasm)?))).await;
        let loaded = match loaded {
            Ok(Ok(l)) => l,
            Ok(Err(e)) => {
                tracing::warn!(error = %format!("{e:#}"), "not reloaded; still serving the previous version");
                continue;
            }
            Err(e) => {
                tracing::warn!(error = %e, "reload task failed");
                continue;
            }
        };
        seq += 1;
        match service.apply_deployed(
            seq,
            &loaded.classes,
            &rules,
            &loaded.config,
            &requires,
            &batched(&project),
            &peer_held(&project),
            &gated(&project),
            loaded.front.as_ref(),
            &project.limits,
        ) {
            Ok(()) => tracing::info!("reloaded"),
            Err((name, e)) => {
                tracing::warn!(class = %name, error = %format!("{e:#}"), "rejected; still serving the previous version");
            }
        }
    }
}

#[cfg(test)]
mod tests {

    /// `wasmkeep dev` takes its connector sockets off the limit first, and
    /// sizes residents, front requests and WebSockets from what is left.
    #[test]
    fn dev_sizes_what_it_serves_from_what_the_connectors_leave() {
        let roomy = dev_budget(Some(1 << 20), 64);
        assert_eq!(
            roomy.connector_sockets,
            wasmkeep_server::fds::CONNECTOR_SOCKETS_PER_APP
        );
        let tight = dev_budget(Some(2048), 64);
        let (reserved, rest) = wasmkeep_server::fds::connector_reserve(2048, 1);
        assert_eq!(tight.connector_sockets, reserved);
        let node = wasmkeep_server::fds::budget(
            rest,
            wasmkeep_server::fds::Budget {
                public_connections: wasmkeep_server::ServeLimits::default().max_connections,
                cluster_connections: 0,
                resident_actors: wasmkeep_server::fds::resident_limit(64, 7),
                socket_sessions: DEV_SOCKETS,
            },
        );
        assert_eq!(tight.socket_sessions, node.socket_sessions);
        assert_eq!(tight.resident_actors, node.resident_actors.max(1));
        // The limits handed to the listener admit what the budget leaves,
        // not the node default, and everything together fits the limit,
        // the reserve included.
        let limits = dev_serve_limits(&tight);
        assert!(limits.max_connections < wasmkeep_server::ServeLimits::default().max_connections);
        assert_eq!(limits.max_connections, tight.public_connections);
        assert_eq!(
            dev_serve_limits(&roomy).max_connections,
            wasmkeep_server::ServeLimits::default().max_connections
        );
        let used = tight.connector_sockets
            + wasmkeep_server::fds::RESERVED
            + limits.max_connections as u64
            + tight.resident_actors as u64 * wasmkeep_server::fds::PER_ACTOR
            + tight.socket_sessions as u64 * 2;
        assert!(used <= 2048, "{used}");
        assert!(tight.socket_sessions < DEV_SOCKETS);
    }
    use super::*;
    use std::time::SystemTime;

    /// Each scan protects the file now at the `[dev] connections` path and
    /// keeps the ones seen before: a link to a replaced URL file is still
    /// left out, and still refused on read.
    #[cfg(unix)]
    #[test]
    fn dev_keeps_every_url_file_it_has_seen_out_of_the_assets() {
        let root = tempfile::tempdir().unwrap();
        let urls = root.path().join("db.urls");
        std::fs::write(&urls, "main=postgres://u:old@h/d\n").unwrap();
        let web = root.path().join("web");
        std::fs::create_dir_all(&web).unwrap();
        std::fs::write(web.join("index.html"), "hi").unwrap();
        let rules = wasmkeep_server::assets::Index::default();
        let local = wasmkeep_server::assets::Local::new(&web, rules.clone()).unwrap();
        let never = [urls.as_path()];
        dev_scan(&local, &rules, &never).unwrap();
        assert_eq!(local.protected().len(), 1);
        // The old file kept under another name, then the URL file replaced.
        std::fs::hard_link(&urls, web.join("old.txt")).unwrap();
        std::fs::write(root.path().join("new.urls"), "main=postgres://u:new@h/d\n").unwrap();
        std::fs::rename(root.path().join("new.urls"), &urls).unwrap();
        std::fs::hard_link(&urls, web.join("new.txt")).unwrap();
        let scan = dev_scan(&local, &rules, &never).unwrap();
        assert_eq!(local.protected().len(), 2);
        let files = &scan.bundle.index.files;
        assert!(files.contains_key("index.html"));
        assert!(!files.contains_key("old.txt") && !files.contains_key("new.txt"));
        // A path that cannot be read (not a missing file) refuses the scan.
        let bad = root.path().join("db.urls/x");
        assert!(dev_scan(&local, &rules, &[bad.as_path()]).is_err());
    }

    /// Two items watching `a/` and `b/`, each with a build.
    fn two_items(dir: &Path) -> Project {
        for part in ["a", "b"] {
            std::fs::create_dir_all(dir.join(part)).unwrap();
            std::fs::write(dir.join(part).join("src"), "1").unwrap();
        }
        let text = "[app]\ntenant='t'\nname='n'\n\
                    [classes.a]\ncomponent='a.wasm'\nbuild='make a'\nwatch=['a']\n\
                    [classes.b]\ncomponent='b.wasm'\nbuild='make b'\nwatch=['b']\n";
        project::parse(text, &dir.join(project::FILE_NAME)).unwrap()
    }

    /// A later modification time than any before (coarse clocks too).
    fn touch(path: &Path, n: u64) {
        std::fs::write(path, n.to_string()).unwrap();
        let t = SystemTime::now() + Duration::from_secs(10 * n);
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(t)
            .unwrap();
    }

    /// An edit saved while the first build runs (at start, before the
    /// watcher) is built by the first poll.
    #[cfg(unix)]
    #[test]
    fn an_edit_during_the_first_build_is_built_by_the_first_poll() {
        let dir = tempfile::tempdir().unwrap();
        let text = "[app]\ntenant='t'\nname='n'\n\
                    [classes.a]\ncomponent='a.wasm'\nbuild='echo 2 > a/src'\nwatch=['a']\n";
        std::fs::create_dir_all(dir.path().join("a")).unwrap();
        touch(&dir.path().join("a/src"), 1);
        let p = project::parse(text, &dir.path().join(project::FILE_NAME)).unwrap();
        let mut builds = first_builds(&p).unwrap();
        let mut ran = Vec::new();
        assert!(builds.poll(&p, |w, _| {
            ran.push(w.to_owned());
            Ok(())
        }));
        assert_eq!(ran, ["class a"], "the edit during the first build");
    }

    #[test]
    fn a_change_under_watch_builds_and_an_edit_during_the_build_builds_again() {
        let dir = tempfile::tempdir().unwrap();
        let p = two_items(dir.path());
        let mut builds = Builds::new(&p);
        let mut ran = Vec::new();
        assert!(builds.poll(&p, |w, _| {
            ran.push(w.to_owned());
            Ok(())
        }));
        assert!(ran.is_empty(), "nothing changed: {ran:?}");

        // An edit, and another saved while its build runs.
        touch(&dir.path().join("a/src"), 1);
        let src = dir.path().join("a/src");
        assert!(builds.poll(&p, |w, _| {
            ran.push(w.to_owned());
            touch(&src, 2);
            Ok(())
        }));
        assert_eq!(ran, ["class a"]);
        assert!(builds.poll(&p, |w, _| {
            ran.push(w.to_owned());
            Ok(())
        }));
        assert_eq!(ran, ["class a", "class a"], "the edit during the build");
        assert!(builds.poll(&p, |w, _| {
            ran.push(w.to_owned());
            Ok(())
        }));
        assert_eq!(ran.len(), 2, "nothing more changed: {ran:?}");
    }

    #[test]
    fn a_rename_under_watch_rebuilds_only_its_item() {
        let dir = tempfile::tempdir().unwrap();
        let p = two_items(dir.path());
        let mut builds = Builds::new(&p);
        std::fs::rename(dir.path().join("a/src"), dir.path().join("a/renamed")).unwrap();
        let mut ran = Vec::new();
        assert!(builds.poll(&p, |what, _| {
            ran.push(what.to_owned());
            Ok(())
        }));
        assert_eq!(ran, ["class a"]);
    }

    #[test]
    fn a_failed_build_holds_the_reload_until_it_builds() {
        let dir = tempfile::tempdir().unwrap();
        let p = two_items(dir.path());
        let mut builds = Builds::new(&p);
        touch(&dir.path().join("a/src"), 1);
        touch(&dir.path().join("b/src"), 1);
        let ok = builds.poll(&p, |w, _| {
            if w == "class a" {
                anyhow::bail!("broken")
            }
            Ok(())
        });
        assert!(!ok, "a failed");
        // Nothing else changes: still held (b alone would load a mix).
        assert!(!builds.poll(&p, |_, _| Ok(())));
        // b changes and builds: still held, a has not built.
        touch(&dir.path().join("b/src"), 2);
        assert!(!builds.poll(&p, |_, _| Ok(())));
        // a fixed: the reload may go.
        touch(&dir.path().join("a/src"), 2);
        let mut ran = Vec::new();
        assert!(builds.poll(&p, |w, _| {
            ran.push(w.to_owned());
            Ok(())
        }));
        assert_eq!(ran, ["class a"]);
    }
}
