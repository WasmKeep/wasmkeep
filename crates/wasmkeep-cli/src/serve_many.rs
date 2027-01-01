//! `serve --node-file` with several apps, or with a hostname table (ADR
//! 0038): one process, three ports, one app runtime per `[[app]]`, each
//! started (and started again after a verdict) as `serve --app` starts its
//! node. The single-app path (`serve` in `main.rs`) is unchanged.

use std::sync::Arc;

use anyhow::Context as _;
use wasmkeep_runtime::{ComponentCache, Runtime, RuntimeConfig};
use wasmkeep_server::apps::AppRef;
use wasmkeep_server::{ActorConfig, ActorService, App, ClusterConfig, HttpComponent};

use crate::node_file::NodeFile;
use crate::{
    ClusterPlaintext, DEPLOY_CHECK_EVERY, ServeArgs, egress_policy, front_requests, load_env,
    load_front_env, require_rooted, serve_app_rules, serve_writes, stop_signal,
};

/// What the app runtimes of one process share.
struct Shared {
    assets_cache: Arc<wasmkeep_server::assets::Cache>,
    runtime: Runtime,
    cache: ComponentCache,
    guest_log: wasmkeep_server::GuestLog,
    socket_budget: Arc<wasmkeep_server::SocketBudget>,
    requested_sockets: usize,
    /// How many apps the process serves.
    apps: usize,
    /// The process's resident pool (ADR 0038, section 8).
    residents: Arc<wasmkeep_runtime::ResidentPool>,
    front_requests: usize,
    max_connections: usize,
    process: Arc<wasmkeep_server::NodeProcess>,
    store: Arc<dyn object_store::ObjectStore>,
    /// Every HTTP attempt of `store`'s client.
    attempts: Arc<wasmkeep_server::settle::Settle>,
    /// The same bucket, by a client that repeats no request.
    store_once: Arc<dyn object_store::ObjectStore>,
    files: wasmkeep_server::blobs::FileRequests,
    prefix: String,
    bucket: String,
    /// Presigns downloads when the start proof passed, once per process
    /// (ADR 0030, section 4): every app runtime, a restarted one included.
    presigner: Option<wasmkeep_server::blobs::links::Presigner>,
    /// The node's outbound budgets, shared by every app's policy.
    egress_limits: wasmkeep_server::egress::NodeLimits,
    /// Keeps the certificates of the apps' hostnames, each by its place in the file.
    edge: crate::edge::Bound,
    /// The connectors' budgets (calls in flight, lookups), one for the
    /// process, shared by every app's policy.
    connect_budget: wasmkeep_server::connect::ConnectPolicy,
}

pub(crate) fn process_budget(
    file: &NodeFile,
    requested: wasmkeep_server::fds::Budget,
    descriptors: Option<u64>,
) -> anyhow::Result<(wasmkeep_server::fds::Budget, u64)> {
    // The connectors' sockets of every app come off the limit first (ADR
    // 0032, section 8), one budget for the process.
    let mut connector_sockets =
        wasmkeep_server::fds::CONNECTOR_SOCKETS_PER_APP * file.apps.len() as u64;
    let effective = match descriptors {
        Some(limit) => {
            let (sockets, limit) = wasmkeep_server::fds::connector_reserve(limit, file.apps.len());
            connector_sockets = sockets;
            let sockets_asked = file.limits.max_sockets_per_node.is_some();
            let effective =
                wasmkeep_server::fds::budget_with_socket_priority(limit, requested, sockets_asked);
            crate::serve::say_budget(limit, requested, effective, sockets_asked);
            effective
        }
        None => requested,
    };
    file.check_resident_floors(effective.resident_actors)
        .map_err(|why| match descriptors {
            Some(limit) => anyhow::anyhow!("{why} with {limit} file descriptors available ({connector_sockets} reserved for connectors)"),
            None => anyhow::anyhow!("{why}"),
        })?;
    Ok((effective, connector_sockets))
}

/// Serves the apps `file` lists, `base` holding the process's flags.
pub(crate) fn serve_many(file: &NodeFile, base: &ServeArgs) -> anyhow::Result<()> {
    let mut entries = Vec::new();
    for i in 0..file.apps.len() {
        let mut args = base.clone();
        file.apply_entry(i, &mut args)?;
        anyhow::ensure!(
            args.node_id.is_some() && args.cluster_listen.is_some(),
            "{}: an app served beside others or by hostname is a cluster node: give it a \
             node-id, and the file [listen] cluster and cluster-advertise",
            file.apps[i].at
        );
        entries.push((args, file.apps[i].hostnames.clone()));
    }
    // Once per process (not per app start): each distinct data directory.
    let data_dirs: std::collections::BTreeSet<&std::path::Path> = entries
        .iter()
        .map(|(args, _)| args.data_dir.as_path())
        .collect();
    for dir in data_dirs {
        wasmkeep_cli::prepare_data_root(dir)?;
    }
    let bucket = base.bucket.clone().context("--node-file needs --bucket")?;
    let wasmkeep_cli::WatchedBucket {
        store,
        once,
        files,
        prefix,
        attempts,
    } = crate::open_bucket_watched(&bucket)?;
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: base.max_instances,
        cpu_budget: std::time::Duration::from_millis(base.cpu_budget_ms),
        // One engine for the process: the opt-in is the process's.
        experimental_wasi_0_3: base.experimental_wasi_0_3
            || file.process.experimental_wasi_0_3 == Some(true),
        ..RuntimeConfig::default()
    })?;
    let pool = runtime.max_instances() as usize;
    let front = front_requests(base.max_front_requests, pool, true, true)?;
    let wanted_resident = wasmkeep_server::fds::resident_limit(pool, front);
    let requested_sockets = file.limits.max_sockets_per_node.unwrap_or(50_000);
    let requested = wasmkeep_server::fds::Budget {
        public_connections: base.max_connections,
        cluster_connections: wasmkeep_server::fds::CLUSTER_CONNECTIONS,
        resident_actors: wanted_resident,
        socket_sessions: requested_sockets,
    };
    let (effective, connector_sockets) = process_budget(
        file,
        requested,
        wasmkeep_server::fds::raise_open_files_limit(1 << 20),
    )?;
    let socket_budget = wasmkeep_server::SocketBudget::with_queued_bytes(
        requested_sockets,
        effective.socket_sessions,
        file.limits
            .max_queued_bytes_per_node
            .unwrap_or(wasmkeep_server::DEFAULT_QUEUED_BYTES),
    );
    let cache = ComponentCache::new(runtime.clone(), &base.cache_dir)?;
    let rt = wasmkeep_cli::serving_runtime()?;
    let _entered = rt.enter();
    let supervisor = match file.process.id.as_deref() {
        Some(name) => wasmkeep_server::Supervisor::named(name),
        None => wasmkeep_server::Supervisor::new(),
    };
    let presigner = wasmkeep_cli::blob_links::presigner(
        rt.handle(),
        base.blob_links,
        &bucket,
        base.blob_link_endpoint.as_deref(),
        &store,
        &prefix,
    )?;
    // A witness store answers once it heard every app that is served from it.
    let witnessing = entries.iter().filter(|(args, _)| !args.no_witness);
    supervisor
        .process()
        .serve_from(witnessing.filter_map(|(args, _)| {
            let (tenant, name) = args.app.as_ref()?;
            Some((args.data_dir.clone(), format!("{tenant}/{name}")))
        }));
    let hostnames = file.apps.iter().flat_map(|a| a.hostnames.clone());
    let mut ordering = Vec::new();
    for (args, hosts) in entries.iter().filter(|_| file.edge.auto) {
        let (tenant, name) = args.app.as_ref().context("an [[app]] names its app")?;
        let keys = args.secrets_keys.iter();
        let keys: Vec<_> = keys
            .map(|p| wasmkeep_server::secrets::SecretsKey::load(p))
            .collect::<Result<_, _>>()?;
        ordering.push(crate::edge::Ordering {
            key: keys.first().cloned(),
            store: wasmkeep_server::https::bucket::CertificateStore::new(
                Arc::clone(&store),
                &prefix,
                tenant,
                name,
                keys,
            ),
            hosts: hosts.clone(),
            app: format!("{tenant}/{name}"),
        });
    }
    let mut bound = rt.block_on(crate::edge::bind(&file.edge, hostnames.collect(), ordering))?;
    let edge = std::mem::take(&mut bound.edge);
    let shared = Arc::new(Shared {
        edge: bound,
        presigner,
        assets_cache: wasmkeep_server::assets::Cache::new(base.assets_cache_bytes),
        runtime,
        cache,
        guest_log: wasmkeep_server::GuestLog::new(base.guest_log_rate),
        socket_budget,
        requested_sockets,
        apps: file.apps.len(),
        residents: wasmkeep_runtime::ResidentPool::new(effective.resident_actors.max(1)),
        front_requests: front,
        max_connections: effective.public_connections,
        process: supervisor.process(),
        store,
        attempts,
        store_once: once,
        files,
        prefix,
        bucket: bucket.clone(),
        egress_limits: wasmkeep_server::egress::NodeLimits::shared_by(file.apps.len()),
        connect_budget: wasmkeep_server::connect::ConnectPolicy::default()
            .with_sockets(connector_sockets),
    });
    let mut specs = Vec::new();
    let mut usage = Vec::new();
    for (i, (mut args, hostnames)) in entries.into_iter().enumerate() {
        args.blob_link_base = crate::link_base(&args, &hostnames);
        let floors = (file.apps[i].min_resident, file.apps[i].max_resident);
        let (tenant, name) = args.app.clone().context("an [[app]] names its app")?;
        usage.push((
            tenant.clone(),
            name.clone(),
            args.node_id.clone().context("no node id")?,
        ));
        let (shared, args) = (Arc::clone(&shared), Arc::new(args));
        let build: wasmkeep_server::BuildRuntime = Arc::new(move || {
            let (shared, args) = (Arc::clone(&shared), Arc::clone(&args));
            Box::pin(async move {
                Box::pin(start_runtime(&shared, i, &args, floors))
                    .await
                    .map_err(|e| format!("{e:#}"))
            })
        });
        specs.push(wasmkeep_server::AppSpec {
            name: format!("{tenant}/{name}"),
            hostnames,
            build,
        });
    }
    let limits = wasmkeep_server::ServeLimits {
        max_connections: shared.max_connections,
        cluster_connections: effective.cluster_connections,
        front_reservations: Some(shared.front_requests),
        connections_per_address: file.edge.max_connections_per_address,
        ..wasmkeep_server::ServeLimits::default()
    };
    let public = file.listen.public.unwrap_or(base.listen);
    let cluster = file.listen.cluster.context("a cluster listener")?;
    rt.block_on(async move {
        // Bound now, so a port in use stops the start at once; listened on
        // later, so a starting process refuses connections instead of holding
        // them unread.
        let public_listener =
            wasmkeep_server::bind_port(public).with_context(|| format!("binding {public}"))?;
        let metrics = match file.listen.metrics {
            Some(addr) => Some(
                wasmkeep_server::bind_port(addr)
                    .with_context(|| format!("binding {addr} for metrics"))?,
            ),
            None => None,
        };
        let cluster_listener = wasmkeep_server::bind_port(cluster)
            .with_context(|| format!("binding {cluster} for the cluster listener"))?;
        tracing::info!(
            "ports {} (public), {} (cluster) bound; listening once an app has started, the \
             public one once every app has, or 10 s later",
            public_listener.local_addr()?,
            cluster_listener.local_addr()?
        );
        let writer =
            crate::app_usage::Writer::start(usage, Some(bucket), base.data_dir.clone(), None);
        let result = supervisor
            .serve_apps(
                wasmkeep_server::Listeners {
                    public: public_listener,
                    cluster: Some(cluster_listener),
                    metrics,
                    metrics_hosts: file.listen.metrics_hosts.clone(),
                    edge,
                },
                specs,
                stop_signal,
                limits,
            )
            .await;
        writer.finish().await;
        result?;
        anyhow::Ok(())
    })
}

/// One start of the app runtime `args` describes: what `serve --app` runs
/// for its node, the start check included, without waiting for a first
/// deploy (an app not deployed yet is tried again, after the backoff).
async fn start_runtime(
    shared: &Shared,
    // Its place in the file.
    i: usize,
    args: &ServeArgs,
    (min_resident, max_resident): (Option<usize>, Option<usize>),
) -> anyhow::Result<wasmkeep_server::Runtime> {
    let (tenant, name) = args.app.clone().context("no app")?;
    let node_id = args.node_id.clone().context("no node id")?;
    let advertise = args.advertise.clone().context("no public-advertise")?;
    let egress = egress_policy(
        args.allow_outbound.clone(),
        args.allow_outbound_port.clone(),
        &args.outbound_ca,
    )?
    .sharing(&shared.egress_limits)
    .on_node(
        &format!("{tenant}/{name}"),
        &crate::serve::told_addresses(args),
    );
    let front_env = load_front_env(&args.front_env)?;
    // This app's connection URLs (ADR 0032): read and checked.
    let connection_urls = crate::serve::load_connections(&args.connection)?;
    // Its own ranges, the process's budgets (ADR 0038).
    let connect = crate::connect_policy(
        args.allow_connection.clone(),
        args.allow_outbound_port.clone(),
        &args.outbound_ca,
    )?
    .sharing(&shared.connect_budget)
    .one_of(shared.apps);
    // Before anything of the app here is read or removed, and before its lease.
    wasmkeep_server::data_lock::hold_soon(&args.data_dir, &tenant, &name).await?;
    // The start check's first read, beside what follows: its wait counts from there.
    let first_read = tokio::spawn(wasmkeep_server::first_lease_read(
        Arc::clone(&shared.store),
        shared.prefix.clone(),
        node_id.clone(),
    ));
    let app_ref = AppRef::new(Arc::clone(&shared.store), &shared.prefix, &tenant, &name);
    // A deleted app is never served, and this node's files of it go
    // (ADR 0028).
    let local = wasmkeep_server::local_app_dir(&args.data_dir, &tenant, &name);
    wasmkeep_server::data_home::before_a_cluster(&local).map_err(|why| anyhow::anyhow!(why))?;
    let (blob_epoch, witness_epoch) = app_ref
        .prepare_local_and_witness(&local)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let current = app_ref
        .current()
        .await?
        .with_context(|| format!("{tenant}/{name} is not deployed yet"))?;
    let loaded = app_ref.deployed_version(current).await?;
    let startup_snapshot = loaded.startup_snapshot();
    let wasmkeep_server::apps::DeployedVersion {
        current,
        version: deployed,
    } = loaded;
    require_rooted(&current, &tenant, &name, &shared.bucket)?;
    let residents = Arc::clone(&shared.residents);
    let mut config = ActorConfig::one_of(shared.apps, residents, &args.data_dir);
    config.app_limits = args.app_limits.clone();
    config.tenant = tenant.clone();
    config.app = name.clone();
    config.blob_epoch = blob_epoch;
    config.witness_epoch = Some(witness_epoch);
    config.max_blob_bytes = args.max_blob_bytes;
    config.max_app_blob_bytes = args.max_app_blob_bytes;
    config.blob_links = wasmkeep_server::blobs::links::LinkSettings {
        presigner: shared.presigner.clone(),
        base: args.blob_link_base.clone(),
    };
    config.egress = egress.clone();
    config.connect = connect;
    config.connection_urls = connection_urls;
    config.connections = deployed.connections.clone();
    config.guest_log = shared.guest_log.clone();
    config.storage.max_sql_cpu_per_event = std::time::Duration::from_millis(args.sql_cpu_budget_ms);
    config.storage.sqlite_heap_bytes = args
        .sqlite_heap_bytes
        .unwrap_or(wasmkeep_storage::DEFAULT_SQLITE_HEAP_BYTES);
    config.config = deployed.config;
    config.requires = deployed.requires;
    config.batched = deployed.batched;
    config.peer_held = deployed.peer_held;
    config.gated = deployed.gated;
    config.placing = deployed.placing;
    config.limits = deployed.limits;
    config.assets = deployed.assets;
    config.assets_cache = shared.assets_cache.clone();
    let cache = shared.cache.for_version();
    config.component_cache = Some(cache.clone());
    config.expire_after_idle = deployed
        .expire
        .iter()
        .map(|(c, s)| (c.clone(), std::time::Duration::from_secs(*s)))
        .collect();
    if let Some(front) = deployed.front {
        let cache = cache.clone();
        let wasm = front.wasm;
        let component = tokio::task::spawn_blocking(move || cache.get_or_compile(&wasm))
            .await
            .context("compiling the deployed front")?
            .context("compiling the deployed front")?;
        config.front = Some(wasmkeep_server::DeployedFront {
            component,
            config: front.config,
            requires: front.requires,
        });
    }
    let mut follow_secrets = None;
    // The same keys open the app's encrypted state (ADR 0051).
    let mut state_secrets = Vec::new();
    if !args.no_secrets {
        let keys = args
            .secrets_keys
            .iter()
            .map(|p| wasmkeep_server::secrets::SecretsKey::load(p))
            .collect::<Result<Vec<_>, _>>()?;
        let secrets = wasmkeep_server::secret_store::SecretStore::new(
            Arc::clone(&shared.store),
            &shared.prefix,
            &tenant,
            &name,
        );
        let opened = match secrets.current().await? {
            None => None,
            Some(_) if keys.is_empty() => anyhow::bail!(
                "{tenant}/{name} has secrets in the bucket: give secrets-key, or no-secrets"
            ),
            Some((seq, _)) => {
                let set = secrets
                    .read(&keys, seq)
                    .await
                    .with_context(|| format!("opening {tenant}/{name}'s secrets"))?;
                Some((seq, set))
            }
        };
        if let Some((_, set)) = &opened {
            config.secrets = set.clone();
        }
        state_secrets.clone_from(&keys);
        follow_secrets = Some((secrets, keys, opened.map(|(seq, _)| seq)));
    }
    // Compiled on a blocking thread: the other apps of this process serve
    // on this runtime meanwhile, and a component embedding a JavaScript
    // engine takes seconds to compile on a cache miss.
    let classes = tokio::task::spawn_blocking(move || {
        let mut classes = Vec::new();
        for (class, wasm) in deployed.classes {
            let component = cache
                .get_or_compile(&wasm)
                .with_context(|| format!("compiling class {class}"))?;
            classes.push((class, component, wasm));
        }
        anyhow::Ok(classes)
    })
    .await
    .context("compiling the deployed classes")??;
    let served: Vec<&str> = classes.iter().map(|(c, _, _)| c.as_str()).collect();
    config.env = load_env(&args.env, &served, false)?;
    serve_writes(&args.writes, &served, true)?;
    config.access = serve_app_rules(&args.access, &served, deployed.access, &tenant, &name)?;
    config.mailbox.idle_timeout = std::time::Duration::from_secs(args.idle_timeout_secs);
    config.idle_memory_trim = std::time::Duration::from_secs(args.idle_memory_trim_secs);
    // Residents from the process's pool, this app's floor kept; its own
    // cap at most the pool's limit.
    config.mailbox.max_resident = max_resident
        .unwrap_or(usize::MAX)
        .min(shared.residents.limit());
    config.min_resident = min_resident;
    config.socket_limits.per_actor = args.max_sockets_per_actor;
    config.socket_limits.per_app = args.max_sockets_per_app.unwrap_or(shared.requested_sockets);
    // Several apps with no socket ceiling of their own: each gets an equal
    // part of the process's queued bytes, so one app's slow readers cannot
    // take what the others need.
    if args.max_sockets_per_app.is_none() && shared.apps > 1 {
        config.socket_limits.queued_bytes_per_app =
            Some(shared.socket_budget.queued_bytes().cap() / shared.apps);
    }
    config.socket_limits.queued_bytes_per_client = args.max_queued_bytes_per_client;
    if let Some(n) = args.max_channels_per_socket {
        config.channels.per_socket = n;
    }
    if let Some(n) = args.max_channel_bytes_per_socket {
        config.channels.bytes_per_socket = n;
    }
    config.socket_budget = Arc::clone(&shared.socket_budget);
    // Its own max-front-requests, within the process's front reservations.
    let front_requests = args
        .max_front_requests
        .unwrap_or(shared.front_requests)
        .min(shared.front_requests);
    config.max_front_requests = Some(front_requests);
    config.no_alarms = args.no_alarms;
    config.max_unsent_age = std::time::Duration::from_millis(args.max_unsent_age_ms);
    config.front_env = front_env;
    let mut cluster = ClusterConfig::new(
        &node_id,
        &advertise,
        Arc::clone(&shared.store),
        Arc::clone(&shared.store_once),
    );
    cluster.bucket_identity = Some(wasmkeep_cli::bucket_identity(&shared.bucket)?);
    cluster.prefix = shared.prefix.clone();
    cluster.file_requests = Some(shared.files.clone());
    cluster.first_read = first_read.await.ok().flatten();
    cluster.attempts = Some(Arc::clone(&shared.attempts));
    cluster.history_retention = std::time::Duration::from_secs(args.history_retention_secs);
    cluster.idle_compaction = !args.no_idle_compaction;
    cluster.idle_sweep = !args.no_idle_sweep;
    cluster.late_landing = wasmkeep_cli::late_landing(cluster.late_landing);
    if args.no_lease_removal {
        cluster.lease_removal = None;
    }
    cluster.ended_record_age = crate::serve::ended_record_age(args);
    cluster.local_copy_retention = args.local_copy_retention_secs.0;
    cluster.failover_wait = args.failover_wait_secs.map(std::time::Duration::from_secs);
    cluster.failover_wait_max = shared.max_connections / 4;
    cluster.follows_app = true;
    cluster.reads_secrets = !args.no_secrets;
    cluster.sealing.secrets = state_secrets;
    cluster.sealing.reseals = !args.no_resealing;
    cluster.placement = !args.no_placement;
    cluster.wasi3 = args.experimental_wasi_0_3;
    cluster.rebalance = !args.no_rebalance;
    cluster.rebalance_by_load = args.rebalance_by_load;
    cluster.withhold_witness = args.no_witness;
    cluster.app = format!("{tenant}/{name}");
    cluster.cluster_tls = args
        .cluster_advertise
        .clone()
        .map(wasmkeep_server::ClusterTlsConfig::new);
    cluster.cluster_plaintext = match args.cluster_plaintext {
        ClusterPlaintext::Accept => wasmkeep_server::ClusterPlaintext::Accept,
        ClusterPlaintext::Refuse => wasmkeep_server::ClusterPlaintext::Refuse,
    };
    cluster.process = Some(Arc::clone(&shared.process));
    config.cluster = Some(cluster);
    config.deploy_seq = current.seq;
    let service =
        ActorService::new_deployed(shared.runtime.clone(), config, classes, startup_snapshot)
            .await?;
    // Until it is returned, a failed step below stops this runtime and
    // frees its node id's place in the process for the next try (#815).
    let starting = service.starting();
    // Leases name their holder by node id (ADR 0020).
    service
        .node_id_checked()
        .await
        .map_err(|why| anyhow::anyhow!("{why}"))?;
    let older = service
        .older_nodes()
        .await
        .map_err(|e| anyhow::anyhow!("reading the cluster's heartbeats: {e}"))?;
    anyhow::ensure!(
        older.is_empty(),
        "{}.",
        wasmkeep_server::older_nodes_advice(&older)
    );
    // The secrets first: a deploy taken before the node opens waits for them.
    let mut tasks = Vec::new();
    if let Some((secrets, keys, opened)) = follow_secrets {
        tasks.push(tokio::spawn(secrets.follow(
            service.clone(),
            keys,
            opened,
            std::time::Duration::from_secs(3),
            wasmkeep_server::secret_store::STALE_AFTER,
        )));
    }
    tasks.push(tokio::spawn(
        app_ref.follow(service.clone(), DEPLOY_CHECK_EVERY),
    ));
    let of = service.clone();
    let turn = move || of.has_the_turn();
    if let Some(keeping) = shared.edge.keep(i, &node_id, service.is_trial(), turn) {
        tasks.push(tokio::spawn(keeping));
    }
    let front = HttpComponent::deployed(&service)
        .with_egress(egress)
        .with_guest_log(shared.guest_log.clone())
        .with_cpu_budget(std::time::Duration::from_millis(args.front_cpu_budget_ms))
        .with_max_requests(front_requests);
    if let Err(e) = front.check_instantiates(Some(&service)).await {
        tracing::error!(app = %format!("{tenant}/{name}"), error = %format!("{:#}", anyhow::Error::from(e)), "the deployed front does not instantiate: its requests will fail until a deploy replaces it");
    }
    tracing::info!(app = %format!("{tenant}/{name}"), node = %node_id, version = %current.version, "serving the deployed version");
    starting.started();
    Ok(wasmkeep_server::Runtime {
        app: App {
            front: Some(front),
            actors: Some(service),
        },
        tasks,
    })
}
