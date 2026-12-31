//! Starting the service: classes, storage, the cluster, the alarm timer
//! and what fires it.

use super::*;

// A later deploy can add schedules only if this node advertises support.
fn prepared<T>(
    result: Result<T, Error>,
    manifest: &crate::apps::Manifest,
) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if manifest.jobs.is_empty() => {
            let reason = match error {
                Error::NotAnActor(_, cause) => cause.to_string(),
                Error::Wasi03Refused(_, reason) => reason,
                other => other.to_string(),
            };
            tracing::warn!(%reason, "scheduler unavailable. Starting without schedule support");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

impl ActorService {
    /// Whether the app is served as a trial, which nothing leaves.
    pub fn is_trial(&self) -> bool {
        self.inner.trial
    }

    /// The tenant, app and node id this node's metrics page names
    /// ([`crate::metrics::render_for`]).
    pub fn metrics_identity(&self) -> &crate::metrics::Identity {
        &self.inner.metrics_identity
    }

    /// Links each `(class, component bytes)` against the actor world and
    /// prepares the mailboxes. Components are compiled by the caller (from
    /// the cache) and passed with their original bytes for versioning.
    pub fn new(
        runtime: Runtime,
        config: ActorConfig,
        classes: Vec<(String, Component, Vec<u8>)>,
    ) -> Result<Self, Error> {
        Self::with_scheduler(runtime, config, classes, None, false)
    }

    /// Start one already loaded deployment. The selected sequence and manifest
    /// stay paired while the embedded platform component compiles through the
    /// configured cache. Unversioned services use [`Self::new`].
    ///
    /// A versioned app tries to install the scheduler even before the first
    /// job. If preparation fails, only an app without jobs can start.
    pub async fn new_deployed(
        runtime: Runtime,
        config: ActorConfig,
        classes: Vec<(String, Component, Vec<u8>)>,
        snapshot: crate::apps::StartupSnapshot,
    ) -> Result<Self, Error> {
        Box::pin(Self::from_deployed(
            runtime,
            config,
            classes,
            snapshot,
            wasmkeep_cluster::membership::RUNS_JOBS.then(scheduler::component_bytes),
        ))
        .await
    }

    // The public entry point alone selects the production gate. Isolation
    // tests exercise the same preparation without a public enable override.
    pub(super) async fn from_deployed(
        runtime: Runtime,
        mut config: ActorConfig,
        classes: Vec<(String, Component, Vec<u8>)>,
        snapshot: crate::apps::StartupSnapshot,
        scheduler_bytes: Option<&'static [u8]>,
    ) -> Result<Self, Error> {
        snapshot
            .manifest
            .check_job_sequence(snapshot.current.seq)
            .map_err(Error::Config)?;
        if let Some(trial) = &snapshot.current.trial {
            tracing::info!(tenant = %config.tenant, app = %config.app, "trial of {}", trial.run);
            config.no_alarms = true;
            config.egress.trial = true;
            config.connect.trial = true;
        }
        config.deploy_seq = snapshot.current.seq;
        let scheduler = if let Some(bytes) = scheduler_bytes {
            let compiled = match config.component_cache.clone() {
                Some(cache) => {
                    tokio::task::spawn_blocking(move || cache.get_or_compile_shared(bytes))
                        .await
                        .map_err(|e| {
                            Error::Config(format!("compiling the platform scheduler: {e}"))
                        })
                        .and_then(|result| result.map_err(Error::from))
                }
                None => Err(Error::Config(
                    "a deployed scheduler requires a component cache".into(),
                )),
            };
            prepared(compiled, &snapshot.manifest)?.map(|component| {
                (
                    component,
                    bytes.to_vec(),
                    scheduler::Version {
                        seq: snapshot.current.seq,
                        manifest: (*snapshot.manifest).clone(),
                    },
                )
            })
        } else {
            None
        };
        Self::with_scheduler(runtime, config, classes, scheduler, true)
    }

    // The gated deployment path and isolation tests supply the platform
    // scheduler. No deployed class opts in by choosing its name.
    pub(super) fn with_scheduler(
        runtime: Runtime,
        mut config: ActorConfig,
        classes: Vec<(String, Component, Vec<u8>)>,
        scheduler: Option<(Component, Vec<u8>, scheduler::Version)>,
        reconcile_jobs: bool,
    ) -> Result<Self, Error> {
        use wasmkeep_sdk::jobs::SCHEDULER_CLASS as CLASS;
        if let Some((_, _, version)) = &scheduler {
            version
                .manifest
                .check_job_sequence(version.seq)
                .map_err(Error::Config)?;
            config.deploy_seq = version.seq;
        }
        let cpu = config.app_limits.actor_cpu.unwrap_or(runtime.cpu_budget());
        if config.app_limits.actor_cpu.is_some() && (cpu.is_zero() || cpu > runtime.cpu_budget()) {
            return Err(Error::Runtime(wasmkeep_runtime::Error::InvalidConfig(
                "actor-cpu-budget-ms must be positive and within the node budget",
            )));
        }
        let sql_cpu = config
            .app_limits
            .sql_cpu
            .unwrap_or(config.storage.max_sql_cpu_per_event);
        if config.app_limits.sql_cpu.is_some()
            && (sql_cpu.is_zero() || sql_cpu > config.storage.max_sql_cpu_per_event)
        {
            return Err(Error::Runtime(wasmkeep_runtime::Error::InvalidConfig(
                "sql-cpu-budget-ms must be positive and within the node budget",
            )));
        }
        if config.app_limits.limits_requests()
            && config
                .cluster
                .as_ref()
                .is_some_and(|c| c.cluster_plaintext == crate::ClusterPlaintext::Accept)
        {
            return Err(Error::Runtime(wasmkeep_runtime::Error::InvalidConfig(
                "app request limits require a separate cluster port with mutual TLS",
            )));
        }
        // A call the host takes must be lifted whole before the host's own
        // check can answer it: the runtime's host-call limit stays above a
        // storage call at its bound (with room for the call's framing) and
        // above an `actors.call` at its body and head limits.
        let hostcall = runtime.max_hostcall_bytes();
        if hostcall < config.storage.max_call_bytes.saturating_add(4 << 20)
            || hostcall < crate::connect::pool::MAX_LIFTED.saturating_add(4 << 20)
            || hostcall < super::routing::MAX_CALL_BODY + 16 * super::routing::MAX_CALL_HEAD_BYTES
        {
            return Err(Error::Runtime(wasmkeep_runtime::Error::InvalidConfig(
                "max_hostcall_bytes must exceed the storage and connector call bounds \
                 by 4 MiB and cover an actors.call body and head",
            )));
        }
        let linker = actor_linker(&runtime)?;
        let scheduler = if let Some((component, bytes, version)) = scheduler {
            ActorAddress::new(&config.tenant, CLASS, "x")
                .map_err(|e| Error::InvalidClass(CLASS.into(), e.to_string()))?;
            let linked = link_class(&runtime, &linker, CLASS, &component, &bytes);
            prepared(linked, &version.manifest)?.map(|class| {
                config.access.set(CLASS, crate::Access::Internal);
                config.expire_after_idle.remove(CLASS);
                (class, version)
            })
        } else {
            None
        };

        let mut map = HashMap::new();
        let rules = Arc::new(config.access.clone());
        let all: Vec<String> = classes.iter().map(|(name, _, _)| name.clone()).collect();
        let names: Vec<&str> = all.iter().map(String::as_str).collect();
        for (name, component, bytes) in classes {
            let class = build_class(&runtime, &linker, &config.tenant, &name, &component, &bytes)?;
            let seq = config.deploy_seq;
            let env = class_env(
                &config.env,
                &name,
                config.config.get(&name),
                config.secrets.class(&name),
            );
            let rules = Arc::clone(&rules);
            let requires = Arc::new(config.requires.get(&name).cloned().unwrap_or_default());
            let writes = writes_of(&config.batched, &config.peer_held, &config.gated, &name);
            let writes = super::classes::runnable_writes(&class, &name, writes);
            let apart = config.placing.companion(&names, &name);
            let spread = config.placing.spreads(&names, &name);
            map.insert(
                name,
                Arc::new(ActorClass {
                    seq,
                    rules,
                    env,
                    requires,
                    writes,
                    apart,
                    spread,
                    ..class
                }),
            );
        }
        let scheduler = if let Some((class, version)) = scheduler {
            map.insert(
                CLASS.into(),
                Arc::new(ActorClass {
                    seq: version.seq,
                    rules: Arc::clone(&rules),
                    writes: crate::apps::Writes::Strict,
                    ..class
                }),
            );
            Some(std::sync::RwLock::new(Arc::new(version)))
        } else {
            None
        };
        let classes: Classes = Arc::new(std::sync::RwLock::new(map));
        // The deployed version's front, linked like its classes: one that
        // does not link stops the start.
        crate::apps::limits::validate(&config.limits).map_err(Error::NotAFront)?;
        let front_env = Arc::new(config.front_env.clone());
        let front_slot: crate::front::FrontSlot = Arc::default();
        if let Some(deployed) = &config.front {
            let version = front_version(&runtime, deployed, &front_env, &config.secrets)?;
            *front_slot.write().unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(version));
        }

        // The root of this node's actor state (ADR 0022): every key and
        // database path of an actor starts from it. Its app is the one the
        // node serves: deployed (`--app`), or the implicit app for classes
        // given on the command line (`default/default` for `serve --actor`).
        let root = state_root(&config)?;
        // This process alone in the app's part of the data directory, before any file
        // there is read and before the node lease is written; for as long as it lives.
        let mut cluster_config = config.cluster.clone();
        let held = crate::data_lock::hold(&config.storage.data_dir, root.tenant(), root.app())?;
        let app_dir = config
            .storage
            .data_dir
            .join(root.local_root(wasmkeep_storage::encode_segment));
        crate::data_home::finish_removal(&app_dir);
        // Data that never was in a bucket stays as it is, and this start does not go on.
        if let Some(c) = &mut cluster_config {
            c.data_dir_held = held;
            crate::data_home::before_a_cluster(&app_dir).map_err(Error::LocalLayout)?;
        }
        crate::data_home::keep_trials_apart(&app_dir, config.egress.trial)
            .map_err(Error::LocalLayout)?;
        // The data directory's marker first: a layout written by a later
        // version refuses the start before anything reads it.
        crate::local_layout::mark(&config.storage.data_dir)?;
        // Databases of the layout before 0.4.0: not passed by.
        crate::local_layout::refuse_old(&config.storage.data_dir, &root)?;
        crate::blobs::clear_left_spools(&config.storage.data_dir);
        crate::data_home::mark(
            &app_dir,
            match &config.cluster {
                Some(_) => crate::data_home::Home::Cluster,
                None if config.deploy_seq > 0 => crate::data_home::Home::Deployed,
                None => crate::data_home::Home::Alone,
            },
        )?;
        let cluster = match &cluster_config {
            Some(c) => Some(Cluster::new(c, &root)?),
            None => None,
        };
        // The witness store is opened only on a node that announces the
        // word (ADR 0046): a node without it never creates or reads it.
        let witness = cluster
            .as_ref()
            .filter(|c| c.witness_enabled())
            .map(|c| {
                let data = &config.storage.data_dir;
                let process = cluster_config.as_ref().and_then(|c| c.process.as_ref());
                let witness = crate::cluster::witness::Witness::open_among(
                    data,
                    c.serves(),
                    config.witness_epoch.as_ref(),
                    process.map(|p| p.apps_from(data)).unwrap_or_default(),
                );
                let witness = Arc::new(witness.inspect_err(|_| c.witness_not_opened())?);
                c.witness_started(&witness);
                Ok::<_, Error>(witness)
            })
            .transpose()?;
        let root = cluster.as_ref().map_or(root, |c| c.state_root().clone());
        if let Some(cluster) = &cluster {
            let data_dir = &config.storage.data_dir;
            let folder = data_dir.join(root.local_root(wasmkeep_storage::encode_segment));
            cluster.sealing().keep_in(data_dir, &root, &folder);
        }
        // Log lines name this tenant's actors as this app's.
        crate::logging::register(root.tenant(), root.app());
        // What this node's metrics page names: the app it serves, as
        // resolved above, and its node id in a cluster.
        let metrics_identity = crate::metrics::Identity {
            tenant: root.tenant().to_owned(),
            app: root.app().to_owned(),
            node: config
                .cluster
                .as_ref()
                .map(|c| c.node_id.clone())
                .unwrap_or_default(),
        };
        let factory_cluster = cluster.clone();
        // Its work is recorded under its app (ADR 0038, section 9).
        let app_labels = crate::metrics::app_labels(root.tenant(), root.app());
        let usage = crate::metrics::usage::usage(root.tenant(), root.app());
        usage.set_limits(&config.app_limits, cpu, sql_cpu);
        let factory_queue = config.app_limits.sql_queue.clone();
        let factory_usage = Arc::clone(&usage);
        let connect_labels = Arc::clone(&app_labels);
        let factory_app_labels = Arc::clone(&app_labels);
        let app_name: Arc<str> = Arc::from(format!("{}/{}", root.tenant(), root.app()));
        let factory_app_name = Arc::clone(&app_name);
        // A cluster node's app takes its share of the process's upload and
        // restore budgets while it is served (ADR 0038, section 8).
        let shares = match &cluster {
            Some(c) => vec![
                super::uploads::UPLOAD_SHARES.join(c.serves()),
                crate::replica::RESTORE_SLOT_SHARES.join(c.serves()),
                crate::replica::RESTORE_BYTE_SHARES.join(c.serves()),
            ],
            None => Vec::new(),
        };
        // A guest statement runs on a blocking thread, which does not stop
        // when its event is cut: stop the statement no later than that.
        let mut storage_config = config.storage.clone();
        storage_config.max_sql_cpu_per_event = sql_cpu;
        storage_config.max_statement_time =
            storage_config.max_statement_time.min(config.wall_per_event);
        let data_dir = storage_config.data_dir.clone();
        let storage = Storage::new(storage_config, crate::state_dir(&root))
            .with_sql_counter(Arc::clone(&usage.sql_ns));
        crate::scratch::sweep(&storage.scratch_dir());
        let factory_classes = Arc::clone(&classes);
        let codeless: Arc<classes::Codeless> = Arc::default();
        let factory_codeless = Arc::clone(&codeless);
        let factory_runtime = runtime.clone();
        let limits = EventLimits {
            cpu,
            wall: config.wall_per_event,
            retry_initial: config.alarm_retry_initial,
            retry_max: config.alarm_retry_max,
            max_unsent_age: config.max_unsent_age.clamp(MIN_UNSENT_AGE, MAX_UNSENT_AGE),
        };

        // The timer fires through a weak reference, so it does not keep the
        // service alive.
        let (alarms, fire_to) = {
            let slot: ServiceSlot = Arc::new(std::sync::OnceLock::new());
            let target = Arc::clone(&slot);
            let no_alarms = config.no_alarms;
            let handle = alarm::spawn(move |address, at, slot| {
                // `--no-alarms`: nothing is delivered; the alarm stays
                // committed (and indexed) for a node that fires them.
                if no_alarms {
                    return;
                }
                if let Some(inner) = target.get().and_then(std::sync::Weak::upgrade) {
                    ActorService { inner }.fire_alarm(address, at, slot);
                }
            });
            (handle, slot)
        };

        let factory_storage = storage.clone();
        let factory_alarms = alarms.clone();
        let factory_service = Arc::clone(&fire_to);
        let sockets = Arc::new(Sockets::new(
            config.socket_limits,
            Arc::clone(&config.socket_budget),
        ));
        tracing::info!(
            requested_per_node = sockets.budget.requested(),
            effective_per_node = sockets.budget.effective(),
            requested_per_actor = sockets.limits.per_actor,
            effective_per_actor = sockets
                .limits
                .per_actor
                .min(sockets.limits.per_app)
                .min(sockets.budget.effective()),
            per_app = sockets.limits.per_app,
            "socket admission limits"
        );
        let factory_sockets = Arc::clone(&sockets);
        let secrets_blocked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let factory_blocked = Arc::clone(&secrets_blocked);
        let moves: drain::Moves = Arc::default();
        let factory_epoch: Arc<str> = config.blob_epoch.as_str().into();
        let factory_moves_outer = Arc::clone(&moves);
        let factory_egress = Arc::new(config.egress.clone());
        let factory_sql_threads = config.sql_threads.clone();
        // Holds the app's line budget while the service lives (its front,
        // with the same label, shares it).
        let factory_guest_log = config.guest_log.for_app(&app_name);
        // Resident actors stay under the instance pool, with room for the
        // front's short-lived instances (ADR 0023): past it, the least
        // recently active idle actor hibernates to make room.
        let mut mailbox = config.mailbox;
        // An event finding its actor's earlier resources still closing
        // waits for them up to its own wall budget, then answers 503.
        mailbox.release_wait = config.wall_per_event;
        let pool = usize::try_from(runtime.max_instances()).unwrap_or(usize::MAX);
        let front = config
            .max_front_requests
            .unwrap_or_else(|| crate::fds::default_front_requests(pool));
        mailbox.max_resident = mailbox
            .max_resident
            .min(crate::fds::resident_limit(pool, front));
        let mailboxes = Mailboxes::new_with_step(
            mailbox,
            move |address: ActorAddress, residency| {
                let class = read(&factory_classes).get(address.class()).cloned();
                let class = class.or_else(|| factory_codeless.class_of(&runtime, &address));
                let (runtime, storage, alarms) = (
                    runtime.clone(),
                    factory_storage.clone(),
                    factory_alarms.clone(),
                );
                let service = Arc::clone(&factory_service);
                let sockets = Arc::clone(&factory_sockets);
                let cluster = factory_cluster.clone();
                let egress = Arc::clone(&factory_egress);
                let sql_threads = factory_sql_threads.clone();
                let guest_log = factory_guest_log.clone();
                let secrets_blocked = Arc::clone(&factory_blocked);
                let factory_moves = Arc::clone(&factory_moves_outer);
                let factory_epoch = Arc::clone(&factory_epoch);
                let factory_app_labels = Arc::clone(&factory_app_labels);
                let usage = Arc::clone(&factory_usage);
                let sql_queue = factory_queue.clone();
                let factory_app_name = Arc::clone(&factory_app_name);
                async move {
                    let class = class.ok_or_else(|| -> BoxError {
                        format!("unknown class {}", address.class()).into()
                    })?;
                    // The database path and the address recorded in it come
                    // from the root's tenant, not the address's (ADR 0022):
                    // an actor of another tenant never starts here.
                    if address.tenant() != storage.state().tenant {
                        return Err(format!("{address} is not of this node's tenant").into());
                    }
                    Ok(ActorState {
                        timing: super::timing::Timing::new(&factory_app_labels, address.class()),
                        address,
                        epoch: factory_epoch,
                        incarnation: None,
                        uncounted_here: None,
                        usage,
                        app_labels: Arc::clone(&factory_app_labels),
                        app_name: Arc::clone(&factory_app_name),
                        class,
                        runtime,
                        storage,
                        sql_queue,
                        limits,
                        alarms,
                        alarm_failures: 0,
                        starting: None,
                        guest_ran: None,
                        delivered_alarm: None,
                        service,
                        sockets,
                        chain: Arc::from(Vec::new()),
                        db: None,
                        live: None,
                        cluster,
                        held: None,
                        owner_hint: None,
                        acquired: false,
                        behind_deploy: false,
                        activation_interrupted: false,
                        waiting: None,
                        egress: Arc::clone(&egress),
                        sql_threads,
                        guest_log,
                        residency,
                        collecting: Arc::default(),
                        stepped: false,
                        completion_waiting: Arc::default(),
                        event_hold: None,
                        #[cfg(test)]
                        peer_level: None,
                        secrets_blocked,
                        moves: Arc::clone(&factory_moves),
                    })
                }
            },
            ActorState::before_drop,
        );
        mailboxes.count_residence(Arc::clone(&usage.residence));
        let timing_labels = Arc::clone(&app_labels);
        mailboxes.observe_jobs(move |address, state, timing| {
            if let Some(state) = state {
                state.timing.job(timing);
            } else if let wasmkeep_runtime::JobTiming::Finished { elapsed } = timing {
                crate::metrics::METRICS
                    .mailbox_host_work_seconds
                    .get_in(
                        &timing_labels,
                        &[("class", address.class()), ("work", "restore")],
                    )
                    .observe(elapsed);
            }
        });
        // Several apps in one process draw residents from one pool, each
        // with its floor (ADR 0038, section 8).
        if let Some(pool) = &config.resident_pool {
            mailboxes.join_pool(pool, config.min_resident);
        }

        let assets = Arc::new(
            crate::assets::State::new(
                config.assets.clone(),
                config
                    .storage
                    .data_dir
                    .join("assets")
                    .join(root.tenant())
                    .join(root.app()),
                config.assets_cache.clone(),
                app_labels.clone(),
            )
            .with_local(config.local_assets.clone()),
        );
        assets.initialize()?;
        assets.clone().prefetch();
        // The app's files (ADR 0030): in the bucket with a cluster, else on
        // this node's disk, under the app's epoch either way.
        let local_app_dir = data_dir.join(root.local_root(wasmkeep_storage::encode_segment));
        // Links (ADR 0030, section 4): node links under a key per app
        // runtime, from the cluster secret this node loads, or a key file
        // of the node's own without a bucket.
        let mac = match &cluster {
            Some(c) => crate::blobs::links::MacSource::Cluster(Arc::clone(c)),
            None => match crate::blobs::links::local_key(&local_app_dir).and_then(|secret| {
                crate::blobs::token::mac_key(&secret, root.tenant(), root.app())
                    .ok_or_else(|| "the key cannot be derived".to_owned())
            }) {
                Ok(key) => crate::blobs::links::MacSource::Key(key),
                Err(e) => {
                    tracing::warn!(error = %e, "no key for node links: this node makes none");
                    crate::blobs::links::MacSource::None(format!("no key for node links: {e}"))
                }
            },
        };
        let links = crate::blobs::links::Links::new(
            root.tenant(),
            root.app(),
            &config.blob_epoch,
            config.blob_links.clone(),
            mac,
        );
        // Of an app whose files are encrypted, under the node's secrets keys alone (ADR
        // 0063): the cluster secret lies in the bucket.
        let links = match &cluster {
            Some(c) => links.with_sealed(c.link_keys()),
            None => links,
        };
        let blobs = Arc::new(
            match &cluster {
                Some(c) => crate::blobs::Blobs::on_bucket_with(
                    Arc::clone(&c.store),
                    c.file_requests.clone(),
                    root.prefix(),
                    &root.bucket(),
                    &config.blob_epoch,
                    local_app_dir.join(crate::blobs::SPOOL),
                    config.max_blob_bytes,
                ),
                None => crate::blobs::Blobs::on_disk(
                    &local_app_dir,
                    &config.blob_epoch,
                    config.max_blob_bytes,
                ),
            }
            .with_links(links)
            .with_quota(config.max_app_blob_bytes)
            .with_labels(Arc::clone(&app_labels)),
        );
        if let Some(cluster) = &cluster {
            let keys = crate::cluster::sealing::ClusterFiles(Arc::clone(cluster));
            blobs.reads_with(root.clone(), Arc::new(keys));
        }
        let scheduler_reconcile = (reconcile_jobs && scheduler.is_some())
            .then(|| scheduler::Reconciler::new(config.deploy_seq));
        let service = Self {
            inner: Arc::new(ServiceInner {
                scheduler,
                scheduler_reconcile,
                codeless,
                blobs,
                assets: std::sync::RwLock::new(assets),
                app_labels,
                local_copies: cluster
                    .as_ref()
                    .map(|_| local_copies::Monitor::new(storage.clone())),
                usage: Arc::clone(&usage),
                app_name,
                _shares: shares,
                witness,
                trial: config.egress.trial,
                no_alarms: config.no_alarms,
                restoring: Default::default(),
                restore_waits: Default::default(),
                tenant: config.tenant,
                wall: config.wall_per_event,
                sockets: Arc::clone(&sockets),
                ping_after: config.websocket_ping_after,
                close_wait: config.websocket_close_wait,
                channels: config.channels,
                classes,
                mailboxes,
                alarms: alarms.clone(),
                linker,
                runtime: factory_runtime,
                component_cache: std::sync::RwLock::new(config.component_cache),
                cluster,
                deploy_seq: std::sync::atomic::AtomicU64::new(config.deploy_seq),
                deploy_wakeup: Arc::new(tokio::sync::Notify::new()),
                app_reads: Arc::default(),
                node_env: config.env,
                front_env,
                front: front_slot,
                limits: std::sync::RwLock::new(config.limits),
                rate_limiter: Default::default(),
                app_limits: config.app_limits,
                not_now_warns: crate::warn_limit::WarnLimit::once(
                    "this node cannot run the actor now",
                ),
                rate_limits_pending: std::sync::atomic::AtomicBool::new(false),
                start_rules: rules,
                deploy_behind: std::sync::atomic::AtomicBool::new(false),
                deployed_config: std::sync::RwLock::new(config.config.clone()),
                secrets: std::sync::RwLock::new(Arc::new(config.secrets.clone())),
                connectors: {
                    let mut policy = config.connect.clone().with_max_call(config.wall_per_event);
                    policy.usage = Some(Arc::clone(&usage));
                    if let Some(c) = &config.cluster {
                        policy.cluster_bucket = Some(Arc::new(crate::connect::s3::ClusterBucket {
                            store: Arc::clone(&c.store),
                            prefix: c.prefix.clone(),
                            identity: c.bucket_identity.clone(),
                        }));
                    }
                    let connectors = crate::connect::AppConnectors::new(
                        Arc::clone(&connect_labels),
                        policy,
                        config.connection_urls.clone(),
                    );
                    connectors.set_sealed(config.secrets.connections());
                    // In a cluster, the claims task sets the bounds of the
                    // bindings with a total (ADR 0055): none before it.
                    if config.cluster.is_some() {
                        connectors.claims_managed();
                    }
                    connectors.set_bindings(config.connections.clone());
                    Arc::new(connectors)
                },
                secrets_blocked,
                moves,
                rebalance: Default::default(),
                switching: Default::default(),
                shutting_down: std::sync::atomic::AtomicBool::new(false),
                disk_low: std::sync::atomic::AtomicBool::new(false),
                disk_short: std::sync::atomic::AtomicBool::new(false),
                disk_sampled_ms: std::sync::atomic::AtomicU64::new(0),
                owner_hints: std::sync::Mutex::default(),
                slow_routes: Default::default(),
                handed: std::sync::Mutex::default(),
                metrics_identity,
                expiry: std::sync::RwLock::new(config.expire_after_idle.clone()),
                local_app_dir,
                app_deleted: tokio::sync::watch::Sender::new(false),
                tombstone_seen: std::sync::atomic::AtomicBool::new(false),
                #[cfg(feature = "test-hooks")]
                panic_next_request: std::sync::atomic::AtomicBool::new(false),
                #[cfg(feature = "test-hooks")]
                alarms_held: tokio::sync::watch::Sender::new(None),
            }),
        };
        service.inner.rate_limiter.reconcile(
            &service
                .inner
                .limits
                .read()
                .unwrap_or_else(|p| p.into_inner()),
            std::time::Instant::now(),
        );
        let _ = fire_to.set(Arc::downgrade(&service.inner));
        if let Some(reconcile) = &service.inner.scheduler_reconcile {
            reconcile.start(Arc::downgrade(&service.inner));
        }
        tokio::spawn(sample_disk(Arc::downgrade(&service.inner), data_dir));
        memory::spawn(
            Arc::downgrade(&service.inner),
            config.resident_pool.clone(),
            config.idle_memory_trim,
        );
        if service.is_trial() {
            tracing::info!("outbound calls, alarms and schedules are off for this trial");
        } else if config.no_alarms {
            tracing::info!(
                "alarms are off (--no-alarms): this node fires no alarm and sweeps none; \
                 they stay pending for a node without the flag"
            );
        }
        if let Some(cluster) = service.inner.cluster.clone() {
            // Its load, read by every node lease write (payload line 10).
            cluster.set_load_source(load::load_source(Arc::downgrade(&service.inner)));
            // Deliver alarms whose owner never fired them.
            if !config.no_alarms {
                tokio::spawn(sweep_alarms(
                    Arc::downgrade(&service.inner),
                    Arc::clone(&cluster),
                    alarms.clone(),
                    limits.retry_max,
                ));
            }
            // While asked to drain, hand resident actors over (ADR 0014).
            tokio::spawn(drain::drain_loop(
                Arc::downgrade(&service.inner),
                Arc::clone(&cluster),
            ));
            // Idle expiry (ADR 0028), on the collecting node only.
            tokio::spawn(expiry::expiry_loop(
                Arc::downgrade(&service.inner),
                Arc::clone(&cluster),
            ));
            // The removal of ended actors' records (ADR 0054), on the
            // collecting node only, once the gate reads open.
            cluster.set_removal_epoch(&config.blob_epoch);
            tokio::spawn(removal::removal_loop(
                Arc::downgrade(&service.inner),
                Arc::clone(&cluster),
            ));
            // The reclaim of local copies (ADR 0054,
            // amendment 25), on every node. A marker of another place goes
            // before the node serves (local only: one small read, a remove
            // and a directory fsync at most, as the data directory's own
            // marker is checked at start).
            {
                let dir = storage.config().data_dir.join(&storage.state().dir);
                let place = reclaim::place_of(&cluster);
                if let Err(e) = reclaim::forget_marker(&dir, Some(&place)) {
                    tracing::warn!(error = %e, "reclaim: the marker of the bucket root could not be checked");
                }
                if let Some(witness) = &service.inner.witness {
                    witness.set_marker_dir(dir);
                }
            }
            if let Some(monitor) = &service.inner.local_copies {
                monitor.start(Arc::downgrade(&service.inner));
            }
            tokio::spawn(reclaim::count_copies_loop(
                Arc::downgrade(&service.inner),
                storage.config().data_dir.join(&storage.state().dir),
            ));
            tokio::spawn(reclaim::reclaim_loop(
                Arc::downgrade(&service.inner),
                Arc::clone(&cluster),
            ));
            // Idle passes (ADR 0042, section 3), on the node that released
            // each actor, while this runtime's epoch is the app's.
            tokio::spawn(compaction::compaction_loop(
                Arc::downgrade(&service.inner),
                Arc::clone(&cluster),
                config.blob_epoch.clone(),
            ));
            tokio::spawn(idle_sweep::sweep_loop(
                Arc::downgrade(&service.inner),
                Arc::downgrade(&cluster),
            ));
            // Sleeping actors whose record does not say yet what their history is (ADR
            // 0068), on the same node.
            tokio::spawn(proving::proving_loop(
                Arc::downgrade(&service.inner),
                Arc::downgrade(&cluster),
                !config.no_alarms,
            ));
            // What `state seal` and `state rotate-key` left under an older key, or in
            // the clear (ADR 0051, section 7): this node's own actors, and on the
            // collecting node those of nobody.
            tokio::spawn(resealing::resealing_loop(
                Arc::downgrade(&service.inner),
                Arc::downgrade(&cluster),
                storage.clone(),
                !config.no_alarms,
            ));
            // Deleted actors' files and other epochs' (ADR 0030), on the
            // same node.
            tokio::spawn(blob_sweeps::sweep_loop(
                Arc::downgrade(&service.inner),
                Arc::clone(&cluster),
            ));
            // The files that an app had before they were encrypted (ADR 0063), on the
            // same node.
            tokio::spawn(old_files::old_files_loop(
                Arc::downgrade(&service.inner),
                Arc::downgrade(&cluster),
            ));
            // The sweep of what this node's witness store holds of the app
            // that no owner lands (ADR 0046, amendment of 2026-12-12).
            if let Some(witness) = &service.inner.witness {
                tokio::spawn(crate::cluster::witness::sweep_loop(
                    Arc::downgrade(witness),
                    Arc::downgrade(&cluster),
                ));
            }
            // The writes it alone holds of an owner that is gone, though
            // nobody calls the actor (amendment of 2026-12-25), and those this
            // node kept of an actor that it gave up itself.
            tokio::spawn(owed::owed_loop(
                Arc::downgrade(&service.inner),
                Arc::downgrade(&cluster),
            ));
            // Close sockets whose actor this node no longer owns.
            tokio::spawn(socket_owners::close_sockets_at_lapse(
                Arc::downgrade(&sockets),
                cluster.validity.subscribe(),
            ));
            // The bindings with a pool total (ADR 0055): this node's
            // claims, kept by the cluster; a lapsed lease holds none, and a
            // checkout verifies the lease first.
            let lease = Arc::downgrade(&cluster);
            service.inner.connectors.set_lease_check(Arc::new(move || {
                lease.upgrade().is_some_and(|c| c.node_lease_valid())
            }));
            tokio::spawn(crate::cluster::pool_claims::claims_loop(
                Arc::downgrade(&cluster),
                Arc::downgrade(&service.inner.connectors),
            ));
            let lapsed = Arc::downgrade(&sockets);
            let connectors = Arc::downgrade(&service.inner.connectors);
            cluster.on_lease_lapse(Box::new(move || {
                if let Some(sockets) = lapsed.upgrade() {
                    socket_owners::close_for_lapse(&sockets);
                }
                if let Some(connectors) = connectors.upgrade() {
                    connectors.lease_lapsed();
                }
            }));
            if let Some(vacated) = sockets.on_vacated() {
                tokio::spawn(socket_owners::release_vacated(
                    Arc::downgrade(&service.inner),
                    vacated,
                ));
            }
            tokio::spawn(socket_owners::sweep_sockets(
                Arc::downgrade(&service.inner),
                cluster.socket_sweep,
            ));
        } else {
            // The hourly count of the app's files on this node's disk
            // (ADR 0030, section 7).
            tokio::spawn(blob_sweeps::disk_count_loop(
                Arc::downgrade(&service.inner),
                config.blob_count_every,
            ));
        }

        // Cluster membership starts earlier than ServiceInner. Only now, after
        // linkage, assets and controller preparation, can its next lease say
        // jobs. The weak source also withdraws it when this service stops.
        if let Some(cluster) = &service.inner.cluster {
            cluster.set_jobs_source(scheduler::jobs_source(Arc::downgrade(&service.inner)));
        }

        // Re-arm alarms persisted before a restart or crash (not with
        // `--no-alarms`: the timer would fire nothing).
        if config.no_alarms {
            return Ok(service);
        }
        let known = Arc::clone(&service.inner.classes);
        alarms.scan_begins();
        tokio::spawn(async move {
            let mut stored = Vec::new();
            match tokio::task::spawn_blocking(move || storage.pending_alarms()).await {
                Ok(Ok(pending)) => {
                    for e in &pending.skipped {
                        tracing::warn!(error = %e, "an actor database could not be read; its alarm, if any, is not armed");
                    }
                    // Only this app's databases are scanned (ADR 0022).
                    for (t, class, name, at) in pending.found {
                        if !read(&known).contains_key(&class) {
                            continue;
                        }
                        if let Ok(address) = ActorAddress::new(t, class, name) {
                            stored.push((address, at));
                        }
                    }
                }
                Ok(Err(e)) => tracing::warn!(error = %e, "scanning for pending alarms failed"),
                Err(e) => tracing::warn!(error = %e, "alarm scan task failed"),
            }
            alarms.scanned(stored);
        });

        Ok(service)
    }

    /// Delivers an alarm as an event in the actor's mailbox.
    ///
    /// An actor another node owns is left to it (it has the alarm, committed
    /// and indexed). At capacity the delivery waits for a slot like a
    /// request does, so the slot an eviction frees is not always taken by
    /// someone else first. `slot` is held until the delivery ends, which
    /// bounds the deliveries in flight.
    pub(super) fn fire_alarm(
        &self,
        address: ActorAddress,
        delivery: Delivery,
        slot: alarm::DeliverySlot,
    ) {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let _slot = slot;
            #[cfg(feature = "test-hooks")]
            {
                let mut held = inner.alarms_held.subscribe();
                let _ = held
                    .wait_for(|h| match h {
                        None => true,
                        Some(AlarmHold::All) => false,
                        Some(AlarmHold::Class(class)) => *class != address.class(),
                        Some(AlarmHold::After(through)) => delivery.hint <= *through,
                    })
                    .await;
            }
            let route = inner.cold_route(&address).await;
            if let Cold::Owner(owner) = route {
                inner.recheck_if_handing_over(&address, &owner);
                inner.alarms.complete(address, delivery);
                return;
            }
            // Kept apart (ADR 0041, amendment of 2026-11-22) only when
            // nobody holds the actor and no node handed this alarm here: a
            // handed alarm is acquired here, never sent on again.
            let apart = route == Cold::Nobody && !inner.handed_lately(&address);
            let event = inner.mailboxes.submit_wait_timed(
                &address,
                ADMISSION_WAIT,
                move |state: &mut ActorState, waited| {
                    state.record_mailbox_wait(waited);
                    Box::pin(async move {
                        Box::pin(state.alarm(delivery.hint, delivery.swept, apart)).await;
                        // Set when another node turned out to own it; and
                        // whether nothing of the actor is held here (its
                        // alarm handed off, or not runnable now).
                        (
                            state.owner_hint.as_ref().map(|(owner, _)| owner.clone()),
                            state.held.is_none() && state.live.is_none(),
                        )
                    })
                },
            );
            match event.await {
                // A rejected event never reaches ActorState::retry_alarm. Keep
                // its original deadline so delivery still checks the same hint.
                Err(MailboxError::Capacity(_) | MailboxError::Full(_)) => {
                    inner.alarms.retry(address, delivery);
                }
                Ok((Some(owner), _)) => {
                    // A stub that only learned the owner: no slot for it.
                    inner.mailboxes.hibernate(&address);
                    inner.remember_owner(&address, &owner);
                    inner.recheck_if_handing_over(&address, &owner);
                    inner.alarms.complete(address, delivery);
                }
                // Dropped before it answered: the actor failed to start, or
                // the event stopped (a host panic). An event that ended with
                // this time left the alarm to this delivery, so it is
                // delivered again, with backoff, rather than forgotten;
                // unless the node is shutting down (`Gone` then too).
                Err(MailboxError::Init { .. } | MailboxError::Gone(_))
                    if !inner.mailboxes.is_closed() =>
                {
                    inner.alarms.redeliver(address, delivery);
                }
                // Ran (whatever it found), or the node is shutting down
                // (`Closed`):
                // other nodes take over, or the startup scan re-arms it.
                Ok((None, stub)) => {
                    // The alarm handed off (a drain, ADR 0014, or an actor
                    // kept apart, ADR 0041): nothing of the actor stays
                    // here. A stub that holds nothing keeps no slot.
                    if stub || inner.cluster.as_ref().is_some_and(|c| c.draining()) {
                        inner.mailboxes.hibernate(&address);
                    }
                    inner.alarms.complete(address, delivery);
                }
                Err(_) => {
                    if inner.cluster.as_ref().is_some_and(|c| c.draining()) {
                        inner.mailboxes.hibernate(&address);
                    }
                    inner.alarms.complete(address, delivery);
                }
            }
        });
    }
}

/// The root of the actor state of the node `config` describes (ADR 0022):
/// the app a cluster names (`tenant/app`), else `config.app`, both under
/// `config.tenant`.
fn state_root(config: &ActorConfig) -> Result<StateRoot, Error> {
    let mut app = config.app.clone();
    let mut prefix = "";
    if let Some(c) = &config.cluster {
        prefix = c.prefix.as_str();
        if !c.app.is_empty() {
            let (tenant, named) = c.app.split_once('/').unwrap_or(("", ""));
            if tenant != config.tenant || named.is_empty() || named.contains('/') {
                return Err(Error::Config(format!(
                    "the cluster serves {:?}, not an app of tenant {:?}",
                    c.app, config.tenant
                )));
            }
            app = named.to_owned();
        }
    }
    if app.is_empty() {
        app = crate::cluster::IMPLICIT_APP_NAME.to_owned();
    }
    Ok(StateRoot::new(prefix, config.tenant.as_str(), app))
}
