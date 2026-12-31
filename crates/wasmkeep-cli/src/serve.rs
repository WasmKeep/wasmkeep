//! `wasmkeep serve`: its arguments and the command that runs a node.

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CopyRetention(pub(crate) Option<std::time::Duration>);

impl std::str::FromStr for CopyRetention {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "never" => Ok(Self(None)),
            _ => value
                .parse::<u64>()
                .ok()
                .filter(|n| *n >= 3600)
                .map(|n| Self(Some(std::time::Duration::from_secs(n))))
                .ok_or("expected at least 3600 seconds or never"),
        }
    }
}

#[derive(Debug, Clone, Args)]
pub(super) struct ServeArgs {
    /// Write plain text or one JSON event per line to stderr.
    #[arg(long, value_enum, default_value = "text")]
    pub(super) log_format: logs::Format,

    /// Process-wide static asset disk cache ceiling in bytes.
    #[arg(long, default_value_t = 1024 * 1024 * 1024)]
    pub(super) assets_cache_bytes: u64,

    /// The front: a stateless component (.wasm exporting
    /// wasi:http/incoming-handler) for every path outside /actor/ and
    /// /_wasmkeep/. It may call the --actor classes with actors.call, and
    /// read its values (--front-env) with env.get. Optional when --actor is
    /// given; refused with --app, whose front comes with its deploy.
    component: Option<PathBuf>,

    /// Serve a project file on this one node, without a bucket: PATH is
    /// `wasmkeep.toml` or its directory. The app is what the file says, under
    /// its own name; a class without `access` is `internal`. Nothing is built.
    /// Values come from the file's `config`, --env and --front-env, never from
    /// `.env.local`. A key that needs a bucket or a second node stops the
    /// start (docs/deploy/single-node.md).
    #[arg(long, value_name = "PATH", conflicts_with_all = [
        "component", "actors", "app", "node_file", "bucket", "node_id", "access", "writes",
    ])]
    pub(super) project: Option<PathBuf>,

    /// Actor class served at /actor/<CLASS>/<name>/..., as CLASS=PATH to a
    /// component implementing the wasmkeep:actor world. Repeatable.
    #[arg(long = "actor", value_name = "CLASS=PATH", value_parser = parse_actor)]
    actors: Vec<(String, PathBuf)>,

    /// Where actor databases live.
    #[arg(long, default_value = ".wasmkeep/data")]
    pub(super) data_dir: PathBuf,

    /// Seconds an idle actor stays in memory before hibernating.
    #[arg(long, default_value_t = 30)]
    pub(super) idle_timeout_secs: u64,

    /// On Linux/glibc, sample actors + sockets every N seconds; trim at half
    /// the peak or zero, with a 60s minimum cooldown. 0 disables checks.
    #[arg(long, default_value_t = 60)]
    pub(super) idle_memory_trim_secs: u64,

    /// Address to listen on. Defaults to localhost; put a reverse proxy in
    /// front for public traffic.
    #[arg(long, default_value = "127.0.0.1:8080")]
    pub(super) listen: SocketAddr,

    #[command(flatten)]
    pub(super) edge: crate::edge::EdgeArgs,

    /// Join a cluster as this node (`[a-z0-9-]`, unique per node). Each
    /// actor then runs on one node at a time, chosen by leases in --bucket;
    /// requests reaching another node are forwarded.
    #[arg(long, requires_all = ["bucket", "advertise"])]
    pub(super) node_id: Option<String>,

    /// Serve the classes deployed for this app (TENANT/APP) with `wasmkeep
    /// deploy`, following new deploys. Before the app's first deploy, the
    /// node waits for it (not listening yet). Needs --bucket; replaces
    /// --actor.
    #[arg(long, value_parser = parse_app, requires = "bucket", conflicts_with = "actors")]
    pub(super) app: Option<(String, String)>,

    /// Serve the apps a node file lists (`wasmkeep-node.toml`, ADR 0038):
    /// the listeners, the node id and every per-app setting come from the
    /// file, so their flags are refused beside it. Relative paths in it are
    /// read from its directory. Needs --bucket; one or more `[[app]]` entries.
    #[arg(long, value_name = "FILE", requires = "bucket", conflicts_with_all = [
        "app", "actors", "component", "node_id", "advertise", "listen", "cluster_listen",
        "cluster_advertise", "metrics_listen", "metrics_hosts", "max_sockets_per_node", "max_sockets_per_app",
        "max_queued_bytes_per_node", "max_queued_bytes_per_client", "max_channels_per_socket", "max_channel_bytes_per_socket",
        "sqlite_heap_bytes", "otlp_endpoint", "trace_sample", "trace_trust_incoming",
        "data_dir", "local_copy_retention_secs", "secrets_keys", "no_secrets", "env", "front_env", "connection", "access",
        "allow_connection", "allow_outbound", "allow_outbound_port", "outbound_ca", "max_front_requests",
        "front_cpu_budget_ms", "no_alarms", "blob_link_base", "max_app_blob_bytes",
        "https_listen", "auto_certificates", "acme_terms_agreed", "tls_cert", "tls_key", "http_listen", "acme_webroot", "https_public_port", "max_connections_per_address",
    ])]
    pub(super) node_file: Option<PathBuf>,

    /// Read once from the node file. Runtime restarts share its credit.
    #[arg(skip)]
    pub(super) app_limits: wasmkeep_server::AppLimits,

    /// URL the other nodes reach this one at, e.g. http://10.0.0.11:8080.
    #[arg(long, requires = "node_id")]
    pub(super) advertise: Option<String>,

    /// Serve the cluster listener on this address (e.g. `0.0.0.0:7443`):
    /// the port other nodes use to reach this one, with mutual TLS 1.3
    /// (each node's certificate is made in memory at start and pinned in
    /// its heartbeat; nothing to provision). Needs --cluster-advertise and
    /// the cluster flags. Only other nodes need to reach it. A cluster node
    /// needs it unless --cluster-plaintext accept.
    #[arg(long, value_name = "ADDR", requires_all = ["cluster_advertise", "node_id"])]
    pub(super) cluster_listen: Option<SocketAddr>,

    /// URL the other nodes reach the cluster listener at, e.g.
    /// https://10.0.0.11:7443 (needs --cluster-listen).
    #[arg(long, value_name = "URL", requires = "cluster_listen", value_parser = parse_cluster_advertise)]
    pub(super) cluster_advertise: Option<String>,

    /// Plain HTTP between nodes. `refuse` (the default): node calls count
    /// only on the cluster port (a signed call on --listen is treated as
    /// coming from outside), and peers without a cluster listener are not
    /// used (their actors get 503 here); a cluster node then needs
    /// --cluster-listen. `accept`: peers without a cluster listener are
    /// reached over plain HTTP, and other nodes' calls are honoured on
    /// --listen too; only on a network nobody else can reach, or while
    /// moving a cluster to TLS one node at a time.
    #[arg(long, value_enum, value_name = "MODE", default_value = "refuse")]
    pub(super) cluster_plaintext: ClusterPlaintext,

    /// Seconds an actor's old history stays in the bucket before garbage
    /// collection may delete it (ADR 0012); 0 deletes it as soon as the
    /// rule allows. A deleted actor's history goes at once whatever this
    /// is. Restoring after a delete reset was collected requires at least
    /// 3003 seconds with default clock skew (50-minute request lifetime
    /// plus clock and timestamp margins).
    #[arg(long, value_name = "SECS", default_value_t = 3600)]
    pub(super) history_retention_secs: u64,

    /// Keep an unused local copy for this many seconds (at least 3600),
    /// or never reclaim it. On a nearly full disk the time falls to one
    /// hour unless set to never. Only copies proven in the bucket go.
    #[arg(long, value_name = "SECS|never", default_value = "604800")]
    pub(super) local_copy_retention_secs: CopyRetention,

    /// Never compact an idle actor's history (ADR 0042): no snapshot at
    /// the head when an actor hibernates, no idle pass a retention window
    /// later, and no recovery sweep. On by default;
    /// `[process] idle-compaction = false` in a node file says the same.
    /// App-wide: set it on every node serving the app, or on none; peers
    /// still defer to an elected sweeper that has it set.
    #[arg(long)]
    pub(super) no_idle_compaction: bool,

    /// Disable recovery of lost first idle passes from ownership records
    /// (ADR 0042). `[process] idle-sweep = false` says the same; also
    /// disabled by `--no-idle-compaction`. App-wide: set it on every node
    /// serving the app, or on none; peers still defer to an elected
    /// sweeper that has it set.
    #[arg(long)]
    pub(super) no_idle_sweep: bool,

    /// Leave it to other nodes to seal an app's old history again after
    /// `state seal` or `state rotate-key` (ADR 0051); this node's own actors
    /// keep theirs as it is meanwhile, and `--finish` waits for them.
    /// `[process] resealing = false` in a node file says the same.
    #[arg(long)]
    pub(super) no_resealing: bool,

    /// Never remove released node leases (ADR 0020, amendment of
    /// 2026-11-27). By default the lowest-id live node of an app removes
    /// its app's `released` node leases a day after their release, as
    /// `cluster forget` would.
    /// `[process] lease-removal = false` in a node file says the same.
    #[arg(long)]
    pub(super) no_lease_removal: bool,

    /// Seconds the ownership record of an ended actor (deleted, or never
    /// written) stays unwritten before it is removed with its last history
    /// (ADR 0054): a day by default, two hours at least. Under `existing`
    /// access a deleted name is unknown again after this.
    #[arg(long, value_name = "SECS", default_value_t = 86_400, value_parser = clap::value_parser!(u64).range(wasmkeep_cluster::removal::MIN_AGE_MS / 1000..))]
    pub(super) ended_record_age_secs: u64,

    /// Tests only (the mixed-version check): `--ended-record-age-secs` in
    /// milliseconds, below its two-hour least but never below the bound on
    /// a late request (40 s): a first record's create sent before a
    /// removal must not land after it (ADR 0054, amendments 5 and 19).
    #[arg(long, value_name = "MS", hide = true, value_parser = clap::value_parser!(u64).range(wasmkeep_cluster::removal::LATE_REQUEST_MS..))]
    pub(super) ended_record_age_ms_for_tests: Option<u64>,

    /// Seconds a request for an actor whose node died or is stopping is
    /// kept until another node can take the actor over, instead of a 503
    /// at once: a GET or HEAD without a body, or a WebSocket upgrade,
    /// arriving from outside. By default what a takeover can take, from
    /// the lease timing (25 s); 0 answers at once, as before. A load
    /// balancer's server timeout must be longer (see docs/operate/cluster.md).
    #[arg(long, value_name = "SECS")]
    pub(super) failover_wait_secs: Option<u64>,

    /// Cluster bucket s3://BUCKET[/PREFIX]. Use AWS_* for credentials, region
    /// and endpoint (AWS_ENDPOINT for MinIO or R2, AWS_ALLOW_HTTP=true for
    /// plain http) and WASMKEEP_BUCKET_PREFER_FAST=0 to turn off the
    /// preference for fast connections.
    #[arg(long)]
    pub(super) bucket: Option<String>,

    /// Directory for pre-compiled components.
    #[arg(long, default_value = ".wasmkeep/cache")]
    pub(super) cache_dir: PathBuf,

    /// Maximum concurrently live instances (pooling allocator slots).
    #[arg(long, default_value_t = RuntimeConfig::default().max_instances)]
    pub(super) max_instances: u32,

    /// Guest CPU time allowed per actor event, in milliseconds. Time spent
    /// waiting on host I/O does not count. The front has its own,
    /// --front-cpu-budget-ms.
    #[arg(long, default_value_t = 50)]
    pub(super) cpu_budget_ms: u64,

    /// CPU time one event's SQL statements may use together, in
    /// milliseconds (SQLite runs in the host, outside --cpu-budget-ms).
    #[arg(long, default_value_t = 2000)]
    pub(super) sql_cpu_budget_ms: u64,

    /// SQLite's heap for the whole process, in bytes (default 4 GiB, at
    /// least 64 MiB), temporary data such as sorts included: past it, the
    /// statement that needs more fails with `quota-exceeded`. In a node
    /// file, `[limits]` `sqlite-heap-bytes`.
    #[arg(long, value_name = "BYTES", value_parser = clap::value_parser!(u64).range(wasmkeep_storage::MIN_SQLITE_HEAP_BYTES..))]
    pub(super) sqlite_heap_bytes: Option<u64>,

    /// Send an anonymous usage report (version, OS, cluster or not, and
    /// bucketed counts of classes and resident actors) a minute after start
    /// and daily. Off by default; see docs/about/telemetry.md for every field.
    #[arg(long)]
    usage_ping: bool,

    /// Export traces as OTLP/HTTP protobuf to this collector base URL. Off by default.
    #[arg(long)]
    pub(super) otlp_endpoint: Option<String>,

    /// Fraction of outside requests to trace (0 to 1), when an endpoint is set.
    #[arg(long, default_value_t = 0.01, value_parser = trace_ratio)]
    pub(super) trace_sample: f64,

    /// Honour both values of an incoming traceparent sampled flag.
    #[arg(long)]
    pub(super) trace_trust_incoming: bool,

    /// Serve Prometheus metrics at `http://ADDR/metrics` (e.g.
    /// `127.0.0.1:9100`). Off by default. The page names classes and
    /// counts: bind it to a private address.
    #[arg(long, value_name = "ADDR")]
    pub(super) metrics_listen: Option<SocketAddr>,

    /// A name the metrics page answers to, for a scraper that names this
    /// node by a dotted host name (`node1.internal`). Repeatable. Without
    /// it, the page answers IP addresses and `localhost`, and, off
    /// loopback, single-label names; any other `Host` gets 421.
    #[arg(long = "metrics-host", value_name = "NAME", value_parser = parse_metrics_host)]
    pub(super) metrics_hosts: Vec<String>,

    /// Let actors' outbound HTTP reach this range (`10.0.0.0/8`,
    /// `127.0.0.1`, `fd00::/8`), or this address of the node's own.
    /// Repeatable. By default only public addresses that are not the
    /// node's own are reachable: never loopback, private networks or cloud
    /// metadata endpoints, nor the machine's public addresses, where
    /// services closed only by a firewall in front of it would answer.
    #[arg(long = "allow-outbound", value_name = "CIDR")]
    pub(super) allow_outbound: Vec<wasmkeep_server::IpRange>,

    /// Let the app's connections (ADR 0032) reach this non-public range,
    /// and only this port of it if one is given: `10.0.0.0/8`,
    /// `10.0.0.5:5432`, `[fd00::/8]:5432`. Repeatable. By default a
    /// connection reaches public addresses only, over verified TLS; plain
    /// TCP (`sslmode=disable`) only inside these ranges. `--allow-outbound`
    /// does not open a range to connections, nor this one to outbound HTTP.
    #[arg(long = "allow-connection", value_name = "RANGE[:PORT]")]
    pub(super) allow_connection: Vec<wasmkeep_server::connect::AllowConnection>,

    /// Let actors' outbound HTTP use this port. By default the ports
    /// browsers block (the Fetch standard's list: mail such as 25, 465 and
    /// 587, FTP, SSH, IRC and other non-HTTP services) are refused, since a
    /// crafted HTTP request can drive some of those servers. Repeatable;
    /// e.g. 587 for a mail relay the actors call over HTTP.
    #[arg(long = "allow-outbound-port", value_name = "PORT")]
    pub(super) allow_outbound_port: Vec<u16>,

    /// Lines a second each actor instance (and each front request) may
    /// print to the node's log, with bursts of twice that; past it, lines
    /// are dropped and counted. What guests write to stdout and stderr is
    /// logged as target `wasmkeep::guest` (filter it with RUST_LOG). 0
    /// discards it.
    #[arg(long, value_name = "LINES", default_value_t = wasmkeep_server::guest_log::DEFAULT_RATE)]
    pub(super) guest_log_rate: u32,

    /// Transparent huge pages for this process (Linux): `off` (the
    /// default) or `system` (whatever the kernel is set to). With the
    /// kernel's `always`, each resident actor's memory is backed by 2 MiB
    /// pages it mostly does not use: more than twice the memory per actor,
    /// for no measured gain in CPU or latency (docs/about/benchmarks.md).
    #[arg(long, value_enum, value_name = "MODE", default_value = "off")]
    transparent_huge_pages: HugePages,

    /// Also trust this certificate authority (PEM) for actors' outbound
    /// HTTPS, besides the public ones: for an internal API behind a private
    /// CA. Repeatable.
    #[arg(long = "outbound-ca", value_name = "FILE")]
    pub(super) outbound_ca: Vec<PathBuf>,

    /// Client connections open at once; more wait until one closes.
    #[arg(long, default_value_t = wasmkeep_server::ServeLimits::default().max_connections)]
    pub(super) max_connections: usize,
    /// Socket sessions per actor owner; zero refuses all WebSockets at this scope.
    #[arg(long, default_value_t = 1_000)]
    pub(super) max_sockets_per_actor: usize,
    /// Process socket sessions, including relays; default 50,000, clamped to
    /// the FD budget. Zero refuses all WebSockets. Explicit values share
    /// descriptor capacity with actors; the default uses the remainder.
    #[arg(long)]
    pub(super) max_sockets_per_node: Option<usize>,
    /// App socket sessions; defaults to the node cap. Set below the node
    /// cap for per-app isolation. Zero refuses all WebSockets for the app.
    #[arg(long)]
    pub(super) max_sockets_per_app: Option<usize>,
    /// Bytes all of the process's WebSockets may hold queued toward their
    /// clients (default 1 GiB); past it an actor's `send` reports
    /// backpressure. Each app gets a share in proportion to its socket
    /// sessions; each socket keeps its own 4 MiB cap.
    #[arg(long)]
    pub(super) max_queued_bytes_per_node: Option<usize>,
    /// Bytes the WebSockets of one client address may hold queued toward
    /// their clients (default an eighth of the app's); past it an actor's
    /// `send` reports backpressure. Zero turns this ceiling off: behind a
    /// load balancer every client has the balancer's address.
    #[arg(long)]
    pub(super) max_queued_bytes_per_client: Option<usize>,
    /// Channels one channel socket may carry (ADR 0050), pending and
    /// closing ones included: default 32, at most 256. Zero turns channels
    /// off on this node: the subprotocol is selected for nobody.
    #[arg(long, value_parser = parse_channels_per_socket)]
    pub(super) max_channels_per_socket: Option<usize>,
    /// Bytes one channel socket may hold queued toward its client, shared
    /// by its channels, each with a reserved share: default 16 MiB.
    #[arg(long)]
    pub(super) max_channel_bytes_per_socket: Option<usize>,

    /// Configuration and secrets for a class, as CLASS=FILE: `NAME=value`
    /// lines its actors read with `env.get` (see docs/build/concepts.md). Keep the
    /// file readable only by the server's user. Repeatable; later files win.
    #[arg(long = "env", value_name = "CLASS=FILE", value_parser = parse_actor)]
    pub(super) env: Vec<(String, PathBuf)>,

    /// The front's configuration and secrets on this node: `NAME=value`
    /// lines it reads with `env.get`, as --env gives a class's. Repeatable;
    /// later files win.
    #[arg(long = "front-env", value_name = "FILE")]
    pub(super) front_env: Vec<PathBuf>,

    /// A connection's URL on this node, as NAME=FILE (ADR 0032): FILE holds
    /// the whole URL of the app's binding NAME, and wins over the app's
    /// `_connection` secret of that name. Keep the file readable only by
    /// the server's user. Repeatable; later files win.
    #[arg(long = "connection", value_name = "NAME=FILE", value_parser = parse_connection)]
    pub(super) connection: Vec<(String, PathBuf)>,

    /// Front requests running at once on this node; past it, 503 with
    /// `Retry-After: 1`. Their instances are kept from the pool: resident
    /// actors get the rest of --max-instances. By default a tenth of
    /// --max-instances, rounded up, beside actors (--actor or --app), and
    /// all of it on a node that serves only a component.
    #[arg(long, value_name = "N")]
    pub(super) max_front_requests: Option<usize>,

    /// One file's largest size, in bytes, for a streamed write of an
    /// actor's or the front's files (ADR 0030): at most 5 GiB, one
    /// presigned PUT's ceiling on S3. The process's, shared by every app.
    #[arg(long, value_name = "BYTES", default_value_t = wasmkeep_server::blobs::DEFAULT_MAX_FILE,
          value_parser = clap::value_parser!(u64).range(1..=wasmkeep_server::blobs::MAX_FILE_CEILING))]
    pub(super) max_blob_bytes: u64,

    /// Downloads through node links open at once on this process, all apps
    /// together; past it, 503 with `Retry-After: 1`. A slow client keeps
    /// one open, and some of the memory. Presigned downloads do
    /// not count: the bucket serves them.
    #[arg(long, value_name = "N", default_value_t = wasmkeep_server::blobs::DEFAULT_OPEN_DOWNLOADS)]
    pub(super) max_open_downloads: std::num::NonZeroUsize,

    /// The app's stored-bytes limit (ADR 0030, section 7): once the
    /// hourly count of its files is over it, writes and upload links are
    /// refused with `quota-exceeded` until a count is under it again. It
    /// lags by up to an hour of writes plus the upload links outstanding.
    /// By default none. In a node file, the `[[app]]` field
    /// `max-app-blob-bytes`.
    #[arg(long, value_name = "BYTES", value_parser = clap::value_parser!(u64).range(1..))]
    pub(super) max_app_blob_bytes: Option<u64>,

    /// Links to actors' and the front's files (ADR 0030): `auto` presigns
    /// downloads on a bucket whose start proof passed and uses node links
    /// otherwise; `presigned` refuses to start when the proof fails;
    /// `node`: node links only. Uploads are always node links.
    #[arg(long, value_enum, default_value_t = wasmkeep_cli::blob_links::Mode::Auto)]
    pub(super) blob_links: wasmkeep_cli::blob_links::Mode,

    /// The bucket's endpoint as browsers reach it, for presigned links
    /// (default: the one this node uses, `AWS_ENDPOINT` or the provider's).
    /// Must not be a host under the app's own site.
    #[arg(long, value_name = "URL")]
    pub(super) blob_link_endpoint: Option<String>,

    /// Where node links point, `https://HOST[:PORT]` (no path): by default
    /// `https://` and the app's first hostname, else --advertise. Never
    /// taken from a request.
    #[arg(long, value_name = "URL", value_parser = wasmkeep_server::blobs::links::check_base)]
    pub(super) blob_link_base: Option<String>,

    /// Never fire an actor's alarms on this node: no delivery, no sweep of
    /// the cluster's alarm index. Requests are still served, and alarms
    /// stay recorded and pending, so a node started without this flag fires
    /// them later. For a node on a restored copy (see the backup drill),
    /// which must not run the app's side effects twice.
    #[arg(long)]
    pub(super) no_alarms: bool,

    /// Never send a wake-up of an actor nobody holds to a lighter node,
    /// nor receive one (ADR 0041): this process's node ids keep every
    /// actor they wake and do not announce `place`. Placement is on by
    /// default; `[process] placement = false` in a node file says the same.
    #[arg(long)]
    pub(super) no_placement: bool,

    /// Never move a spread actor (a big room's edge) to its home node
    /// after a node rejoins (ADR 0040, section 14): it stays where it
    /// woke until it wakes again. Rebalancing is on by default and off
    /// with --no-placement; `[process] rebalance = false` in a node file
    /// says the same.
    #[arg(long)]
    pub(super) no_rebalance: bool,

    /// Move running actors from a node that has stayed well above its app's
    /// fill for five minutes to lighter nodes of the app, one at a time
    /// (ADR 0057): off by default, and off anyway with --no-placement or
    /// --no-rebalance. Announces `load-moves`; only nodes announcing it
    /// receive such moves. `[process] rebalance-by-load = true` in a node
    /// file says the same.
    #[arg(long)]
    pub(super) rebalance_by_load: bool,

    /// Withhold the capability word `witness` (ADR 0046): this node holds no
    /// other node's writes, and while it is live no new tenure of the app
    /// names a witness (a `peer-held` class's next tenures acknowledge at
    /// the bucket), and a deploy of such a class is refused naming this node.
    /// Without it, a node with a cluster listener announces the word; one
    /// without a listener never does. `[process] witness = false` in a node
    /// file says the same.
    #[arg(long)]
    pub(super) no_witness: bool,

    /// Run actor classes built for WASI 0.3, an experimental world
    /// (docs/build/wasi-0-3.md): for code you trust. Wasmtime calls its WASI 0.3
    /// support experimental, unstable and incomplete, and its fixes may
    /// come only in a new Wasmtime major release. Without it a component
    /// that imports or exports any `wasi:*@0.3.*` interface is refused,
    /// naming the import and this flag, and the node does not announce
    /// `wasi3`. Applies to every app of the process; `[process]
    /// experimental-wasi-0-3 = true` in a node file says the same.
    #[arg(long)]
    pub(super) experimental_wasi_0_3: bool,

    /// How a class given with --actor writes, as CLASS=MODE: `strict` (the
    /// default), `batched` (ADR 0034: plain writes are uploaded behind the
    /// events), `peer-held` (ADR 0046: a write is acknowledged once
    /// another node holds it, when the app's gate is open) or `gated` (a
    /// preview, ADR 0067: everything that leaves the actor waits until the
    /// bucket has its writes, which share uploads; `exec-durable` returns
    /// before the bucket has the write). Not with --app:
    /// a deployed version names its classes' modes. Repeatable.
    #[arg(long = "writes", value_name = "CLASS=MODE", value_parser = parse_writes)]
    pub(super) writes: Vec<(String, wasmkeep_server::apps::Writes)>,

    /// How long a committed write of a batched class may wait unsent behind
    /// the segment in flight, in milliseconds, before its actor stops
    /// starting events (ADR 0034, section 3): 100 to 5000.
    #[arg(long = "max-unsent-age", value_name = "MS", default_value_t = 500,
          value_parser = clap::value_parser!(u64).range(100..=5000))]
    pub(super) max_unsent_age_ms: u64,

    /// The front's CPU time per request, in milliseconds (apart from
    /// --cpu-budget-ms, the actors'). Past it, the request answers 500.
    #[arg(long, value_name = "MS", default_value_t = 50,
          value_parser = clap::value_parser!(u64).range(1..))]
    pub(super) front_cpu_budget_ms: u64,

    /// The app's secrets key (`wasmkeep secrets new-key`), with `--app`:
    /// secrets set with `wasmkeep secrets` reach `env.get`, over the deployed
    /// configuration and under `--env` (ADR 0016). Given twice during a key
    /// change. Readable by its owner only.
    #[arg(long = "secrets-key", value_name = "FILE", requires = "app")]
    pub(super) secrets_keys: Vec<PathBuf>,

    /// With `--app`, run without the app's secrets from the bucket (`--env`
    /// only). Without it and without `--secrets-key`, a node refuses to
    /// start once the app has secrets.
    #[arg(long, requires = "app", conflicts_with = "secrets_keys")]
    pub(super) no_secrets: bool,

    /// Who may reach a class from outside, as CLASS=MODE: `open` (the
    /// default: any request, and a new name creates the actor), `existing`
    /// (only actors that exist; other actors create them with
    /// actors.call), `existing:NAME,...` (also lets outside requests create
    /// these names: a class's well-known actors), or `internal` (actors
    /// and alarms only). Repeatable. With --app, rules come from the deploy
    /// (`wasmkeep deploy --access`); this is refused once rules are deployed.
    #[arg(long = "access", value_name = "CLASS=MODE", value_parser = parse_access)]
    pub(super) access: Vec<(String, String)>,
}

/// Checks `--metrics-host` is a host name (no port, no scheme), lowercase
/// with no trailing dot.
pub(super) fn parse_metrics_host(s: &str) -> Result<String, String> {
    node_file::hostname(s).ok_or_else(|| {
        format!(
            "{s:?} is not a hostname (letters, digits and '-' in dot-separated labels; no \
             port, no scheme)"
        )
    })
}

/// The host of `url`, if it is an IP address.
fn url_ip(url: &str) -> Option<std::net::IpAddr> {
    let host = url
        .split_once("://")
        .map_or(url, |(_, rest)| rest)
        .split('/')
        .next()
        .unwrap_or_default();
    let host = host
        .rsplit_once(':')
        .filter(|(h, port)| !h.is_empty() && port.bytes().all(|b| b.is_ascii_digit()))
        .map_or(host, |(h, _)| h)
        .trim_start_matches('[')
        .trim_end_matches(']');
    host.parse().ok()
}

/// The addresses `args` say are this node's, which guests' outbound HTTP
/// is refused: those it listens on, and those in the URLs it advertises
/// and gives out. A name in one is not resolved: it may be a proxy's or a
/// CDN's in front of the node, which guests may call.
pub(super) fn told_addresses(args: &ServeArgs) -> Vec<std::net::IpAddr> {
    let listens = [Some(args.listen), args.cluster_listen, args.metrics_listen];
    let urls = [
        &args.advertise,
        &args.cluster_advertise,
        &args.blob_link_base,
    ];
    (listens.into_iter().flatten().map(|a| a.ip()))
        .chain(urls.into_iter().flatten().filter_map(|url| url_ip(url)))
        .collect()
}

/// Calls between nodes travel in plain HTTP (signed, not encrypted): warn
/// when the advertised address is a public IP, where others may see them.
pub(super) fn warn_if_public(advertise: &str) {
    if url_ip(advertise).is_some_and(wasmkeep_server::egress::is_public) {
        tracing::warn!(
            %advertise,
            "--advertise is a public address: calls between nodes are signed but not \
             encrypted; keep node-to-node traffic on a private network"
        );
    }
}

pub(super) fn serve(args: ServeArgs) -> anyhow::Result<()> {
    serve_on(args, None)
}

/// `wasmkeep test-kit-node`: a node of a cluster, of one app, on the kit's bucket.
pub(super) fn serve_for_the_test_kit(mut args: ServeArgs) -> anyhow::Result<()> {
    use wasmkeep_cli::test_kit::{BUCKET_URL, KitBucket};
    // Report bad arguments before the kit's EOF watcher can end the process.
    anyhow::ensure!(
        args.bucket.as_deref() == Some(BUCKET_URL)
            && args.app.is_some()
            && args.node_id.is_some()
            && args.node_file.is_none(),
        "a node of the test kit serves one app, with --node-id, on --bucket {BUCKET_URL}"
    );
    let kit = KitBucket::from_stdin()?;
    // A signed link would be for a bucket that the environment names.
    args.blob_links = wasmkeep_cli::blob_links::Mode::Node;
    tracing::info!("a node of the test kit: its leases last a second");
    serve_on(args, Some(&kit))
}

/// `kit`: the bucket is the test kit's, and so are the timings.
fn serve_on(
    mut args: ServeArgs,
    kit: Option<&wasmkeep_cli::test_kit::KitBucket>,
) -> anyhow::Result<()> {
    huge_pages(args.transparent_huge_pages);
    wasmkeep_server::blobs::limit_open_downloads(args.max_open_downloads);
    // The test-only version override (wasmkeep-cluster's `test-version`
    // feature): no release is built with it.
    if wasmkeep_cluster::VERSION.contains("+test") {
        tracing::warn!(
            version = wasmkeep_cluster::VERSION,
            "this build reports a test version (the `test-version` feature): it is for scripts/mixed-version.sh, never for production"
        );
    }
    let mut trace_guard = None;
    // A node file (ADR 0038) says what its flags would: read and checked
    // before anything else, then served as those flags are. `--app` is a
    // one-entry file with the same meaning, never written to disk.
    let node_file = match args.node_file.take() {
        Some(path) => {
            let file = node_file::read(&path)?;
            if matches!(args.log_format, logs::Format::Json) {
                logs::set_nodes(&file);
            }
            file.check_plaintext(args.cluster_plaintext == ClusterPlaintext::Accept)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            for w in file.warnings() {
                tracing::warn!("{w}");
            }
            // Several apps, or a hostname table: one runtime per app behind
            // the process's ports (ADR 0038).
            file.apply_traces(&mut args);
            trace_guard = wasmkeep_server::traces::start(
                args.otlp_endpoint.as_deref(),
                args.trace_sample,
                args.trace_trust_incoming,
                file.process
                    .id
                    .as_deref()
                    .or_else(|| file.apps.first().and_then(|app| app.node_id.as_deref()))
                    .or(args.node_id.as_deref())
                    .unwrap_or("standalone"),
            )
            .map_err(anyhow::Error::msg)?;
            if file.several() {
                if args.usage_ping {
                    tracing::warn!(
                        "--usage-ping has no effect with a node file that has several apps or \
                         hostnames: no usage report is sent"
                    );
                }
                tracing::info!(file = %path.display(), apps = file.apps.len(), "node file read");
                return serve_many::serve_many(&file, &args);
            }
            file.apply_to(&mut args)?;
            tracing::info!(file = %path.display(), "node file read");
            Some(file)
        }
        None => node_file::NodeFile::from_serve(&args),
    };
    let _trace_guard = match trace_guard {
        Some(guard) => Some(guard),
        None => wasmkeep_server::traces::start(
            args.otlp_endpoint.as_deref(),
            args.trace_sample,
            args.trace_trust_incoming,
            args.node_id.as_deref().unwrap_or("standalone"),
        )
        .map_err(anyhow::Error::msg)?,
    };
    args.edge.check().map_err(anyhow::Error::msg)?;
    // Without a bucket, the project file is the app (docs/deploy/single-node.md).
    let project = match args.project.as_deref() {
        Some(path) => Some(serve_project::read(path)?),
        None => None,
    };
    let has_front = project
        .as_ref()
        .map_or(args.component.is_some() || args.app.is_some(), |p| {
            p.front.is_some()
        });
    // With --app the front comes from the deploy only (ADR 0023), whatever
    // is deployed: refused before anything is read or compiled.
    if let (Some((tenant, name)), Some(path)) = (&args.app, &args.component) {
        anyhow::bail!(
            "{}: with --app, the front comes with the app's deploy, not the command line: \
             wasmkeep deploy --app {tenant}/{name} --front PATH",
            path.display()
        );
    }
    anyhow::ensure!(
        args.env.iter().all(|(class, _)| class != "_front"),
        "--env _front=...: --env takes classes; give the front's values with --front-env FILE"
    );
    anyhow::ensure!(
        args.front_env.is_empty() || has_front,
        "--front-env: no front is served (give a component, --app, or a project file with one)"
    );
    // Read and checked before anything else is.
    let connection_urls = load_connections(&args.connection)?;
    anyhow::ensure!(
        args.component.is_some()
            || !args.actors.is_empty()
            || args.app.is_some()
            || project.is_some(),
        "nothing to serve: give --project PATH (a wasmkeep.toml), --app with --bucket, or a \
         component, --actor CLASS=PATH, or both"
    );
    anyhow::ensure!(
        args.bucket.is_none() || args.node_id.is_some() || args.app.is_some(),
        "--bucket needs --node-id (to join a cluster) or --app (to serve deploys)"
    );
    anyhow::ensure!(
        args.cluster_listen.is_none() || !args.actors.is_empty() || args.app.is_some(),
        "--cluster-listen needs actors (--actor or --app): the cluster port serves actors only"
    );
    // A cluster node talks to the others over mutual TLS unless told not to
    // (ADR 0011).
    anyhow::ensure!(
        args.node_id.is_none()
            || args.cluster_listen.is_some()
            || args.cluster_plaintext == ClusterPlaintext::Accept,
        "nodes talk over mutual TLS by default: give this node --cluster-listen and \
         --cluster-advertise (a port only the other nodes reach, e.g. --cluster-listen \
         0.0.0.0:7443 --cluster-advertise https://10.0.0.11:7443), or allow plain HTTP \
         between nodes with --cluster-plaintext accept (a private network only; \
         see docs/operate/cluster.md)"
    );
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: args.max_instances,
        cpu_budget: std::time::Duration::from_millis(args.cpu_budget_ms),
        experimental_wasi_0_3: args.experimental_wasi_0_3,
        ..RuntimeConfig::default()
    })?;
    let pool = runtime.max_instances() as usize;
    let serves_actors = !args.actors.is_empty() || args.app.is_some() || project.is_some();
    let serves_front = args.component.is_some() || args.app.is_some() || project.is_some();
    anyhow::ensure!(
        args.max_front_requests.is_none() || has_front,
        "--max-front-requests: no front is served (give a component, --app, or a project file \
         with one)"
    );
    let front_requests =
        front_requests(args.max_front_requests, pool, serves_front, serves_actors)?;
    // Every resident actor holds three open files: size the caps to the
    // descriptors this process may open (raising the soft limit first).
    let wanted_resident = wasmkeep_server::fds::resident_limit(pool, front_requests);
    if let Some(file) = &node_file {
        file.check_resident_floors(wanted_resident)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    let requested_sockets = args.max_sockets_per_node.unwrap_or(50_000);
    let requested = wasmkeep_server::fds::Budget {
        public_connections: args.max_connections,
        cluster_connections: if args.cluster_listen.is_some() {
            wasmkeep_server::fds::CLUSTER_CONNECTIONS
        } else {
            0
        },
        resident_actors: if serves_actors { wanted_resident } else { 0 },
        socket_sessions: if serves_actors { requested_sockets } else { 0 },
    };
    // The connectors' sockets come off the limit first (ADR 0032, section
    // 8): the app's pools, every generation, cancels included.
    let connector_apps = usize::from(serves_actors);
    let mut connector_sockets =
        wasmkeep_server::fds::CONNECTOR_SOCKETS_PER_APP * connector_apps as u64;
    let effective = match wasmkeep_server::fds::raise_open_files_limit(1 << 20) {
        Some(limit) => {
            let (sockets, limit) = wasmkeep_server::fds::connector_reserve(limit, connector_apps);
            connector_sockets = sockets;
            let effective = wasmkeep_server::fds::budget_with_socket_priority(
                limit,
                requested,
                args.max_sockets_per_node.is_some(),
            );
            say_budget(
                limit,
                requested,
                effective,
                args.max_sockets_per_node.is_some(),
            );
            effective
        }
        None => {
            tracing::warn!(
                "open-files limit unavailable; descriptor admission estimate not applied"
            );
            requested
        }
    };
    let max_connections = effective.public_connections;
    let resident_cap = effective.resident_actors;
    let cluster_connections = effective.cluster_connections;
    let socket_budget = wasmkeep_server::SocketBudget::with_queued_bytes(
        requested_sockets,
        effective.socket_sessions,
        args.max_queued_bytes_per_node
            .unwrap_or(wasmkeep_server::DEFAULT_QUEUED_BYTES),
    );
    let cache = ComponentCache::new(runtime.clone(), &args.cache_dir)?;
    let load = |path: &PathBuf| -> anyhow::Result<(wasmtime::component::Component, Vec<u8>)> {
        let wasm = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        let started = std::time::Instant::now();
        let component = cache
            .get_or_compile(&wasm)
            .with_context(|| format!("compiling {}", path.display()))?;
        tracing::info!(
            component = %path.display(),
            elapsed_ms = started.elapsed().as_millis(),
            "component ready"
        );
        Ok((component, wasm))
    };

    // 8 MiB thread stacks: SQLite runs on them (`serving_runtime`).
    let rt = wasmkeep_cli::serving_runtime()?;
    // ActorService starts its alarm timer on this runtime.
    let _entered = rt.enter();
    // One stop for the whole of `serve`: once something listens for it (the
    // wait for a first deploy, or the serving scope), a signal is kept until
    // the start reads it, rather than dropped between two listeners.
    let stop = Stop::new();

    let egress = egress_policy(
        args.allow_outbound.clone(),
        args.allow_outbound_port.clone(),
        &args.outbound_ca,
    )?
    .on_node(
        &match (&args.app, &project) {
            (Some((t, a)), _) => format!("{t}/{a}"),
            (None, Some(p)) => format!("{}/{}", p.tenant, p.name),
            (None, None) => "default".to_owned(),
        },
        &told_addresses(&args),
    );
    if !egress.allow.is_empty() {
        let ranges: Vec<String> = egress.allow.iter().map(ToString::to_string).collect();
        tracing::info!(allowed = %ranges.join(", "), "outbound HTTP may also reach these ranges");
    }
    let connect = crate::connect_policy(
        args.allow_connection.clone(),
        args.allow_outbound_port.clone(),
        &args.outbound_ca,
    )?
    .with_sockets(connector_sockets);
    let mut app = App::default();
    // The process's listeners, shutdown and transport to other nodes
    // (ADR 0038): one app.
    let supervisor = match node_file.as_ref().and_then(|f| f.process.id.as_deref()) {
        Some(name) => wasmkeep_server::Supervisor::named(name),
        None => wasmkeep_server::Supervisor::new(),
    };
    // One for the node: each app's guests share that app's line budget.
    let guest_log = wasmkeep_server::GuestLog::new(args.guest_log_rate);
    let front_env = load_front_env(&args.front_env)?;
    if let Some(path) = &args.component {
        let (component, _) = load(path)?;
        app.front = Some(
            HttpComponent::new(runtime.clone(), &component)?
                .with_egress(egress.clone())
                .with_guest_log(guest_log.clone())
                .with_cpu_budget(std::time::Duration::from_millis(args.front_cpu_budget_ms))
                .with_max_requests(front_requests)
                .with_env(front_env.clone()),
        );
    }
    let mut follow = None;
    let mut follow_secrets = None;
    // What `--auto-certificates` orders for.
    let mut ordering = Vec::new();
    // The same keys open the app's encrypted state (ADR 0051).
    let mut state_secrets = Vec::new();
    if serves_actors {
        let mut classes = Vec::new();
        for (class, path) in &args.actors {
            let (component, wasm) = load(path)?;
            classes.push((class.clone(), component, wasm));
        }
        wasmkeep_cli::prepare_data_root(&args.data_dir)?;
        let mut config = ActorConfig::new(&args.data_dir);
        config.app_limits = args.app_limits.clone();
        config.max_blob_bytes = args.max_blob_bytes;
        config.max_app_blob_bytes = args.max_app_blob_bytes;
        config.blob_links.base = link_base(&args, &[]);
        let mut first_read = None;
        // With --app: whether rules were ever deployed (ADR 0013), and the
        // version's own.
        let mut deployed_rules = None;
        let mut startup_snapshot = None;
        config.egress = egress.clone();
        config.connect = connect.clone();
        config.connection_urls = connection_urls.clone();
        config.guest_log = guest_log.clone();
        config.storage.max_sql_cpu_per_event =
            std::time::Duration::from_millis(args.sql_cpu_budget_ms);
        config.storage.sqlite_heap_bytes = args
            .sqlite_heap_bytes
            .unwrap_or(wasmkeep_storage::DEFAULT_SQLITE_HEAP_BYTES);
        if let (Some((tenant, name)), Some(bucket)) = (&args.app, &args.bucket) {
            let (store, prefix) = match kit {
                Some(kit) => {
                    let opened = kit.watched()?;
                    (opened.store, opened.prefix)
                }
                None => open_bucket(bucket)?,
            };
            let app_store = std::sync::Arc::clone(&store);
            let app_ref = AppRef::new(store, &prefix, tenant, name);
            // A node of a cluster asks as it starts, before its first lease.
            if args.node_id.is_none() {
                rt.block_on(app_ref.check_age()).with_context(|| {
                    let through = wasmkeep_cluster::app_format::floor::THROUGH;
                    format!(
                        "this server has no cluster, and what is said below needs a node. On {through}, \
                         start one beside this server's data: `wasmkeep serve --app {tenant}/{name} \
                         --bucket {bucket} --node-id upgrade --advertise http://127.0.0.1:8080 \
                         --cluster-plaintext accept --data-dir AN-EMPTY-FOLDER --no-alarms`, and run the finalize. Then stop \
                         that node, and start this server again as it was"
                    )
                })?;
            }
            // A deleted app is never served, and this node's files of it
            // go; after a `--recreate`, files from before the delete go
            // too (ADR 0028).
            // This process alone there, before anything is read or removed.
            rt.block_on(wasmkeep_server::data_lock::hold_soon(
                &args.data_dir,
                tenant,
                name,
            ))?;
            let local = wasmkeep_server::local_app_dir(&args.data_dir, tenant, name);
            if args.node_id.is_some() {
                wasmkeep_server::data_home::before_a_cluster(&local)
                    .map_err(|why| anyhow::anyhow!(why))?;
            }
            let (blob_epoch, witness_epoch) = rt
                .block_on(app_ref.prepare_local_and_witness(&local))
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            config.blob_epoch = blob_epoch;
            config.witness_epoch = Some(witness_epoch);
            // Once per process (ADR 0030, section 4).
            config.blob_links.presigner = wasmkeep_cli::blob_links::presigner(
                rt.handle(),
                args.blob_links,
                bucket,
                args.blob_link_endpoint.as_deref(),
                &app_store,
                &prefix,
            )?;
            // Before the first deploy: wait for one, as a running node
            // waits for the next (nothing below can start without it).
            let Some(loaded) = rt.block_on(async {
                let Some(current) = first_deploy(
                    &app_ref,
                    &format!("{tenant}/{name}"),
                    bucket,
                    DEPLOY_CHECK_EVERY,
                    stop.wait(),
                )
                .await?
                else {
                    return anyhow::Ok(None);
                };
                let Some(deployed) = stop.or(app_ref.deployed_version(current)).await else {
                    return anyhow::Ok(None);
                };
                let deployed = deployed?;
                anyhow::Ok(Some(deployed))
            })?
            else {
                tracing::info!("shutting down");
                return Ok(());
            };
            startup_snapshot = Some(loaded.startup_snapshot());
            let wasmkeep_server::apps::DeployedVersion {
                current,
                version: deployed,
            } = loaded;
            // The start check's first read, beside the compiling: its wait counts from
            // there.
            first_read = args.node_id.as_ref().map(|node| {
                rt.spawn(wasmkeep_server::first_lease_read(
                    std::sync::Arc::clone(&app_store),
                    prefix.clone(),
                    node.clone(),
                ))
            });
            require_rooted(&current, tenant, name, bucket)?;
            deployed_rules = Some(deployed.access);
            config.config = deployed.config;
            config.requires = deployed.requires;
            config.batched = deployed.batched;
            config.peer_held = deployed.peer_held;
            config.gated = deployed.gated;
            config.connections = deployed.connections;
            config.placing = deployed.placing;
            config.limits = deployed.limits;
            config.assets = deployed.assets;
            config.assets_cache = wasmkeep_server::assets::Cache::new(args.assets_cache_bytes);
            let cache = cache.for_version();
            config.component_cache = Some(cache.clone());
            config.expire_after_idle = deployed
                .expire
                .iter()
                .map(|(c, s)| (c.clone(), std::time::Duration::from_secs(*s)))
                .collect();
            // The version's front (ADR 0023), compiled like its classes.
            if let Some(front) = deployed.front {
                let component = cache
                    .get_or_compile(&front.wasm)
                    .context("compiling the deployed front")?;
                config.front = Some(wasmkeep_server::DeployedFront {
                    component,
                    config: front.config,
                    requires: front.requires,
                });
            }
            // The app's secrets, opened before the service starts so no
            // event runs without them (ADR 0016).
            if !args.no_secrets {
                let keys = args
                    .secrets_keys
                    .iter()
                    .map(|p| wasmkeep_server::secrets::SecretsKey::load(p))
                    .collect::<Result<Vec<_>, _>>()?;
                let secrets = wasmkeep_server::secret_store::SecretStore::new(
                    std::sync::Arc::clone(&app_store),
                    &prefix,
                    tenant,
                    name,
                );
                let opened = rt.block_on(stop.or(async {
                    match secrets.current().await? {
                        None => anyhow::Ok(None),
                        Some(_) if keys.is_empty() => anyhow::bail!(
                            "{tenant}/{name} has secrets in the bucket: give --secrets-key FILE, \
                             or --no-secrets to run with --env only"
                        ),
                        Some((seq, _)) => {
                            let set = secrets
                                .read(&keys, seq)
                                .await
                                .with_context(|| format!("opening {tenant}/{name}'s secrets"))?;
                            Ok(Some((seq, set)))
                        }
                    }
                }));
                let Some(opened) = opened else {
                    tracing::info!("shutting down");
                    return Ok(());
                };
                let opened = opened?;
                if let Some((seq, set)) = &opened {
                    tracing::info!(seq, "secrets opened");
                    config.secrets = set.clone();
                }
                state_secrets.clone_from(&keys);
                ordering.push(crate::edge::Ordering {
                    store: wasmkeep_server::https::bucket::CertificateStore::new(
                        std::sync::Arc::clone(&app_store),
                        &prefix,
                        tenant,
                        name,
                        keys.clone(),
                    ),
                    hosts: args.edge.auto_certificates.clone(),
                    key: keys.first().cloned(),
                    app: format!("{tenant}/{name}"),
                });
                follow_secrets = Some((secrets, keys, opened.map(|(seq, _)| seq)));
            }
            for (class, wasm) in deployed.classes {
                let component = cache
                    .get_or_compile(&wasm)
                    .with_context(|| format!("compiling class {class}"))?;
                classes.push((class, component, wasm));
            }
            config.tenant = tenant.clone();
            config.app = name.clone();
            tracing::info!(app = %format!("{tenant}/{name}"), version = %current.version, seq = current.seq, "serving the deployed version");
            follow = Some((app_ref, current.seq));
        }
        if let Some(project) = &project {
            // Files with secrets, never served as assets.
            let never: Vec<PathBuf> = (args.env.iter().map(|(_, file)| file))
                .chain(&args.front_env)
                .chain(args.connection.iter().map(|(_, file)| file))
                .cloned()
                .collect();
            classes = serve_project::configure(project, &mut config, &never, |wasm| {
                Ok(cache.get_or_compile(wasm)?)
            })?;
        }
        // After the deployed classes are known: --env and --access may name
        // those too (classes a later deploy adds cannot be named yet).
        let served: Vec<&str> = classes.iter().map(|(c, _, _)| c.as_str()).collect();
        // With --app, a class a deploy removed must not keep the node from
        // starting; its values reach it if a deploy brings it back.
        config.env = load_env(&args.env, &served, deployed_rules.is_none())?;
        match deployed_rules {
            // Its rules and modes are the file's.
            None if project.is_some() => {}
            None => {
                config.access = access_rules(&args.access, &served)?;
                [config.batched, config.peer_held, config.gated] =
                    serve_writes(&args.writes, &served, false)?;
            }
            Some(deployed) => {
                serve_writes(&args.writes, &served, true)?;
                let (tenant, name) = args
                    .app
                    .as_ref()
                    .map_or(("", ""), |(t, a)| (t.as_str(), a.as_str()));
                config.access = serve_app_rules(&args.access, &served, deployed, tenant, name)?;
            }
        }
        config.mailbox.idle_timeout = std::time::Duration::from_secs(args.idle_timeout_secs);
        config.idle_memory_trim = std::time::Duration::from_secs(args.idle_memory_trim_secs);
        config.mailbox.max_resident = resident_cap;
        config.socket_limits.per_actor = args.max_sockets_per_actor;
        config.socket_limits.per_app = args.max_sockets_per_app.unwrap_or(requested_sockets);
        config.socket_budget = std::sync::Arc::clone(&socket_budget);
        config.socket_limits.queued_bytes_per_client = args.max_queued_bytes_per_client;
        if let Some(n) = args.max_channels_per_socket {
            config.channels.per_socket = n;
        }
        if let Some(n) = args.max_channel_bytes_per_socket {
            config.channels.bytes_per_socket = n;
        }
        config.max_front_requests = Some(front_requests);
        config.no_alarms = args.no_alarms;
        config.max_unsent_age = std::time::Duration::from_millis(args.max_unsent_age_ms);
        config.front_env = front_env.clone();
        if let (Some(node_id), Some(advertise), Some(bucket)) =
            (&args.node_id, &args.advertise, &args.bucket)
        {
            let opened = match kit {
                Some(kit) => kit.watched()?,
                None => crate::open_bucket_watched(bucket)?,
            };
            // Waited for here too, for classes given on the command line.
            rt.block_on(wasmkeep_server::data_lock::hold_soon(
                &args.data_dir,
                &config.tenant,
                &config.app,
            ))?;
            let mut cluster = ClusterConfig::new(node_id, advertise, opened.store, opened.once);
            cluster.bucket_identity = Some(wasmkeep_cli::bucket_identity(bucket)?);
            cluster.prefix = opened.prefix;
            cluster.file_requests = Some(opened.files);
            cluster.attempts = Some(opened.attempts);
            if let Some(read) = first_read {
                cluster.first_read = rt.block_on(read).ok().flatten();
            }
            cluster.history_retention = std::time::Duration::from_secs(args.history_retention_secs);
            cluster.idle_compaction = !args.no_idle_compaction;
            cluster.idle_sweep = !args.no_idle_sweep;
            // As the environment sets the client's timeout: the kit's client reads none.
            if kit.is_none() {
                cluster.late_landing = wasmkeep_cli::late_landing(cluster.late_landing);
            }
            if args.no_lease_removal {
                cluster.lease_removal = None;
            }
            cluster.ended_record_age = ended_record_age(&args);
            cluster.local_copy_retention = args.local_copy_retention_secs.0;
            cluster.failover_wait = args.failover_wait_secs.map(std::time::Duration::from_secs);
            // Three quarters of the connections stay for everything else.
            cluster.failover_wait_max = max_connections / 4;
            // Follows its app: no actor before a check for its tombstone
            // (ADR 0028).
            cluster.follows_app = args.app.is_some();
            cluster.reads_secrets = !args.no_secrets;
            cluster.sealing.secrets.clone_from(&state_secrets);
            cluster.sealing.reseals = !args.no_resealing;
            cluster.placement = !args.no_placement;
            cluster.wasi3 = args.experimental_wasi_0_3;
            cluster.rebalance = !args.no_rebalance;
            cluster.rebalance_by_load = args.rebalance_by_load;
            cluster.withhold_witness = args.no_witness;
            if let Some((tenant, name)) = &args.app {
                cluster.app = format!("{tenant}/{name}");
            }
            if let Some(cluster_advertise) = &args.cluster_advertise {
                cluster.cluster_tls = Some(wasmkeep_server::ClusterTlsConfig::new(
                    cluster_advertise.clone(),
                ));
            }
            cluster.process = Some(supervisor.process());
            cluster.cluster_plaintext = match args.cluster_plaintext {
                ClusterPlaintext::Accept => wasmkeep_server::ClusterPlaintext::Accept,
                ClusterPlaintext::Refuse => wasmkeep_server::ClusterPlaintext::Refuse,
            };
            if let Some(kit) = kit {
                kit.shorten(&mut cluster);
            }
            config.cluster = Some(cluster);
            tracing::info!(
                node = %node_id,
                %advertise,
                cluster_advertise = args.cluster_advertise.as_deref().unwrap_or("none"),
                cluster_plaintext = ?args.cluster_plaintext,
                %bucket,
                "cluster enabled"
            );
            anyhow::ensure!(
                advertise.starts_with("http://") && advertise.len() > "http://".len(),
                "--advertise must be an http:// URL other nodes reach this one at \
                 (http://10.0.0.11:8080), got {advertise:?}"
            );
            // With a cluster listener, nodes that have one talk over TLS.
            if args.cluster_listen.is_none() {
                warn_if_public(advertise);
            }
        }
        if let Some((_, seq)) = &follow {
            config.deploy_seq = *seq;
        }
        // Without a cluster too: one process on an app's databases.
        rt.block_on(wasmkeep_server::data_lock::hold_soon(
            &args.data_dir,
            &config.tenant,
            &config.app,
        ))?;
        // A stop during the compilation: nothing started yet.
        if stop.fired() {
            tracing::info!("shutting down");
            return Ok(());
        }
        let service = match startup_snapshot {
            Some(snapshot) => {
                let Some(service) = rt.block_on(stop.or(ActorService::new_deployed(
                    runtime.clone(),
                    config,
                    classes,
                    snapshot,
                ))) else {
                    tracing::info!("shutting down");
                    return Ok(());
                };
                service?
            }
            None => ActorService::new(runtime.clone(), config, classes)?,
        };
        // Leases name their holder by node id: a second process with this
        // id could run the same actors as the first. The check waits a
        // lease ttl after an unclean stop: a stop meanwhile ends it.
        let Some(checked) = rt.block_on(stop.or(service.node_id_checked())) else {
            rt.block_on(stopped_while_starting(&service));
            return Ok(());
        };
        checked.map_err(|why| anyhow::anyhow!("{why}"))?;
        // Nodes of the version before keep actor state in the old layout:
        // refuse to run beside them (upgrades stop every node). Two apps
        // of one tenant share a prefix safely (ADR 0022).
        let Some(older) = rt.block_on(stop.or(service.older_nodes())) else {
            rt.block_on(stopped_while_starting(&service));
            return Ok(());
        };
        let older = older.map_err(|e| anyhow::anyhow!("reading the cluster's heartbeats: {e}"))?;
        anyhow::ensure!(
            older.is_empty(),
            "{}.",
            wasmkeep_server::older_nodes_advice(&older)
        );
        // The secrets first: a deploy taken before the node opens waits for them.
        if let Some((secrets, keys, opened)) = follow_secrets.take() {
            rt.spawn(secrets.follow(
                service.clone(),
                keys,
                opened,
                std::time::Duration::from_secs(3),
                wasmkeep_server::secret_store::STALE_AFTER,
            ));
        }
        if let Some((app_ref, _)) = follow.take() {
            rt.spawn(app_ref.follow(service.clone(), DEPLOY_CHECK_EVERY));
        }
        // With --app the front is the deployed version's, swapped with its
        // classes: none until a version brings one (ADR 0023).
        if args.app.is_some() || project.is_some() {
            app.front = Some(
                HttpComponent::deployed(&service)
                    .with_egress(egress.clone())
                    .with_guest_log(guest_log.clone())
                    .with_cpu_budget(std::time::Duration::from_millis(args.front_cpu_budget_ms))
                    .with_max_requests(front_requests),
            );
        }
        app.actors = Some(service);
        tracing::info!(data_dir = %args.data_dir.display(), "actors enabled");
    }
    if args.usage_ping {
        usage::start(app.actors.clone(), args.node_id.is_some());
    }

    rt.block_on(async move {
        let listener = wasmkeep_server::bind_port(args.listen)
            .map_err(|e| bind_error(e, args.listen, "--listen"))?;
        let mut edge = crate::edge::bind(&args.edge, Vec::new(), ordering).await?;
        let node = args.node_id.as_deref().unwrap_or("standalone");
        let of = app.actors.clone();
        let turn = move || of.as_ref().is_none_or(ActorService::has_the_turn);
        let trial = app.actors.as_ref().is_some_and(ActorService::is_trial);
        if let Some(keeping) = edge.keep(0, node, trial, turn) {
            tokio::spawn(keeping);
        }
        if let Some(http) = &app.front {
            // Not while its required values are not set (it answers 503
            // without running then): it would run without them.
            let Some(instantiates) = stop.or(http.check_instantiates(app.actors.as_ref())).await
            else {
                if let Some(actors) = &app.actors {
                    stopped_while_starting(actors).await;
                } else {
                    tracing::info!("shutting down");
                }
                return Ok(());
            };
            match instantiates {
                Ok(true) => {}
                Ok(false) if http.has_version() => tracing::info!(
                    "the front is not configured yet (required values not set, or the secrets not open): its test instantiation is skipped"
                ),
                Ok(false) => {}
                // A deployed front that links but does not instantiate:
                // the nodes already running serve it (with 500s), so this
                // one starts too, with its actors, rather than exit (ADR
                // 0023). The next deploy replaces it.
                Err(e) if args.app.is_some() => tracing::error!(
                    error = %format!("{:#}", anyhow::Error::from(e)),
                    "the deployed front does not instantiate: its requests will fail until a deploy replaces it"
                ),
                Err(e) => {
                    return Err(anyhow::Error::from(e)
                        .context("test instantiation of the component failed"));
                }
            }
        }
        // The supervisor listens on the ports, and logs them, as it serves.
        let metrics = match args.metrics_listen {
            Some(addr) => {
                let metrics = wasmkeep_server::bind_port(addr)
                    .with_context(|| format!("binding {addr} for metrics"))?;
                if !metrics.local_addr()?.ip().is_loopback() {
                    tracing::warn!("metrics are served on a non-loopback address: keep it private");
                }
                Some(metrics)
            }
            None => None,
        };
        let limits = wasmkeep_server::ServeLimits {
            max_connections,
            cluster_connections,
            connections_per_address: args.edge.max_connections_per_address,
            ..wasmkeep_server::ServeLimits::default()
        };
        let cluster = match args.cluster_listen {
            Some(addr) => {
                let cluster_listener = wasmkeep_server::bind_port(addr)
                    .with_context(|| format!("binding {addr} for the cluster listener"))?;
                Some(cluster_listener)
            }
            None => None,
        };
        let listeners = wasmkeep_server::Listeners {
            public: listener,
            cluster,
            metrics,
            metrics_hosts: args.metrics_hosts.clone(),
            edge: std::mem::take(&mut edge.edge),
        };
        let (tenant, name) = match (args.app, project) {
            (Some(names), _) => names,
            (_, Some(p)) => (p.tenant, p.name),
            _ => ("default".into(), wasmkeep_server::IMPLICIT_APP_NAME.into()),
        };
        let node = args.node_id.unwrap_or_else(|| "standalone".into());
        let writer = crate::app_usage::Writer::start(
            vec![(tenant, name, node)], args.bucket, args.data_dir, kit,
        );
        let result = supervisor.serve(listeners, app, || stop.wait(), limits).await;
        writer.finish().await;
        // The app deleted, or its node id lost (another process found
        // running with it): the process exits with the reason, non-zero.
        if let Some(why) = result? {
            anyhow::bail!("{why}");
        }
        Ok(())
    })
}

/// A stop asked while the service is built but not serving yet (the start
/// check, the heartbeat read, the front's test instantiation): the service
/// is shut down as at a stop, so its node lease is released, or never
/// written if the start check had not passed.
async fn stopped_while_starting(service: &ActorService) {
    tracing::info!("shutting down during the start");
    service.shutdown(std::time::Duration::from_secs(10)).await;
}

/// The process's stop (SIGTERM or Ctrl-C), latched: it listens from the
/// first [`wait`](Self::wait) polled, or [`listen`](Self::listen), on, and
/// a signal received after that is kept, whether or not anything waits for
/// it then. Before it listens, a signal does what it does by default.
#[derive(Clone)]
pub(super) struct Stop {
    fired: tokio::sync::watch::Receiver<bool>,
    arm: std::sync::Arc<std::sync::Mutex<Option<tokio::sync::watch::Sender<bool>>>>,
}

impl Stop {
    pub(super) fn new() -> Self {
        let (tx, fired) = tokio::sync::watch::channel(false);
        Self {
            fired,
            arm: std::sync::Arc::new(std::sync::Mutex::new(Some(tx))),
        }
    }

    /// Starts listening, once (within a runtime): the handlers are
    /// installed before this returns.
    pub(super) fn listen(&self) {
        let Some(tx) = self
            .arm
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let signal = stop_listener();
        tokio::spawn(async move {
            signal.await;
            let _ = tx.send(true);
        });
    }

    fn listening(&self) -> bool {
        self.arm
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_none()
    }

    /// Whether a stop was received.
    pub(super) fn fired(&self) -> bool {
        *self.fired.borrow()
    }

    /// Resolves once a stop is received, listening from its first poll.
    pub(super) fn wait(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let this = self.clone();
        async move {
            this.listen();
            let mut fired = this.fired.clone();
            // The sender lives in the listening task until it fires.
            let _ = fired.wait_for(|f| *f).await;
        }
    }

    /// `step`, or `None` if a stop is received first. Before anything
    /// listens, `step` alone (a signal then does its default).
    pub(super) async fn or<T>(&self, step: impl std::future::Future<Output = T>) -> Option<T> {
        if !self.listening() {
            return Some(step.await);
        }
        let mut fired = self.fired.clone();
        tokio::select! {
            biased;
            _ = fired.wait_for(|f| *f) => None,
            out = step => Some(out),
        }
    }
}

/// SIGTERM or Ctrl-C, the handlers installed now (within a runtime) rather
/// than at the first poll, so a signal right after this is not missed.
fn stop_listener() -> impl std::future::Future<Output = ()> + Send + 'static {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) {
            (Ok(mut term), Ok(mut int)) => futures_util::future::Either::Left(async move {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = int.recv() => {}
                }
            }),
            (Err(e), _) | (_, Err(e)) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM; only Ctrl-C stops gracefully");
                futures_util::future::Either::Right(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
            }
        }
    }
    #[cfg(not(unix))]
    {
        async {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

/// `serve --app`: the app's `current`, waiting for its first deploy when
/// there is none yet (read every `every`, as a running node reads it for
/// new versions), so nodes may start before the app is deployed. The node
/// neither listens nor writes a heartbeat meanwhile. `None` when `stop`
/// resolves first. A failed first read fails (the bucket or its
/// credentials are wrong); a failed read while waiting is retried.
pub(super) async fn first_deploy(
    app_ref: &AppRef,
    app: &str,
    bucket: &str,
    every: std::time::Duration,
    stop: impl std::future::Future<Output = ()>,
) -> anyhow::Result<Option<wasmkeep_server::apps::Current>> {
    if let Some(current) = app_ref.current().await? {
        return Ok(Some(current));
    }
    tracing::info!(
        "waiting for the first deploy of {app} (wasmkeep deploy --app {app} --bucket {bucket} ...): this node starts serving when one lands"
    );
    tokio::pin!(stop);
    loop {
        tokio::select! {
            () = &mut stop => return Ok(None),
            () = tokio::time::sleep(every) => {}
        }
        match app_ref.current().await {
            Ok(Some(current)) => return Ok(Some(current)),
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(error = %e, "reading the app's current version failed; retrying")
            }
        }
    }
}

/// `--connection NAME=FILE` (ADR 0032, section 3).
fn parse_connection(s: &str) -> Result<(String, PathBuf), String> {
    let (name, path) = s
        .split_once('=')
        .ok_or_else(|| "expected NAME=FILE".to_owned())?;
    if !wasmkeep_server::secrets::valid_binding(name) || path.is_empty() {
        return Err("expected NAME=FILE, NAME a binding name ([a-z][a-z0-9_]{0,31})".to_owned());
    }
    Ok((name.to_owned(), PathBuf::from(path)))
}

/// The most a connection's URL file may hold.
const MAX_URL_FILE: u64 = 64 * 1024;

/// What `wasmkeep dev` opens to connections by default (ADR 0032, build
/// question 4): this machine's loopback, so a local database over plain
/// TCP works with no flag.
pub(crate) fn dev_connection_ranges() -> Vec<wasmkeep_server::connect::AllowConnection> {
    ["127.0.0.0/8", "::1"]
        .iter()
        .filter_map(|r| r.parse().ok())
        .collect()
}

/// Reads `--connection NAME=FILE` files (ADR 0032, section 3): each holds
/// one URL (one trailing newline removed), checked against the closed
/// grammar. Later files win by name. Errors name the binding, the file
/// and the reason, never a part of the URL. A file others can open is
/// refused ([`wasmkeep_server::env::check_connection_file`]).
pub(crate) fn load_connections(
    files: &[(String, PathBuf)],
) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
    let mut out = std::collections::BTreeMap::new();
    for (binding, path) in files {
        let shown = path.display();
        let file = std::fs::File::open(path)
            .map_err(|e| anyhow::anyhow!("--connection {binding}: {shown}: {e}"))?;
        if let Some(warning) = wasmkeep_server::env::check_connection_file(&file, path, false)
            .map_err(|e| anyhow::anyhow!("--connection {binding}: {e}"))?
        {
            tracing::warn!("--connection {binding}: {warning}");
        }
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut std::io::Read::take(file, MAX_URL_FILE + 1), &mut bytes)
            .map_err(|e| anyhow::anyhow!("--connection {binding}: {shown}: {e}"))?;
        anyhow::ensure!(
            bytes.len() as u64 <= MAX_URL_FILE,
            "--connection {binding}: {shown}: larger than {MAX_URL_FILE} bytes"
        );
        let text = String::from_utf8(bytes)
            .map_err(|_| anyhow::anyhow!("--connection {binding}: {shown}: not UTF-8"))?;
        let url = text
            .strip_suffix("\r\n")
            .or_else(|| text.strip_suffix('\n'))
            .unwrap_or(&text);
        wasmkeep_server::secrets::check_connection_url(binding, url)
            .map_err(|e| anyhow::anyhow!("--connection {binding}: {shown}: {e}"))?;
        out.insert(binding.clone(), url.to_owned());
    }
    Ok(out)
}

/// Reads a file of `NAME=URL` lines (`[dev] connections`, ADR 0032,
/// section 3): blank lines and `#` comments skipped, each URL checked
/// against the closed grammar, a name given once. Errors name the line and
/// the reason, never a part of a URL. A file others can open is refused,
/// as in [`load_connections`].
pub(crate) fn read_connections_file(
    path: &std::path::Path,
) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
    let shown = path.display();
    let file = std::fs::File::open(path).map_err(|e| anyhow::anyhow!("{shown}: {e}"))?;
    if let Some(warning) = wasmkeep_server::env::check_connection_file(&file, path, true)
        .map_err(|e| anyhow::anyhow!("[dev] connections: {e}"))?
    {
        tracing::warn!("[dev] connections: {warning}");
    }
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut std::io::Read::take(file, MAX_URL_FILE + 1), &mut bytes)
        .map_err(|e| anyhow::anyhow!("{shown}: {e}"))?;
    anyhow::ensure!(
        bytes.len() as u64 <= MAX_URL_FILE,
        "{shown}: larger than {MAX_URL_FILE} bytes"
    );
    let text = String::from_utf8(bytes).map_err(|_| anyhow::anyhow!("{shown}: not UTF-8"))?;
    let mut out = std::collections::BTreeMap::new();
    for (i, line) in text.lines().enumerate() {
        let n = i + 1;
        let line = line.trim_end_matches('\r');
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let Some((name, url)) = line.split_once('=') else {
            anyhow::bail!("{shown}:{n}: expected NAME=URL");
        };
        anyhow::ensure!(
            wasmkeep_server::secrets::valid_binding(name),
            "{shown}:{n}: the name is not a binding name ([a-z][a-z0-9_]{{0,31}})"
        );
        wasmkeep_server::secrets::check_connection_url(name, url)
            .map_err(|e| anyhow::anyhow!("{shown}:{n}: {e}"))?;
        anyhow::ensure!(
            out.insert(name.to_owned(), url.to_owned()).is_none(),
            "{shown}:{n}: connection {name} is given twice"
        );
    }
    Ok(out)
}

fn trace_ratio(value: &str) -> Result<f64, String> {
    let ratio: f64 = value
        .parse()
        .map_err(|_| "trace-sample must be between 0 and 1")?;
    if ratio.is_finite() && (0.0..=1.0).contains(&ratio) {
        Ok(ratio)
    } else {
        Err("trace-sample must be between 0 and 1".into())
    }
}

/// `--max-channels-per-socket`: 0 to 256.
fn parse_channels_per_socket(s: &str) -> Result<usize, String> {
    let n: usize = s.parse().map_err(|e| format!("{e}"))?;
    if n > wasmkeep_server::MAX_CHANNELS_PER_SOCKET {
        return Err(format!(
            "at most {} channels per socket",
            wasmkeep_server::MAX_CHANNELS_PER_SOCKET
        ));
    }
    Ok(n)
}

/// The node's `ended_record_age` (ADR 0054): `--ended-record-age-secs`, or
/// the tests' value below it.
pub(super) fn ended_record_age(args: &ServeArgs) -> std::time::Duration {
    args.ended_record_age_ms_for_tests.map_or_else(
        || std::time::Duration::from_secs(args.ended_record_age_secs),
        std::time::Duration::from_millis,
    )
}

/// Says in the log what the open-files limit made of the limits asked for.
/// `sockets_asked`: whether the operator set the number of sockets, whose
/// default is cut without a warning.
pub(super) fn say_budget(
    limit: u64,
    requested: wasmkeep_server::fds::Budget,
    effective: wasmkeep_server::fds::Budget,
    sockets_asked: bool,
) {
    if limit <= wasmkeep_server::fds::RESERVED + 8 {
        tracing::warn!(
            open_files = limit,
            ?effective,
            "degraded startup: minimum service slots retained without reserved descriptor headroom; raise RLIMIT_NOFILE (ulimit -n or LimitNOFILE)"
        );
    }
    // A default socket request cut by the limit alone is the
    // INFO below, not a warning about the node's setup.
    if (wasmkeep_server::fds::Budget {
        socket_sessions: requested.socket_sessions,
        ..effective
    }) != requested
        || (sockets_asked && effective.socket_sessions < requested.socket_sessions)
    {
        tracing::warn!(
            open_files = limit,
            ?requested,
            ?effective,
            "descriptor admission estimate reduced requested limits; raise LimitNOFILE to admit more"
        );
    }
    match wasmkeep_server::fds::socket_clamp(requested, effective, sockets_asked) {
        wasmkeep_server::fds::SocketClamp::None => {}
        wasmkeep_server::fds::SocketClamp::Default => {
            tracing::info!(
                effective_sockets = effective.socket_sessions,
                default_sockets = requested.socket_sessions,
                open_files = limit,
                "socket session capacity limited by the open-files limit: this node admits {} WebSockets (default request {}); raise RLIMIT_NOFILE (ulimit -n or LimitNOFILE) to admit more",
                effective.socket_sessions,
                requested.socket_sessions
            );
        }
        wasmkeep_server::fds::SocketClamp::Requested => {
            tracing::warn!(
                requested_sockets = requested.socket_sessions,
                effective_sockets = effective.socket_sessions,
                open_files = limit,
                "socket session capacity reduced by descriptor budget; raise RLIMIT_NOFILE (ulimit -n or LimitNOFILE) to admit more WebSockets"
            );
        }
    }
}
