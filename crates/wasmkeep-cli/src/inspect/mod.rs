//! Local bucket-only inspector. Only an explicit management session has a writer.
use anyhow::{Context, ensure};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, Response, StatusCode, service::service_fn};
use object_store::{ObjectStore, path::Path as Key};
use serde_json::{Value, json};
use std::{
    io::{IsTerminal, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use wasmkeep_cluster::{
    replication::{Listing, plan_restore},
    state_root::{Family, StateRoot},
};
use wasmkeep_server::history::{self, standing};

mod manage;
#[cfg(test)]
mod manage_tests;
mod overview;

const PAGE: &str = include_str!("page.html");
const PAGE_SIZE: usize = 50;

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// App to inspect, TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    app: (String, String),
    /// s3://BUCKET[/PREFIX]; defaults to WASMKEEP_BUCKET.
    #[arg(long)]
    bucket: Option<String>,
    /// Bind only to 127.0.0.1 or ::1.
    #[arg(long, default_value = "127.0.0.1")]
    bind: IpAddr,
    /// Local port; zero chooses a free port.
    #[arg(long, default_value_t = 0)]
    port: u16,
    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
    /// Allow drains, undrains and rollback with terminal confirmation.
    /// Disables actor browsing and SQL. Requires recording each change.
    #[arg(long)]
    manage: bool,
    #[command(flatten)]
    record: crate::RecordArgs,
}

impl Args {
    fn validate(&self, terminal: bool) -> anyhow::Result<()> {
        if self.manage {
            ensure!(
                terminal,
                "inspect --manage needs a terminal: stdin and stderr must not be redirected"
            );
            self.record.inspector_operator()?;
        }
        Ok(())
    }
}

struct Token(String);
impl Token {
    fn new() -> anyhow::Result<Self> {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("OS randomness: {e}"))?;
        Ok(Self(bytes.iter().map(|b| format!("{b:02x}")).collect()))
    }
    fn accepts(&self, supplied: Option<&str>) -> bool {
        // Fixed-size comparison; neither mismatching position nor secret length
        // influences comparison work. The public input length is not a secret.
        let supplied = supplied.unwrap_or_default().as_bytes();
        let mut candidate = [0u8; 64];
        if supplied.len() == candidate.len() {
            candidate.copy_from_slice(supplied);
        }
        bool::from(self.0.as_bytes().ct_eq(&candidate))
    }
}
fn check_bind(address: SocketAddr) -> anyhow::Result<()> {
    ensure!(
        address.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST)
            || address.ip() == IpAddr::V6(Ipv6Addr::LOCALHOST),
        "inspect binds only to 127.0.0.1 or ::1"
    );
    Ok(())
}
fn valid_host(host: Option<&str>, address: SocketAddr) -> bool {
    host == Some(address.to_string().as_str())
}
struct State {
    manage: Option<manage::Manager>,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    bucket: String,
    app: (String, String),
    keys: Vec<wasmkeep_server::secrets::SecretsKey>,
    token: Token,
    bootstrap: std::sync::Mutex<Option<Token>>,
    address: SocketAddr,
    work: Arc<tokio::sync::Semaphore>,
    /// The opener's warning was printed.
    warned: std::sync::atomic::AtomicBool,
}

pub(crate) fn run(args: Args) -> anyhow::Result<()> {
    // The question goes to stderr: unseen, a typed name would confirm it.
    args.validate(std::io::stdin().is_terminal() && std::io::stderr().is_terminal())?;
    let address = SocketAddr::new(args.bind, args.port);
    check_bind(address)?;
    wasmkeep_runtime::ActorAddress::application(&args.app.0, &args.app.1, "validation")?;
    let bucket = args
        .bucket
        .or_else(|| std::env::var("WASMKEEP_BUCKET").ok())
        .context("provide --bucket or WASMKEEP_BUCKET")?;
    let keys = args.secrets.load()?;
    let (store, prefix) = crate::open_bucket_unchecked(&bucket)?;
    let writer = if args.manage {
        Some(wasmkeep_cli::open_bucket_once(&bucket)?)
    } else {
        None
    };
    wasmkeep_cli::run_async(tokio::task::LocalSet::new().run_until(async move {
        let listener = tokio::net::TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let bootstrap = Token::new()?;
        let _launch =
            announce_inspector(address, &bootstrap, args.manage, std::io::stdout().lock())?;
        let state = Arc::new(State {
            manage: writer.map(|writer| {
                manage::Manager::new(writer, args.record, Arc::new(manage::Terminal::default()))
            }),
            store: wasmkeep_cli::verify::read_only(store),
            prefix,
            bucket,
            app: args.app,
            keys,
            token: Token::new()?,
            bootstrap: std::sync::Mutex::new(Some(bootstrap)),
            address,
            work: Arc::new(tokio::sync::Semaphore::new(1)),
            warned: Default::default(),
        });
        let connections = Arc::new(tokio::sync::Semaphore::new(16));
        loop {
            let permit = connections.clone().acquire_owned().await?;
            let (stream, _) = listener.accept().await?;
            let state = state.clone();
            tokio::task::spawn_local(async move {
                let _permit = permit;
                // A reused connection can be near its deadline when Confirm arrives.
                let keep_alive = state.manage.is_none();
                let service = service_fn(move |request| handle(request, state.clone()));
                let connection = hyper::server::conn::http1::Builder::new()
                    .keep_alive(keep_alive)
                    .max_buf_size(16384)
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service);
                let _ = tokio::time::timeout(std::time::Duration::from_secs(120), connection).await;
            });
        }
    }))
}
// Keep the launch file private and alive until run_async drops the command on
// completion or cancellation. The file drops before its enclosing directory.
struct LaunchFile {
    file: tempfile::NamedTempFile,
    _directory: tempfile::TempDir,
}

fn announce_inspector(
    address: SocketAddr,
    bootstrap: &Token,
    manage: bool,
    mut output: impl Write,
) -> std::io::Result<LaunchFile> {
    let directory = wasmkeep_cli::private_tempdir()?;
    // NamedTempFile creates with mode 0600 on Unix, before any secret is written.
    let mut file = tempfile::Builder::new()
        .prefix("inspector-launch-")
        .suffix(".txt")
        .tempfile_in(directory.path())?;
    writeln!(file, "http://{address}/?token={}", bootstrap.0)?;
    file.flush()?;
    let launch = LaunchFile {
        file,
        _directory: directory,
    };
    let mode = if manage {
        "manage, terminal confirmation required"
    } else {
        "read-only"
    };
    writeln!(output, "Inspector ({mode}): http://{address}/")?;
    writeln!(
        output,
        "Launch URL saved to private file: {}",
        launch.file.path().display()
    )?;
    writeln!(
        output,
        "Open that file locally and paste its URL into your browser's address bar."
    )?;
    Ok(launch)
}
fn response(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> Response<Full<Bytes>> {
    let mut reply = Response::new(Full::new(body.into()));
    *reply.status_mut() = status;
    for (name, value) in [
        ("content-type", content_type),
        ("cache-control", "no-store"),
        ("referrer-policy", "no-referrer"),
        ("x-content-type-options", "nosniff"),
        ("x-frame-options", "DENY"),
    ] {
        reply
            .headers_mut()
            .insert(name, hyper::header::HeaderValue::from_static(value));
    }
    use base64::Engine;
    use sha2::{Digest, Sha256};
    // A malformed embedded page fails closed: its scripts cannot match this hash.
    let script = PAGE
        .split_once("<script>")
        .and_then(|(_, rest)| rest.split_once("</script>"))
        .map_or("", |(script, _)| script);
    let hash = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(script.as_bytes()));
    reply.headers_mut().insert("content-security-policy", format!("default-src 'none'; script-src 'sha256-{hash}'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'").parse().unwrap_or_else(|_| hyper::header::HeaderValue::from_static("default-src 'none'")));
    reply
}
async fn handle<B: hyper::body::Body<Data = Bytes>>(
    req: Request<B>,
    state: Arc<State>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible>
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    Ok(match serve(req, state).await {
        Ok(response) => response,
        Err(error) => response(
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            error.to_string(),
        ),
    })
}
async fn serve<B: hyper::body::Body<Data = Bytes>>(
    req: Request<B>,
    state: Arc<State>,
) -> anyhow::Result<Response<Full<Bytes>>>
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let change = matches!(req.uri().path(), "/preview" | "/confirm");
    if change && state.manage.is_none() {
        return Ok(response(StatusCode::NOT_FOUND, "text/plain", "Not found"));
    }
    let headers = req.headers();
    if headers.get_all("host").iter().count() != 1
        || !valid_host(
            headers.get("host").and_then(|v| v.to_str().ok()),
            state.address,
        )
    {
        return Ok(response(
            StatusCode::FORBIDDEN,
            "text/plain",
            "Invalid Host",
        ));
    }
    if change {
        ensure!(
            req.method() == hyper::Method::POST && req.uri().query().is_none(),
            "Expected a POST without a query"
        );
        for name in ["origin", "authorization", "content-type"] {
            ensure!(
                headers.get_all(name).iter().count() == 1,
                "Expected one {name} header"
            );
        }
    }
    // Reject cross-origin requests even if a browser attaches credentials.
    if let Some(origin) = headers.get("origin") {
        ensure!(
            origin.to_str()? == format!("http://{}", state.address),
            "Invalid origin"
        );
    }
    if let Some(site) = headers.get("sec-fetch-site") {
        ensure!(site != "cross-site", "Cross-site request refused");
    }
    let confirm = req.uri().path() == "/confirm";
    let url = reqwest::Url::parse(&format!("http://{}{}", state.address, req.uri()))?;
    let boot = url
        .query_pairs()
        .find(|(k, _)| k == "token")
        .map(|(_, v)| v.into_owned());
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    if let Some(manager) = &state.manage {
        manager.check_session()?;
        if url.path() == "/bootstrap" || boot.is_some() {
            ensure!(
                manager.launch_active(),
                "Launch link expired. Restart the inspector."
            );
        }
    }
    if req.method() == hyper::Method::POST && url.path() == "/bootstrap" {
        let mut bootstrap = state
            .bootstrap
            .lock()
            .map_err(|_| anyhow::anyhow!("Bootstrap lock poisoned"))?;
        if bootstrap
            .as_ref()
            .is_some_and(|token| token.accepts(bearer))
        {
            bootstrap.take();
            if let Some(manager) = &state.manage {
                manager.activity();
            }
            return Ok(response(
                StatusCode::OK,
                "application/json",
                serde_json::to_vec(&if state.manage.is_some() {
                    json!({"bearer":state.token.0,"manage":true})
                } else {
                    json!({"bearer":state.token.0})
                })?,
            ));
        }
    } else if req.method() == hyper::Method::GET
        && url.path() == "/"
        && (state
            .bootstrap
            .lock()
            .map_err(|_| anyhow::anyhow!("Bootstrap lock poisoned"))?
            .as_ref()
            .is_some_and(|token| token.accepts(boot.as_deref()))
            || state.token.accepts(bearer))
    {
        return Ok(response(StatusCode::OK, "text/html; charset=utf-8", PAGE));
    }
    if !state.token.accepts(bearer) || boot.is_some() || url.path() == "/bootstrap" {
        return Ok(response(
            StatusCode::UNAUTHORIZED,
            "text/plain",
            "Inspector bearer required (bootstrap is single-use)",
        ));
    }
    ensure!(
        req.method() == hyper::Method::POST && (url.path() == "/api" || change),
        "Unknown route or method"
    );
    ensure!(
        headers.get("content-type").and_then(|v| v.to_str().ok()) == Some("application/json"),
        "Expected application/json"
    );
    let bytes = Limited::new(req.into_body(), 65536)
        .collect()
        .await
        .map_err(|e| anyhow::anyhow!("Request body: {e}"))?
        .to_bytes();
    let input: Value = serde_json::from_slice(&bytes)?;
    if let Some(manager) = &state.manage {
        manager.check_session()?;
    }
    let permit = state
        .work
        .clone()
        .try_acquire_owned()
        .context("Inspector busy; retry after the current read")?;
    let value = if change {
        manage::request(state, input, confirm, permit).await?
    } else {
        api(&state, input, permit).await?
    };
    Ok(response(
        StatusCode::OK,
        "application/json",
        serde_json::to_vec(&value)?,
    ))
}
fn page(mut names: Vec<String>, after: Option<&str>) -> Value {
    names.sort();
    names.dedup();
    let mut items: Vec<_> = names
        .into_iter()
        .filter(|s| after.is_none_or(|a| s.as_str() > a))
        .take(PAGE_SIZE + 1)
        .collect();
    let more = items.len() > PAGE_SIZE;
    items.truncate(PAGE_SIZE);
    json!({"next": if more {items.last()} else {None}, "items":items})
}
fn query(path: &std::path::Path, sql: &str) -> anyhow::Result<Value> {
    use base64::Engine;
    use wasmkeep_storage::SqlValue;
    let rows = wasmkeep_storage::readonly::query(path, sql)?;
    let values: Vec<Vec<Value>> = rows
        .values
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| match v {
                    SqlValue::Null => Value::Null,
                    SqlValue::Integer(v) => json!(v.to_string()),
                    SqlValue::Real(v) => json!(v),
                    SqlValue::Text(v) => json!(v),
                    SqlValue::Blob(v) => {
                        json!({"base64":base64::engine::general_purpose::STANDARD.encode(v)})
                    }
                })
                .collect()
        })
        .collect();
    Ok(json!({"columns":rows.columns,"rows":values}))
}
const MAX_LIST_OBJECTS: usize = 10_000;

async fn api(
    state: &State,
    input: Value,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> anyhow::Result<Value> {
    let root = StateRoot::new(&state.prefix, &state.app.0, &state.app.1);
    let op = input["op"].as_str().context("Missing operation")?;
    if state.manage.is_some() {
        ensure!(
            op == "status" && input.as_object().is_some_and(|o| o.len() == 1),
            "Only status is available while managing"
        );
        return overview::read(state, Arc::new(permit))
            .await
            .map_err(|_| anyhow::anyhow!("Cannot read cluster status"));
    }
    if op == "status" {
        return overview::read(state, Arc::new(permit)).await;
    }
    if op == "classes" || op == "actors" {
        let class = input["class"].as_str().unwrap_or_default();
        if op == "actors" {
            wasmkeep_runtime::ActorAddress::new(&state.app.0, class, "validation")?;
        }
        let prefix = root.bucket_key(Family::History, if op == "actors" { class } else { "" });
        let objects =
            history::list_objects_bounded(&state.store, &prefix, MAX_LIST_OBJECTS).await?;
        let mut names = Vec::new();
        for key in objects.keys() {
            if let Some((name, _)) = key.split_once('/') {
                let decoded = Key::from_url_path(name)?;
                names.push(decoded.as_ref().to_owned());
            }
        }
        if op == "classes" {
            let app = Key::from(
                format!("{}/apps/{}/{}", state.prefix, state.app.0, state.app.1)
                    .trim_start_matches('/'),
            );
            if let Some(current) = crate::status::current(&state.store, &app).await? {
                names.extend(
                    crate::status::manifest(&state.store, &app, &current.version)
                        .await?
                        .classes
                        .into_keys(),
                );
            }
        }
        return Ok(page(names, input["after"].as_str()));
    }
    let class = input["class"].as_str().context("Missing class")?;
    let encoded = input["actor"].as_str().context("Missing actor")?;
    ensure!(
        !encoded.contains('/') && !encoded.is_empty() && !encoded.starts_with('.'),
        "Invalid actor key"
    );
    wasmkeep_runtime::ActorAddress::new(&state.app.0, class, "validation")?;
    if op == "history" {
        let tail = format!("{class}/{encoded}");
        let prefix = format!("{}/", root.bucket_key(Family::History, &tail));
        let gate = standing::Gate::of(&state.store, &root).await;
        let owner = standing::owner_of(&root, &tail);
        let list = || history::list_objects_bounded(&state.store, &prefix, MAX_LIST_OBJECTS);
        let looked = standing::look(&state.store, &owner, &gate, list).await?;
        let objects = &looked.objects;
        let listing = Listing::from_keys(objects.keys().map(String::as_str));
        let plan = plan_restore(&listing)?;
        let chain = history::ancestry(&listing, plan.head());
        let segments: Vec<_> = chain
            .iter()
            .rev()
            .take(50)
            .map(|id| json!({"generation":id.generation,"txid":id.txid}))
            .collect();
        let mut ordered: Vec<_> = objects.iter().chain(&looked.left_out).collect();
        let retained = ordered.len();
        ordered.sort_by_key(|(_, meta)| std::cmp::Reverse(meta.last_modified));
        let recent: Vec<_> = ordered.into_iter().take(50).map(|(key, meta)| json!({"key":key,"bytes":meta.size,"uploaded":meta.last_modified.to_rfc3339()})).collect();
        let mut result = json!({"head":{"generation":plan.head().generation,"txid":plan.head().txid},"history":segments,"recent_objects":recent,"retained_objects":retained});
        let standing = looked.standing(plan.head());
        standing.say(looked.left_out.len(), &mut result);
        return Ok(result);
    }
    ensure!(op == "sql", "Unknown operation");
    let name = wasmkeep_storage::decode_segment(encoded)
        .context("Hashed actor name cannot be decoded; use actor sql with its original name")?;
    let actor = wasmkeep_runtime::ActorAddress::new(&state.app.0, class, &name)?;
    let sql = input["sql"].as_str().context("Missing SQL")?.to_owned();
    // For each query: how the app stands can change while this runs.
    let opener = wasmkeep_cli::history_opener(&state.store, &root, state.keys.clone()).await?;
    if opener.warning().await.is_some()
        && !state
            .warned
            .swap(true, std::sync::atomic::Ordering::Relaxed)
    {
        wasmkeep_cli::print_warning(&opener).await;
    }
    let dir = wasmkeep_cli::private_tempdir()?;
    let path = dir.path().join("actor.db");
    let export = history::export_with_options(
        &state.store,
        &root,
        &actor,
        history::Point::Head,
        &path,
        history::Options {
            opener: Some(&opener),
            ..Default::default()
        },
    )
    .await?;
    tokio::task::spawn_blocking(move || {
        // Keep both scratch ownership and concurrency permit through cancellation.
        let (_dir, _permit) = (dir, permit);
        let mut result = query(&path, &sql)?;
        result["head"] = json!({"generation":export.position.generation,"txid":export.position.txid,"owner_generation":export.owner_generation});
        export.standing.say(export.left_out, &mut result["head"]);
        Ok(result)
    }).await?
}
#[cfg(test)]
mod tests;
