//! `wasmkeep dev`: build actor crates, serve them, rebuild and hot-swap on
//! every source change.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

/// One actor crate being developed.
struct Project {
    dir: PathBuf,
    class: String,
    package_id: String,
}

fn cargo() -> std::process::Command {
    std::process::Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
}

/// What Cargo lacks on this machine, to follow an error.
fn lacks(dir: &Path) -> String {
    crate::needs::after_failure(&crate::needs::Machine::this(), dir, "cargo build")
}

impl Project {
    fn new(dir: PathBuf) -> anyhow::Result<Self> {
        let manifest = dir
            .join("Cargo.toml")
            .canonicalize()
            .with_context(|| format!("reading {}", dir.join("Cargo.toml").display()))?;
        let output = cargo()
            .current_dir(&dir)
            .args(["metadata", "--no-deps", "--format-version", "1"])
            .stderr(std::process::Stdio::inherit())
            .output()
            .with_context(|| format!("running cargo metadata{}", lacks(&dir)))?;
        anyhow::ensure!(output.status.success(), "cargo metadata failed");
        let metadata: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        let package = metadata["packages"]
            .as_array()
            .and_then(|packages| {
                packages.iter().find(|p| {
                    p["manifest_path"]
                        .as_str()
                        .is_some_and(|path| Path::new(path) == manifest)
                })
            })
            .context("the directory must name a Cargo package, not a virtual workspace")?;
        Ok(Self {
            class: package["name"]
                .as_str()
                .context("Cargo package has no name")?
                .replace('_', "-"),
            package_id: package["id"]
                .as_str()
                .context("Cargo package has no id")?
                .to_owned(),
            dir,
        })
    }

    /// Cargo reports the actual output path, including workspace target
    /// directories, target-name overrides and CARGO_TARGET_DIR.
    fn build(&self) -> anyhow::Result<Vec<u8>> {
        let mut child = cargo()
            .current_dir(&self.dir)
            .args([
                "build",
                "--release",
                "--target",
                "wasm32-wasip2",
                "--message-format=json-render-diagnostics",
                "--package",
                &self.package_id,
            ])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .context("running cargo")?;
        let stdout = child.stdout.take().context("Cargo stdout unavailable")?;
        let artifact = build_artifact(std::io::BufReader::new(stdout), &self.package_id);
        let status = child.wait().context("waiting for cargo")?;
        anyhow::ensure!(status.success(), "cargo build failed{}", lacks(&self.dir));
        let artifact = artifact?;
        std::fs::read(&artifact).with_context(|| format!("reading {}", artifact.display()))
    }

    fn fingerprint(&self) -> u64 {
        fingerprint(
            ["Cargo.toml", "Cargo.lock", "src"]
                .map(|p| self.dir.join(p))
                .iter()
                .map(PathBuf::as_path),
        )
    }
}

fn build_artifact(output: impl std::io::BufRead, package_id: &str) -> anyhow::Result<PathBuf> {
    let mut artifacts = std::collections::BTreeSet::new();
    for line in output.lines() {
        let message: serde_json::Value = serde_json::from_str(&line?)?;
        if message["reason"] == "compiler-message"
            && let Some(rendered) = message["message"]["rendered"].as_str()
        {
            eprint!("{rendered}");
        }
        if message["reason"] == "compiler-artifact"
            && message["package_id"] == package_id
            && let Some(files) = message["filenames"].as_array()
        {
            artifacts.extend(
                files
                    .iter()
                    .filter_map(|file| file.as_str())
                    .map(PathBuf::from)
                    .filter(|path| path.extension().is_some_and(|ext| ext == "wasm")),
            );
        }
    }
    anyhow::ensure!(
        artifacts.len() == 1,
        "expected one Wasm artifact for the actor package; Cargo reported {}",
        artifacts.len()
    );
    artifacts
        .into_iter()
        .next()
        .context("Cargo reported no Wasm artifact")
}

/// Each path contributes its own metadata, so renames and edits to older
/// files are visible. Symlinks are recorded but never followed.
pub(crate) fn fingerprint<'a>(paths: impl IntoIterator<Item = &'a Path>) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    let mut pending: std::collections::BTreeSet<PathBuf> =
        paths.into_iter().map(Path::to_path_buf).collect();
    while let Some(path) = pending.pop_first() {
        path.hash(&mut hash);
        if let Ok(meta) = std::fs::symlink_metadata(&path) {
            meta.len().hash(&mut hash);
            meta.modified().ok().hash(&mut hash);
            meta.is_dir().hash(&mut hash);
            meta.is_symlink().hash(&mut hash);
            if meta.is_symlink() {
                std::fs::read_link(&path).ok().hash(&mut hash);
            } else if meta.is_dir()
                && let Ok(entries) = std::fs::read_dir(&path)
            {
                pending.extend(entries.filter_map(Result::ok).map(|e| e.path()));
            }
        }
    }
    hash.finish()
}

pub(crate) struct DevOptions {
    pub(crate) crates: Vec<PathBuf>,
    pub(crate) listen: std::net::SocketAddr,
    pub(crate) data_dir: PathBuf,
    pub(crate) poll: Duration,
    pub(crate) egress: wasmkeep_server::EgressPolicy,
    pub(crate) guest_log: wasmkeep_server::GuestLog,
    /// Turn transparent huge pages off for this process (Linux).
    pub(crate) no_huge_pages: bool,
    pub(crate) env: Vec<(String, PathBuf)>,
    pub(crate) access: Vec<(String, String)>,
    /// Run classes built for WASI 0.3 (`--experimental-wasi-0-3`).
    pub(crate) experimental_wasi_0_3: bool,
}

pub(crate) fn run(options: DevOptions) -> anyhow::Result<()> {
    if options.no_huge_pages {
        crate::huge_pages(crate::HugePages::Off);
    }
    let projects = options
        .crates
        .into_iter()
        .map(Project::new)
        .collect::<anyhow::Result<Vec<_>>>()?;
    anyhow::ensure!(
        !projects.is_empty(),
        "give at least one actor crate directory"
    );

    let rt = wasmkeep_cli::serving_runtime()?;
    let _entered = rt.enter();
    let runtime = Runtime::new(&RuntimeConfig {
        experimental_wasi_0_3: options.experimental_wasi_0_3,
        ..RuntimeConfig::default()
    })?;

    let (classes, seen) = first_builds(&projects, |p| {
        tracing::info!(class = %p.class, dir = %p.dir.display(), "building");
        let wasm = p
            .build()
            .with_context(|| format!("building {}", p.dir.display()))?;
        let component = runtime.compile(&wasm)?;
        Ok((p.class.clone(), component, wasm))
    })?;
    wasmkeep_cli::prepare_data_root(&options.data_dir)?;
    let mut config = ActorConfig::new(&options.data_dir);
    config.egress = options.egress.clone();
    config.guest_log = options.guest_log.clone();
    let served: Vec<&str> = projects.iter().map(|p| p.class.as_str()).collect();
    config.env = crate::load_env(&options.env, &served, true)?;
    config.access = crate::access_rules(&options.access, &served)?;
    // Node links point at the dev server itself (ADR 0030, section 4).
    let host = if options.listen.ip().is_unspecified() {
        std::net::SocketAddr::from(([127, 0, 0, 1], options.listen.port()))
    } else {
        options.listen
    };
    config.blob_links.base = Some(format!("http://{host}"));
    // The one before may still be ending.
    rt.block_on(wasmkeep_server::data_lock::hold_soon(
        &options.data_dir,
        &config.tenant,
        &config.app,
    ))?;
    let service = ActorService::new(runtime, config, classes)?;

    rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind(options.listen)
            .await
            .map_err(|e| crate::bind_error(e, options.listen, "--listen"))?;
        let addr = listener.local_addr()?;
        for p in &projects {
            tracing::info!(
                "serving {} at http://{addr}/actor/{}/<name>/",
                p.class,
                p.class
            );
        }
        tracing::info!("watching for changes (Ctrl-C to stop)");

        let watcher = tokio::spawn(watch(projects, seen, service.clone(), options.poll));
        let served = wasmkeep_server::serve(listener, service, async {
            crate::stop_signal().await;
            tracing::info!("shutting down");
        })
        .await;
        watcher.abort();
        served.map_err(anyhow::Error::from)
    })
}

/// Builds each project once, with `build`, each one's fingerprint taken
/// before its build starts: an edit saved during the first build is a
/// change for the watcher's first poll, so it is rebuilt.
fn first_builds<T>(
    projects: &[Project],
    mut build: impl FnMut(&Project) -> anyhow::Result<T>,
) -> anyhow::Result<(Vec<T>, Vec<u64>)> {
    let seen: Vec<_> = projects.iter().map(Project::fingerprint).collect();
    let built = projects
        .iter()
        .map(&mut build)
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok((built, seen))
}

/// Polls each project from the fingerprints `seen` before the first build;
/// on a change, rebuilds and swaps the class. A failed build keeps the
/// previous version serving.
async fn watch(projects: Vec<Project>, mut seen: Vec<u64>, service: ActorService, poll: Duration) {
    loop {
        tokio::time::sleep(poll).await;
        for (i, project) in projects.iter().enumerate() {
            let now = project.fingerprint();
            if now == seen[i] {
                continue;
            }
            seen[i] = now;
            tracing::info!(class = %project.class, "change detected, rebuilding");
            let started = Instant::now();
            let dir = project.dir.clone();
            let built =
                tokio::task::spawn_blocking(move || Project::new(dir).and_then(|p| p.build()))
                    .await;
            let wasm = match built {
                Ok(Ok(wasm)) => wasm,
                Ok(Err(e)) => {
                    tracing::warn!(class = %project.class, error = %format!("{e:#}"), "build failed; still serving the previous version");
                    continue;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "build task failed");
                    continue;
                }
            };
            let runtime = service.runtime().clone();
            let component = match tokio::task::spawn_blocking(move || {
                runtime.compile(&wasm).map(|c| (c, wasm))
            })
            .await
            {
                Ok(Ok(c)) => c,
                Ok(Err(e)) => {
                    tracing::warn!(class = %project.class, error = %e, "not a valid component; still serving the previous version");
                    continue;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "compile task failed");
                    continue;
                }
            };
            match service.replace_class(&project.class, &component.0, &component.1) {
                Ok(()) => tracing::info!(
                    class = %project.class,
                    elapsed_ms = started.elapsed().as_millis(),
                    "reloaded"
                ),
                Err(e) => {
                    tracing::warn!(class = %project.class, error = %e, "rejected; still serving the previous version")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cargo_metadata_resolves_workspace_packages_and_toml_syntax() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("Cargo.toml"),
            "[workspace]\nmembers=['actor']\nresolver='2'\n",
        )
        .unwrap();
        let dir = root.path().join("actor");
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::write(dir.join("src/lib.rs"), "").unwrap();
        std::fs::write(dir.join("Cargo.toml"), "[package] # a comment\nname='chat_room' # single quotes\nversion='0.1.0'\n[lib]\nname='custom_target'\ncrate-type=['cdylib']\n").unwrap();
        let project = Project::new(dir).unwrap();
        assert_eq!(project.class, "chat-room");
        assert!(Project::new(root.path().to_owned()).is_err());
    }

    #[test]
    fn cargo_artifacts_use_reported_paths_and_only_the_selected_package() {
        let lines = [
            serde_json::json!({"reason":"compiler-artifact", "package_id":"dependency", "filenames":["/other/dependency.wasm"]}),
            serde_json::json!({"reason":"compiler-artifact", "package_id":"actor", "filenames":["/custom-target/wasm32-wasip2/release/custom_name.wasm", "/custom-target/custom_name.d"]}),
            serde_json::json!({"reason":"build-finished", "success":true}),
        ];
        let output = lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            build_artifact(output.as_bytes(), "actor").unwrap(),
            Path::new("/custom-target/wasm32-wasip2/release/custom_name.wasm")
        );
        assert!(build_artifact(output.as_bytes(), "missing").is_err());
        let ambiguous = format!(
            "{output}\n{}",
            serde_json::json!({"reason":"compiler-artifact", "package_id":"actor", "filenames":["/another.wasm"]})
        );
        assert!(build_artifact(ambiguous.as_bytes(), "actor").is_err());
    }

    #[test]
    fn fingerprints_detect_renames_and_changes_below_the_newest_mtime() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old");
        let newest = dir.path().join("newest");
        std::fs::write(&old, "old").unwrap();
        std::fs::write(&newest, "new").unwrap();
        let set_time = |path: &Path, seconds| {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_times(
                    std::fs::FileTimes::new()
                        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(seconds)),
                )
                .unwrap();
        };
        set_time(&old, 1);
        set_time(&newest, 100);
        let before = fingerprint([dir.path()]);
        set_time(&old, 2);
        let edited = fingerprint([dir.path()]);
        assert_ne!(before, edited);
        std::fs::rename(&old, dir.path().join("renamed")).unwrap();
        assert_ne!(edited, fingerprint([dir.path()]));
    }

    #[cfg(unix)]
    /// An edit saved while the first build runs is a change for the first
    /// poll: the baseline is taken before the build.
    #[test]
    fn an_edit_during_the_first_build_is_a_change() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("src/lib.rs"), "// 1").unwrap();
        let projects = vec![Project {
            dir: dir.path().to_path_buf(),
            class: "c".into(),
            package_id: "c".into(),
        }];
        let (built, seen) = first_builds(&projects, |p| {
            std::fs::write(p.dir.join("src/lib.rs"), "// edited during the build").unwrap();
            Ok(())
        })
        .unwrap();
        assert_eq!(built.len(), 1);
        assert_ne!(seen[0], projects[0].fingerprint(), "the edit is a change");
    }

    #[test]
    fn fingerprints_do_not_follow_symlink_cycles() {
        let dir = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(dir.path(), dir.path().join("cycle")).unwrap();
        let before = fingerprint([dir.path()]);
        assert_eq!(before, fingerprint([dir.path()]));
        let target = tempfile::NamedTempFile::new().unwrap();
        std::os::unix::fs::symlink(target.path(), dir.path().join("file")).unwrap();
        let before = fingerprint([dir.path()]);
        std::fs::write(target.path(), "changed outside the watch paths").unwrap();
        assert_eq!(before, fingerprint([dir.path()]));
    }
}
