use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use wasmkeep_cluster::app_changed::ChangeWatch;
use wasmkeep_cluster::restore_fence::{marker_matches, start_allowed};
use wasmkeep_runtime::Runtime;

use super::{AppRef, DeployError, RECREATED, RECREATED_LOCAL, Version, VersionFront, error_chain};
use crate::ActorService;
use crate::actor::FRONT_CLASS as FRONT;

/// A local copy of an app marker (`.recreated`, `.restored`): `None` only
/// when the file is missing. Any other error (EMFILE under socket load,
/// EIO, EACCES) says nothing about the app: an error, so the caller retries
/// or fails, never stops the app or removes its local files as if the
/// marker did not match.
pub(super) fn read_local_marker(path: &std::path::Path) -> Result<Option<Vec<u8>>, DeployError> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(DeployError::Local(format!(
            "reading {}: {e}",
            path.display()
        ))),
    }
}

/// What an app's deploy follower tells its secrets follower
/// ([`crate::secret_store::SecretStore::follow`]): whether the app's keys
/// are read only when its change marker changed (its floor at 0.17), and
/// a count of the reads of its keys, each made after a read of the marker.
/// The secrets follower reads `secrets/current` at each new count, not
/// every period, while the deploy follower keeps reading the marker (one
/// held up, in a long compile for one, leaves it to read every period).
#[derive(Debug, Default)]
pub struct AppReads {
    on_marker: AtomicBool,
    reads: AtomicU64,
    /// When the deploy follower last read the marker.
    marker_read_at: std::sync::Mutex<Option<tokio::time::Instant>>,
    /// Woken at each read of the app's keys, so the secrets follower
    /// reads `secrets/current` at once instead of at its next period: a
    /// deploy that requires a value, made just after the secret was set,
    /// must not run on this node before it has the secret.
    read: tokio::sync::Notify,
    /// The change marker's bodies read so far, each one another than the one
    /// before, and what wakes whoever waits for the next.
    marker_moves: AtomicU64,
    marker_moved: tokio::sync::Notify,
    /// Whether a secrets follower runs for this app.
    secrets_follower: AtomicBool,
    /// The count of reads the secrets follower has finished a pass for.
    secrets_passed: tokio::sync::watch::Sender<u64>,
}

impl AppReads {
    /// Whether the follower relies on the change marker.
    pub(crate) fn on_marker(&self) -> bool {
        self.on_marker.load(Ordering::SeqCst)
    }

    /// The reads of the app's keys so far.
    pub(crate) fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }

    fn set_on_marker(&self) {
        self.on_marker.store(true, Ordering::SeqCst);
    }

    /// The follower reads the app's keys now, after the marker.
    pub(crate) fn read_now(&self) {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.read.notify_one();
    }

    /// How many times the change marker read differently.
    pub(crate) fn marker_moves(&self) -> u64 {
        self.marker_moves.load(Ordering::SeqCst)
    }

    /// Resolves once it did again (at once if that was not yet waited for).
    pub(crate) async fn marker_moved(&self) {
        self.marker_moved.notified().await;
    }

    fn marker_moves_now(&self) {
        self.marker_moves.fetch_add(1, Ordering::SeqCst);
        self.marker_moved.notify_one();
    }

    /// The secrets follower runs: the deploy follower waits for it.
    pub(crate) fn set_secrets_follower(&self) {
        self.secrets_follower.store(true, Ordering::SeqCst);
    }

    /// The secrets follower finished its pass for the reads up to `count`.
    pub(crate) fn secrets_passed(&self, count: u64) {
        self.secrets_passed.send_if_modified(|seen| {
            let newer = count > *seen;
            if newer {
                *seen = count;
            }
            newer
        });
    }

    /// Waits, at most `within`, until the secrets follower finished a pass
    /// for the read just made, so that a version applied next sees the
    /// secrets set before it: a class that requires a value set a moment
    /// earlier must not refuse its events for a period. Returns at once
    /// when no secrets follower runs (`--no-secrets`, tests).
    async fn wait_for_secrets(&self, within: Duration) {
        if !self.secrets_follower.load(Ordering::SeqCst) {
            return;
        }
        let want = self.reads();
        let mut seen = self.secrets_passed.subscribe();
        let _ = tokio::time::timeout(within, seen.wait_for(|n| *n >= want)).await;
    }

    /// Resolves at the next read of the app's keys (at once if one was not
    /// yet waited for).
    pub(crate) async fn read_made(&self) {
        self.read.notified().await;
    }

    /// The follower read the marker now.
    fn marker_read(&self) {
        *self
            .marker_read_at
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(tokio::time::Instant::now());
    }

    /// Whether the follower read the marker within `within`: if not, it is
    /// held up (a long compile, a slow bucket), and the secrets follower
    /// reads `secrets/current` every period meanwhile.
    pub(crate) fn marker_read_within(&self, within: Duration) -> bool {
        self.marker_read_at
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some_and(|at| at.elapsed() <= within)
    }
}

/// Deploy checks in a row that cannot read this node's local marker files
/// before the node reports itself not ready.
const LOCAL_FAILURES_BEHIND: u32 = 3;

/// The longest the deploy follower waits for the secrets follower's pass
/// over a read of the app's keys, before it applies a version.
const SECRETS_WAIT: Duration = Duration::from_secs(2);

/// Longest wait between attempts after a failed update.
const FOLLOW_BACKOFF_MAX: Duration = Duration::from_secs(300);

impl AppRef {
    /// Keeps `service` on the deployed version: checks `current` every
    /// `every` (or at once when the service asks, see
    /// [`ActorService::deploy_seq`]), and swaps classes in at event
    /// boundaries when it changes. Runs until the service is dropped.
    ///
    /// Beside it, in a cluster, it follows how the app's state is encrypted.
    pub async fn follow(self, service: ActorService, every: Duration) {
        let Some(cluster) = service.cluster() else {
            return self.follow_deploys(service, every).await;
        };
        let state_keys = cluster.follow_state_keys(service.app_reads(), every);
        tokio::select! {
            () = self.follow_deploys(service, every) => {}
            () = state_keys => {}
        }
    }

    async fn follow_deploys(self, service: ActorService, every: Duration) {
        // No actor is acquired until a check for the app's tombstone made
        // while this node's lease was valid finds none (ADR 0028, section
        // 5): a node whose lease is written after `app delete` read the
        // live nodes sees the tombstone, one written before is seen live.
        // The same after every lapse of the lease (a node paused or cut off
        // while the app was deleted, and maybe created again).
        service.expect_app_check();
        if !self.app_check(&service).await {
            return;
        }
        let wake = service.deploy_wakeup();
        let reads = service.app_reads();
        // When the app's keys (`current`, the tombstone, the restore
        // fence, `recreated`, `restored`, and through `reads`
        // `secrets/current`) are read: every period below the floor 0.17;
        // from it, when the app's change marker changed, and every minute
        // (`wasmkeep_cluster::app_changed`).
        let mut watch = match marker_hook::fallback(&self.name()) {
            Some(ms) => ChangeWatch::new().with_fallback_ms(ms),
            None => ChangeWatch::new(),
        };
        let origin = tokio::time::Instant::now();
        let ms = || u64::try_from(origin.elapsed().as_millis()).unwrap_or(u64::MAX);
        let name = self.name();
        // After a failure (a version this node cannot build, a bucket
        // outage), wait longer each time, wake-ups included: refused
        // actors would otherwise have it download and recompile in a loop.
        // The tombstone is still checked every `every` meanwhile (a few
        // small reads): a deleted app stops being served within a period
        // or two, not at the end of a backoff that reaches minutes.
        let mut backoff: Option<Duration> = None;
        // Checks in a row that could not read this node's own marker files.
        let mut local_failures = 0_u32;
        // The change marker as last read (`None`: not yet).
        let mut last_marker: Option<Option<Vec<u8>>> = None;
        loop {
            let mut woken = false;
            match backoff {
                Some(wait) => {
                    if !self.wait_watching_tombstone(&service, wait, every).await {
                        return;
                    }
                }
                None => tokio::select! {
                    () = tokio::time::sleep(every) => {}
                    () = wake.notified() => woken = true,
                },
            }
            let unchecked = service.app_unchecked();
            if unchecked && !self.app_check(&service).await {
                return;
            }
            let now = ms();
            if watch.floor_due(now) {
                let floor = if marker_hook::in_force(&name) {
                    Some(Some(wasmkeep_cluster::app_changed::SINCE))
                } else {
                    self.upgrade_floor().await
                };
                watch.floor_read(now, floor);
                if watch.in_force() {
                    reads.set_on_marker();
                }
            }
            // The marker before the keys: a writer writes its key, then the
            // marker, so a new marker read here means the key is read
            // below, and an old one is read again next period.
            let marker = if watch.reads_marker() {
                let marker = self.change_marker().await.map_err(|_| ());
                if let Ok(body) = &marker {
                    reads.marker_read();
                    if last_marker.as_ref() != Some(body) {
                        last_marker = Some(body.clone());
                        reads.marker_moves_now();
                    }
                }
                marker
            } else {
                Ok(None)
            };
            let due = woken
                || unchecked
                || backoff.is_some()
                || watch
                    .full_read_due(now, marker.as_ref().map(Option::as_deref).map_err(|&()| ()));
            if !due {
                continue;
            }
            reads.read_now();
            reads.wait_for_secrets(SECRETS_WAIT).await;
            match self.update(&service).await {
                Ok(_) => {
                    watch.full_read(now, marker.ok().filter(|_| watch.reads_marker()));
                    backoff = None;
                    local_failures = 0;
                    service.set_deploy_behind(false);
                }
                Err(DeployError::Deleted(_)) => {
                    self.stop(&service).await;
                    return;
                }
                Err(e) => {
                    watch.full_read_failed();
                    // Read but not applicable: this node would decide under
                    // rules the app no longer has. A bucket outage is every
                    // node's, and keeps them ready.
                    if matches!(
                        e,
                        DeployError::Invalid(..) | DeployError::Front(_) | DeployError::Corrupt(_)
                    ) {
                        service.set_deploy_behind(true);
                    }
                    // This node's own files, unlike a bucket outage: once it
                    // lasts, the node no longer follows deploys, so it is not
                    // ready (and ready again at the next good check).
                    if matches!(e, DeployError::Local(_)) {
                        local_failures += 1;
                        if local_failures >= LOCAL_FAILURES_BEHIND {
                            service.set_deploy_behind(true);
                        }
                    } else {
                        local_failures = 0;
                    }
                    let wait = backoff.map_or(every, |w| (w * 2).min(FOLLOW_BACKOFF_MAX));
                    tracing::warn!(error = %e, retry_in_s = wait.as_secs(), "checking for a new deploy failed");
                    backoff = Some(wait);
                }
            }
        }
    }

    /// Waits `wait` (a deploy check's backoff), checking every `every`
    /// whether the app is still this node's ([`Self::still_ours`]):
    /// `false` once it is not, and this node stopped serving it. A check
    /// that fails (the bucket unreachable) is left to the next one.
    async fn wait_watching_tombstone(
        &self,
        service: &ActorService,
        wait: Duration,
        every: Duration,
    ) -> bool {
        let until = tokio::time::Instant::now() + wait;
        loop {
            let left = until.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return true;
            }
            tokio::time::sleep(left.min(every)).await;
            if left <= every {
                return true;
            }
            // The app's keys are read every period here, whatever the
            // change marker says: `secrets/current` with them.
            service.app_reads().read_now();
            if matches!(self.still_ours(service.local_app_dir()).await, Ok(false)) {
                self.stop(service).await;
                return false;
            }
        }
    }

    /// Until a check sent while the lease is valid settles it: `true` once
    /// the app has no tombstone and was not created again since this node
    /// prepared its local files (acquisitions may go on); `false` once this
    /// node stopped serving it.
    async fn app_check(&self, service: &ActorService) -> bool {
        loop {
            if !service.lease_valid_now() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            match self.still_ours(service.local_app_dir()).await {
                Ok(true) => {
                    service.app_checked();
                    return true;
                }
                Ok(false) => {
                    self.stop(service).await;
                    return false;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "checking whether the app was deleted failed; retrying");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    /// Stops `service` for an app that is no longer this node's. Only a
    /// tombstone read now says the app was deleted, and lets the node's
    /// witness store drop what it holds of it; a restore's fence, a marker
    /// that changed or a tombstone that cannot be read leave the store as
    /// it is.
    async fn stop(&self, service: &ActorService) {
        if matches!(self.tombstone().await, Ok(Some(_))) {
            service.stop_for_tombstoned_app().await;
        } else {
            service.stop_for_deleted_app().await;
        }
    }

    /// Whether this node may go on serving the app with the local files in
    /// `local`: no tombstone, and no `--recreate` since it prepared them
    /// ([`Self::prepare_local`] wrote the marker it compares).
    pub(super) async fn still_ours(&self, local: &std::path::Path) -> Result<bool, DeployError> {
        if !start_allowed(
            self.tombstone().await?.is_some(),
            self.get("restoring").await?.is_some(),
        ) {
            return Ok(false);
        }
        for (remote, file) in [(RECREATED, RECREATED_LOCAL), ("restored", ".restored")] {
            let Some((marker, _)) = self.get(remote).await? else {
                continue;
            };
            let ours = read_local_marker(&local.join(file))?;
            if !marker_matches(Some(marker.as_slice()), ours.as_deref()) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// One check of `current`; swaps classes in if it changed.
    pub async fn update(&self, service: &ActorService) -> Result<bool, DeployError> {
        // The app deleted (ADR 0028, section 5): checked at every version
        // check, before `current`.
        if !self.still_ours(service.local_app_dir()).await? {
            return Err(DeployError::Deleted(format!("{} (restored)", self.name())));
        }
        let Some(current) = self.current().await? else {
            return Ok(false);
        };
        if current.seq <= service.deploy_seq() {
            return Ok(false);
        }
        let manifest = match self.manifest(&current.version).await {
            Ok(manifest) => manifest,
            Err(error) => {
                if matches!(error, DeployError::Corrupt(_)) {
                    service.set_rate_limits_pending(true);
                }
                return Err(error);
            }
        };
        // Remember decoded policies before fetching any components. A bucket
        // outage alone is not evidence of a policy; a decoded policy is.
        service.set_rate_limits_pending(!manifest.limits.is_empty());
        let Version {
            assets,
            classes,
            access,
            config,
            requires,
            expire,
            batched,
            peer_held,
            placing,
            limits,
            front,
            connections,
        } = self
            .version_from_manifest(&current.version, &manifest)
            .await?;
        // Everything compiled first, then swapped in at once with the
        // sequence, the rules and the values: a node that cannot build a
        // version keeps the previous one whole, and no event sees part of
        // a deploy. Compiled on a blocking thread: a component embedding
        // a JavaScript engine takes seconds, which on a runtime worker
        // would hold back events and lease renewals queued behind it. This
        // follower waits for it, so the swap still comes after it.
        let runtime = service.runtime().clone();
        let app = self.name();
        let (compiled, front) =
            tokio::task::spawn_blocking(move || compile_version(&runtime, &app, classes, front))
                .await
                .map_err(|e| DeployError::Bucket(format!("compiling the version: {e}")))??;
        service
            .apply_deployed_assets(
                assets,
                current.seq,
                &compiled,
                &service.effective_rules(current.marked, &access),
                &config,
                &requires,
                &batched,
                &peer_held,
                &placing,
                front.as_ref(),
                &limits,
                // Swapped in with the classes and the sequence (#627): no
                // request of this version runs with the bindings of the
                // one before.
                Some(connections),
            )
            .map_err(|(name, e)| {
                if name == FRONT {
                    DeployError::Front(error_chain(&e))
                } else {
                    DeployError::Invalid(name, e.to_string())
                }
            })?;
        service.set_expiry(&expire);
        tracing::info!(version = %current.version, seq = current.seq, "now running the deployed version");
        Ok(true)
    }
}

/// A followed version's classes and front, compiled (on a blocking
/// thread: [`AppRef::update`]).
#[allow(
    clippy::type_complexity,
    reason = "the classes as `apply_deployed` takes them"
)]
fn compile_version(
    runtime: &Runtime,
    app: &str,
    classes: Vec<(String, Vec<u8>)>,
    front: Option<VersionFront>,
) -> Result<
    (
        Vec<(String, wasmtime::component::Component, Vec<u8>)>,
        Option<crate::front::DeployedFront>,
    ),
    DeployError,
> {
    slow_compile::wait(app);
    let mut compiled = Vec::with_capacity(classes.len());
    for (name, bytes) in classes {
        let component = runtime
            .compile(&bytes)
            .map_err(|e| DeployError::Invalid(name.clone(), format!("{e:#}")))?;
        compiled.push((name, component, bytes));
    }
    let front = match front {
        Some(f) => Some(crate::front::DeployedFront {
            component: runtime
                .compile(&f.wasm)
                .map_err(|e| DeployError::Front(format!("{e:#}")))?,
            config: f.config,
            requires: f.requires,
        }),
        None => None,
    };
    Ok((compiled, front))
}

/// A test's slow compile: the deploy follower of an app named here takes
/// this much longer to compile each version, on the thread that compiles,
/// as a component embedding a JavaScript engine does.
mod slow_compile {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::time::Duration;

    static SLOW: Mutex<BTreeMap<String, Duration>> = Mutex::new(BTreeMap::new());

    pub(super) fn wait(app: &str) {
        let by = SLOW
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(app)
            .copied();
        if let Some(by) = by {
            std::thread::sleep(by);
        }
    }

    pub(super) struct Slow(pub(super) String);

    impl Drop for Slow {
        fn drop(&mut self) {
            SLOW.lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.0);
        }
    }

    pub(super) fn set(app: String, by: Duration) -> Slow {
        SLOW.lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(app.clone(), by);
        Slow(app)
    }
}

/// Test hook: until the guard drops, the deploy follower of `app`
/// (`tenant/app`) takes `by` longer to compile each version it follows.
#[doc(hidden)]
pub fn slow_follower_compiles(app: &str, by: std::time::Duration) -> impl Drop + Send {
    slow_compile::set(app.to_owned(), by)
}

/// Apps whose deploy follower relies on the change marker whatever their
/// floor says: what a test of this build, whose own minor version is below
/// the marker's floor, needs to run nodes on the marker.
mod marker_hook {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Mutex;

    static ON: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    static FALLBACK: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

    pub(super) fn in_force(app: &str) -> bool {
        ON.lock().unwrap_or_else(|p| p.into_inner()).contains(app)
    }

    pub(super) fn fallback(app: &str) -> Option<u64> {
        FALLBACK
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(app)
            .copied()
    }

    pub(super) struct Fallback(pub(super) String);

    impl Drop for Fallback {
        fn drop(&mut self) {
            FALLBACK
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.0);
        }
    }

    pub(super) fn set_fallback(app: String, ms: u64) -> Fallback {
        FALLBACK
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(app.clone(), ms);
        Fallback(app)
    }

    pub(super) struct On(pub(super) String);

    impl Drop for On {
        fn drop(&mut self) {
            ON.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.0);
        }
    }

    pub(super) fn set(app: String) -> On {
        ON.lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(app.clone());
        On(app)
    }
}

/// Test hook: until the guard drops, the deploy follower of `app`
/// (`tenant/app`) relies on the app's change marker as on a floor of 0.17
/// (it reads the app's keys when the marker changed, and every minute).
/// Taken at the follower's first period.
#[doc(hidden)]
pub fn change_marker_in_force(app: &str) -> impl Drop + Send + use<> {
    marker_hook::set(app.to_owned())
}

/// Test hook: until the guard drops, the deploy follower of `app`
/// (`tenant/app`) on the change marker reads the app's keys at least every
/// `every` instead of every minute. Taken when the follower starts.
#[doc(hidden)]
pub fn change_marker_fallback(app: &str, every: Duration) -> impl Drop + Send + use<> {
    marker_hook::set_fallback(
        app.to_owned(),
        u64::try_from(every.as_millis()).unwrap_or(u64::MAX),
    )
}

#[cfg(test)]
mod app_reads_tests {
    use super::*;

    /// A read of the app's keys wakes the secrets follower, a read made
    /// while it was busy included.
    #[tokio::test(start_paused = true)]
    async fn a_read_of_the_keys_wakes_the_secrets_follower() {
        let reads = AppReads::default();
        reads.read_now();
        tokio::time::timeout(Duration::from_secs(1), reads.read_made())
            .await
            .expect("woken by the read made before it waited");
        assert!(
            tokio::time::timeout(Duration::from_secs(1), reads.read_made())
                .await
                .is_err(),
            "one wake per read"
        );
    }

    /// The secrets follower relies on the deploy follower only while it
    /// keeps reading the marker.
    #[tokio::test(start_paused = true)]
    async fn the_marker_read_is_fresh_for_two_periods_only() {
        let reads = AppReads::default();
        let period = Duration::from_secs(3);
        assert!(!reads.marker_read_within(period * 2), "never read");
        reads.marker_read();
        assert!(reads.marker_read_within(period * 2));
        tokio::time::advance(period * 2).await;
        assert!(reads.marker_read_within(period * 2));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!reads.marker_read_within(period * 2), "held up");
    }
}
