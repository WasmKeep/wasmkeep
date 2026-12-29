//! When an app's files that were there before are encrypted, and by which node (ADR 0063,
//! section 8). What is done to one is [`crate::blobs::sealed::again`]'s.
//!
//! The app's collecting node does it ([`Cluster::reseals`]), as for old history, once every node
//! has encrypted what it writes for [`files_quiet`](crate::SealingConfig::files_quiet): from
//! then on no two writes of a file have one `ETag`. It remembers nothing across a start: a round
//! lists all files, and passes over those that are done.

use super::*;
use crate::state_keys::Turn;

/// The next round, once one left nothing.
const NEXT_DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Runs this node's part until the service is dropped or stops.
pub(super) async fn old_files_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: std::sync::Weak<Cluster>,
) {
    let Some(config) = cluster
        .upgrade()
        .map(|cluster| cluster.sealing().config().clone())
    else {
        return;
    };
    if !config.reseals {
        return;
    }
    let every = config.reseal_every;
    let mut backoff = every;
    let mut looks = None;
    // For which step the last round was, and when the next one comes.
    let mut done: Option<(Turn, tokio::time::Instant)> = None;
    loop {
        tokio::time::sleep((every / 20).max(Duration::from_millis(50))).await;
        let (Some(inner), Some(cluster)) = (service.upgrade(), cluster.upgrade()) else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        let Some(line) = cluster.sealing().current() else {
            continue;
        };
        let skew = cluster.lease_config.max_skew_ms();
        let behind = inner
            .deploy_behind
            .load(std::sync::atomic::Ordering::Acquire);
        let quiet = u64::try_from(config.files_quiet.as_millis()).unwrap_or(u64::MAX);
        if !line.seals_old_files(now_ms(), quiet, skew)
            || behind
            || cluster.app_refusal().is_some()
            || !cluster.reseals(line.number)
        {
            continue;
        }
        // A `--finish` found one.
        let asked = inner.app_reads.asked_to_look_again();
        let again = looks.replace(asked).is_some_and(|before| before != asked);
        if done.is_some_and(|(turn, next)| {
            turn == line.turn && !again && tokio::time::Instant::now() < next
        }) {
            continue;
        }
        let app = cluster.serves().to_owned();
        let blobs = Arc::clone(&inner.blobs);
        // It takes hours: neither is held by it.
        let (service, cluster) = (service.clone(), Arc::downgrade(&cluster));
        drop(inner);
        let go_on = || {
            let running = service.upgrade();
            let running = running.is_some_and(|inner| !inner.mailboxes.is_closed());
            let does = cluster.upgrade().is_some_and(|cluster| {
                cluster.reseals(line.number)
                    && cluster
                        .sealing()
                        .current()
                        .is_some_and(|now| now.files == line.files)
            });
            running && does
        };
        let round = blobs.seal_old_files(go_on).await;
        let app = crate::logging::named(&app);
        let wait = match round {
            Err(e) => {
                tracing::warn!(app = %app, error = %crate::logging::text(&e), "encrypting the files that were there before: listing them failed; tried again");
                every
            }
            Ok(round) if round.cut => every,
            Ok(round) => {
                for (file, why) in &round.named {
                    tracing::warn!(app = %app, file = %crate::logging::text(file), why = %crate::logging::text(why), of = round.left, "a file that was there before could not be encrypted; it is tried again later");
                }
                if round.left == 0 {
                    backoff = every;
                    tracing::info!(app = %app, files = round.files, encrypted_now = round.sealed, "none of the app's files is in the clear any more: `wasmkeep state seal --files --finish` can end it");
                    NEXT_DAY
                } else {
                    backoff = if round.sealed > 0 {
                        every
                    } else {
                        (backoff * 2).min(NEXT_DAY)
                    };
                    backoff
                }
            }
        };
        done = Some((line.turn, tokio::time::Instant::now() + wait));
    }
}
