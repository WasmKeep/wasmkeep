//! The replication protocol of ADR 0007 under madsim: three nodes take turns
//! owning one actor through node leases and its ownership record, as the
//! server runs them since ADR 0020 (`wasmkeep_sim::node`, whose holds act by
//! the server's own rule, `wasmkeep_cluster::holds`), restore with the real
//! planner (`wasmkeep_cluster::replication`), and upload one segment per
//! transaction with the server's own code (`wasmkeep_cluster::tenure`), under the same faults as the lease simulation (requests held
//! and delivered late, crashes and restarts as a new process, skewed clocks).
//! The bucket also applies some requests late (a slow PUT that still
//! succeeds), so uploads can complete after the uploader's hold ended.
//!
//! Snapshots record the positions they hold, and are taken as the server
//! takes them (every `SNAPSHOT_EVERY` segments, counted from the restore, so
//! possibly right after a restore at the previous owner's head; one whose
//! upload failed, a single attempt, is tried again once one more segment
//! is there and a minimum time has passed, then after eight times as many
//! segments, up to the interval, so a snapshot can land late before the
//! one that retried it). An owner here forgets that wait at every
//! restore, where a server node keeps it for an actor it restores again
//! itself: the simulation tries snapshots the server would hold back.
//! One more difference: with an interval of 5 here, the wait after a
//! failure is 1 segment, then 5, for any growth factor of 5 or more, so
//! the simulation cannot tell the server's 8 from another such factor.
//! With collection on, owners delete history by ADR 0012's rule
//! (`collectable`) after their own acknowledged snapshots, through a client
//! whose deletes can time out and land late.
//!
//! With lease cuts on (ADR 0020, section 1, amended 2026-11-14), now and
//! then one node's lease writes are refused for a while, its other writes
//! landing, so its lease runs out before its lease task sees it; an event
//! that finds the hold no longer valid by the lease gives it up then, and
//! that release lands at once (answered a little later, within the
//! client's timeout, as the bucket answers one request in 25 only after
//! its client gave up). Releases are bounded as the server bounds them,
//! and an upload is given up as its lease ends, so a late reply or a slow apply leaves a
//! segment that lands after its uploader gave it up, possibly after the
//! next owner restored.
//!
//! At the end the bucket is restored once more and checked: the plan exists,
//! every write acknowledged under the ADR's rule is in the restored
//! history (the snapshot the plan starts from, or the segments after it),
//! and the restored head is of the newest acknowledged write's generation
//! or a later one (no late segment of an older owner taken over a newer
//! owner's history).
//!
//! With deletes on (ADR 0028), owners also delete the actor as the server
//! does: a reset segment (the whole empty database, built on the head),
//! then a snapshot at it and the erase of everything before it by ADR
//! 0012's rule. Some deletes come right after an acquisition (a node that
//! takes the actor only to delete it, as an operator delete of an actor
//! nobody holds does, or a takeover), some from the owner in the middle of
//! its writes; owners park their hold instead of releasing it half the
//! time (ADR 0024) and wake it, a new generation, while others try to
//! acquire. Then an acknowledged write may be missing only if a delete on
//! the final chain removed it, and nothing an acknowledged delete removed
//! may be restored.
//!
//! With idle compaction on (ADR 0042), an owner that hibernates first
//! uploads an idle snapshot at its head if its hold wrote the head, then
//! releases; some wakes only read (restore, then hibernate at once). For
//! a while after a hibernation nobody wakes the actor, and the node that
//! hibernated it runs the idle pass after a delay of its own, so a pass
//! finds the record either unchanged or taken by a wake. The pass runs in
//! the actor's mailbox (the workload on its node waits for it), acquires
//! the record with `acquire_unchanged` on the version the release wrote,
//! lists, applies the shared rule (`idle_collectable` with the released
//! generation), and deletes through the client whose deletes land late.
//! Each pass is checked on its own listing: the plan's head and head
//! object are unchanged, the restore holds the same positions (also
//! against the listing without the idle snapshot, the history the
//! segments alone give), and the plan after it is a snapshot with every
//! segment after it. Then the final checks above.
//!
//! Some passes stop before deleting all they could, as the server's stops
//! at its deadline (`IDLE_PASS_CAPPED_PERCENT`, a few deletes each): such
//! a pass, once its release landed, queues a continuation on the record
//! that release wrote, for the writer's generation, a little later. The
//! continuation runs as a pass does (the version check, the rule for the
//! writer's generation), and a wake in between makes it find the record
//! changed.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code
#[path = "support/runtime.rs"]
mod runtime;

#[path = "support/bucket.rs"]
mod bucket;
#[path = "support/uploads.rs"]
mod uploads;

include!("support/replication.rs");

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

#[test]
fn acknowledged_writes_survive_every_handover() {
    let (mut acked, mut generations, mut late, mut fences) = (0, 0, 0, 0);
    let only: Option<u64> = std::env::var("WASMKEEP_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok());
    let seeds_run = if only.is_some() { 1 } else { seeds() };
    for seed in only.map_or(0..seeds(), |s| s..s + 1) {
        let outcome = simulate(seed, SAFE, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        late += outcome.late;
        fences += outcome.fences;
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
    }
    // Guard against a vacuous pass: the runs must contain the cases the
    // rule is about (ownership changing hands, uploads landing late).
    assert!(
        acked > seeds_run * 10,
        "too few writes to mean anything ({acked})"
    );
    assert!(
        generations > seeds_run * 3,
        "ownership rarely changed ({generations})"
    );
    assert!(
        only.is_some() || late > seeds_run / 4,
        "uploads rarely landed after their hold ended ({late})"
    );
    // Takeovers by fence happened, not only releases and restarts.
    assert!(
        only.is_some() || fences > seeds_run,
        "nodes rarely fenced a cut-off peer ({fences})"
    );
    eprintln!(
        "replication: {seeds_run} seeds x 30 s: {acked} acknowledged writes, all restored; \
         {generations} generations; {late} uploads landed after their hold ended; \
         {fences} fences"
    );
}

/// Each safety rule is necessary: drop it and some seed loses data.
fn caught(rules: Rules) -> u64 {
    let seed = (0..seeds())
        .find(|&s| check(&simulate(s, rules, Duration::from_secs(30))).is_err())
        .unwrap_or_else(|| panic!("{rules:?}: no violation within the seed budget"));
    let a = check(&simulate(seed, rules, Duration::from_secs(30)));
    let b = check(&simulate(seed, rules, Duration::from_secs(30)));
    assert_eq!(a, b, "seed {seed} did not reproduce");
    seed
}

#[test]
fn acknowledging_late_uploads_is_caught() {
    let seed = caught(Rules {
        ack_within_grant: false,
        ..SAFE
    });
    eprintln!("replication: acking late uploads caught at seed {seed}");
}

#[test]
fn acknowledged_writes_survive_releases() {
    // Owners also release the lease (hibernation, shutdown, failed
    // uploads), so the next owner may take over long before the lease would
    // have run out.
    let mut acked = 0;
    for seed in 0..seeds() {
        let outcome = simulate(seed, SAFE_RELEASING, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
    }
    assert!(
        acked > seeds() * 10,
        "too few writes to mean anything ({acked})"
    );
    eprintln!(
        "replication with releases: {} seeds x 30 s: {acked} acknowledged writes, all restored",
        seeds()
    );
}

/// ADR 0020, section 1 (amended 2026-11-14): lease writes cut, other
/// writes landing. A hold an event gives up after a lapse the lease task
/// has not seen is released at once, and the next owner restores without
/// a fence, while the old owner's uploads, slow or answered late, may
/// still land: no acknowledged write is lost, and no late segment of an
/// older owner is restored over a newer owner's history.
#[test]
fn acknowledged_writes_survive_lease_write_cuts() {
    let (mut acked, mut early, mut late, mut generations) = (0, 0, 0, 0);
    let mut uploads = [0; 3];
    for seed in 0..seeds() {
        let outcome = simulate(seed, SAFE_CUT, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        early += outcome.early;
        late += outcome.late;
        for (all, n) in uploads.iter_mut().zip(outcome.uploads) {
            *all += n;
        }
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
    }
    eprintln!(
        "replication with lease cuts: {} seeds x 30 s: {acked} acknowledged writes, all \
         restored; {early} releases after a lapse landed; {late} uploads landed whose hold was \
         over; {generations} generations; uploads sent \
         again, read back and cut: {uploads:?}",
        seeds()
    );
    assert!(
        acked > seeds() * 10,
        "too few writes to mean anything ({acked})"
    );
    assert!(
        early >= (seeds() / 2).max(1),
        "releases after a lapse rarely landed ({early})"
    );
    assert!(
        late > seeds() / 2,
        "uploads rarely landed after their hold ended ({late})"
    );
    assert!(uploads.iter().all(|n| *n > seeds() / 10), "{uploads:?}");
}

/// The server's own upload, broken: caught, and for `why`.
fn broken_upload_is_caught(upload: UploadFault, why: &str) {
    let rules = Rules { upload, ..SAFE_CUT };
    // The rarest is caught once in some 100 seeds.
    let caught = (0..seeds().max(1_000)).find_map(|seed| {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        let wrong = outcome.problems.into_iter().find(|p| p.contains(why))?;
        Some((seed, wrong))
    });
    eprintln!("{upload:?}: caught at {caught:?}");
    assert!(caught.is_some(), "{upload:?} was not caught");
}

#[test]
fn an_upload_acknowledged_without_a_look_at_its_hold_is_caught() {
    broken_upload_is_caught(UploadFault::Unchecked, "may not act");
}

#[test]
fn an_upload_sent_again_after_its_lease_is_caught() {
    broken_upload_is_caught(UploadFault::ResendsLate, "after its sender's lease ended");
}

#[test]
fn an_upload_whose_time_begins_after_the_look_is_caught() {
    broken_upload_is_caught(UploadFault::BeginsLate, "after its time was over");
}

/// With lease cuts, a hold that keeps acting on its cell alone until its
/// release is answered acknowledges writes the next owner, which took the
/// record once the release landed, never restored: caught on a fortieth
/// of the seeds at least. About a tenth with renewals a third of the ttl
/// after each send (202 of 2,000, 30 of 200); since renewals follow the
/// last acknowledged write and a failed one is tried again soon (ADR 0020,
/// amendment of 2026-11-27), fewer cuts end in a lapse: 109 of 2,000, 7 of
/// 200.
#[test]
fn acting_until_a_release_after_a_lapse_is_answered_is_caught() {
    let rules = Rules {
        act_until_answered: true,
        ..SAFE_CUT
    };
    let (mut caught, mut first) = (0u64, None);
    for seed in 0..seeds() {
        if check(&simulate(seed, rules, Duration::from_secs(30))).is_err() {
            caught += 1;
            first.get_or_insert(seed);
        }
    }
    eprintln!(
        "replication: acting until a release after a lapse is answered caught on {} of {} \
         seeds, first {:?}",
        caught,
        seeds(),
        first
    );
    let floor = (seeds() / 40).max(1);
    assert!(caught >= floor, "caught on {caught} seeds, want {floor}");
}

#[test]
fn acknowledging_after_releasing_is_caught() {
    let seed = caught(Rules {
        releases: Releases::AckAfterRelease,
        ..SAFE
    });
    eprintln!("replication: acking after a release caught at seed {seed}");
}

#[test]
fn acknowledging_after_a_lapse_ended_the_hold_is_caught() {
    // ADR 0020: a lapse of the node lease ends every hold, into the pending
    // releases; once one lands another node may take the actor. A node that
    // goes on acknowledging because its lease is valid again, ignoring that
    // its hold ended, acknowledges writes the next owner never sees.
    let seed = caught(Rules {
        ack_on_lease_only: true,
        releases: Releases::AfterUploads,
        ..SAFE
    });
    eprintln!("replication: acking after a lapse ended the hold caught at seed {seed}");
}

#[test]
fn acknowledged_writes_survive_garbage_collection() {
    // ADR 0012: owners collect history after their snapshots, with
    // releases, late uploads and late deletes.
    let (mut acked, mut collected) = (0, 0);
    for seed in 0..seeds() {
        let outcome = simulate(seed, SAFE_COLLECTING, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        collected += outcome.collected;
    }
    assert!(
        acked > seeds() * 10,
        "too few writes to mean anything ({acked})"
    );
    assert!(
        collected > seeds() * 10,
        "collection rarely deleted anything ({collected})"
    );
    eprintln!(
        "replication with collection: {} seeds x 30 s: {acked} acknowledged writes, all \
         restored; {collected} objects collected",
        seeds()
    );
}

#[test]
fn collecting_the_segment_under_the_snapshot_is_caught() {
    let seed = caught(Rules {
        collect: Collect::DropSegmentAtSnapshot,
        ..SAFE_COLLECTING
    });
    eprintln!("replication: collecting the segment at the snapshot caught at seed {seed}");
}

/// Deletes (ADR 0028) among takeovers, restores, releases and parked holds
/// woken by their node: acknowledged writes survive unless a delete on the
/// final chain removed them, and nothing an acknowledged delete removed
/// comes back.
fn deletes_hold(rules: Rules, what: &str) {
    let (mut acked, mut deletes, mut wakes, mut generations, mut read_acks) = (0, 0, 0, 0, 0);
    let mut lapsed = 0;
    // The race that `a_delete_acked_after_its_hold_ended_can_bring_data_back` shows comes
    // once in some 60 seeds.
    let seeds = seeds().max(1_000);
    for seed in 0..seeds {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        deletes += u64::try_from(outcome.resets.iter().filter(|r| r.acked).count()).unwrap();
        wakes += outcome.wakes;
        lapsed += outcome.lapsed_deletes;
        read_acks += outcome.read_acks;
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
    }
    assert!(acked > seeds * 10, "too few writes ({acked})");
    assert!(deletes > seeds, "too few acknowledged deletes ({deletes})");
    assert!(wakes > seeds / 4, "parked holds rarely woken ({wakes})");
    assert!(
        read_acks > seeds / 4,
        "deletes rarely acknowledged on a restore ({read_acks})"
    );
    assert!(
        generations > seeds * 3,
        "ownership rarely changed ({generations})"
    );
    assert!(
        lapsed >= seeds / 250,
        "{lapsed} deletes whose hold was over by the end of their upload"
    );
    eprintln!(
        "replication {what}: {} seeds x 30 s: {acked} acknowledged writes and {deletes} \
         acknowledged deletes ({read_acks} found carried out by a restore), none lost, \
         nothing deleted back; {wakes} wakes; {lapsed} deletes landed whose hold was over",
        seeds
    );
}

#[test]
fn deletes_never_bring_data_back() {
    deletes_hold(SAFE_DELETING, "with deletes");
}

#[test]
fn deletes_with_collection_never_bring_data_back() {
    deletes_hold(SAFE_DELETING_COLLECTING, "with deletes and collection");
}

#[test]
fn a_delete_acked_after_its_hold_ended_can_bring_data_back() {
    // A delete acknowledged because the node lease is valid, though a lapse
    // ended the hold: another node may have taken the actor without it.
    let rules = Rules {
        ack_on_lease_only: true,
        ..SAFE_DELETING
    };
    // Once in some thousands of seeds: one that showed it first.
    let seed = std::iter::once(3_689)
        .chain(0..seeds())
        .find(|&s| {
            check(&simulate(s, rules, Duration::from_secs(30)))
                .is_err_and(|e| e.contains("deleted data came back"))
        })
        .unwrap_or_else(|| panic!("no resurrection within the seed budget"));
    let again = check(&simulate(seed, rules, Duration::from_secs(30)));
    assert!(again.is_err(), "seed {seed} did not reproduce");
    eprintln!("replication: a delete acked after its hold ended came back at seed {seed}");
}

#[test]
fn erasing_before_the_delete_is_acked_loses_writes() {
    let seed = caught(Rules {
        deletes: Deletes::EraseBeforeAck,
        ..SAFE_DELETING
    });
    eprintln!("replication: erasing before the delete is acked caught at seed {seed}");
}

/// A read-only observer has no ownership machinery. Its delayed reads either
/// replan on collection or contain all writes acknowledged before its listing.
#[test]
fn lease_free_exports_during_writes_kills_and_collection_keep_acknowledged_positions() {
    let (mut exports, mut retries) = (0, 0);
    for seed in 0..seeds() {
        let outcome = simulate_with_exports(seed, SAFE_COLLECTING, Duration::from_secs(30), true);
        if let Err(error) = check(&outcome) {
            panic!("seed {seed}: {error}");
        }
        exports += outcome.exports;
        retries += outcome.export_retries;
    }
    assert!(
        exports > seeds() as usize * 10,
        "too few exports: {exports}"
    );
    assert!(retries > 0, "collection never invalidated an export");
    eprintln!(
        "lease-free exports: {exports} verified, {retries} collection retries across {} seeds",
        seeds()
    );
}

#[test]
fn actor_restore_is_a_new_write_and_never_resurrects_replaced_events() {
    deletes_hold(
        Rules {
            restores: true,
            ..SAFE_DELETING_COLLECTING
        },
        "with historical replacements",
    );
}

fn restore_coverage() -> [u64; 5] {
    let mut counts = [0; 5];
    for seed in 0..seeds() {
        let out = simulate(
            seed,
            Rules {
                restores: true,
                ..SAFE_DELETING_COLLECTING
            },
            Duration::from_secs(30),
        );
        check(&out).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for (total, n) in counts.iter_mut().zip(out.restore_coverage) {
            *total += n;
        }
    }
    counts
}

#[test]
fn actor_restore_after_restore_snapshot_and_collection_are_exercised() {
    let c = restore_coverage();
    assert!(
        c[0] > seeds() / 2 && c[1] > seeds() / 2,
        "no AfterRestore snapshot/collection: {c:?}"
    );
}

#[test]
fn actor_restore_marker_replay_and_supersession_are_exercised() {
    let c = restore_coverage();
    assert!(
        c[2] > seeds() / 4 && c[3] > seeds() / 4,
        "no marker replay/supersession: {c:?}"
    );
}

#[test]
fn actor_restore_racing_a_move_is_exercised() {
    let c = restore_coverage();
    assert!(c[4] > seeds() / 4, "no restore/move races: {c:?}");
}

/// Idle compaction among takeovers, late uploads and late deletes: every
/// seed passes every check, per pass and final. Returns the counts.
fn idle_holds(rules: Rules, what: &str) -> IdleCounts {
    let (mut acked, mut generations, mut t) = (0, 0, IdleCounts::default());
    // The rarest of what is counted shows once in some 50 seeds, but for a snapshot above the
    // head: once in some 500, so one that showed it first.
    let seeds = seeds().max(400);
    for seed in (0..seeds).chain(rules.stands_still.then_some(479)) {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
        let c = outcome.idle;
        t.swept_other += c.swept_other;
        t.swept_other_deleted += c.swept_other_deleted;
        t.generation_rejected += c.generation_rejected;
        t.snapshots += c.snapshots;
        t.passes += c.passes;
        t.skipped += c.skipped;
        t.deleted += c.deleted;
        t.changed += c.changed;
        t.nothing += c.nothing;
        t.took_changed += c.took_changed;
        t.late_deletes += c.late_deletes;
        t.compared_without_snapshot += c.compared_without_snapshot;
        t.stopped += c.stopped;
        t.continuations += c.continuations;
        t.continuations_deleted += c.continuations_deleted;
        t.continuations_changed += c.continuations_changed;
        t.pending_releases += c.pending_releases;
        t.continued_after_pending += c.continued_after_pending;
        t.at_rest += c.at_rest;
        t.above_the_head += c.above_the_head;
    }
    eprintln!(
        "replication {what}: {} seeds x 30 s: {acked} acknowledged writes, all restored; \
         {generations} generations; {} idle snapshots; {} passes ({} more skipped): {} deleted, {} dropped for a \
         changed record, {} found nothing, {} took a changed record and deleted; {} deletes \
         landed after their hold ended; {} restores compared without the snapshot; {} passes \
         stopped early: {} continuations, {} deleted, {} dropped for a changed record; {} \
         releases of a stopped pass left to the background, {} continued after their retry",
        seeds,
        t.snapshots,
        t.passes,
        t.skipped,
        t.deleted,
        t.changed,
        t.nothing,
        t.took_changed,
        t.late_deletes,
        t.compared_without_snapshot,
        t.stopped,
        t.continuations,
        t.continuations_deleted,
        t.continuations_changed,
        t.pending_releases,
        t.continued_after_pending
    );
    // Holders at rest are cut off for longer, and most of them only read.
    let least = if rules.idle.at_rest() { 6 } else { 10 };
    assert!(acked > seeds * least, "too few writes ({acked})");
    assert!(
        generations > seeds * 3,
        "ownership rarely changed ({generations})"
    );
    t
}

/// ADR 0042: owners that hibernate take an idle snapshot, and the passes
/// compact under a fresh hold. Non-vacuous: idle snapshots were taken,
/// passes deleted, passes were dropped for a changed record, and deletes
/// landed after their pass's hold ended.
#[test]
fn idle_compaction_keeps_every_acknowledged_write() {
    let c = idle_holds(SAFE_IDLE, "with idle compaction");
    assert!(c.snapshots > 0, "no idle snapshot: {c:?}");
    assert!(c.deleted > 0, "no pass deleted anything: {c:?}");
    assert!(c.changed > 0, "no pass found the record changed: {c:?}");
    assert!(c.late_deletes > 0, "no delete landed after its hold: {c:?}");
    assert!(
        c.compared_without_snapshot > 0,
        "the restore was never compared without the snapshot: {c:?}"
    );
    // Passes stopped early and continued: some continuations deleted,
    // some found the record changed by a wake in between.
    assert!(
        c.continuations_deleted > 0,
        "no continuation deleted: {c:?}"
    );
    assert!(
        c.continuations_changed > 0,
        "no continuation found the record changed: {c:?}"
    );
    // Releases whose answer was lost, retried in the background, and the
    // chain continued from the record read back.
    assert!(
        c.continued_after_pending > 0,
        "no chain continued after a release left to the background: {c:?}"
    );
}

/// The same beside ADR 0012's collection after periodic snapshots.
#[test]
fn idle_compaction_beside_collection_keeps_every_acknowledged_write() {
    let c = idle_holds(
        Rules {
            collect: Collect::Safe,
            ..SAFE_IDLE
        },
        "with idle compaction and collection",
    );
    assert!(c.deleted > 0, "no pass deleted anything: {c:?}");
}

/// ADR 0051, section 7: a holder that wrote nothing deletes below the snapshot that the
/// hold right before it left, also when that one ended in a crash, and then goes to sleep
/// again or writes.
#[test]
fn a_holder_that_collects_below_the_snapshot_before_its_own_hold_loses_nothing() {
    for (collect, stands_still) in [
        (Collect::Off, false),
        (Collect::Safe, false),
        // With snapshots that no holder with a running clock sends.
        (Collect::Off, true),
    ] {
        let c = idle_holds(
            Rules {
                idle: Idle::AtRest,
                collect,
                stands_still,
                ..SAFE_IDLE
            },
            "with holders that collect at rest",
        );
        assert!(c.at_rest > 0, "no holder deleted anything: {c:?}");
        assert!(
            !stands_still || c.above_the_head > 0,
            "no holder met a snapshot above its head: {c:?}"
        );
    }
}

/// The same below a snapshot that landed after the restore, which a machine whose clock
/// stood still sends: what the holder writes next follows a segment that is gone. The
/// rule leaves it alone in the very run in which that is caught.
#[test]
fn a_holder_that_collects_below_a_snapshot_above_its_head_is_caught() {
    let with = |idle| Rules {
        idle,
        stands_still: true,
        ..SAFE_IDLE
    };
    // Rare: about one seed in 500.
    let budget = seeds().max(4_000);
    let seed = first_seed_within(budget, with(Idle::AtRestPastItsHead), |o| {
        idle_problem(o, "would not restore")
    })
    .unwrap_or_else(|| panic!("not caught within {budget} seeds"));
    let kept = simulate(seed, with(Idle::AtRest), Duration::from_secs(30));
    assert!(kept.idle.above_the_head > 0, "seed {seed}: {:?}", kept.idle);
    assert_eq!(check(&kept).err(), None, "seed {seed}");
    eprintln!("replication idle: a snapshot above the restored head caught at seed {seed}");
}

/// The first seed within the budget whose run `fails`, run twice to show
/// it reproduces.
fn first_seed(rules: Rules, fails: impl Fn(&Outcome) -> bool) -> Option<u64> {
    first_seed_within(seeds(), rules, fails)
}

/// [`first_seed`] within `budget` seeds.
fn first_seed_within(budget: u64, rules: Rules, fails: impl Fn(&Outcome) -> bool) -> Option<u64> {
    let seed = (0..budget).find(|&s| fails(&simulate(s, rules, Duration::from_secs(30))))?;
    assert!(
        fails(&simulate(seed, rules, Duration::from_secs(30))),
        "seed {seed} did not reproduce"
    );
    Some(seed)
}

fn idle_problem(outcome: &Outcome, oracle: &str) -> bool {
    outcome.idle_problems.iter().any(|p| p.contains(oracle))
}

fn final_failure(outcome: &Outcome, what: &str) -> bool {
    check_final(outcome).is_err_and(|e| e.contains(what))
}

/// Each oracle catches a mutation: dropping the segment at `P` moves the
/// head object; deleting `S` leaves a gap, and the final re-plan fails
/// with `Missing`; an idle snapshot missing its head's position changes
/// the restore, and an acknowledged write is lost.
#[test]
fn each_idle_oracle_catches_a_mutation() {
    type Fails<'a> = &'a dyn Fn(&Outcome) -> bool;
    let with = |idle| Rules { idle, ..SAFE_IDLE };
    let cases: [(&str, Idle, Fails); 5] = [
        ("head unchanged", Idle::DropSegmentAtP, &|o| {
            idle_problem(o, "head moved")
        }),
        ("no gap", Idle::DropSnapshot, &|o| {
            idle_problem(o, "gap after")
        }),
        ("final re-plan never Missing", Idle::DropSnapshot, &|o| {
            final_failure(o, "is missing")
        }),
        ("restore identical", Idle::StaleSnapshot, &|o| {
            idle_problem(o, "restore differs")
        }),
        (
            "every acknowledged write restored",
            Idle::StaleSnapshot,
            &|o| final_failure(o, "lost"),
        ),
    ];
    for (oracle, idle, fails) in cases {
        let seed = first_seed(with(idle), fails)
            .unwrap_or_else(|| panic!("{oracle}: {idle:?} not caught within the seed budget"));
        eprintln!("replication idle: oracle '{oracle}' caught {idle:?} at seed {seed}");
    }
}

/// Deleting the segment at `P` too: the head object moves at every pass
/// that deletes (the per-pass oracle), and a late segment of an earlier
/// generation can then become a head whose parent is gone.
#[test]
fn an_idle_pass_deleting_the_segment_at_p_is_caught() {
    let rules = Rules {
        idle: Idle::DropSegmentAtP,
        ..SAFE_IDLE
    };
    let seed = first_seed(rules, |o| check(o).is_err())
        .unwrap_or_else(|| panic!("no violation within the seed budget"));
    eprintln!("replication idle: deleting the segment at P caught at seed {seed}");
}

/// Deleting the segment at `P` too breaks a restore, not only the per-pass
/// oracle: a late segment of an earlier generation becomes a head whose
/// parent is gone.
#[test]
fn an_idle_pass_deleting_the_segment_at_p_breaks_a_restore() {
    let rules = Rules {
        idle: Idle::DropSegmentAtP,
        ..SAFE_IDLE
    };
    // Rarer (14 seeds in 2,000 when this was written): at least 1,000
    // seeds, however small the budget; it stops at the first.
    let seed = first_seed_within(seeds().max(1_000), rules, |o| {
        final_failure(o, "is missing")
    })
    .unwrap_or_else(|| panic!("no Missing within the seed budget"));
    eprintln!("replication idle: deleting the segment at P fails a restore at seed {seed}");
}

/// Compacting from any snapshot at the head, ignoring the released
/// generation, takes a snapshot of another generation on some passes
/// (one a read-only wake uploaded at a previous owner's head). Breaking
/// a restore then needs ADR 0012's condition-2 interleaving, two held
/// uploads around a restore, after the pass: not reached within 2,000
/// seeds when this was written, so it is scripted in
/// `wasmkeep_cluster::replication`'s unit tests
/// (`an_idle_pass_from_any_snapshot_at_the_head_would_break_a_restore`).
/// Here: the variant is reached, and whether a seed caught it is printed.
#[test]
fn an_idle_pass_from_any_snapshot_at_the_head_is_reached() {
    let rules = Rules {
        idle: Idle::AnySnapshotAtHead,
        ..SAFE_IDLE
    };
    let (mut foreign, mut caught) = (0, Vec::new());
    for seed in 0..seeds() {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        foreign += outcome.idle.foreign;
        if check(&outcome).is_err() {
            caught.push(seed);
        }
    }
    eprintln!(
        "replication idle: any snapshot at the head: {foreign} passes compacted from another \
         generation's snapshot in {} seeds; caught at seeds {caught:?}",
        seeds()
    );
    assert!(
        foreign > 0,
        "no pass compacted from another generation's snapshot"
    );
}

/// A plain acquisition can take a changed record, but the server's
/// generation guard still refuses collection before any delete.
#[test]
fn an_idle_pass_without_the_version_check_is_rejected_by_the_generation_guard() {
    let c = idle_holds(
        Rules {
            idle: Idle::ChangedRecord,
            ..SAFE_IDLE
        },
        "without the version check",
    );
    assert_eq!(c.took_changed, 0, "a changed generation must not delete");
    assert!(c.generation_rejected > 0);
}

#[test]
fn idle_sweeps_on_other_nodes_keep_every_acknowledged_write() {
    let c = idle_holds(
        Rules {
            idle: Idle::Swept,
            ..SAFE_IDLE
        },
        "with bucket-discovered passes",
    );
    assert!(c.swept_other > 0, "no pass queued on another node");
    assert!(
        c.swept_other_deleted > 0,
        "no pass queued on another node deleted"
    );
    eprintln!(
        "idle sweep: {} passes queued on another node, {} of those sent deletes",
        c.swept_other, c.swept_other_deleted
    );
}

/// A wrong discovery generation must be rejected by the server's guard,
/// before collection. No mutation-specific oracle is needed for safety.
#[test]
fn a_sweep_using_g_on_a_read_only_wakes_g_plus_one_record_is_rejected() {
    let mut changed = 0;
    for seed in 0..seeds() {
        let o = simulate(
            seed,
            Rules {
                idle: Idle::SweptWrongGeneration,
                ..SAFE_IDLE
            },
            Duration::from_secs(30),
        );
        assert!(check(&o).is_ok(), "seed {seed}: {:?}", check(&o));
        assert_eq!(
            o.idle.took_changed, 0,
            "a generation mismatch must not delete"
        );
        changed += o.idle.generation_rejected;
    }
    assert!(changed > 0);
    eprintln!(
        "idle sweep: {changed} generation mismatches rejected in {} seeds",
        seeds()
    );
}

/// Remove the server's generation guard as well as injecting a stale
/// discovery generation. Count delete requests on mismatched acquisitions,
/// then report the existing restore/acknowledgment and per-pass oracles.
/// A reached mutation is not proof that a data oracle detects it. At 200
/// seeds no existing data oracle caught this mutation; this test reports
/// that limitation rather than adding a detector for the mutation itself.
#[test]
fn an_unguarded_sweep_generation_mutation_reports_existing_oracles() {
    let (mut deleted, mut data_caught, mut pass_caught) = (0, Vec::new(), Vec::new());
    for seed in 0..seeds() {
        let o = simulate(
            seed,
            Rules {
                idle: Idle::SweptWrongGenerationUnguarded,
                ..SAFE_IDLE
            },
            Duration::from_secs(30),
        );
        deleted += o.idle.took_changed;
        if !o.problems.is_empty() || check_final(&o).is_err() {
            data_caught.push(seed);
        }
        if !o.idle_problems.is_empty() {
            pass_caught.push(seed);
        }
    }
    assert!(deleted > 0, "no mismatched-generation pass deleted");
    eprintln!(
        "idle sweep without generation guard: {} seeds, {deleted} mismatched passes sent deletes; existing data oracles caught seeds {data_caught:?}; existing per-pass oracles caught seeds {pass_caught:?}",
        seeds()
    );
}
