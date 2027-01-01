//! The metrics page: every family, in the order the page lists them.

use super::*;

/// [`render_for`], from `m`, for the nodes `identities` name (at least the
/// implicit app's), whose apps run: a process of one app ends with it.
pub(super) fn render_with(m: &Metrics, gauges: Gauges, identities: &[Identity]) -> String {
    let implicit = [Identity::default()];
    let identities = if identities.is_empty() {
        &implicit[..]
    } else {
        identities
    };
    let apps: Vec<AppRun> = identities
        .iter()
        .map(|i| AppRun {
            name: format!("{}/{}", i.tenant, i.app),
            up: true,
            failed_starts: 0,
        })
        .collect();
    render_page(m, &[gauges], identities, &apps)
}

/// [`render_with`], for the apps `runs`, running or not.
pub(super) fn render_page(
    m: &Metrics,
    per_app: &[Gauges],
    identities: &[Identity],
    runs: &[AppRun],
) -> String {
    let implicit = [Identity::default()];
    let identities = if identities.is_empty() {
        &implicit[..]
    } else {
        identities
    };
    let gauges = Gauges::of_process(per_app);
    let apps: Vec<String> = identities.iter().map(Identity::app_labels).collect();
    let mut out = String::new();
    ALLOCATOR.render(&mut out);
    render_usage(&mut out, m, runs);
    let head = |out: &mut String, name: &str, kind: &str, help: &str| {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} {kind}");
    };
    let counter = |out: &mut String, name: &str, help: &str, v: u64| {
        head(out, name, "counter", help);
        let _ = writeln!(out, "{name} {v}");
    };
    let gauge = |out: &mut String, name: &str, help: &str, v: usize| {
        head(out, name, "gauge", help);
        let _ = writeln!(out, "{name} {v}");
    };
    let family = |out: &mut String, name: &str, help: &str, f: &Family<AtomicU64>| {
        head(out, name, "counter", help);
        f.each(|labels, v| {
            let _ = writeln!(out, "{name}{{{labels}}} {}", v.load(Ordering::Relaxed));
        });
    };

    let scans = apps
        .iter()
        .zip(per_app)
        .filter_map(|(labels, g)| Some((labels, g.local_scan?)));
    for (name, kind, help, value) in [
        (
            "wasmkeep_local_copies_not_in_use",
            "gauge",
            "Local copies not in use at the last complete walk.",
            (|s: LocalScan| Some(s.last?.count)) as fn(LocalScan) -> Option<u64>,
        ),
        (
            "wasmkeep_local_copies_not_in_use_bytes",
            "gauge",
            "Bytes of local copies not in use at the last complete walk.",
            |s| Some(s.last?.bytes),
        ),
        (
            "wasmkeep_local_copies_not_in_use_oldest_seconds",
            "gauge",
            "Age of the oldest such database at the end of that walk, or zero for none.",
            |s| Some(s.last?.oldest_seconds),
        ),
        (
            "wasmkeep_local_copy_scan_timestamp_seconds",
            "gauge",
            "Unix time when the last complete walk ended.",
            |s| Some(s.last?.finished),
        ),
        (
            "wasmkeep_local_copy_scan_entries_total",
            "counter",
            "Directory entries examined for local copies, including repeat visits.",
            |s| Some(s.entries),
        ),
        (
            "wasmkeep_local_copy_scan_stats_total",
            "counter",
            "File metadata probes for local copies, including absent files.",
            |s| Some(s.stats),
        ),
        (
            "wasmkeep_local_copy_scan_errors_total",
            "counter",
            "Walks abandoned on a local read error.",
            |s| Some(s.errors),
        ),
    ] {
        head(&mut out, name, kind, help);
        for (labels, scan) in scans.clone() {
            if let Some(n) = value(scan) {
                let _ = writeln!(out, "{name}{{{labels}}} {n}");
            }
        }
    }

    let (held, orphaned) = crate::cluster::witness::gauges();
    gauge(
        &mut out,
        "wasmkeep_witness_bytes",
        "Bytes held for other nodes, including orphaned apps.",
        held,
    );
    gauge(
        &mut out,
        "wasmkeep_witness_orphan_bytes",
        "Held bytes for apps no longer served here; never swept.",
        orphaned,
    );
    counter(
        &mut out,
        "wasmkeep_witness_no_room_total",
        "Appends refused for capacity or drain.",
        m.witness_no_room.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_witness_errors_total",
        "Witness store operations that failed.",
        m.witness_errors.load(Ordering::Relaxed),
    );

    let (backlog_bytes, backlog_age_ms) = crate::replica::backlog_gauges();
    gauge(
        &mut out,
        "wasmkeep_witness_backlog_bytes",
        "The largest backlog of one actor of this node: acknowledged on a witness, not in the bucket yet.",
        backlog_bytes,
    );
    head(
        &mut out,
        "wasmkeep_witness_backlog_age_seconds",
        "gauge",
        "The age of the oldest segment of the largest-aged backlog of one actor of this node.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_witness_backlog_age_seconds {:.3}",
        backlog_age_ms as f64 / 1000.0
    );
    counter(
        &mut out,
        "wasmkeep_witness_backlog_waits_total",
        "Writes the witness held that waited for the bucket at the backlog's bounds.",
        m.witness_backlog_waits.load(Ordering::Relaxed),
    );
    head(
        &mut out,
        "wasmkeep_witness_takeover_waits_total",
        "counter",
        "Takeovers that waited for the store of a tail their record carries, by reason.",
    );
    m.witness_takeover_waits.each(|labels, v| {
        let _ = writeln!(
            out,
            "wasmkeep_witness_takeover_waits_total{{{labels}}} {}",
            v.load(Ordering::Relaxed)
        );
    });
    head(
        &mut out,
        "wasmkeep_witness_rewrites_total",
        "counter",
        "Second writes of an ownership record by its holder, at its generation, by why, by what the record then names (to) and by outcome.",
    );
    m.witness_rewrites.each(|labels, v| {
        let _ = writeln!(
            out,
            "wasmkeep_witness_rewrites_total{{{labels}}} {}",
            v.load(Ordering::Relaxed)
        );
    });
    head(
        &mut out,
        "wasmkeep_witness_resumes_total",
        "counter",
        "Levels that came back on the witness their record names, with no record write.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_witness_resumes_total {}",
        m.witness_resumes.load(Ordering::Relaxed)
    );
    counter(
        &mut out,
        "wasmkeep_witness_acquired_not_set_below_total",
        "Acquisitions whose ownership record was not set below its generation, which none should write; the tenure then cannot write \"no witness\" after naming a store.",
        m.witness_acquired_not_set_below.load(Ordering::Relaxed),
    );
    head(
        &mut out,
        "wasmkeep_witness_tails_total",
        "counter",
        "Tails resolved before a restore, by outcome (covered by a later generation, uploaded from the witness, or uploaded from what this node, their owner, had kept).",
    );
    m.witness_tails.each(|labels, v| {
        let _ = writeln!(
            out,
            "wasmkeep_witness_tails_total{{{labels}}} {}",
            v.load(Ordering::Relaxed)
        );
    });
    counter(
        &mut out,
        "wasmkeep_witness_tail_segments_total",
        "Segments a takeover uploaded from a witness's store, or from what this node had kept.",
        m.witness_tail_segments.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_owner_tails_total",
        "Actors given up here with acknowledged writes that only their witness was known to have, by whether this node kept a copy in memory (kept, no_room), and copies dropped after an hour (expired).",
        &m.owner_tails,
    );
    head(
        &mut out,
        "wasmkeep_owner_tails_bytes",
        "gauge",
        "Bytes of such copies in memory.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_owner_tails_bytes {}",
        crate::cluster::owner_tails::kept_bytes()
    );
    head(
        &mut out,
        "wasmkeep_witness_sweeps_total",
        "counter",
        "Tenures no owner called about for an hour that the witness store's sweep judged, by outcome (dropped once the bucket returned their last segment; kept otherwise).",
    );
    m.witness_sweeps.each(|labels, v| {
        let _ = writeln!(
            out,
            "wasmkeep_witness_sweeps_total{{{labels}}} {}",
            v.load(Ordering::Relaxed)
        );
    });
    head(
        &mut out,
        "wasmkeep_witness_owed_total",
        "counter",
        "Tries to bring writes into the bucket that only this node's witness store held, their owner gone and nobody calling the actor, by outcome (home: the actor was taken over).",
    );
    m.witness_owed.each(|labels, v| {
        let _ = writeln!(
            out,
            "wasmkeep_witness_owed_total{{{labels}}} {}",
            v.load(Ordering::Relaxed)
        );
    });
    head(
        &mut out,
        "wasmkeep_witness_owed_oldest_seconds",
        "gauge",
        "How long the oldest writes that only this node's witness store holds, their owner gone, are owed to the bucket since a first try to bring them there failed; 0 without any.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_witness_owed_oldest_seconds {}",
        super::witness_owed_oldest()
    );
    head(
        &mut out,
        "wasmkeep_witness_reserve_missing",
        "gauge",
        "Witness stores without the room that they keep for landings and takeovers on a full disk; they hold no new writes until they have it.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_witness_reserve_missing {}",
        crate::cluster::witness::reserve::missing()
    );
    head(
        &mut out,
        "wasmkeep_witness_older_stores",
        "gauge",
        "Witness stores that this node found to be older copies of its disk and set aside, while their folders are in its data directory.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_witness_older_stores {}",
        crate::cluster::witness::older_stores()
    );
    counter(
        &mut out,
        "wasmkeep_witness_swept_bytes_total",
        "Bytes the witness store's sweep dropped.",
        m.witness_swept_bytes.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_witness_name_list_pages_total",
        "List requests (1,000 keys each) of ownership records by the witness store's sweep, for the actors it holds by a digest of their name.",
        m.witness_name_pages.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_witness_tails_started_total",
        "Takeovers that sealed a tail's store and start uploading what it returned.",
        m.witness_tails_started.load(Ordering::Relaxed),
    );
    head(
        &mut out,
        "wasmkeep_witness_tenures",
        "gauge",
        "Resident tenures of peer-held classes held here, by level: peer (acknowledging on a witness) or strict, with why.",
    );
    for (labels, n) in crate::replica::tenure_gauges() {
        let _ = writeln!(out, "wasmkeep_witness_tenures{{{labels}}} {n}");
    }
    head(
        &mut out,
        "wasmkeep_witness_calls_total",
        "counter",
        "Witness calls this node's store answered, by call and answer.",
    );
    for (call, answers) in WITNESS_CALLS.iter().zip(&m.witness_calls) {
        for (answer, v) in WITNESS_ANSWERS.iter().zip(answers) {
            let _ = writeln!(
                out,
                "wasmkeep_witness_calls_total{{{}}} {}",
                render_labels(&[("call", call), ("answer", answer)]),
                v.load(Ordering::Relaxed)
            );
        }
    }
    head(
        &mut out,
        "wasmkeep_witness_call_seconds",
        "histogram",
        "The round trip of a witness call this node made, until its answer; calls not answered are not observed.",
    );
    for (call, h) in WITNESS_CALLS.iter().zip(&m.witness_call_seconds) {
        h.render(
            &mut out,
            "wasmkeep_witness_call_seconds",
            &render_labels(&[("call", call)]),
        );
    }
    head(
        &mut out,
        "wasmkeep_witness_fsync_seconds",
        "histogram",
        "The time this node's witness store spent in fsyncs for one call that wrote anything.",
    );
    m.witness_fsync_seconds
        .render(&mut out, "wasmkeep_witness_fsync_seconds", "");

    head(
        &mut out,
        "wasmkeep_info",
        "gauge",
        "Always 1: the running version, and the tenant, app and node id (in a cluster) of the node, for joining with other series.",
    );
    for identity in identities {
        let mut info = vec![
            ("version", wasmkeep_cluster::VERSION),
            ("tenant", identity.tenant.as_str()),
            ("app", identity.app.as_str()),
        ];
        if !identity.node.is_empty() {
            info.push(("node", identity.node.as_str()));
        }
        let _ = writeln!(out, "wasmkeep_info{{{}}} 1", render_labels(&info));
    }
    let run_labels = |run: &AppRun| {
        let (tenant, app) = run.name.split_once('/').unwrap_or(("", &run.name));
        app_labels(tenant, app)
    };
    head(
        &mut out,
        "wasmkeep_app_up",
        "gauge",
        "1 for each app of the process that runs, 0 for one that does not (its start failed or is under way, or it was deleted); the log says why.",
    );
    for run in runs {
        let _ = writeln!(
            out,
            "wasmkeep_app_up{{{}}} {}",
            run_labels(run),
            u8::from(run.up)
        );
    }
    head(
        &mut out,
        "wasmkeep_app_start_failures_total",
        "counter",
        "Starts of an app of the process that failed; each is tried again within a minute.",
    );
    for run in runs {
        let _ = writeln!(
            out,
            "wasmkeep_app_start_failures_total{{{}}} {}",
            run_labels(run),
            run.failed_starts
        );
    }
    gauge(
        &mut out,
        "wasmkeep_actors_resident",
        "Actors resident in memory.",
        gauges.resident,
    );
    gauge(
        &mut out,
        "wasmkeep_restored_actors_waiting",
        "Restored actors that answer 503 on this node until no call sent before the restore can still start.",
        gauges.restored_waiting,
    );
    for (name, help, value) in [
        (
            "wasmkeep_socket_sessions",
            "Process socket sessions including relays and opening upgrades.",
            gauges.socket_sessions,
        ),
        (
            "wasmkeep_socket_limit_requested",
            "Requested process socket sessions.",
            gauges.socket_requested,
        ),
        (
            "wasmkeep_socket_limit_effective",
            "Effective process socket sessions after descriptor budgeting.",
            gauges.socket_effective,
        ),
        (
            "wasmkeep_socket_actor_limit_requested",
            "Requested sockets per actor.",
            gauges.socket_actor_requested,
        ),
        (
            "wasmkeep_socket_actor_limit_effective",
            "Sockets per actor bounded by app and process ceilings.",
            gauges.socket_actor_effective,
        ),
        (
            "wasmkeep_socket_queued_bytes",
            "Bytes the process's sockets hold queued toward their clients.",
            gauges.socket_queued_bytes,
        ),
        (
            "wasmkeep_socket_queued_bytes_limit",
            "The process's ceiling on bytes queued toward clients.",
            gauges.socket_queued_bytes_limit,
        ),
    ] {
        gauge(&mut out, name, help, value);
    }
    gauge(
        &mut out,
        "wasmkeep_websockets_open",
        "Open WebSockets.",
        gauges.websockets,
    );
    gauge(
        &mut out,
        "wasmkeep_ready",
        "1 when /_wasmkeep/ready answers 200.",
        usize::from(gauges.not_ready.is_none()),
    );
    head(
        &mut out,
        "wasmkeep_not_ready",
        "gauge",
        "Why the node is not ready: one series per reason, 1 for the reason it is not ready, 0 for the others.",
    );
    let not_ready = |out: &mut String, reason: &str, v: u8| {
        let _ = writeln!(
            out,
            "wasmkeep_not_ready{{{}}} {v}",
            render_labels(&[("reason", reason)])
        );
    };
    for reason in NOT_READY_REASONS {
        not_ready(&mut out, reason, u8::from(gauges.not_ready == Some(reason)));
    }
    if let Some(reason) = gauges.not_ready
        && !NOT_READY_REASONS.contains(&reason)
    {
        not_ready(&mut out, reason, 1);
    }
    gauge(
        &mut out,
        "wasmkeep_classes",
        "Actor classes served.",
        gauges.classes,
    );
    head(
        &mut out,
        "wasmkeep_events_total",
        "counter",
        "Events run, by tenant, app, class, kind and outcome.",
    );
    // Recorded with their app (ADR 0038, section 9).
    m.events.each(|labels, v| {
        let _ = writeln!(
            out,
            "wasmkeep_events_total{{{labels}}} {}",
            v.load(Ordering::Relaxed)
        );
    });
    head(
        &mut out,
        "wasmkeep_event_duration_seconds",
        "histogram",
        "How long guest events ran, by tenant, app, class and kind (fetch, alarm, websocket, other).",
    );
    head(
        &mut out,
        "wasmkeep_event_fuel",
        "histogram",
        "Wasmtime fuel units consumed per guest event; excludes host work.",
    );
    m.event_fuel
        .each(|labels, h| h.0.render_labels(&mut out, "wasmkeep_event_fuel", labels));
    m.event_seconds.each(|labels, h| {
        h.render(&mut out, "wasmkeep_event_duration_seconds", labels);
    });
    family(
        &mut out,
        "wasmkeep_alarm_stale_hints_total",
        "Stale alarm hint clear attempts, by tenant, app and class.",
        &m.alarm_stale_hints,
    );
    family(
        &mut out,
        "wasmkeep_alarm_deliveries_total",
        "Alarm deliveries run in actor mailboxes, by tenant, app, class and outcome (ran, stale, duplicate, deferred).",
        &m.alarm_deliveries,
    );
    for (name, help, durations) in [
        (
            "wasmkeep_mailbox_host_work_seconds",
            "Exclusive mailbox host work time, by tenant, app, class and work.",
            &m.mailbox_host_work_seconds,
        ),
        (
            "wasmkeep_mailbox_wait_seconds",
            "Time from accepted enqueue attempt to mailbox job start, by tenant, app and class.",
            &m.mailbox_wait_seconds,
        ),
        (
            "wasmkeep_event_start_rule_wait_seconds",
            "Batched boundary time gating the next event (capture, budget and upload wait), by tenant, app and class.",
            &m.event_start_rule_wait_seconds,
        ),
    ] {
        head(&mut out, name, "histogram", help);
        durations.each(|labels, h| h.render(&mut out, name, labels));
    }
    family(
        &mut out,
        "wasmkeep_event_cuts_total",
        "Events stopped by the host, by reason (wall clock, lost lease, failed replica).",
        &m.cuts,
    );
    counter(
        &mut out,
        "wasmkeep_cpu_budget_exceeded_total",
        "Guest calls stopped for using their CPU budget.",
        wasmkeep_runtime::cpu_budget_exceeded_total(),
    );
    head(
        &mut out,
        "wasmkeep_instantiate_seconds",
        "histogram",
        "Instantiating an actor's component.",
    );
    m.instantiate_seconds
        .render(&mut out, "wasmkeep_instantiate_seconds", "");
    counter(
        &mut out,
        "wasmkeep_wakes_total",
        "Actors brought into memory (created or woken).",
        m.activations.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_requests_abandoned_total",
        "Requests and actor calls not run because their sender had gone while they waited in the actor's queue.",
        m.requests_abandoned.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_hibernations_total",
        "Actors that left memory (idle, evicted, deleted or shut down).",
        m.hibernations.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_forwards_total",
        "Requests, sockets and calls sent to the node owning the actor, by kind: each time one is sent, so twice for one sent again after a refusal.",
        &m.forwards,
    );
    family(
        &mut out,
        "wasmkeep_failover_waits_total",
        "Requests kept for an actor whose node was dead or stopping instead of a 503 at once, by kind and how the wait ended.",
        &m.failover_waits,
    );
    family(
        &mut out,
        "wasmkeep_early_objects_total",
        "Objects of an actor's history read while its node was suspected dead, and whether its restore used them.",
        &m.early_objects,
    );
    head(
        &mut out,
        "wasmkeep_durable_write_seconds",
        "histogram",
        "exec-durable, from the call until the write is durable.",
    );
    m.durable_write_seconds
        .render(&mut out, "wasmkeep_durable_write_seconds", "");
    head(
        &mut out,
        "wasmkeep_listing_seconds",
        "histogram",
        "One listing of the cluster's heartbeats, with the view and pins it refreshes.",
    );
    m.listing_seconds
        .render(&mut out, "wasmkeep_listing_seconds", "");
    head(
        &mut out,
        "wasmkeep_heartbeat_read_milliseconds",
        "histogram",
        "One read of a peer's heartbeat, timed out ones at the read attempt.",
    );
    m.heartbeat_read_ms
        .0
        .render(&mut out, "wasmkeep_heartbeat_read_milliseconds");
    head(
        &mut out,
        "wasmkeep_heartbeat_age_milliseconds",
        "histogram",
        "How old each peer's heartbeat was when this node applied it, by this node's clock.",
    );
    m.heartbeat_age_ms
        .0
        .render(&mut out, "wasmkeep_heartbeat_age_milliseconds");
    head(
        &mut out,
        "wasmkeep_node_lease_write_milliseconds",
        "histogram",
        "One node lease (heartbeat) write of this node, from its send to its answer.",
    );
    m.node_lease_write_ms
        .0
        .render(&mut out, "wasmkeep_node_lease_write_milliseconds");
    head(
        &mut out,
        "wasmkeep_clock_offset_milliseconds",
        "gauge",
        "How far this node's clock is ahead of the bucket's (to=bucket) and of the middle of all nodes' (to=nodes), to about half a second; behind is negative. Absent while not known.",
    );
    for (to, ms) in ["bucket", "nodes"].iter().zip(&CLOCK_OFFSETS) {
        let ms = ms.load(Ordering::Relaxed);
        if ms != i64::MIN {
            let _ = writeln!(
                out,
                "wasmkeep_clock_offset_milliseconds{{to=\"{to}\"}} {ms}"
            );
        }
    }
    counter(
        &mut out,
        "wasmkeep_heartbeat_read_failures_total",
        "Reads of a peer's heartbeat that failed or timed out; the peer is kept as last read until its own horizon.",
        m.heartbeat_read_failures.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_heartbeat_early_reads_total",
        "Peers' heartbeats read before the next round, the trust in them ending before it could land.",
        m.heartbeat_early_reads.load(Ordering::Relaxed),
    );
    head(
        &mut out,
        "wasmkeep_restore_read_seconds",
        "histogram",
        "One object a restore read from the bucket, from its request to its last byte, resends included.",
    );
    m.restore_read_seconds
        .render(&mut out, "wasmkeep_restore_read_seconds", "");
    head(
        &mut out,
        "wasmkeep_restore_part_seconds",
        "histogram",
        "The parts of a restore: tail (the witness's), list (each listing of the history), read (its objects, read and applied), whole (one that succeeded).",
    );
    for (part, h) in RESTORE_PARTS.iter().zip(&m.restore_part_seconds) {
        h.render(
            &mut out,
            "wasmkeep_restore_part_seconds",
            &format!("part=\"{part}\""),
        );
    }
    head(
        &mut out,
        "wasmkeep_takeover_seconds",
        "histogram",
        "How long after a dead node's actors were free (its lease and the grace over) this node had fenced it (step=fenced), and took each actor (step=taken).",
    );
    for (step, h) in TAKEOVER_STEPS.iter().zip(&m.takeover_seconds) {
        h.render(
            &mut out,
            "wasmkeep_takeover_seconds",
            &format!("step=\"{step}\""),
        );
    }
    counter(
        &mut out,
        "wasmkeep_restore_failures_total",
        "Restores from the bucket that failed or ran out of time; the next event restores again.",
        m.restore_failures.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_log_lines_dropped_total",
        "Log lines that did not fit in the queue or could not be written to stderr.",
        m.log_lines_dropped.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_guest_log_lines_total",
        "Lines guests printed that reached the node's log.",
        m.guest_log_lines.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_guest_log_dropped_total",
        "Lines guests printed that were dropped over the line rate.",
        m.guest_log_dropped.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_node_lease_writes_total",
        "Node lease (heartbeat) writes that reached the bucket.",
        m.node_lease_writes.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_node_lease_failures_total",
        "Node lease (heartbeat) writes that failed or timed out.",
        m.node_lease_failures.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_node_lease_conflicts_total",
        "Node lease writes the bucket refused although the lease is still this process's, by what a read then found.",
        &m.node_lease_conflicts,
    );
    counter(
        &mut out,
        "wasmkeep_lease_reads_behind_total",
        "Older or superseded node lease bodies read again. Excludes live reads crossing a fence of the same instance and date.",
        m.lease_reads_behind.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_lease_reads_stale_total",
        "Ownership judgements refused because every lease read was behind and at least one was older or superseded. Fence crossings alone do not count.",
        m.lease_reads_stale.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_lease_reads_unpinned_total",
        "Newest node lease bodies replaced by an older one after older bodies were read for ttl plus grace with none confirming them.",
        m.lease_reads_unpinned.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_node_fences_total",
        "Fences this node wrote over a node that stopped renewing its lease.",
        m.node_fences.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_node_hellos_total",
        "Signed hellos from peers that just started, each asking for a listing of the nodes.",
        m.hellos_received.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_releases_after_lapse_total",
        "Actors this node released after its lease ran out, before it saw the lapse.",
        m.releases_after_lapse.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_alarm_admission_retries_total",
        "Alarm deliveries rescheduled after mailbox admission refusal.",
        m.alarm_admission_retries.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_alarm_dropped_deliveries_total",
        "Alarm deliveries the mailbox dropped before they answered, rescheduled with backoff.",
        m.alarm_dropped_deliveries.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_trace_spans_dropped_total",
        "Spans dropped by the bounded export queue.",
        m.trace_spans_dropped.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_trace_exports_total",
        "Trace export batches by outcome.",
        &m.trace_exports,
    );
    family(
        &mut out,
        "wasmkeep_bucket_requests_total",
        "Requests to the bucket, by operation, status and the family of the key.",
        &m.bucket_requests,
    );
    head(
        &mut out,
        "wasmkeep_bucket_request_seconds",
        "histogram",
        "How long a bucket request took, by operation and status; a listing counts to its end or drop.",
    );
    m.bucket_request_seconds.each(|labels, h| {
        h.render(&mut out, "wasmkeep_bucket_request_seconds", labels);
    });
    gauge(
        &mut out,
        "wasmkeep_bucket_connections",
        "HTTP/1 connections believed open across bucket lanes and overflow.",
        m.bucket_pools
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .map(|pool| pool.open_connections())
            .sum(),
    );
    counter(
        &mut out,
        "wasmkeep_bucket_slow_connections_closed_total",
        "Idle bucket connections closed for answering slowly.",
        m.bucket_slow_closed.load(Ordering::Relaxed),
    );
    head(
        &mut out,
        "wasmkeep_bucket_first_byte_seconds",
        "histogram",
        "Time from sending a bucket HTTP attempt to its response headers.",
    );
    m.bucket_first_byte
        .render(&mut out, "wasmkeep_bucket_first_byte_seconds", "");
    head(
        &mut out,
        "wasmkeep_runtime_schedule_lag_seconds",
        "histogram",
        "How much later than asked a task sleeping 100 ms woke: the async runtime's scheduling delay.",
    );
    m.runtime_schedule_lag_seconds
        .render(&mut out, "wasmkeep_runtime_schedule_lag_seconds", "");
    counter(
        &mut out,
        "wasmkeep_failovers_total",
        "Actor leases taken from another node whose lease expired without being released.",
        m.failovers.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_history_collected_total",
        "Objects of actors' history deleted from the bucket by garbage collection.",
        m.history_collected.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_history_collect_failures_total",
        "Garbage-collection passes that failed; the next snapshot tries again.",
        m.history_collect_failures.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_snapshot_upload_failures_total",
        "Snapshot uploads not acknowledged; a periodic one is tried again.",
        m.snapshot_upload_failures.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_idle_snapshots_total",
        "Snapshots at the head taken when an actor hibernates, by outcome.",
        &m.idle_snapshots,
    );
    family(
        &mut out,
        "wasmkeep_idle_sweep_total",
        "Idle ownership records judged for recovery, by outcome.",
        &m.idle_sweep,
    );
    family(
        &mut out,
        "wasmkeep_idle_compactions_total",
        "Idle passes a retention window after an actor's release, by outcome.",
        &m.idle_compactions,
    );
    family(
        &mut out,
        "wasmkeep_node_lease_removals_total",
        "Released node leases removed by this node, and the rest of its removal rounds, by outcome.",
        &m.lease_removals,
    );
    counter(
        &mut out,
        "wasmkeep_idle_passes_dropped_total",
        "Idle passes not remembered because the node's queue was full.",
        m.idle_passes_dropped.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_signatures_refused_full_total",
        "Node calls refused because the record of used signatures was full, by record.",
        &m.signatures_refused_full,
    );
    counter(
        &mut out,
        "wasmkeep_signatures_public_dropped_total",
        "Signed calls on the public port, refused anyway, not recorded because their record was full.",
        m.signatures_public_dropped.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_signatures_before_start_total",
        "Node calls refused because they were signed before this node started.",
        m.signatures_before_start.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_signatures_bad_total",
        "Node calls refused because their signature did not hold (bad, expired or misaddressed).",
        m.signatures_bad.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_unverified_markers_refused_total",
        "Actor requests and upgrades refused for an unverified take or alarm hand-off marker.",
        m.unverified_markers_refused.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_websocket_owner_closes_total",
        "WebSockets closed with 1012 because this node no longer owned their actor, by how it found out.",
        &m.websocket_owner_closes,
    );
    gauge(
        &mut out,
        "wasmkeep_channel_sockets",
        "Channel sockets open now.",
        m.channel_sockets.load(Ordering::Relaxed) as usize,
    );
    head(
        &mut out,
        "wasmkeep_channels",
        "gauge",
        "Channels open now, by leg.",
    );
    for leg in ["local", "relayed"] {
        let _ = writeln!(
            out,
            "wasmkeep_channels{{{}}} {}",
            render_labels(&[("leg", leg)]),
            m.channels.get(&[("leg", leg)]).load(Ordering::Relaxed)
        );
    }
    family(
        &mut out,
        "wasmkeep_channel_handshakes_total",
        "Channel handshakes, by outcome.",
        &m.channel_handshakes,
    );
    family(
        &mut out,
        "wasmkeep_channel_subscribes_total",
        "Channel subscribes, by outcome.",
        &m.channel_subscribes,
    );
    family(
        &mut out,
        "wasmkeep_channel_closes_total",
        "Channels closed, by reason.",
        &m.channel_closes,
    );
    family(
        &mut out,
        "wasmkeep_channel_socket_closes_total",
        "Channel sockets closed, by reason.",
        &m.channel_socket_closes,
    );
    family(
        &mut out,
        "wasmkeep_socket_queue_refused_total",
        "Messages refused with backpressure because a queued-byte ceiling was reached, by scope.",
        &m.socket_queue_refused,
    );
    family(
        &mut out,
        "wasmkeep_actor_deletes_total",
        "Actor deletes recorded, by how they were asked for.",
        &m.actor_deletes,
    );
    family(
        &mut out,
        "wasmkeep_actor_delete_failures_total",
        "Actor deletes that failed to be recorded (the data stays), by how they were asked for.",
        &m.actor_delete_failures,
    );
    counter(
        &mut out,
        "wasmkeep_expiry_passes_total",
        "Idle-expiry passes this node ran as the collecting node.",
        m.expiry_passes.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_expiry_candidates_total",
        "Idle actors the expiry passes found and acted on.",
        m.expiry_candidates.load(Ordering::Relaxed),
    );
    gauge(
        &mut out,
        "wasmkeep_expiry_due",
        "Ownership records past their class's idle limit, with no alarm, that the last idle-expiry pass of this node listed (0 while it does not collect).",
        usize::try_from(m.expiry_due.load(Ordering::Relaxed)).unwrap_or(usize::MAX),
    );
    family(
        &mut out,
        "wasmkeep_expiry_kept_total",
        "Idle-expiry candidates kept, by reason (the record changed since the listing, an alarm, a part of a sharded map, a socket, active here, already deleted, or failed).",
        &m.expiry_kept,
    );
    family(
        &mut out,
        "wasmkeep_records_removed_total",
        "Ownership records of ended actors removed with their last history (ADR 0054), by who removed them: the removal pass, idle expiry, or a finisher of a removal another node left.",
        &m.records_removed,
    );
    family(
        &mut out,
        "wasmkeep_local_reclaimed_total",
        "Local copies reclaimed on this node, by reason.",
        &m.local_reclaimed,
    );
    family(
        &mut out,
        "wasmkeep_local_reclaimed_bytes_total",
        "Bytes of local copies reclaimed on this node, by reason.",
        &m.local_reclaimed_bytes,
    );
    counter(
        &mut out,
        "wasmkeep_websocket_sweep_reads_total",
        "Ownership records the WebSocket owner sweep read.",
        m.websocket_sweep_reads.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_websocket_sweep_unreadable_total",
        "Ownership records the WebSocket owner sweep could not decode and passed over, by read.",
        &m.websocket_sweep_unreadable,
    );
    counter(
        &mut out,
        "wasmkeep_write_idle_cuts_total",
        "Connections closed because the client took nothing of a waiting answer for the write-idle limit.",
        m.write_idle_cuts.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_https_connections_total",
        "Connections to the HTTPS port, by how their handshake ended.",
        &m.https_connections,
    );
    render_certificates(&mut out);
    family(
        &mut out,
        "wasmkeep_certificate_orders_total",
        "Attempts of this node to order a certificate, by hostname and how they ended.",
        &m.certificate_orders,
    );
    head(
        &mut out,
        "wasmkeep_parked_records",
        "gauge",
        "Ownership records kept for actors that hibernated with sockets open on this node.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_parked_records {}",
        m.parked_records.load(Ordering::Relaxed)
    );
    counter(
        &mut out,
        "wasmkeep_slow_routes_cut_total",
        "Requests, calls, sockets and alarms that no longer waited for a slow read of an ownership record, too many waiting already.",
        m.slow_routes_cut.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_parked_wakes_total",
        "Wakes of an actor whose record was parked here, on this node.",
        m.parked_wakes.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_parked_releases_total",
        "Parked ownership records released, by reason.",
        &m.parked_releases,
    );
    family(
        &mut out,
        "wasmkeep_plain_events_dropped_total",
        "Events whose writes were committed but not acknowledged when a batched hold ended without a flush, by reason.",
        &m.plain_events_dropped,
    );
    head(
        &mut out,
        "wasmkeep_unsent_age_seconds",
        "histogram",
        "The oldest uncaptured commit's age at each batched capture.",
    );
    m.unsent_age_seconds
        .render(&mut out, "wasmkeep_unsent_age_seconds", "");
    head(
        &mut out,
        "wasmkeep_segment_events",
        "histogram",
        "Events per batched segment.",
    );
    m.segment_events.render(&mut out, "wasmkeep_segment_events");
    head(
        &mut out,
        "wasmkeep_segment_bytes",
        "histogram",
        "Encoded bytes per batched segment.",
    );
    m.segment_bytes.render(&mut out, "wasmkeep_segment_bytes");
    head(
        &mut out,
        "wasmkeep_segment_upload_seconds",
        "histogram",
        "A segment's upload, from its first PUT to the bucket's acknowledgement, resends included; failed uploads are not observed.",
    );
    m.segment_upload_seconds
        .render(&mut out, "wasmkeep_segment_upload_seconds", "");
    counter(
        &mut out,
        "wasmkeep_segment_upload_retries_total",
        "PUTs of a segment sent again after an error, a stall or a race with an earlier attempt.",
        m.segment_upload_retries.load(Ordering::Relaxed),
    );
    counter(
        &mut out,
        "wasmkeep_segment_upload_failures_total",
        "Segment uploads given up without an acknowledgement.",
        m.segment_upload_failures.load(Ordering::Relaxed),
    );
    family(
        &mut out,
        "wasmkeep_batched_waits_total",
        "Times a batched actor's next event waited at the end of the one before, by reason (age, bytes, budget).",
        &m.batched_waits,
    );
    head(
        &mut out,
        "wasmkeep_flush_seconds",
        "histogram",
        "How long a batched flush took.",
    );
    m.flush_seconds
        .render(&mut out, "wasmkeep_flush_seconds", "");
    let room = crate::replica::Room::process();
    let (answers, bytes) = room.held();
    gauge(
        &mut out,
        "wasmkeep_gated_answers",
        "Answers of gated actors held on this node now, until the bucket has the writes they can speak of.",
        answers,
    );
    gauge(
        &mut out,
        "wasmkeep_gated_answer_bytes",
        "Bytes of the answers of gated actors held on this node now. Never above 64 MiB.",
        usize::try_from(bytes).unwrap_or(usize::MAX),
    );
    gauge(
        &mut out,
        "wasmkeep_gated_room_bytes",
        "Room taken for the answers of gated actors on this node now: what is held, and the places of events that run.",
        usize::try_from(room.taken()).unwrap_or(usize::MAX),
    );
    head(
        &mut out,
        "wasmkeep_gated_answer_wait_seconds",
        "histogram",
        "How long an answer of a gated actor waited for the bucket before it was told.",
    );
    m.gated_answer_wait_seconds
        .render(&mut out, "wasmkeep_gated_answer_wait_seconds", "");
    family(
        &mut out,
        "wasmkeep_gated_answers_unknown_total",
        "Answers of gated actors told \"unknown\" in place of what the guest answered, by reason (hold_ended, upload_failed, lease_lost, capture_restarted).",
        &m.gated_answers_unknown,
    );
    family(
        &mut out,
        "wasmkeep_gated_room_waits_total",
        "Waits for room to hold an answer of a gated actor, by where (start: before the event, head: for a head larger than its place, words: for the host's words of an event that failed).",
        &m.gated_room_waits,
    );
    head(
        &mut out,
        "wasmkeep_gated_room_wait_seconds",
        "histogram",
        "How long the waits for room to hold an answer of a gated actor took.",
    );
    m.gated_room_wait_seconds
        .render(&mut out, "wasmkeep_gated_room_wait_seconds", "");
    family(
        &mut out,
        "wasmkeep_gated_bodies_cut_total",
        "Bodies of gated answers that broke off or were refused, by reason (reader: not taken within 30 s, delete: no room behind the actor's own delete, transaction: no room behind an open transaction).",
        &m.gated_bodies_cut,
    );
    gauge(
        &mut out,
        "wasmkeep_upload_budget_bytes_in_use",
        "Bytes of the node's budget of batched segments in flight in use now.",
        crate::actor::upload_budget_in_use(),
    );
    // Each app's part of the shared budgets and its use (ADR 0038,
    // section 8): none on a node that joined no cluster.
    let shares: [(&str, &crate::shares::Shares); 3] = [
        ("uploads", &crate::actor::UPLOAD_SHARES),
        ("restore_reads", &crate::replica::RESTORE_SLOT_SHARES),
        ("restore_megabytes", &crate::replica::RESTORE_BYTE_SHARES),
    ];
    for (name, help, part) in [
        (
            "wasmkeep_budget_share_part",
            "Each app's equal part of a shared budget (uploads and witness in bytes, restore reads, restore megabytes); half of it is a floor never lent.",
            true,
        ),
        (
            "wasmkeep_budget_share_in_use",
            "What each app holds now of a shared budget.",
            false,
        ),
    ] {
        head(&mut out, name, "gauge", help);
        crate::cluster::witness::each_share(|app, app_part, used| {
            let (tenant, app) = app.split_once('/').unwrap_or((app, ""));
            let labels = render_labels(&[("budget", "witness"), ("tenant", tenant), ("app", app)]);
            let v = if part { app_part } else { used };
            let _ = writeln!(out, "{name}{{{labels}}} {v}");
        });
        for (budget, s) in shares {
            s.each(|app, app_part, used| {
                let (tenant, app) = app.split_once('/').unwrap_or((app, ""));
                let labels = render_labels(&[("budget", budget), ("tenant", tenant), ("app", app)]);
                let v = if part { app_part } else { used };
                let _ = writeln!(out, "{name}{{{labels}}} {v}");
            });
        }
    }
    // Recorded with their app (ADR 0038, section 9); the page's own app
    // has every outcome from the first scrape, at 0 until counted.
    let app_family =
        |out: &mut String, name: &str, help: &str, f: &Family<AtomicU64>, outcomes: &[&str]| {
            head(out, name, "counter", help);
            let mut rows = BTreeMap::new();
            for o in outcomes {
                for app in &apps {
                    rows.insert(join_labels(app, &render_labels(&[("outcome", o)])), 0);
                }
            }
            f.each(|labels, v| {
                rows.insert(labels.to_owned(), v.load(Ordering::Relaxed));
            });
            for (labels, v) in rows {
                let _ = writeln!(out, "{name}{{{labels}}} {v}");
            }
        };
    head(
        &mut out,
        "wasmkeep_rate_limit_requests_total",
        "counter",
        "Ingress admission decisions, by outcome.",
    );
    for (label, count) in ["admitted", "quota", "capacity", "invalid_key"]
        .iter()
        .zip(&INGRESS)
    {
        let _ = writeln!(
            out,
            "wasmkeep_rate_limit_requests_total{{outcome=\"{label}\"}} {}",
            count.load(Ordering::Relaxed)
        );
    }
    head(
        &mut out,
        "wasmkeep_rate_limit_active_keys",
        "gauge",
        "Retained ingress client buckets on this process.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_rate_limit_active_keys {}",
        crate::rate_limit::active_keys()
    );
    for (name, kind, family) in [
        (
            "wasmkeep_asset_requests_total",
            "counter",
            &m.asset_requests,
        ),
        ("wasmkeep_asset_fetches_total", "counter", &m.asset_fetches),
        ("wasmkeep_asset_bytes_total", "counter", &m.asset_bytes),
        ("wasmkeep_asset_cache_bytes", "gauge", &m.asset_cache),
    ] {
        head(&mut out, name, kind, "Static assets, by tenant and app.");
        family.each(|labels, value| {
            let _ = writeln!(out, "{name}{{{labels}}} {}", value.load(Ordering::Relaxed));
        });
    }
    for (name, kind, help, family) in [
        (
            "wasmkeep_placements_total",
            "counter",
            "Wake-ups this node sent to another node (ADR 0041), by tenant, app, kind and outcome.",
            &m.placements,
        ),
        (
            "wasmkeep_placements_received_total",
            "counter",
            "Placed wake-ups received, by tenant, app and outcome.",
            &m.placements_received,
        ),
        (
            "wasmkeep_placement_kept_total",
            "counter",
            "Placeable wake-ups kept on this node, by tenant, app and reason.",
            &m.placement_kept,
        ),
        (
            "wasmkeep_placement_apart_total",
            "counter",
            "Wake-ups of an actor whose companion this node held (ADR 0041), by tenant, app and outcome.",
            &m.placement_apart,
        ),
        (
            "wasmkeep_state_keys_denied",
            "gauge",
            "1 while this node may not read how an app is encrypted in the bucket (ADR 0051), by tenant and app.",
            &m.state_keys_denied,
        ),
        (
            "wasmkeep_resealing",
            "gauge",
            "1 while this node seals an app's old history again (ADR 0051), by tenant and app; 0 on a node that leaves it to others.",
            &m.resealing,
        ),
        (
            "wasmkeep_resealed_actors_total",
            "counter",
            "Actors looked at to seal their old history again (ADR 0051), by tenant, app and outcome.",
            &m.resealed_actors,
        ),
        (
            "wasmkeep_reseal_actors",
            "gauge",
            "Actors whose old history this node is not done with (ADR 0051), by tenant, app and state.",
            &m.reseal_actors,
        ),
        (
            "wasmkeep_proved_actors_total",
            "counter",
            "Sleeping actors taken to have their ownership record say what their history is (ADR 0068), by tenant, app and outcome.",
            &m.proved_actors,
        ),
        (
            "wasmkeep_unproven_actors",
            "gauge",
            "Sleeping actors whose ownership record does not say yet what their history is (ADR 0068), as this node's pass found them, by tenant, app and state.",
            &m.unproven_actors,
        ),
        (
            "wasmkeep_restore_left_out_objects_total",
            "counter",
            "Objects that an encrypted app takes no more, left out of its actors' restores (ADR 0051), by tenant and app.",
            &m.left_out,
        ),
        (
            "wasmkeep_ownership_anchors_total",
            "counter",
            "Ownership records written once more before the actor ran, after a hold that was lost (ADR 0068), by tenant, app and outcome.",
            &m.anchors,
        ),
        (
            "wasmkeep_restore_late_objects_total",
            "counter",
            "Objects of earlier holds that an actor's ownership record leaves out of its restores (ADR 0068), by tenant and app.",
            &m.late_objects,
        ),
        (
            "wasmkeep_sealed_writes_refused_total",
            "counter",
            "Writes not sent because this node refuses the app for its encryption (ADR 0051), by tenant and app.",
            &m.sealed_writes_refused,
        ),
        (
            "wasmkeep_placement_spread_total",
            "counter",
            "Wake-ups of a big room's edge spread over the live nodes (ADR 0040), by tenant, app and outcome.",
            &m.placement_spread,
        ),
        (
            "wasmkeep_placement_fill",
            "gauge",
            "This node id's fill in thousandths, by tenant, app and kind.",
            &m.placement_fill,
        ),
        (
            "wasmkeep_rebalance_misplaced",
            "gauge",
            "Spread actors this node holds whose home is another node (ADR 0040), by tenant and app.",
            &m.rebalance_misplaced,
        ),
        (
            "wasmkeep_rebalance_moves_total",
            "counter",
            "Rebalance moves of spread actors to their home, by tenant, app and outcome.",
            &m.rebalance_moves,
        ),
        (
            "wasmkeep_rebalance_sockets_closed_total",
            "counter",
            "Sockets closed with 1012 by rebalance moves, by tenant and app.",
            &m.rebalance_sockets_closed,
        ),
        (
            "wasmkeep_rebalance_paused",
            "gauge",
            "1 for the reason the rebalance pass is paused, by tenant, app and reason.",
            &m.rebalance_paused,
        ),
        (
            "wasmkeep_load_moves_started_total",
            "counter",
            "Moves by load started (ADR 0057), by tenant and app.",
            &m.load_moves_started,
        ),
        (
            "wasmkeep_load_moves_total",
            "counter",
            "Moves by load that ended, by tenant, app and outcome.",
            &m.load_moves,
        ),
        (
            "wasmkeep_load_moves_kept_total",
            "counter",
            "Passes above in which an actor or the node was held back, by tenant, app and reason.",
            &m.load_moves_kept,
        ),
        (
            "wasmkeep_load_moves_paused",
            "gauge",
            "1 for the reason moves by load are paused, by tenant, app and reason.",
            &m.load_moves_paused,
        ),
        (
            "wasmkeep_load_moves_above_seconds",
            "gauge",
            "For how long this node has been above for moves by load, in seconds, by tenant and app.",
            &m.load_moves_above_seconds,
        ),
        (
            "wasmkeep_load_moves_sockets_closed_total",
            "counter",
            "Sockets closed with 1012 by moves by load, by tenant and app.",
            &m.load_moves_sockets_closed,
        ),
    ] {
        head(&mut out, name, kind, help);
        family.each(|labels, value| {
            let _ = writeln!(out, "{name}{{{labels}}} {}", value.load(Ordering::Relaxed));
        });
    }
    app_family(
        &mut out,
        "wasmkeep_blob_sweeps_total",
        "Sweep records of deleted actors' files this node acted on, by tenant, app and outcome.",
        &m.blob_sweeps,
        &BLOB_SWEEP_OUTCOMES,
    );
    app_family(
        &mut out,
        "wasmkeep_blob_sealed_again_total",
        "Files in the clear that this node came to write back encrypted, by tenant, app and outcome.",
        &m.files_sealed_again,
        &FILE_SEALED_AGAIN_OUTCOMES,
    );
    app_family(
        &mut out,
        "wasmkeep_blob_node_link_requests_total",
        "Node-link requests answered, by tenant, app and outcome.",
        &m.blob_node_links,
        &BLOB_NODE_LINK_OUTCOMES,
    );
    for (name, kind, help, family) in [
        (
            "wasmkeep_blob_ops_total",
            "counter",
            "File calls, by tenant, app, op and outcome.",
            &m.blob_ops,
        ),
        (
            "wasmkeep_blob_unanswered_total",
            "counter",
            "Deletes and large writes of files with an attempt that got no answer, by tenant, app and op.",
            &m.blob_unanswered,
        ),
        (
            "wasmkeep_blob_bytes_total",
            "counter",
            "Bytes of files through the host, node links included, by tenant, app and direction.",
            &m.blob_bytes,
        ),
        (
            "wasmkeep_blob_links_total",
            "counter",
            "Links to files made, by tenant, app and kind.",
            &m.blob_links,
        ),
        (
            "wasmkeep_blob_stored_bytes",
            "gauge",
            "Bytes of an app's files at its last hourly count.",
            &m.blob_stored_bytes,
        ),
        (
            "wasmkeep_blob_stored_files",
            "gauge",
            "Files of an app at its last hourly count.",
            &m.blob_stored_files,
        ),
        (
            "wasmkeep_local_copies",
            "gauge",
            "Older databases of an app's actors that restores set aside on this node's disk, at the last hourly count.",
            &m.local_copies,
        ),
        (
            "wasmkeep_local_copies_bytes",
            "gauge",
            "Bytes of the databases restores set aside on this node's disk, at the last hourly count.",
            &m.local_copies_bytes,
        ),
    ] {
        head(&mut out, name, kind, help);
        family.each(|labels, value| {
            let _ = writeln!(out, "{name}{{{labels}}} {}", value.load(Ordering::Relaxed));
        });
    }
    head(
        &mut out,
        "wasmkeep_blob_links_mode",
        "gauge",
        "1 when this process presigns downloads (the start proof passed), 0 for node links only.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_blob_links_mode {}",
        m.blob_links_mode.load(Ordering::Relaxed)
    );
    head(
        &mut out,
        "wasmkeep_blob_downloads_open",
        "gauge",
        "Downloads through node links open now on this process (--max-open-downloads).",
    );
    let _ = writeln!(
        out,
        "wasmkeep_blob_downloads_open {}",
        crate::blobs::downloads::process().open()
    );
    app_family(
        &mut out,
        "wasmkeep_front_requests_total",
        "Front requests, by tenant, app and outcome.",
        &m.front_requests,
        &FRONT_REQUEST_OUTCOMES,
    );
    head(
        &mut out,
        "wasmkeep_front_request_seconds",
        "histogram",
        "How long front requests took, to the response's last byte, by tenant and app.",
    );
    m.front_request_seconds.each(|labels, h| {
        if h.count.load(Ordering::Relaxed) > 0 {
            h.render(&mut out, "wasmkeep_front_request_seconds", labels);
        }
    });
    head(
        &mut out,
        "wasmkeep_front_cpu_seconds",
        "histogram",
        "Guest CPU time each front request was charged against its budget, instantiation included, by tenant and app.",
    );
    m.front_cpu_seconds.each(|labels, h| {
        if h.count.load(Ordering::Relaxed) > 0 {
            h.render(&mut out, "wasmkeep_front_cpu_seconds", labels);
        }
    });
    head(
        &mut out,
        "wasmkeep_front_fuel",
        "histogram",
        "Wasmtime fuel units each front request consumed, instantiation included; excludes host work.",
    );
    m.front_fuel
        .each(|labels, h| h.0.render_labels(&mut out, "wasmkeep_front_fuel", labels));
    head(
        &mut out,
        "wasmkeep_front_slots_in_use",
        "gauge",
        "Front requests running now.",
    );
    let _ = writeln!(
        out,
        "wasmkeep_front_slots_in_use {}",
        m.front_slots_in_use.load(Ordering::Relaxed)
    );
    app_family(
        &mut out,
        "wasmkeep_front_calls_total",
        "actors.call from the front, by tenant, app and outcome.",
        &m.front_calls,
        &FRONT_CALL_OUTCOMES,
    );
    // Connectors (ADR 0032, section 11): a binding the deployed version
    // declares, or one fixed label; never a part of a URL.
    for (name, help, family) in [
        (
            "wasmkeep_connect_calls_total",
            "Connector calls, by tenant, app, binding, kind and outcome.",
            &m.connect_calls,
        ),
        (
            "wasmkeep_connect_connects_total",
            "Connections a connector opened or failed to open, by tenant, app, binding and outcome.",
            &m.connect_connects,
        ),
        (
            "wasmkeep_connect_errors_total",
            "Connector calls that failed, by tenant, app, binding, kind and error.",
            &m.connect_errors,
        ),
        (
            "wasmkeep_connect_failovers_total",
            "Changes of server a binding followed, by tenant, app, binding and change.",
            &m.connect_failovers,
        ),
        (
            "wasmkeep_connect_breaker_trips_total",
            "Times a binding's breaker opened, by tenant, app and binding.",
            &m.connect_breaker_trips,
        ),
        (
            "wasmkeep_connect_rollbacks_total",
            "Transactions across calls rolled back, by tenant, app, binding and reason.",
            &m.connect_rollbacks,
        ),
        (
            "wasmkeep_connect_pool_raises_total",
            "Raises of this node's claim for a binding with a total, by tenant, app, binding and outcome.",
            &m.connect_pool_raises,
        ),
        (
            "wasmkeep_connect_no_share_total",
            "Calls answered unavailable (no pool share) on a node with no part of a binding's total, by tenant, app and binding.",
            &m.connect_no_share,
        ),
    ] {
        head(&mut out, name, "counter", help);
        family.each(|labels, value| {
            let _ = writeln!(out, "{name}{{{labels}}} {}", value.load(Ordering::Relaxed));
        });
    }
    head(
        &mut out,
        "wasmkeep_connect_pool_connections",
        "gauge",
        "Connections of a binding's pool on this node, by tenant, app, binding and state.",
    );
    m.connect_pool_connections.each(|labels, value| {
        let _ = writeln!(
            out,
            "wasmkeep_connect_pool_connections{{{labels}}} {}",
            value.load(Ordering::Relaxed).max(0)
        );
    });
    for (name, help, family) in [
        (
            "wasmkeep_connect_breaker_state",
            "A binding's breaker on this node (0 closed, 1 open, 2 half-open), by tenant, app and binding.",
            &m.connect_breaker_state,
        ),
        (
            "wasmkeep_connect_lent_connections",
            "PostgreSQL connections lent to open transactions, by tenant, app and binding.",
            &m.connect_lent_connections,
        ),
        (
            "wasmkeep_connect_pool_total",
            "A binding's pool-total in the version this node runs, by tenant, app and binding.",
            &m.connect_pool_total,
        ),
        (
            "wasmkeep_connect_pool_claim",
            "This node's claim for a binding with a total, by tenant, app, binding and state (confirmed, asked, part).",
            &m.connect_pool_claim,
        ),
        (
            "wasmkeep_connect_pool_claims_sum",
            "The sum of the claims that count for a binding with a total, as of this node's last listing, by tenant, app and binding.",
            &m.connect_pool_claims_sum,
        ),
    ] {
        head(&mut out, name, "gauge", help);
        family.each(|labels, value| {
            let _ = writeln!(
                out,
                "{name}{{{labels}}} {}",
                value.load(Ordering::Relaxed).max(0)
            );
        });
    }
    for (name, help, family) in [
        (
            "wasmkeep_connect_call_seconds",
            "How long connector calls took, waiting for a connection included, by tenant, app, binding and kind.",
            &m.connect_call_seconds,
        ),
        (
            "wasmkeep_connect_pool_wait_seconds",
            "How long connector calls waited for a connection, by tenant, app and binding.",
            &m.connect_pool_wait_seconds,
        ),
        (
            "wasmkeep_connect_begin_wait_seconds",
            "How long transactions' begin waited for a connection, by tenant, app and binding.",
            &m.connect_begin_wait_seconds,
        ),
        (
            "wasmkeep_connect_rollback_seconds",
            "How long transactions' rollbacks took, until the connection was given back or closed, by tenant, app and binding.",
            &m.connect_rollback_seconds,
        ),
    ] {
        head(&mut out, name, "histogram", help);
        family.each(|labels, h| {
            if h.count.load(Ordering::Relaxed) > 0 {
                h.render(&mut out, name, labels);
            }
        });
    }
    head(
        &mut out,
        "wasmkeep_admission_refused_total",
        "counter",
        "Requests, WebSocket upgrades and actor calls that the node refused, by reason. An actor call that is unavailable may have run in part.",
    );
    for (reason, n) in Refusal::ALL.iter().zip(&m.admission_refused) {
        let _ = writeln!(
            out,
            "wasmkeep_admission_refused_total{{{}}} {}",
            render_labels(&[("reason", reason.label())]),
            n.load(Ordering::Relaxed)
        );
    }
    head(
        &mut out,
        "wasmkeep_admission_unavailable_total",
        "counter",
        "Requests and actor calls this node could not run now (503), and actor calls whose event ended with no answer, by cause.",
    );
    for (cause, n) in Unavailable::ALL.iter().zip(&m.admission_unavailable) {
        let _ = writeln!(
            out,
            "wasmkeep_admission_unavailable_total{{{}}} {}",
            render_labels(&[("cause", cause.label())]),
            n.load(Ordering::Relaxed)
        );
    }
    out
}

/// The certificates of the HTTPS port, by the first name each is for. None without one.
fn render_certificates(out: &mut String) {
    let served = crate::https::served();
    let states = served.as_ref().map(|c| c.states());
    let states = states.unwrap_or_default();
    let head = |out: &mut String, name: &str, kind: &str, help: &str| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    };
    head(
        out,
        "wasmkeep_https_certificate_end_seconds",
        "gauge",
        "When a certificate of the HTTPS port ends, in seconds since 1970, by the first name it is for.",
    );
    for s in &states {
        let labels = render_labels(&[("name", &s.name)]);
        let _ = writeln!(
            out,
            "wasmkeep_https_certificate_end_seconds{{{labels}}} {}",
            s.not_after
        );
    }
    head(
        out,
        "wasmkeep_https_certificate_refused",
        "gauge",
        "1 while the files of a certificate of the HTTPS port, or the bucket, hold another that is not taken: the log says why.",
    );
    for s in &states {
        let labels = render_labels(&[("name", &s.name)]);
        let _ = writeln!(
            out,
            "wasmkeep_https_certificate_refused{{{labels}}} {}",
            u8::from(s.refused)
        );
    }
    head(
        out,
        "wasmkeep_certificate_order_failures",
        "gauge",
        "Attempts to order a certificate for this hostname that failed in a row, on any node, as this node read it last; at least 1 while nothing can be ordered.",
    );
    for (name, failures) in served.iter().flat_map(|c| c.orders()) {
        let labels = render_labels(&[("name", name)]);
        let _ = writeln!(
            out,
            "wasmkeep_certificate_order_failures{{{labels}}} {failures}"
        );
    }
}

fn render_usage(out: &mut String, m: &Metrics, runs: &[AppRun]) {
    let apps: Vec<_> = runs
        .iter()
        .map(|run| {
            let (tenant, app) = run.name.split_once('/').unwrap_or(("", &run.name));
            let labels = app_labels(tenant, app);
            let usage = m.usage.get_in(&labels, &[]);
            (labels, usage)
        })
        .collect();
    let head = |out: &mut String, name: &str, help: &str| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter");
    };
    let name = "wasmkeep_app_requests_total";
    head(
        out,
        name,
        "Outside requests at ingress, including upgrades.",
    );
    for (labels, u) in &apps {
        let _ = writeln!(
            out,
            "{name}{{{labels}}} {}",
            u.requests.load(Ordering::Relaxed)
        );
    }
    let seconds = |v: &AtomicU64| Duration::from_nanos(v.load(Ordering::Relaxed)).as_secs_f64();
    for (name, help, read) in [
        (
            "wasmkeep_app_requests_per_second",
            "Request tokens earned per second on this node.",
            (|u: &usage::Usage| u.requests_per_second.load(Ordering::Relaxed) as f64)
                as fn(&usage::Usage) -> f64,
        ),
        (
            "wasmkeep_app_request_burst",
            "Maximum request tokens on this node.",
            |u: &usage::Usage| u.request_burst.load(Ordering::Relaxed) as f64,
        ),
        (
            "wasmkeep_app_sql_cpu_budget_seconds",
            "SQLite CPU budget per actor event.",
            |u: &usage::Usage| {
                Duration::from_millis(u.sql_cpu_ms.load(Ordering::Relaxed)).as_secs_f64()
            },
        ),
        (
            "wasmkeep_app_actor_cpu_budget_seconds",
            "Guest CPU budget per actor event.",
            |u: &usage::Usage| {
                Duration::from_millis(u.actor_cpu_ms.load(Ordering::Relaxed)).as_secs_f64()
            },
        ),
    ] {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
        for (labels, u) in &apps {
            let value = read(u);
            if value > 0.0 {
                let _ = writeln!(out, "{name}{{{labels}}} {value}");
            }
        }
    }
    let queues: Vec<_> = apps
        .iter()
        .filter_map(|(labels, u)| {
            let queue = u
                .sql_queue
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()?;
            Some((labels, queue))
        })
        .collect();
    for (name, kind, help, read) in [
        (
            "wasmkeep_app_sql_slots",
            "gauge",
            "Maximum guest SQLite calls at once.",
            (|q: &crate::sql_queue::SqlQueue| q.limit as f64)
                as fn(&crate::sql_queue::SqlQueue) -> f64,
        ),
        (
            "wasmkeep_app_sql_slots_in_use",
            "gauge",
            "Slots held for guest SQLite calls.",
            |q| q.limit.saturating_sub(q.slots.available_permits()) as f64,
        ),
        (
            "wasmkeep_app_sql_waits_total",
            "counter",
            "Guest SQLite calls that had to wait for a slot.",
            |q| q.waits.load(Ordering::Relaxed) as f64,
        ),
        (
            "wasmkeep_app_sql_wait_seconds_total",
            "counter",
            "Time spent waiting for SQLite slots, including cancelled waits.",
            |q| Duration::from_nanos(q.wait_ns.load(Ordering::Relaxed)).as_secs_f64(),
        ),
        (
            "wasmkeep_app_sql_wait_timeouts_total",
            "counter",
            "SQLite slot waits cut at the event deadline.",
            |q| q.timeouts.load(Ordering::Relaxed) as f64,
        ),
    ] {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for (labels, queue) in &queues {
            let _ = writeln!(out, "{name}{{{labels}}} {}", read(queue));
        }
    }
    let name = "wasmkeep_app_limit_refusals_total";
    head(out, name, "Attempts refused by the operator's app limits.");
    for (labels, u) in &apps {
        if u.requests_per_second.load(Ordering::Relaxed) != 0 {
            let _ = writeln!(
                out,
                "{name}{{{labels},reason=\"request_rate\"}} {}",
                u.rate_refusals.load(Ordering::Relaxed)
            );
        }
    }
    let name = "wasmkeep_app_guest_seconds_total";
    head(
        out,
        name,
        "Guest execution time charged by the runtime, excluding host calls.",
    );
    for (labels, u) in &apps {
        for (kind, value) in [("actor", &u.actor_ns), ("front", &u.front_ns)] {
            let _ = writeln!(out, "{name}{{{labels},kind=\"{kind}\"}} {}", seconds(value));
        }
    }
    let name = "wasmkeep_app_sql_seconds_total";
    head(out, name, "Time charged for guest SQLite statements.");
    for (labels, u) in &apps {
        let _ = writeln!(out, "{name}{{{labels}}} {}", seconds(&u.sql_ns));
    }
    let name = "wasmkeep_app_resident_actor_seconds_total";
    head(
        out,
        name,
        "Seconds with a registered mailbox, summed over actors.",
    );
    for (labels, u) in &apps {
        let _ = writeln!(
            out,
            "{name}{{{labels}}} {}",
            u.residence.elapsed().as_secs_f64()
        );
    }

    // An empty tenant cannot name a configured app.
    let buckets = apps
        .iter()
        .map(|(labels, u)| (labels.as_ref(), u.bucket.as_ref()))
        .chain(std::iter::once((
            "tenant=\"\",app=\"unattributed\"",
            m.unattributed.as_ref(),
        )));
    let name = "wasmkeep_app_bucket_requests_total";
    head(out, name, "Bucket operations by key ownership.");
    for (labels, bucket) in buckets.clone() {
        for (operation, count) in BUCKET_OPERATIONS.iter().zip(&bucket.calls) {
            let _ = writeln!(
                out,
                "{name}{{{labels},operation=\"{operation}\"}} {}",
                count.load(Ordering::Relaxed)
            );
        }
    }
    let name = "wasmkeep_app_bytes_total";
    head(out, name, "Bytes sent and received by this node, by peer.");
    let mut traffic = |labels: &str, peer: &str, t: &usage::Traffic| {
        for (direction, value) in [("sent", &t.sent), ("received", &t.received)] {
            let _ = writeln!(
                out,
                "{name}{{{labels},peer=\"{peer}\",direction=\"{direction}\"}} {}",
                value.load(Ordering::Relaxed)
            );
        }
    };
    for (labels, u) in &apps {
        traffic(labels, "client", &u.client);
        traffic(labels, "service", &u.service);
        traffic(labels, "connector", &u.connector);
    }
    for (labels, bucket) in buckets {
        traffic(labels, "bucket", &bucket.bytes);
    }
}
