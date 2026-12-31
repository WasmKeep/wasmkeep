//! Rolling upgrades of WasmKeep itself
//! ([ADR 0043](../../../docs/adr/0043-rolling-upgrades.md)): which versions
//! run beside each other, which formats a writer may write now, and the
//! state of an app's upgrade.
//!
//! Everything here is a rule over what was read (the app's floor, its
//! nodes' heartbeats) with the version that asks given as a value, so a
//! test can be any version. Only [`this_minor`] reads the build's own.
//!
//! - [`skew`]: a node or a CLI of minor version N runs beside N-1 to N+1
//!   and nothing else (section 5).
//! - [`too_old`]: an app below the oldest floor this version takes over is
//!   not started or written to (section 5).
//! - [`FORMATS`] and [`gate`]: the gate table as data, and the one answer
//!   to "may this writer write this format now" (section 2).
//! - [`assess`], [`finalize_write`] and [`finalize_confirm`]: what
//!   `wasmkeep cluster upgrade status|finalize` do (section 4).
//! - `born_finalized`: the floor of an app that holds nothing (section 3).

use futures_util::{StreamExt, TryStreamExt};

use crate::app_format::floor::{self, Minor};
use crate::lease::{Bucket, BucketError};
use crate::membership::{Directory, NODES_PREFIX, NodeInfo, is_live, serves};

/// The minor version of this build ([`crate::VERSION`]).
///
/// # Errors
/// The version has no minor version to compare: nothing is judged by a
/// guess, so a node does not start and a command does not write.
pub fn this_minor() -> Result<Minor, String> {
    Minor::of_version(crate::VERSION).ok_or_else(|| {
        format!(
            "this build's version {} has no minor version to check the app's upgrade floor \
             and the other nodes' versions against",
            crate::VERSION
        )
    })
}

/// Whether a binary of minor version `this` runs beside one of `other`
/// (section 5): the same major version, and at most one minor apart.
pub fn beside(this: Minor, other: Minor) -> bool {
    this.major == other.major && this.minor.abs_diff(other.minor) <= 1
}

/// The range [`beside`] allows, as its messages name it: `0.8 to 0.10`.
fn range(this: Minor) -> String {
    format!("{} to {}", this.previous().unwrap_or(this), this.next())
}

/// The live nodes among `live` that a binary of minor version `this`
/// must not run beside (section 5), each as one sentence naming the node:
/// one on a minor version outside N-1 to N+1 or on another major version,
/// and one whose version line does not parse. Empty when it may run.
/// `live` holds the live nodes of one app, the asking node left out.
pub fn skew<'a>(this: Minor, live: impl IntoIterator<Item = &'a NodeInfo>) -> Vec<String> {
    live.into_iter()
        .filter_map(|n| match Minor::of_node_version(&n.version) {
            Some(other) if beside(this, other) => None,
            Some(_) => Some(format!(
                "node `{}` runs `{}`; this version ({this}) runs only beside {}. Upgrade one \
                 minor version at a time, or stop every node and start them all on one version",
                n.id,
                n.version,
                range(this)
            )),
            None => Some(format!(
                "node `{}` names a version this one cannot read (`{}`); this version ({this}) \
                 runs only beside {}",
                n.id,
                n.version,
                range(this)
            )),
        })
        .collect()
}

/// Whether a floor (as read) is more than one minor version below `this`: a node of `this`
/// then starts only while no node of another version runs ([`starts_over`]), and raises the
/// floor to [`lowest_floor_of`] itself before it serves.
pub fn far_below(found: Option<Minor>, this: Minor) -> bool {
    let floor = floor::in_force(found);
    floor < this && this.previous() != Some(floor)
}

/// Whether a node of minor version `this` may start over `floor` from
/// below (section 3), beside `others`: the registered nodes of the app, the asking node left
/// out.
///
/// Over a floor of N-1 or higher it may: the upgrade is a rolling one, and [`skew`] judges the
/// live nodes. What `skew` does not see is a node older than N-1 that is out of sight: over
/// such a floor there is one only where it read the floor before that was raised, and it may
/// come back. It has to have stopped for sure ([`NodeVersion::stopped`]).
///
/// Over an older floor, from [`floor::OLDEST`] on, it may once every node of another version
/// has stopped for sure. What the bucket then holds is what a version from that floor on wrote,
/// under that floor, and this version reads all of it. That holds too where a later version ran
/// and nobody finalized it. The node raises the floor before it serves, so no node older than
/// N-1 starts after that: this check is what keeps a floor from being raised under a node that
/// serves.
///
/// An app with no registered node passes: nothing ran it, and what
/// is older than the forms this version reads is refused before ([`too_old`]).
///
/// # Errors
/// Why not, naming the nodes, and what to do.
pub fn starts_over(
    floor: Option<Minor>,
    this: Minor,
    registered: bool,
    others: &[NodeVersion],
) -> Result<(), String> {
    if !registered {
        return Ok(());
    }
    if !far_below(floor, this) {
        let before = this.previous().unwrap_or(this);
        let gone: Vec<&NodeVersion> = (others.iter())
            .filter(|n| n.minor.is_some_and(|v| v < before) && !n.live && !n.stopped())
            .collect();
        return if gone.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "nodes older than {before} are out of sight, and may still act: {}. {}",
                named(&gone),
                PROVE_THE_STOP
            ))
        };
    }
    let floor = floor::in_force(floor);
    if floor.major != this.major {
        return Err(format!(
            "this app's upgrade floor is {floor}, and this binary is {this}: it takes over no app \
             from another major version. Serve the app with a release of {}.x",
            floor.major
        ));
    }
    if floor < floor::OLDEST {
        return Err(format!(
            "this app's upgrade floor is {floor}, and this version takes over an app from {} on. \
             Start it once on {}, run `wasmkeep cluster upgrade finalize` with that version's \
             `wasmkeep`, stop every node, then start this one again",
            floor::OLDEST,
            floor::THROUGH
        ));
    }
    let other: Vec<&NodeVersion> = others.iter().filter(|n| n.minor != Some(this)).collect();
    let live: Vec<&NodeVersion> = other.iter().copied().filter(|n| n.live).collect();
    if !live.is_empty() {
        let step = this.previous().unwrap_or(this);
        return Err(format!(
            "this app's upgrade floor is {floor}, more than one minor version below this binary \
             ({this}), and nodes of another version run: {}. Either stop every node, and start \
             them all on {this}. Or go on one minor version at a time, while they serve: with \
             every node on {step}, run `wasmkeep cluster upgrade finalize` with the `wasmkeep` \
             of {step}, then start this node again",
            named(&live)
        ));
    }
    let unproven: Vec<&NodeVersion> = other.into_iter().filter(|n| !n.stopped()).collect();
    if !unproven.is_empty() {
        return Err(format!(
            "this app's upgrade floor is {floor}, more than one minor version below this binary \
             ({this}), so no node of another version may run, and the lease of these was never \
             released, nor fenced for longer than a lease's ttl plus grace: {}. {}",
            named(&unproven),
            PROVE_THE_STOP
        ));
    }
    Ok(())
}

/// What to do about a node whose lease does not say that it stopped.
const PROVE_THE_STOP: &str = "A stale lease is not proof of a stop (the node may be cut off or \
    slow, and still act): make sure that each has ended, run `wasmkeep cluster fence <id>` for \
    it, wait 15 s, then start this node again";

/// [`starts_over`] with every node of another version stopped for sure, for the simulation of
/// two versions, whose nodes are live or gone and are judged by [`skew`].
///
/// # Errors
/// As [`starts_over`].
#[doc(hidden)]
pub fn floor_from_below(
    floor: Option<Minor>,
    this: Minor,
    registered: bool,
    _live_at_this: &[&str],
) -> Result<(), String> {
    starts_over(floor, this, registered, &[])
}

/// What the gate table says of one format (section 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// Never changed: it carries the gates, is signed between nodes, or
    /// is silently skipped in any other form. Written as it is, without
    /// a gate.
    Frozen,
    /// Extended only by what the previous minor version reads past
    /// (appended lines, new words). A test, and no gate.
    Extend,
    /// Written only when the app's floor is at or above the version that
    /// introduced it and every live node of the app announces these
    /// words. No word: every version since the first floor reads it.
    Gate(&'static [&'static str]),
    /// A form from before this version's writers, still decoded.
    ReadOnly,
    /// Not a cluster format: only the CLI reads it.
    CliOnly,
    /// Not a cluster format: only this node's data directory holds it,
    /// and only this node reads it. No floor and no word: a binary that
    /// cannot read it refuses its own start.
    Local,
}

/// One row of the gate table: a header constant or a key family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Format {
    /// The header as the sources spell it (`wasmkeep-manifest 5`), or a
    /// name for a key family or a form with no such header.
    pub name: &'static str,
    /// The minor version that introduced it.
    pub since: Minor,
    /// Its rule.
    pub rule: Rule,
    /// The test of what its reader does with a form it does not know;
    /// for a frozen form, the test that pins the bytes or the key shape
    /// both versions must agree on.
    pub unknown: &'static str,
}

const fn m(major: u32, minor: u32) -> Minor {
    Minor { major, minor }
}

const fn row(name: &'static str, since: Minor, rule: Rule, unknown: &'static str) -> Format {
    Format {
        name,
        since,
        rule,
        unknown,
    }
}

/// The gate table (ADR 0043, section 2), as data. A test fails when a
/// `wasmkeep-<name> <n>` literal exists in the crates without a row here.
/// `since` is the first release whose tree holds the form.
///
/// A manifest number inherits the words of those below it; they are
/// listed highest first, the order a refusal names them in.
pub const FORMATS: &[Format] = &[
    // ADR 0059. Older nodes never open this root.
    row(
        "wasmkeep-usage 1",
        m(0, 25),
        Rule::Extend,
        "later_versions_keep_form_one_meanings_and_zero_retired_counts_breaks_need_a_new_word",
    ),
    // ADR 0060. Only operator commands use this separate prefix.
    row(
        "wasmkeep-change 1",
        m(0, 25),
        Rule::CliOnly,
        "later_change_lines_do_not_redefine_known_fields",
    ),
    // The heartbeat and the node lease: they carry the gates.
    row(
        "wasmkeep-node 3",
        m(0, 1),
        Rule::Frozen,
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // The mark `wasmkeep cluster forget` leaves while it removes a released
    // node lease ([`crate::node_lease::forgotten`]).
    row(
        crate::node_lease::FORGOTTEN_HEADER,
        m(0, 9),
        Rule::Gate(&[]),
        "a_forgotten_mark_is_exact_or_not_one",
    ),
    row(
        "wasmkeep-owner 1",
        m(0, 1),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    row(
        "wasmkeep-owner 2",
        m(0, 5),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // Version 2 plus a witness or a tail (ADR 0046): written only for a
    // record that carries one, so it needs the app's recorded head too.
    // Its gate decides whether a tenure may name a new witness; a record
    // that must carry one is written in it or not at all.
    row(
        "wasmkeep-owner 3",
        m(0, 12),
        Rule::Gate(&["witness"]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // A removal's mark over a record, and the ended index (ADR 0054).
    row(
        crate::removal::MARK_HEADER,
        m(0, 15),
        Rule::Gate(&[]),
        "a_mark_is_never_read_as_a_record",
    ),
    row(
        "keys: ended index",
        m(0, 15),
        Rule::Gate(&[]),
        "an_ended_entry_is_a_hint_and_junk_is_skipped",
    ),
    // The name in an ended entry's body, for a record segment shortened
    // with a hash (#610, ADR 0054, amendment 18): written only beside an
    // entry, so under its gate; a 0.15 node lists entries by key and never
    // reads a body.
    row(
        crate::removal::ENTRY_HEADER,
        m(0, 16),
        Rule::Extend,
        "an_entry_body_names_the_actor_and_nothing_else_does",
    ),
    row(
        "wasmkeep-recorded-head 1",
        m(0, 5),
        Rule::Gate(&[]),
        "the_setting_is_absent_exact_or_refused",
    ),
    // With one exception to the frozen body: the line of an encrypted app (ADR
    // 0051, section 9), written only above the floor of every version that does
    // not read it.
    row(
        "wasmkeep-floor 1",
        m(0, 8),
        Rule::Frozen,
        "the_floor_is_absent_exact_or_refused",
    ),
    // The per-actor lease marker: no node reads or writes it from 0.11
    // (ADR 0045, section 6, as built), and its last writer was 0.11 (a
    // restore below the floor 0.10). Still read by the CLI: a whole-app
    // restore in place collects its number as a seed, which in an app
    // whose markers were never cleaned may be the only carrier of a
    // generation; `cluster verify` counts it.
    row(
        "wasmkeep-lease 2",
        m(0, 1),
        Rule::ReadOnly,
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // An app's generation floor (ADR 0045): written by a restore, by a node
    // (an empty app, a removal), and by `cluster markers clean` up to 0.14.
    row(
        crate::generation_floor::HEADER,
        crate::generation_floor::SINCE,
        Rule::Gate(&[]),
        "the_generation_floor_is_absent_exact_or_refused",
    ),
    // What a restore of the whole app brought back (ADR 0058). An object of its
    // own that an older version does not look at: it then counts no such
    // restore, as before.
    row(
        crate::restored_to::HEADER,
        m(0, 20),
        Rule::Extend,
        "what_a_restore_brought_back_is_absent_exact_or_refused",
    ),
    // What an operator says of an earlier such restore, for the pass that seals old
    // history again (ADR 0051). No version before has that pass, and none looks at it.
    row(
        crate::was_restored::HEADER,
        STATE_SEALING_RELEASE,
        Rule::Extend,
        "what_an_operator_said_of_a_restore_is_exact_or_refused",
    ),
    // The per-actor lease from before node leases (ADR 0020, section 6)
    // is no longer decoded (0.15): no node wrote one from 0.11, and its
    // last reader, `cluster markers clean`, is 0.14's. A restore in place
    // that meets one fails, naming that cleanup.
    // Deploys.
    row(
        "wasmkeep-manifest 1",
        m(0, 1),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 2",
        m(0, 1),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 3",
        m(0, 1),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 4",
        m(0, 4),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 5",
        m(0, 4),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 6",
        m(0, 5),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 7",
        m(0, 5),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // The first format behind the floor: the per-class placement keys
    // `apart` and `spread`, for classes with the app's own names.
    row(
        "wasmkeep-manifest 8",
        m(0, 9),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // A class whose writes are acknowledged once a witness holds them
    // (`writes <class> peer-held`, ADR 0046). Written only for a version
    // that has such a line; a deploy of it also needs the app on the
    // recorded-head format ([`peer_held`]).
    row(
        "wasmkeep-manifest 9",
        m(0, 12),
        Rule::Gate(&["witness"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // A version with a connection (`connection <binding> ...`, ADR 0032,
    // section 3). Its words depend on its content: `connect` and the words
    // of manifest 8 always, `witness` only if it also has a `peer-held`
    // class, which [`peer_held`] checks on row 9. Written only for a
    // version that has a connection.
    row(
        "wasmkeep-manifest 10",
        m(0, 13),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // ADR 0062. Only a node that runs scheduled jobs may say this word.
    row(
        "wasmkeep-manifest 11",
        m(0, 26),
        Rule::Gate(&["jobs"]),
        "malformed_job_lines_name_the_job",
    ),
    // A class whose answers wait for their write to be durable
    // (`writes <class> gated`, ADR 0067). Written only for a version that
    // has such a line. Its history is a batched class's: only the manifest
    // and the word are new.
    row(
        "wasmkeep-manifest 12",
        GATED_RELEASE,
        Rule::Gate(&[crate::membership::GATED_WORD]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-trial 1",
        m(0, 30),
        Rule::Gate(&[]),
        "trial_current_requires_the_run_and_time",
    ),
    row(
        "current",
        m(0, 4),
        Rule::Frozen,
        "current_reads_the_marker_and_old_readers_would_refuse_it",
    ),
    row(
        "wasmkeep-assets 1",
        m(0, 6),
        Rule::Gate(&[]),
        "index_parser_requires_canonical_bytes",
    ),
    // An index that carries the names earlier versions served immutable (its
    // `protected` lines; ADR 0030, amendment of 2026-12-11; #487), with the
    // word of the first index and no new one.
    row(
        "wasmkeep-assets 2",
        m(0, 14),
        Rule::Gate(&[]),
        "an_index_of_a_later_form_is_refused",
    ),
    row(
        "wasmkeep-assets 3",
        m(0, 30),
        Rule::Gate(&[]),
        "assets_an_older_reader_names_the_unsupported_index",
    ),
    row(
        "wasmkeep-secrets 1",
        m(0, 1),
        Rule::Gate(&[]),
        "an_object_under_another_header_is_refused",
    ),
    // The certificates that nodes order, under `apps/<tenant>/<app>/tls/`: no node from before
    // looks there, nor does a collection of versions. Of two versions that do, the older one
    // leaves alone what it cannot read, and serves what it has.
    row(
        "wasmkeep-tls 1",
        m(0, 30),
        Rule::Extend,
        "a_sealed_object_of_a_later_form_is_refused_here_too",
    ),
    row(
        "wasmkeep-tls-order 1",
        m(0, 30),
        Rule::Extend,
        "what_this_node_cannot_read_is_left_alone",
    ),
    row(
        "wasmkeep-tls-current 1",
        m(0, 30),
        Rule::Extend,
        "a_line_of_text_that_is_not_known_is_refused",
    ),
    row(
        "wasmkeep-tls-challenge 1",
        m(0, 30),
        Rule::Extend,
        "a_line_of_text_that_is_not_known_is_refused",
    ),
    row(
        "wasmkeep-app-deleted 1",
        m(0, 4),
        Rule::Gate(&[]),
        "a_tombstone_is_read_by_its_id_line_alone",
    ),
    // Actors' files and restores.
    row(
        "wasmkeep-blob-sweep 1",
        m(0, 6),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    row(
        "wasmkeep-blob-usage 1",
        m(0, 6),
        Rule::Extend,
        "a_count_under_another_header_is_no_count",
    ),
    // Gated on the words alone, never on the floor: a node before it would restore the
    // actor and let it run at once (ADR 0058, section 1.2).
    row(
        "wasmkeep-restore 3",
        m(0, 19),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // The same, and which app it was made for. A command writes it beside live nodes
    // that all read it, by their versions, and the form before otherwise. A node that
    // starts since and does not read it refuses it.
    row(
        "wasmkeep-restore 4",
        m(0, 26),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // The same, and which transaction of the live history it brings back (ADR 0068): in an
    // app that goes by its records, whose nodes all read it.
    row(
        "wasmkeep-restore 5",
        HISTORY_BY_RECORD_RELEASE,
        Rule::Gate(&[crate::ancestry::WORD]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // What became of a restore request: beside one that only nodes with the word
    // carry out. An older node passes over the object.
    row(
        "wasmkeep-restore-state 1",
        m(0, 19),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // An actor's incarnation (ADR 0049, amendment of 2026-12-22): the
    // hash two headers of a call carry. An older node sends neither, and
    // is sent none it would have to verify.
    row(
        "wasmkeep-incarnation 1",
        m(0, 18),
        Rule::Extend,
        "the_incarnation_is_these_bytes",
    ),
    // Between nodes (section 7): a 0.9 node signs and sends as 0.8.1.
    row(
        "wasmkeep-call v4",
        m(0, 1),
        Rule::Frozen,
        "a_v4_signature_signs_these_bytes",
    ),
    row(
        "wasmkeep-alarm 1",
        m(0, 1),
        Rule::Frozen,
        "an_alarm_hand_off_body_reads_back_and_junk_does_not",
    ),
    row(
        "wasmkeep-take 1",
        m(0, 1),
        Rule::Frozen,
        "a_take_body_reads_back_and_the_signature_covers_its_marker",
    ),
    row(
        "wasmkeep-sender v1",
        m(0, 6),
        Rule::Frozen,
        "a_call_sends_these_bytes",
    ),
    row(
        "wasmkeep-ingress-identity-v2",
        m(0, 5),
        Rule::Frozen,
        "a_buffered_forward_sends_these_bytes",
    ),
    // Key families: any other shape is skipped without an error.
    row(
        "keys: history",
        m(0, 1),
        Rule::Frozen,
        "history_keys_carry_the_prefix",
    ),
    row(
        "keys: alarm index",
        m(0, 1),
        Rule::Frozen,
        "alarm_keys_carry_the_prefix",
    ),
    row(
        "keys: control intents",
        m(0, 1),
        Rule::Frozen,
        "junk_keys_are_ignored",
    ),
    // A move request with an id of its own (`<target>.<id>`; ADR 0017,
    // amendment of 2026-12-10).
    row(
        "keys: move request ids",
        m(0, 14),
        Rule::Gate(&[]),
        "a_move_key_with_an_id_is_skipped_by_an_older_reader",
    ),
    // An app's change marker (`apps/<tenant>/<app>/changed`,
    // [`crate::app_changed`]).
    row(
        "keys: app change marker",
        m(0, 17),
        Rule::Gate(&[]),
        "the_six_are_read_on_a_change_and_every_minute",
    ),
    // The CLI's own. Of a file a run says since 0.26 how it begins (`plain`), and of an app that
    // nothing of it is encrypted (`encrypted`): a reader of before passes over both and loses
    // nothing, since it restores into no app that encrypts its files. A restore reads the beginning
    // of a file itself where a run does not say it. So neither has a number of its own.
    row(
        "backup run format 1",
        m(0, 6),
        Rule::CliOnly,
        "a_run_of_a_later_format_is_refused",
    ),
    // A run that carries an app's upgrade floor. Format 1's reader would
    // drop the floor in silence; it refuses this number instead.
    row(
        "backup run format 2",
        m(0, 9),
        Rule::CliOnly,
        "a_run_with_a_floor_is_format_2_and_one_without_stays_format_1",
    ),
    // A run of an app sealed in the bucket (ADR 0051): it carries the app's
    // wrapped data keys, and says under which each object is sealed. A reader
    // of format 2 would restore the objects without the keys that open them. 0.19
    // reads one too, and no release before `STATE_SEALING_RELEASE` writes one.
    row(
        "backup run format 3",
        STATE_SEALING_RELEASE,
        Rule::CliOnly,
        "a_run_of_an_encrypted_app_is_format_3_and_any_other_stays_as_it_was",
    ),
    row(
        "wasmkeep-witness 1",
        m(0, 12),
        Rule::Gate(&["witness"]),
        "witness_calls_require_the_floor_and_every_live_nodes_word",
    ),
    row(
        "wasmkeep-witness-store 1",
        m(0, 12),
        Rule::Local,
        "a_missing_or_unknown_store_id_is_never_replaced",
    ),
    // Beside the store, for each store of the data directory (#1046). A binary
    // from before it does not read the file, and drops the lease's words that go
    // with it: nothing is compared then.
    row(
        "wasmkeep-witness-beat 1",
        m(0, 25),
        Rule::Local,
        "a_beat_that_cannot_be_read_stops_the_start",
    ),
    // The node's own: the data directory's layout (ADR 0043, section 2's table): written
    // at start before any change to that layout. A later number refuses
    // the start; a binary from before it does not read the file.
    row(
        "wasmkeep-data 1",
        m(0, 12),
        Rule::Local,
        "a_later_data_directory_marker_refuses_the_start",
    ),
    // The `format` key of an actor database's host metadata
    // (`wasmkeep_storage::DB_FORMAT_KEY`): written when a database is
    // created, absent from older ones, which are format 1. Format 1 changes
    // nothing a 0.13 node reads, which ignores the key, so it needs no
    // gate. The database travels in snapshots: a later number needs a gate
    // before anything writes it, and an open refuses it meanwhile.
    row(
        "actor database format 1",
        m(0, 14),
        Rule::Extend,
        "a_later_actor_database_format_refuses_the_open",
    ),
    // The reclaim of a removed actor's local files (ADR 0054, amendment
    // 25; #719), new in 0.16.1. The marker in the app's folder of
    // databases is this node's own: one it cannot read is written again,
    // so nothing written before it is reclaimed.
    row(
        "wasmkeep-reclaim 1",
        m(0, 16),
        Rule::Local,
        "a_reclaim_marker_of_a_later_form_is_written_again",
    ),
    // The bucket root's id, written once, create-only, without a gate:
    // only 0.16.1 and later nodes read it, and a node that cannot read it
    // reclaims nothing.
    row(
        "wasmkeep-reclaim-root 1",
        m(0, 16),
        Rule::Frozen,
        "a_reclaim_root_of_a_later_form_is_refused",
    ),
    // A history object sealed for an app that opted in (ADR 0051): opened by
    // a node's restore and by the CLI, and sealed by every writer of a node's
    // (`wasmkeep-server`'s `cluster::sealing`). `since` is the minor whose `.0`
    // lets an app be sealed. 0.19 has the readers and most of the writers, and
    // serves no such app. The word also covers a node that has no secrets key: it
    // announces it at no version.
    row(
        "wasmkeep-sealed 1",
        STATE_SEALING_RELEASE,
        Rule::Gate(&[crate::sealed_state::WORD]),
        "a_sealed_object_of_a_later_form_is_refused",
    ),
    // An app's data key, wrapped, with its reservation and `current` beside
    // it under `formats/<tenant>/<app>/state-keys/` (ADR 0051): written by
    // `wasmkeep-server`'s `state_keys`, whose `operate` asks this row and the
    // one above, and refuses without [`STATE_SEALING_BUILT`]. `since`
    // changes as the row above says.
    row(
        "wasmkeep-state-key 1",
        STATE_SEALING_RELEASE,
        Rule::Gate(&[crate::sealed_state::WORD]),
        "a_wrapped_key_of_a_later_form_is_refused",
    ),
    // A file sealed for an app that is encrypted from its first deploy (ADR 0063), and the
    // field of `state-keys/current` that says so. Every node of `since` reads and writes both,
    // so no word is needed beside the floor; one from before refuses the line, and does not
    // start under the floor that comes before it.
    row(
        "wasmkeep-sealed 2",
        FILES_SEALING_RELEASE,
        Rule::Gate(&[crate::sealed_state::WORD]),
        "the_known_files_still_open_and_seal_the_same",
    ),
    // What the same field says of an app that is there already, whose files are still in the clear
    // (`files=links:<made>`), and the time beside a step since when every node knows it (ADR 0063,
    // section 8). A node of before refuses such a line. What a node says of it in its lease, and
    // keeps of it in `wasmkeep-state-seen 1`, comes after the line, so under this gate too.
    row(
        "files of state-keys/current, for an app that has some",
        OLD_FILES_SEALING_RELEASE,
        Rule::Gate(&[crate::sealed_state::WORD]),
        "a_line_says_where_an_app_with_files_is_on_its_way",
    ),
    // No form of its own: what the head and the stamp of an ownership record mean, and what a
    // restore leaves out by them (ADR 0068). A node from before may stamp what another history
    // follows, or restore what the record leaves out, so none does it beside one.
    row(
        HISTORY_BY_RECORD,
        HISTORY_BY_RECORD_RELEASE,
        Rule::Gate(&[crate::ancestry::WORD]),
        "a_history_is_by_its_record_only_with_the_floor_and_every_live_nodes_word",
    ),
    // The furthest `state-keys/current` this node saw of an encrypted app, in
    // its data directory (ADR 0051, section 8). An older binary does not read
    // it; one that a node cannot read refuses the app until the operator
    // removes the file.
    row(
        "wasmkeep-state-seen 1",
        m(0, 19),
        Rule::Local,
        "a_seen_line_of_a_later_form_refuses_the_app",
    ),
];

/// Whether this build seals the state of an app that opts in (ADR 0051):
/// every reader and every writer of history, on a node and in the CLI, does. It does
/// since 0.22. No app is sealed by that: `wasmkeep state seal` does it, once the app is
/// finalized at [`STATE_SEALING_RELEASE`]. A build without it would refuse that command,
/// and serve no app that is sealed.
pub const STATE_SEALING_BUILT: bool = true;

/// The release that seals state: the `since` of the rows `wasmkeep-sealed 1`,
/// `wasmkeep-state-key 1` and `backup run format 3`: a minor version's first release,
/// since floors are minor versions. Every reader and every writer is in it. What a person
/// reads says [`sealing_release`].
pub const STATE_SEALING_RELEASE: Minor = m(0, 22);

/// Whether this build lets an app begin with its files encrypted (ADR 0063): every reader and
/// every writer of a file does it, and backups and restores too.
pub const FILES_SEALING_BUILT: bool = true;

/// The release that does: the `since` of the row `wasmkeep-sealed 2`.
pub const FILES_SEALING_RELEASE: Minor = m(0, 26);

/// Whether this build lets an app that is there already get its files encrypted (ADR 0063,
/// section 8). Reading such an app's line, and what it says, is in every build that has this.
pub const OLD_FILES_SEALING_BUILT: bool = true;

/// The release that does: the `since` of the row of that line.
pub const OLD_FILES_SEALING_RELEASE: Minor = m(0, 27);

/// The release that has `writes = "gated"` (ADR 0067): the `since` of the manifest that
/// names such a class, and from which a node says [`crate::membership::GATED_WORD`].
pub const GATED_RELEASE: Minor = m(0, 31);

/// The row of the one gate of ADR 0068.
pub const HISTORY_BY_RECORD: &str = "an actor's history, by its ownership record";

/// The release that decides so: the `since` of that row.
pub const HISTORY_BY_RECORD_RELEASE: Minor = m(0, 28);

/// Whether the record says which history is an actor's, for everybody who reads or writes
/// one of the app (ADR 0068, section 6), from the app's floor as read and its live nodes: the
/// floor is at [`HISTORY_BY_RECORD_RELEASE`], and every live node says
/// [`crate::ancestry::WORD`]. A node that passed its checks before the floor was written is
/// live for as long as it holds an actor, and keeps the gate shut.
///
/// # Errors
/// What blocks, naming the nodes.
pub fn history_by_record<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let row = format(HISTORY_BY_RECORD).ok_or(Blocked::FloorUnreadable { len: 0 })?;
    gate(row, floor, live)
}

/// The first version that backs up a sealed app and verifies such a backup, given
/// its key: before the one that lets an app be sealed. An older `wasmkeep backup`
/// refuses the app, and completes no backup of any other in the same run.
pub const BACKS_UP_SEALED: Minor = m(0, 19);

/// [`STATE_SEALING_RELEASE`] in words.
#[must_use]
pub fn sealing_release() -> String {
    if STATE_SEALING_BUILT {
        format!("WasmKeep {STATE_SEALING_RELEASE}")
    } else {
        "a later release of WasmKeep".into()
    }
}

/// The row of [`FORMATS`] named `name`.
pub fn format(name: &str) -> Option<&'static Format> {
    FORMATS.iter().find(|f| f.name == name)
}

/// The deploy manifest's row for format `number` (1 to 11 today).
pub fn manifest_format(number: u8) -> Option<&'static Format> {
    format(&format!("wasmkeep-manifest {number}"))
}

/// Why a writer may not write a format now ([`gate`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Blocked {
    /// The app's floor is below the version that introduced the format:
    /// its upgrade is not finalized.
    #[error(
        "{format} needs every node at {needs} or later, and this app's upgrade floor is {floor}: \
         once every node runs {needs}, run `wasmkeep cluster upgrade finalize`"
    )]
    Floor {
        /// The format.
        format: &'static str,
        /// The version that introduced it.
        needs: Minor,
        /// The floor in force.
        floor: Minor,
    },
    /// Live nodes of the app run a version from before the format: one
    /// that started while the floor was written and read it before the
    /// write.
    #[error(
        "{format} needs every live node at {needs} or later; older, or naming a version that \
         does not parse: {}. Stop or upgrade each",
        nodes.join(", ")
    )]
    OlderNodes {
        /// The format.
        format: &'static str,
        /// The version that introduced it.
        needs: Minor,
        /// The live nodes below it, each with its version.
        nodes: Vec<String>,
    },
    /// Live nodes of the app do not announce a word the format needs.
    #[error(
        "{format} needs `{word}` on every live node; without it: {}. Such a node is not ready \
         yet, or runs without a setting or a key that this needs: wait until it is ready, restart \
         it with what is missing, or stop it; then try again",
        nodes.join(", ")
    )]
    Nodes {
        /// The format.
        format: &'static str,
        /// The first word some live node lacks.
        word: &'static str,
        /// The live nodes without it, by id.
        nodes: Vec<String>,
    },
    /// The floor record is unreadable: nothing is written (fail closed).
    #[error("the app's upgrade floor is unreadable ({len} bytes); refusing to write")]
    FloorUnreadable {
        /// The record's length.
        len: usize,
    },
}

/// Why a version with a `peer-held` class may not be deployed now
/// ([`peer_held`], ADR 0046). Each names what to do.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PeerHeldBlocked {
    /// Live nodes of the app do not announce `witness` (each `id (version)`):
    /// no cluster listener, or the word withheld.
    #[error(
        "a class with `writes = \"peer-held\"` (manifest format 9) needs every live node of the \
         app to announce `witness`; nodes that do not announce it: {}. Start each with a cluster \
         listener (TLS) and without `--no-witness` (or stop it), then deploy again",
        .0.join(", ")
    )]
    Nodes(Vec<String>),
    /// The app writes ownership records of version 1: a record that names
    /// a witness is version 3, which needs the recorded head.
    #[error(
        "a class with `writes = \"peer-held\"` needs the app to write ownership records with the \
         recorded head, and it writes version 1: run `wasmkeep app format --enable`, then try again. \
         A live switch needs the floor and every live node at {HISTORY_BY_RECORD_RELEASE} or \
         later. Run no backup during the switch"
    )]
    Version1,
    /// The app's ownership-format setting is unreadable.
    #[error(
        "a class with `writes = \"peer-held\"` needs the app's ownership-format setting, and it \
         is unreadable ({len} bytes); refusing to write"
    )]
    FormatUnreadable {
        /// The setting's length.
        len: usize,
    },
    /// The rest of manifest 9's gate (its other words, an unreadable floor).
    #[error(transparent)]
    Gate(#[from] Blocked),
}

/// Whether a version with a `peer-held` class (manifest format 9, ADR
/// 0046) may be deployed now, from the app's floor, its live nodes and its
/// ownership-format setting as read. In this order, so that each refusal
/// names what blocks first: every live node of the app announcing
/// `witness`, the app on the recorded-head format, then the rest of the
/// format's gate.
///
/// # Errors
/// What blocks, and what to do.
pub fn peer_held<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
    format: Result<crate::app_format::AppFormat, crate::app_format::Unknown>,
) -> Result<(), PeerHeldBlocked> {
    let row =
        manifest_format(9).ok_or(PeerHeldBlocked::Gate(Blocked::FloorUnreadable { len: 0 }))?;
    let quiet: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| !n.announces("witness"))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !quiet.is_empty() {
        return Err(PeerHeldBlocked::Nodes(quiet));
    }
    match format {
        Ok(crate::app_format::AppFormat::RecordedHead) => {}
        Ok(crate::app_format::AppFormat::Version1) => return Err(PeerHeldBlocked::Version1),
        Err(e) => return Err(PeerHeldBlocked::FormatUnreadable { len: e.len }),
    }
    gate(row, floor, live)?;
    Ok(())
}

/// Why a version with a `gated` class may not be deployed in an app whose
/// floor and nodes are ready for it ([`gated`], ADR 0067). Each names what
/// to do.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GatedBlocked {
    /// The app writes ownership records of version 1. A hold on such a
    /// record cannot gate and runs `strict`, where the answer to a plain
    /// write does not wait for the bucket.
    #[error(
        "a class with `writes = \"gated\"` needs the app to write ownership records with the \
         recorded head, and it writes version 1: run `wasmkeep app format --enable`, then try again. \
         A live switch needs the floor and every live node at {HISTORY_BY_RECORD_RELEASE} or \
         later. Run no backup during the switch"
    )]
    Version1,
    /// The app's ownership-format setting is unreadable.
    #[error(
        "a class with `writes = \"gated\"` needs the app's ownership-format setting, and it is \
         unreadable ({len} bytes); refusing to write"
    )]
    FormatUnreadable {
        /// The setting's length.
        len: usize,
    },
}

/// Whether the holds of a `gated` class can gate in an app with this
/// ownership-format setting: they go by the recorded head (ADR 0067). Asked
/// beside manifest 12's own [`gate`], and after it.
///
/// # Errors
/// What blocks, and what to do.
pub fn gated(
    format: &Result<crate::app_format::AppFormat, crate::app_format::Unknown>,
) -> Result<(), GatedBlocked> {
    match format {
        Ok(crate::app_format::AppFormat::RecordedHead) => Ok(()),
        Ok(crate::app_format::AppFormat::Version1) => Err(GatedBlocked::Version1),
        Err(e) => Err(GatedBlocked::FormatUnreadable { len: e.len }),
    }
}

/// The ids of the nodes among `live` that do not announce every word of
/// `words`: the one test behind every "all live nodes announce W".
pub fn without<'a>(words: &[&str], live: impl IntoIterator<Item = &'a NodeInfo>) -> Vec<String> {
    live.into_iter()
        .filter(|n| !words.iter().all(|w| n.announces(w)))
        .map(|n| n.id.clone())
        .collect()
}

/// Whether a writer may write `format` now (ADR 0043, section 2), from
/// the app's floor as read and the live nodes of the app. A gated format
/// needs both halves: the floor at or above the version that introduced
/// it (the node that was stopped when the gate opened), and every live
/// node able to read it (a node that started while the floor was
/// written, and a capability a node's configuration withholds). The
/// second half is the format's words and, for a format newer than the
/// first floor, the live nodes' versions too: a format gated on the floor
/// alone has no word to keep it from a live older node. A format without
/// a gate is written as it is.
///
/// # Errors
/// What blocks, naming the nodes.
pub fn gate<'a>(
    format: &Format,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let Rule::Gate(words) = format.rule else {
        return Ok(());
    };
    let floor = floor::in_force(floor.map_err(|e| Blocked::FloorUnreadable { len: e.len })?);
    if floor < format.since {
        return Err(Blocked::Floor {
            format: format.name,
            needs: format.since,
            floor,
        });
    }
    // Formats that exist in 0.8.1 keep their live words alone.
    if format.since > floor::ABSENT {
        let nodes: Vec<String> = live
            .clone()
            .into_iter()
            .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < format.since))
            .map(|n| format!("{} ({})", n.id, n.version))
            .collect();
        if !nodes.is_empty() {
            return Err(Blocked::OlderNodes {
                format: format.name,
                needs: format.since,
                nodes,
            });
        }
    }
    for word in words {
        let nodes = without(&[word], live.clone());
        if !nodes.is_empty() {
            return Err(Blocked::Nodes {
                format: format.name,
                word,
                nodes,
            });
        }
    }
    Ok(())
}

/// Whether a writer of minor version `this` may write to an app at all
/// (ADR 0043, sections 3 and 5): not under a floor above its own version
/// ("this `wasmkeep` is older than the cluster"), not with an unreadable
/// floor, and not beside a live node outside its range.
///
/// # Errors
/// Why not, and which `wasmkeep` may write instead.
pub fn writer<'a>(
    this: Minor,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo>,
) -> Result<(), String> {
    match floor {
        Err(e) => {
            return Err(format!(
                "the app's upgrade floor is unreadable ({} bytes); refusing to write",
                e.len
            ));
        }
        Ok(Some(floor)) if floor > this => {
            return Err(format!(
                "this `wasmkeep` is older than the cluster: this app's upgrade was finalized at \
                 {floor} and this is {this}. Use a `wasmkeep` of {floor} or later, within one \
                 minor version of every live node"
            ));
        }
        Ok(_) => {}
    }
    let outside = skew(this, live);
    if outside.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{}. Use a `wasmkeep` within one minor version of every live node, and not older \
             than the app's upgrade floor",
            outside.join("; ")
        ))
    }
}

/// The state of an app's upgrade (section 4), one per app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Every live node on the floor's minor version.
    OneVersion,
    /// Live nodes on two minor versions, next to each other.
    Mixed,
    /// Every live node on one minor version, the floor below it.
    FinalizePending,
    /// No node of the app is live: nothing to compare.
    NoLiveNode,
    /// A live node runs below the floor. Either it passed its floor reads
    /// before the floor was written and serves, or its read after its
    /// first lease write has had no answer and it keeps checking without
    /// serving: the bucket does not say which, the node's readiness does.
    BelowFloor,
    /// Something the skew check refuses, or an unreadable floor.
    Refused,
}

impl State {
    /// The state as `upgrade status` and `cluster status` print it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OneVersion => "one version",
            Self::Mixed => "mixed",
            Self::FinalizePending => "finalize pending",
            Self::NoLiveNode => "no live node",
            Self::BelowFloor => "node below the floor",
            Self::Refused => "refused",
        }
    }

    /// The exit code of `upgrade status` for this state: 0 when there is
    /// nothing to do, 3 while an upgrade is under way (or nothing is live
    /// to judge), 1 when something is wrong.
    pub fn exit_code(self) -> u8 {
        match self {
            Self::OneVersion => 0,
            Self::Mixed | Self::FinalizePending | Self::NoLiveNode => 3,
            Self::BelowFloor | Self::Refused => 1,
        }
    }
}

/// One registered node of an app, as `upgrade status` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeVersion {
    /// The node's id.
    pub id: String,
    /// Its version line, as written.
    pub version: String,
    /// Its minor version; `None` if the line does not parse.
    pub minor: Option<Minor>,
    /// Whether its heartbeat is live.
    pub live: bool,
    /// Its node lease's state; `None` for a heartbeat from before node
    /// leases.
    pub lease: Option<crate::node_lease::NodeState>,
    /// Whether its lease proves its process stopped ([`Self::stopped`]).
    pub proven_stopped: bool,
}

impl NodeVersion {
    /// Whether its lease says its process stopped for sure: `released`
    /// (a clean stop), or `fenced` for longer than a lease's ttl plus
    /// grace after its last write (a fenced process stops at its next
    /// write, and acts no later than that). A lease still `live` but
    /// stale proves nothing: its node may be cut off or slow, and still
    /// act.
    pub fn stopped(&self) -> bool {
        self.proven_stopped
    }

    /// Whether it runs below `target`, or names a version that does not
    /// parse.
    fn older_than(&self, target: Minor) -> bool {
        self.minor.is_none_or(|v| v < target)
    }
}

/// One app's upgrade, as read ([`assess`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppUpgrade {
    /// The app, `tenant/app`.
    pub app: String,
    /// Its floor record: `Ok(None)` without one, `Err` with the length of
    /// a body this version cannot read.
    pub floor: Result<Option<Minor>, usize>,
    /// Its registered nodes, by id.
    pub nodes: Vec<NodeVersion>,
    /// Its state.
    pub state: State,
    /// The state in one sentence, naming nodes and versions.
    pub detail: String,
    /// The live nodes that block a finalize at the newest live version,
    /// by id.
    pub blocks: Vec<String>,
}

impl AppUpgrade {
    /// The floor in force (`0.8` without a record); `None` if unreadable.
    pub fn floor_in_force(&self) -> Option<Minor> {
        self.floor.ok().map(floor::in_force)
    }

    /// The floor as one word: `0.9`, `none (0.8)`, or `unreadable`.
    pub fn floor_text(&self) -> String {
        match self.floor {
            Ok(Some(floor)) => floor.to_string(),
            Ok(None) => format!("none ({})", floor::ABSENT),
            Err(len) => format!("unreadable ({len} bytes)"),
        }
    }

    /// The app's state and floor in one line, for `cluster status`.
    pub fn line(&self) -> String {
        format!(
            "{}: floor {}, {}: {}",
            self.app,
            self.floor_text(),
            self.state.as_str(),
            self.detail
        )
    }
}

fn named(nodes: &[&NodeVersion]) -> String {
    nodes
        .iter()
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The state of `app`'s upgrade (section 4) from its floor as read and
/// every heartbeat under the prefix (`nodes`; those of other apps are
/// ignored), with `now_ms` and `horizon_ms` deciding which are live.
pub fn assess(
    app: &str,
    floor: Result<Option<Minor>, floor::Unknown>,
    nodes: &[NodeInfo],
    now_ms: u64,
    horizon_ms: u64,
) -> AppUpgrade {
    let nodes: Vec<NodeVersion> = nodes
        .iter()
        .filter(|n| serves(n, app))
        .map(|n| NodeVersion {
            id: n.id.clone(),
            version: n.version.clone(),
            minor: Minor::of_node_version(&n.version),
            live: is_live(n, now_ms, horizon_ms),
            lease: n.lease,
            proven_stopped: match n.lease {
                Some(crate::node_lease::NodeState::Released) => true,
                // The default timings: one read cannot know a cluster's.
                Some(crate::node_lease::NodeState::Fenced) => {
                    let lease = crate::lease::LeaseConfig::default_safe();
                    now_ms.saturating_sub(n.written_at_ms)
                        >= lease.ttl_ms().saturating_add(lease.grace_ms())
                }
                _ => false,
            },
        })
        .collect();
    let floor = floor.map_err(|e| e.len);
    let live: Vec<&NodeVersion> = nodes.iter().filter(|n| n.live).collect();
    let unparsed: Vec<&NodeVersion> = live.iter().copied().filter(|n| n.minor.is_none()).collect();
    let mut minors: Vec<Minor> = live.iter().filter_map(|n| n.minor).collect();
    minors.sort();
    minors.dedup();
    let newest = minors.last().copied();
    let on = |minor: Minor| -> Vec<&NodeVersion> {
        live.iter()
            .copied()
            .filter(|n| n.minor == Some(minor))
            .collect()
    };
    let below = |minor: Minor| -> Vec<&NodeVersion> {
        live.iter()
            .copied()
            .filter(|n| n.minor.is_some_and(|v| v < minor))
            .collect()
    };
    let mut blocks: Vec<String> = unparsed.iter().map(|n| n.id.clone()).collect();
    if let Some(newest) = newest {
        blocks.extend(below(newest).iter().map(|n| n.id.clone()));
        // An older lease that is stale but neither released nor fenced
        // blocks too: it is not proof of a stop.
        blocks.extend(
            nodes
                .iter()
                .filter(|n| !n.live && !n.stopped() && n.older_than(newest))
                .map(|n| n.id.clone()),
        );
    }
    blocks.sort();
    let (state, detail) = match (floor, minors.as_slice()) {
        (Err(len), _) => (
            State::Refused,
            format!(
                "the floor record is unreadable ({len} bytes): no node starts and nothing is \
                 written until it is repaired"
            ),
        ),
        (Ok(_), _) if !unparsed.is_empty() => (
            State::Refused,
            format!(
                "live nodes name a version that does not parse: {}",
                named(&unparsed)
            ),
        ),
        (Ok(_), []) => (State::NoLiveNode, "no node of this app is live".to_owned()),
        (Ok(found), [oldest, ..]) if *oldest < floor::in_force(found) => {
            let floor = floor::in_force(found);
            (
                State::BelowFloor,
                format!(
                    "{} live below the floor {floor}. Such a node either passed its floor reads \
                     before the floor was written and serves, or got no answer on its floor \
                     read after its first lease write and keeps checking without serving (its \
                     readiness answer says which). Stop it; formats that need {floor} stay \
                     refused while it is live",
                    named(&below(floor))
                ),
            )
        }
        (Ok(_), [oldest, .., newest]) if !beside(*oldest, *newest) || minors.len() > 2 => (
            State::Refused,
            format!(
                "live nodes are more than one minor version apart ({}): each version runs only \
                 beside the one before and the one after",
                minors
                    .iter()
                    .map(|v| format!("{v} on {}", named(&on(*v))))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
        ),
        (Ok(_), [older, newer]) => (
            State::Mixed,
            format!(
                "{} on {older}, {} on {newer}",
                named(&on(*older)),
                named(&on(*newer))
            ),
        ),
        (Ok(found), [only]) if floor::in_force(found) < *only => (
            State::FinalizePending,
            format!(
                "every live node runs {only} and the floor is {}: run `wasmkeep cluster upgrade \
                 finalize` to end the upgrade (no node of an older version can start after it)",
                floor::in_force(found)
            ),
        ),
        (Ok(_), [only]) => (State::OneVersion, format!("every live node runs {only}")),
        // More than two versions: refused above.
        (Ok(_), _) => (State::Refused, "live nodes run several versions".to_owned()),
    };
    AppUpgrade {
        app: app.to_owned(),
        floor,
        nodes,
        state,
        detail,
        blocks,
    }
}

/// Why `finalize` wrote nothing (section 4, steps 1 to 3).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FinalizeRefusal {
    /// The floor is above the version that finalizes.
    #[error(
        "this `wasmkeep` is older than the cluster: the floor is already {floor} and this is \
         {target}"
    )]
    FloorAbove {
        /// The floor found.
        floor: Minor,
        /// The version that asked.
        target: Minor,
    },
    /// A live node runs a newer minor version.
    #[error(
        "live nodes run a newer version than this `wasmkeep` ({target}): {nodes}. Finalize with \
         that version's `wasmkeep`"
    )]
    NewerLive {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
    },
    /// A live node runs an older minor version, or one that does not
    /// parse.
    #[error(
        "live nodes are older than {target}: {nodes}. Upgrade or stop each of them, then \
         finalize"
    )]
    OlderLive {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
    },
    /// An older node is not live, but its lease was neither released
    /// nor fenced: stale is not stopped.
    #[error(
        "nodes older than {target} are not live, but their lease was never released, nor \
         fenced for longer than a lease's ttl plus grace: {nodes}. A stale lease is not proof \
         of a stop (the node may be cut off or slow, and \
         still act): run `wasmkeep cluster fence <id>` for each ({ids}), then finalize"
    )]
    OlderNotStopped {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
        /// Their ids, to fence.
        ids: String,
    },
    /// No node of the app is live, and none is registered: nothing shows
    /// which version last ran it.
    #[error(
        "no node of this app is live or registered under this prefix: nothing shows which \
         version last ran it, so nothing is written. Start a node of the app on {target}, then \
         finalize"
    )]
    NoNode {
        /// The version that asked.
        target: Minor,
    },
    /// No node of the app is live, and objects under `nodes/` do not
    /// decode: each may be a node of any app, of a version this one
    /// cannot read.
    #[error(
        "no node of this app is live, and objects under `nodes/` do not decode: {keys}. Each \
         may be a node of this app, of a version this `wasmkeep` cannot read, so a finalize \
         without a live node is refused while one is there. Start a node of the app on \
         {target} and finalize, or delete each object from the bucket by hand once you know \
         no running node writes it"
    )]
    Undecodable {
        /// The version that asked.
        target: Minor,
        /// The keys, comma-separated.
        keys: String,
    },
    /// No node of the app is live, and a lease of the target version or a
    /// later one is neither released nor fenced: stale is not stopped.
    #[error(
        "no node of this app is live, and leases were never released, nor fenced for longer \
         than a lease's ttl plus grace: {nodes}. Without a live node, every lease of the app \
         must prove its node stopped: run `wasmkeep cluster fence <id>` for each ({ids}), \
         wait 15 s, then finalize"
    )]
    NotStopped {
        /// The nodes, each with its version.
        nodes: String,
        /// Their ids, to fence.
        ids: String,
    },
    /// No node of the app is live, and a stopped lease names a version
    /// older than the target (or one that does not parse): the app may
    /// last have run there. The way out depends on the lease's state:
    /// `cluster forget` removes a released lease, never a fenced one.
    #[error("{}", older_stopped(*.target, .nodes, .released, .fenced))]
    OlderStopped {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
        /// The ids of those whose lease is released, comma-separated.
        released: String,
        /// The ids of those whose lease is fenced, comma-separated.
        fenced: String,
    },
    /// The floor record is unreadable.
    #[error("the app's upgrade floor is unreadable ({len} bytes); nothing written")]
    Unreadable {
        /// The record's length.
        len: usize,
    },
    /// The bucket did not answer.
    #[error("bucket: {0}")]
    Bucket(String),
}

/// The message of [`FinalizeRefusal::OlderStopped`]: one way out per
/// lease state.
fn older_stopped(target: Minor, nodes: &str, released: &str, fenced: &str) -> String {
    let mut out = format!(
        "no node of this app is live, and stopped nodes name a version older than {target}: \
         {nodes}. Without a live node, every lease of the app must name {target} or a later \
         version."
    );
    if !released.is_empty() {
        out.push_str(&format!(
            " Released ({released}): start the app once on {target} (a node started under its \
             id replaces its lease), then finalize; or, for a node that will not serve the app \
             again, remove its lease with `wasmkeep cluster forget <id>`."
        ));
    }
    if !fenced.is_empty() {
        out.push_str(&format!(
            " Fenced ({fenced}), which `cluster forget` does not remove: start a node of the app \
             on {target} and finalize while it is live, or start a node of {target} under that \
             id to replace its lease."
        ));
    }
    out.push_str(" Or delete the app.");
    out
}

/// What `finalize` would do, or did, to an app's floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finalize {
    /// The floor is already at the target: nothing to write.
    Already(Minor),
    /// The floor goes from this (`None`: no record) to the target.
    Raise(Option<Minor>, Minor),
}

/// Steps 1 to 3 of `finalize` (section 4), from what was read: the floor
/// already at `target` passes at once (the command is idempotent);
/// otherwise every live node of the app must run `target`, and every
/// older node must have stopped for sure: its lease `released` or
/// `fenced`, not merely stale.
///
/// With no node of the app live (the offline finalize, decided on
/// 2026-11-27), the app's registered leases are the only record of the
/// version that last ran it: at least one, every one stopped for sure
/// and naming `target` or a later version, and no object under `nodes/`
/// that does not decode (`unread`, its keys: it may be a node of this
/// app that this version cannot read).
///
/// # Errors
/// The precondition that fails, naming the nodes.
pub fn finalize_check(
    target: Minor,
    status: &AppUpgrade,
    unread: &[&str],
) -> Result<Finalize, FinalizeRefusal> {
    let found = status
        .floor
        .map_err(|len| FinalizeRefusal::Unreadable { len })?;
    match found {
        Some(floor) if floor == target => return Ok(Finalize::Already(floor)),
        Some(floor) if floor > target => {
            return Err(FinalizeRefusal::FloorAbove { floor, target });
        }
        _ => {}
    }
    let live: Vec<&NodeVersion> = status.nodes.iter().filter(|n| n.live).collect();
    let newer: Vec<&NodeVersion> = live
        .iter()
        .copied()
        .filter(|n| n.minor.is_some_and(|v| v > target))
        .collect();
    if !newer.is_empty() {
        return Err(FinalizeRefusal::NewerLive {
            target,
            nodes: named(&newer),
        });
    }
    let older: Vec<&NodeVersion> = live
        .iter()
        .copied()
        .filter(|n| n.minor.is_none_or(|v| v < target))
        .collect();
    if !older.is_empty() {
        return Err(FinalizeRefusal::OlderLive {
            target,
            nodes: named(&older),
        });
    }
    let stale: Vec<&NodeVersion> = status
        .nodes
        .iter()
        .filter(|n| !n.live && !n.stopped() && n.older_than(target))
        .collect();
    if !stale.is_empty() {
        return Err(FinalizeRefusal::OlderNotStopped {
            target,
            nodes: named(&stale),
            ids: stale
                .iter()
                .map(|n| n.id.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        });
    }
    if live.is_empty() {
        offline_check(target, status, unread)?;
    }
    Ok(Finalize::Raise(found, target))
}

/// The offline finalize ([`finalize_check`] with no live node).
fn offline_check(
    target: Minor,
    status: &AppUpgrade,
    unread: &[&str],
) -> Result<(), FinalizeRefusal> {
    let ids = |nodes: &[&NodeVersion]| {
        nodes
            .iter()
            .map(|n| n.id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    if status.nodes.is_empty() {
        return Err(FinalizeRefusal::NoNode { target });
    }
    if !unread.is_empty() {
        return Err(FinalizeRefusal::Undecodable {
            target,
            keys: unread.join(", "),
        });
    }
    let running: Vec<&NodeVersion> = status.nodes.iter().filter(|n| !n.stopped()).collect();
    if !running.is_empty() {
        return Err(FinalizeRefusal::NotStopped {
            nodes: named(&running),
            ids: ids(&running),
        });
    }
    let older: Vec<&NodeVersion> = status
        .nodes
        .iter()
        .filter(|n| n.older_than(target))
        .collect();
    if !older.is_empty() {
        let in_state = |state| {
            let of: Vec<&NodeVersion> = older
                .iter()
                .copied()
                .filter(|n| n.lease == Some(state))
                .collect();
            ids(&of)
        };
        return Err(FinalizeRefusal::OlderStopped {
            target,
            nodes: named(&older),
            released: in_state(crate::node_lease::NodeState::Released),
            fenced: in_state(crate::node_lease::NodeState::Fenced),
        });
    }
    Ok(())
}

/// Reads `tenant/app`'s floor and every heartbeat, and assesses them.
///
/// # Errors
/// The bucket did not answer.
pub async fn read_status<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<AppUpgrade, BucketError> {
    let nodes = crate::membership::all_heartbeats(bucket).await?;
    status_of(
        bucket,
        &format!("{tenant}/{app}"),
        &nodes,
        now_ms,
        horizon_ms,
    )
    .await
}

/// `app`'s floor, read, and its state among `nodes` (every heartbeat
/// under the prefix, read already).
///
/// # Errors
/// The bucket did not answer.
pub async fn status_of<B: Bucket>(
    bucket: &B,
    app: &str,
    nodes: &[NodeInfo],
    now_ms: u64,
    horizon_ms: u64,
) -> Result<AppUpgrade, BucketError> {
    let floor = read_floor(bucket, app).await?;
    Ok(assess(app, floor, nodes, now_ms, horizon_ms))
}

async fn read_floor<B: Bucket>(
    bucket: &B,
    app: &str,
) -> Result<Result<Option<floor::Minor>, floor::Unknown>, BucketError> {
    let (tenant, name) = app.split_once('/').unwrap_or((app, ""));
    let floor = bucket.get(&floor::relative_key(tenant, name)).await?;
    Ok(floor::decode(
        floor.as_ref().map(|(body, _)| body.as_slice()),
    ))
}

/// The apps `nodes` name, sorted: those with registered nodes.
pub fn apps_of(nodes: &[NodeInfo]) -> Vec<String> {
    let mut apps: Vec<String> = nodes
        .iter()
        .map(|n| n.app.clone())
        .filter(|app| {
            app.split_once('/')
                .is_some_and(|(t, a)| !t.is_empty() && !a.is_empty())
        })
        .collect();
    apps.sort();
    apps.dedup();
    apps
}

/// The state of every app that has registered nodes under the prefix
/// (or of `only`, `tenant/app`, whether it has any), from one listing of
/// the heartbeats and one read of each app's floor.
///
/// # Errors
/// The bucket did not answer.
pub async fn read_statuses<B: Bucket + Directory>(
    bucket: &B,
    only: Option<&str>,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Vec<AppUpgrade>, BucketError> {
    if let Some(app) = only {
        // Node keys carry no app name: all bodies are needed to discover
        // this app's nodes. Only its floor is read, alongside that discovery.
        let (nodes, floor) = futures_util::try_join!(
            crate::membership::all_heartbeats(bucket),
            read_floor(bucket, app),
        )?;
        return Ok(vec![assess(app, floor, &nodes, now_ms, horizon_ms)]);
    }
    let nodes = crate::membership::all_heartbeats(bucket).await?;
    let mut out: Vec<_> = futures_util::stream::iter(apps_of(&nodes).into_iter().map(|app| {
        let nodes = &nodes;
        async move { status_of(bucket, &app, nodes, now_ms, horizon_ms).await }
    }))
    .buffer_unordered(32)
    .try_collect()
    .await?;
    out.sort_by(|a, b| a.app.cmp(&b.app));
    Ok(out)
}

/// The apps that have registered nodes under the prefix, sorted: what
/// `finalize` and `upgrade status` cover when no app is named.
///
/// # Errors
/// The bucket did not answer.
pub async fn apps_with_nodes<B: Directory>(bucket: &B) -> Result<Vec<String>, BucketError> {
    Ok(apps_of(&crate::membership::all_heartbeats(bucket).await?))
}

/// Steps 1 to 3 of `finalize` for one app (section 4), writing nothing:
/// one listing of `nodes/` (the objects that do not decode kept), the
/// app's floor, and [`finalize_check`]. What `finalize` without `--yes`
/// prints, and what [`finalize_write`] writes.
///
/// # Errors
/// A precondition failed, or the bucket did not answer.
pub async fn finalize_plan<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    target: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Finalize, FinalizeRefusal> {
    let bucket_failed = |e: BucketError| FinalizeRefusal::Bucket(e.to_string());
    let listed = list_nodes(bucket).await.map_err(bucket_failed)?;
    let status = status_of(
        bucket,
        &format!("{tenant}/{app}"),
        &listed.nodes,
        now_ms,
        horizon_ms,
    )
    .await
    .map_err(bucket_failed)?;
    let unread: Vec<&str> = listed.unread.iter().map(|(key, _)| key.as_str()).collect();
    finalize_check(target, &status, &unread)
}

/// Steps 1 to 4 of `finalize` for one app (section 4): checks the floor
/// and the nodes as read at `now_ms` ([`finalize_plan`]), then raises the
/// floor to `target` by conditional write. The caller then waits one
/// start check and calls [`finalize_confirm`]: the second listing is not
/// optional, with or without a live node.
///
/// # Errors
/// A precondition failed (nothing written), or the bucket did not answer.
pub async fn finalize_write<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    target: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Finalize, FinalizeRefusal> {
    let plan = finalize_plan(bucket, tenant, app, target, now_ms, horizon_ms).await?;
    if let Finalize::Raise(..) = plan {
        match floor::raise(bucket, &floor::relative_key(tenant, app), target).await {
            // A lost race was read again: another finalize got there.
            Ok(floor::Raised::Kept(floor)) if floor == target => {
                return Ok(Finalize::Already(floor));
            }
            Ok(floor::Raised::Kept(floor)) => {
                return Err(FinalizeRefusal::FloorAbove { floor, target });
            }
            Ok(_) => {}
            Err(floor::RaiseError::Unreadable { len, .. }) => {
                return Err(FinalizeRefusal::Unreadable { len });
            }
            // A raise counts nothing: only a mark can say so.
            Err(e @ floor::RaiseError::Spent { .. }) => {
                return Err(FinalizeRefusal::Bucket(e.to_string()));
            }
            Err(floor::RaiseError::Bucket(e)) => return Err(FinalizeRefusal::Bucket(e)),
        }
    }
    Ok(plan)
}

/// What the listing after a finalize found (section 4, steps 5 and 6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Confirmed {
    /// Nodes below the floor that are live, or whose lease is stale but
    /// neither released nor fenced: each passed its floor reads before
    /// the floor was written, or has had no answer on its second read and
    /// keeps checking. An error: the floor stays, formats that need it
    /// stay refused while such a node is live, and it must be stopped (or
    /// fenced).
    pub late: Vec<NodeVersion>,
    /// Registered nodes of an older version whose lease is released or
    /// fenced. Not an error: such a node stops at its next start.
    pub stopped_older: Vec<NodeVersion>,
    /// The keys of the objects under `nodes/` that do not decode. An
    /// error, as `late` is: each may be a node of this app, of a version
    /// this one cannot read, that the floor cannot be shown to stop. The
    /// floor stays.
    pub unread: Vec<String>,
}

/// Step 5 of `finalize` (section 4): the listing after the floor is
/// written and one start check has passed. It closes the race the floor's
/// readers leave open: a node whose first lease write landed after the
/// first listing and whose second floor read came before the write.
///
/// # Errors
/// The bucket did not answer.
pub async fn finalize_confirm<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    target: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Confirmed, BucketError> {
    // One listing with the objects that do not decode, as the first.
    let listed = list_nodes(bucket).await?;
    let status = status_of(
        bucket,
        &format!("{tenant}/{app}"),
        &listed.nodes,
        now_ms,
        horizon_ms,
    )
    .await?;
    let older = |n: &&NodeVersion| n.older_than(target);
    Ok(Confirmed {
        unread: listed.unread.into_iter().map(|(key, _)| key).collect(),
        late: status
            .nodes
            .iter()
            .filter(|n| n.live || !n.stopped())
            .filter(older)
            .cloned()
            .collect(),
        stopped_older: status
            .nodes
            .iter()
            .filter(|n| !n.live && n.stopped())
            .filter(older)
            .cloned()
            .collect(),
    })
}

/// How long `finalize` waits before its second listing (section 4, step
/// 5): one start check, a lease's ttl plus grace, plus a heartbeat
/// horizon. A node that was starting when the floor was written has by
/// then stopped itself at its second read, or shows as live.
pub fn finalize_wait_ms(lease: &crate::lease::LeaseConfig, horizon_ms: u64) -> u64 {
    lease
        .ttl_ms()
        .saturating_add(lease.grace_ms())
        .saturating_add(horizon_ms)
}

/// What one listing of [`NODES_PREFIX`] says about `app` for a starting
/// node: the heartbeats that decode, and the bodies that do not.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Listed {
    /// Every heartbeat that decodes, of any app.
    pub nodes: Vec<NodeInfo>,
    /// The objects that do not decode as a heartbeat, key and body: a
    /// version this one cannot read may write them.
    pub unread: Vec<(String, Vec<u8>)>,
}

impl Listed {
    /// Whether any node is registered for `app`, live or not, the node
    /// `but` left out. An object that does not decode counts: it cannot
    /// be shown to belong to another app.
    pub fn registered(&self, app: &str, but: &str) -> bool {
        self.nodes.iter().any(|n| serves(n, app) && n.id != but)
            || self
                .unread
                .iter()
                .any(|(key, _)| key != &format!("{NODES_PREFIX}{but}"))
    }

    /// [`Self::registered`] for the node `id` of minor version `this`
    /// that is starting: its own earlier lease is left out only when it
    /// names `this` version or a later one. One that names an older
    /// version (or none that parses) is the app's own past: a node
    /// restarted in place on a newer binary is not the first node of a
    /// new app.
    pub fn registered_at_start(&self, app: &str, id: &str, this: Minor) -> bool {
        self.registered(app, id)
            || self.nodes.iter().any(|n| {
                n.id == id
                    && serves(n, app)
                    && Minor::of_node_version(&n.version).is_none_or(|v| v < this)
            })
    }

    /// The objects of `self` that do not decode and that `earlier` held
    /// with another body, or not at all: rewritten between two listings,
    /// so a node this version cannot read is running (section 5).
    pub fn rewritten<'a>(&'a self, earlier: &Self) -> Vec<&'a str> {
        self.unread
            .iter()
            .filter(|(key, body)| {
                earlier
                    .unread
                    .iter()
                    .find(|(k, _)| k == key)
                    .is_none_or(|(_, was)| was != body)
            })
            .map(|(key, _)| key.as_str())
            .collect()
    }
}

/// One listing of the heartbeats, undecodable objects kept ([`Listed`]).
///
/// # Errors
/// The bucket did not answer.
pub async fn list_nodes<D: Directory>(directory: &D) -> Result<Listed, BucketError> {
    let mut listed = Listed::default();
    for (key, body) in directory.list(NODES_PREFIX).await? {
        // As `all_heartbeats`: a heartbeat speaks for the node its key
        // names, with a valid id.
        match NodeInfo::decode(&body).filter(|n| {
            key == format!("{NODES_PREFIX}{}", n.id)
                && crate::membership::validate_node_id(&n.id).is_ok()
        }) {
            Some(node) => listed.nodes.push(node),
            // An operator's fence over no object names no node and is
            // written once: not a heartbeat, and not a running node.
            None if crate::node_lease::NodeLeaseObject::decode(&body)
                .is_some_and(|o| crate::node_lease::created_fence(&o)) => {}
            // The mark of a `cluster forget`: not a node, and no version
            // this one cannot read wrote it.
            None if crate::node_lease::forgotten(&body).is_some() => {}
            None => listed.unread.push((key, body)),
        }
    }
    listed.nodes.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(listed)
}

/// Who creates a fresh app's floor ([`born_finalized`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstWriter<'a> {
    /// A starting node, by its id: an app served without a deploy, or
    /// one whose first deploy wrote no floor.
    Node(&'a str),
    /// The app's first deploy.
    Deploy,
}

/// What [`born_finalized`] found.
#[cfg(feature = "object-store")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Born {
    /// The app held nothing: its floor was raised to this.
    Created(Minor),
    /// The floor was created at this version, and the listing after the
    /// create shows these nodes of the app below it, live or not stopped
    /// for sure: each started between the listing and the create. As
    /// after a finalize, the floor stays and each must be stopped.
    Late {
        /// The floor created.
        floor: Minor,
        /// The nodes, each with its version.
        nodes: String,
    },
    /// The app's floor is high enough already, or another writer changed the
    /// record meanwhile: to read again.
    HasFloor,
    /// The app was deleted: nothing written.
    Deleted,
    /// This version does not take the app over ([`too_old`]): why. Nothing
    /// written.
    TooOld(String),
}

/// The lowest floor that a node of this version starts on beside live nodes of another
/// version, which is what an app that is created again gets: the minor version before this
/// one, and never below [`floor::OLDEST`], which stays when a release removes no reader. Over
/// a lower one, from the oldest on, a node starts too, once those have all stopped
/// ([`starts_over`]), and raises it to this one. A major version has
/// none before it ([`Minor::previous`]): before 1.0, `starts_over` and this have to
/// say which 0.x comes before.
///
/// # Errors
/// This build has no minor version ([`this_minor`]).
pub fn lowest_floor() -> Result<Minor, String> {
    this_minor().map(lowest_floor_of)
}

/// [`lowest_floor`] for a node of minor version `this`: also what a node that starts over an
/// older floor raises it to.
pub fn lowest_floor_of(this: Minor) -> Minor {
    let before = this.previous();
    before.map_or(floor::OLDEST, |m| m.max(floor::OLDEST))
}

/// The floor the first writer of an app that holds nothing gives it (ADR
/// 0043, section 3): its first deploy, its first node, or a restore into it.
/// The lower of the writer's own version (`own`: the `wasmkeep` that deploys,
/// or the node that starts) and the lowest live version under the bucket
/// prefix, of every app (a new app has no node of its own yet, and the nodes
/// that will serve it are most likely those that serve the others), and never
/// below [`floor::OLDEST`]: a node below it is shut out of the new app, where
/// it could lose nothing.
pub fn deploy_floor<'a>(
    own: Minor,
    live_on_prefix: impl IntoIterator<Item = &'a NodeInfo>,
) -> Minor {
    live_on_prefix
        .into_iter()
        .map(|n| Minor::of_node_version(&n.version).unwrap_or(floor::OLDEST))
        .fold(own, Minor::min)
        .max(floor::OLDEST)
}

/// What [`too_old`] found of an app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Age {
    /// Its floor, as read last.
    pub floor: Option<Minor>,
    /// Why this version does not take the app over; `None`: it does, or the
    /// app holds nothing and its next writer raises the floor.
    pub too_old: Option<String>,
}

/// Why this version does not take `tenant/app` over (ADR 0043, section 5):
/// its floor (`found`, as read) is below [`floor::OLDEST`] or absent, and it
/// has a registered node or anything under `state/<tenant>/<app>/`, which a
/// version whose forms this one may not read wrote. `None`: its floor is high
/// enough, or it holds nothing (a deploy at most), and its next writer raises
/// the floor ([`born_finalized`]).
///
/// An object under `nodes/` that does not decode counts as a node of the app:
/// it cannot be shown to be another's. So do its tenant's actors in the layout
/// from before 0.4.0.
///
/// # Errors
/// The bucket did not answer: nothing is concluded.
#[cfg(feature = "object-store")]
pub async fn too_old(
    bucket: &crate::object_store::ObjectStoreBucket,
    tenant: &str,
    app: &str,
    found: Option<Minor>,
) -> Result<Age, BucketError> {
    if floor::in_force(found) >= floor::OLDEST {
        return Ok(Age {
            floor: found,
            too_old: None,
        });
    }
    let listed = list_nodes(bucket).await?;
    holds(bucket, &format!("{tenant}/{app}"), found, &listed, None).await
}

/// [`too_old`] for an app below the oldest floor, among the nodes `listed`. A
/// starting node (`own`, its id and version) leaves out what is under its own
/// id, which its start check watches, unless that names an older version.
///
/// `found` was read before the rest: the app's first node may have raised the
/// floor since, and written its lease or an actor. So the floor is read again
/// before anything is said to be too old.
#[cfg(feature = "object-store")]
async fn holds(
    bucket: &crate::object_store::ObjectStoreBucket,
    served: &str,
    found: Option<Minor>,
    listed: &Listed,
    own: Option<(&str, Minor)>,
) -> Result<Age, BucketError> {
    let own_key = own.map(|(id, _)| format!("{NODES_PREFIX}{id}"));
    let mine = |n: &NodeInfo| {
        own.is_some_and(|(id, this)| {
            n.id == id && Minor::of_node_version(&n.version).is_some_and(|v| v >= this)
        })
    };
    let registered: Vec<&NodeInfo> = listed
        .nodes
        .iter()
        .filter(|n| serves(n, served) && !mine(n))
        .collect();
    let nodes: Vec<&str> = registered.iter().map(|n| n.id.as_str()).collect();
    let unread: Vec<&str> = (listed.unread.iter().map(|(key, _)| key.as_str()))
        .filter(|key| own_key.as_deref() != Some(*key))
        .collect();
    let what = if !nodes.is_empty() {
        format!(
            "it has registered nodes ({}; `wasmkeep cluster forget ID` removes a released one that will \
             not come back)",
            nodes.join(", ")
        )
    } else if !unread.is_empty() {
        format!(
            "it has maybe a node of a version that this one cannot read ({})",
            unread.join(", ")
        )
    } else if bucket.any_key(&format!("state/{served}")).await? {
        "it has actors in the bucket".to_owned()
    } else if let Some(at) = {
        let tenant = served.split('/').next().unwrap_or(served);
        crate::legacy_layout::unmigrated(bucket, tenant).await?
    } {
        format!("its tenant has actors in the layout from before 0.4.0 ({at})")
    } else {
        return Ok(Age {
            floor: found,
            too_old: None,
        });
    };
    let (oldest, through) = (floor::OLDEST, floor::THROUGH);
    if let Ok(now) = read_floor(bucket, served).await?
        && floor::in_force(now) >= oldest
    {
        return Ok(Age {
            floor: now,
            too_old: None,
        });
    }
    let on_oldest = |n: &&NodeInfo| Minor::of_node_version(&n.version).is_some_and(|v| v >= oldest);
    let how = if registered.iter().any(on_oldest) {
        format!(
            "A node of {oldest} has served it: run `wasmkeep cluster upgrade finalize` with the \
             `wasmkeep` of {through}, then install this one again"
        )
    } else if !registered.is_empty()
        && oldest
            .previous()
            .is_some_and(|p| floor::in_force(found) < p)
    {
        // The version before this one refuses it too (`floor_from_below` there).
        format!(
            "{oldest} does not start it either beside those nodes. Go through each minor version \
             in turn, up to {through}: start it on each, and run `wasmkeep cluster upgrade \
             finalize` with that version's `wasmkeep`. Or, if those nodes are all released and \
             will not come back, forget each, start it once on {through} and finalize. Then \
             install this version again"
        )
    } else {
        format!(
            "Start it once on {through}, run `wasmkeep cluster upgrade finalize` with that \
             version's `wasmkeep`, then install this one again"
        )
    };
    let why = format!(
        "this version takes over an app from {oldest} on, and this app's upgrade floor is {} \
         and {what}. {how}",
        found.map_or_else(|| "not set".to_owned(), |f| f.to_string())
    );
    Ok(Age {
        floor: found,
        too_old: Some(why),
    })
}

/// A fresh app is born finalized (ADR 0043, section 3): the first writer into
/// an app that holds nothing gives it its floor ([`deploy_floor`]), by
/// conditional write, so a new app needs no `finalize`. `this` is the writer's
/// minor version; a heartbeat is live for `horizon_ms` at `now_ms`.
///
/// It holds nothing when it has no registered node and nothing under
/// `state/<tenant>/<app>/` ([`too_old`]). Not enough to make it one that ran:
/// a deploy (with `serve --app` a node always starts after one), a floor below
/// [`floor::OLDEST`] that an older version left, secrets set before the first
/// deploy, the uploads of a deploy that never finished. In such an app a node
/// of an older version could lose nothing. An app that has either, and a floor
/// that low, is not taken over; "no node registered" alone is no proof: one
/// whose leases were all removed with `cluster forget` still has its state.
///
/// After the write the nodes are listed again ([`Born::Late`]).
///
/// # Errors
/// The bucket did not answer: nothing is concluded.
#[cfg(feature = "object-store")]
pub async fn born_finalized(
    bucket: &crate::object_store::ObjectStoreBucket,
    tenant: &str,
    app: &str,
    by: FirstWriter<'_>,
    this: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Born, BucketError> {
    let key = floor::relative_key(tenant, app);
    let read = bucket.get(&key).await?;
    // An unreadable record is refused by whoever reads the floor.
    let Ok(found) = floor::decode_record(read.as_ref().map(|(body, _)| body.as_slice())) else {
        return Ok(Born::HasFloor);
    };
    let at = found.map(|record| record.floor);
    if floor::in_force(at) >= floor::OLDEST {
        return Ok(Born::HasFloor);
    }
    let served = format!("{tenant}/{app}");
    if bucket
        .get(&format!("apps/{served}/deleted"))
        .await?
        .is_some()
    {
        return Ok(Born::Deleted);
    }
    let own = match by {
        FirstWriter::Node(id) => Some((id, this)),
        FirstWriter::Deploy => None,
    };
    let listed = list_nodes(bucket).await?;
    if let Some(why) = holds(bucket, &served, at, &listed, own).await?.too_old {
        return Ok(Born::TooOld(why));
    }
    // One rule for both writers: never above the lowest version live
    // under the prefix, the writer itself left out. A node that is the
    // first of its app beside older nodes of other apps would otherwise
    // shut them out of it, as a deploy would.
    let own = own.map_or("", |(id, _)| id);
    let live = listed
        .nodes
        .iter()
        .filter(|n| n.id != own && is_live(n, now_ms, horizon_ms));
    let target = deploy_floor(this, live);
    // Its ownership records carry a head from the first on (ADR 0068, section 7). Before the
    // floor: an app at that floor is not left without because its writer stopped here.
    if target >= HISTORY_BY_RECORD_RELEASE {
        records_heads(bucket, tenant, app).await?;
    }
    let body = floor::encode_record(floor::Record {
        floor: target,
        ..found.unwrap_or(floor::Record::plain(target))
    });
    let written = match &read {
        Some((_, version)) => bucket.replace(&key, body, version).await,
        None => bucket.create(&key, body).await,
    };
    match written {
        Ok(_) => {}
        Err(BucketError::Conflict) => return Ok(Born::HasFloor),
        Err(e) => return Err(e),
    }
    // As `finalize` lists again after its write: a node of the app that
    // started between the listing above and the create never saw the
    // floor.
    match older_nodes(bucket, &served, target, own, now_ms, horizon_ms)
        .await?
        .not_stopped
    {
        None => Ok(Born::Created(target)),
        Some(nodes) => Ok(Born::Late {
            floor: target,
            nodes,
        }),
    }
}

/// Enables the recorded-head format of an app that holds nothing. What is there already
/// stays: whoever reads the setting refuses what it does not know.
#[cfg(feature = "object-store")]
async fn records_heads(
    bucket: &crate::object_store::ObjectStoreBucket,
    tenant: &str,
    app: &str,
) -> Result<(), BucketError> {
    let key = crate::app_format::key("", tenant, app);
    let body = crate::app_format::ENABLED_BODY.to_vec();
    match bucket.create(&key, body).await {
        Ok(_) | Err(BucketError::Conflict) => Ok(()),
        Err(e) => Err(e),
    }
}

/// The registered nodes of an app below a floor ([`older_nodes`]), each
/// with its version.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Older {
    /// Those that are live or not stopped for sure: a lease still `live`
    /// (stale or not), or one fenced too recently.
    pub not_stopped: Option<String>,
    /// Those stopped for sure (`released`, or fenced for long enough):
    /// under the floor they cannot come back on their version.
    pub stopped: Option<String>,
}

/// One listing of `nodes/`: the nodes of `served` below `floor`, `own`
/// left out. What `finalize`, a first deploy and a whole-app restore ask
/// before and after a floor write.
///
/// # Errors
/// The bucket did not answer.
pub async fn older_nodes<D: Directory>(
    bucket: &D,
    served: &str,
    floor: Minor,
    own: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Older, BucketError> {
    let listed = assess(
        served,
        Ok(Some(floor)),
        &list_nodes(bucket).await?.nodes,
        now_ms,
        horizon_ms,
    );
    let (not_stopped, stopped): (Vec<&NodeVersion>, Vec<&NodeVersion>) = listed
        .nodes
        .iter()
        .filter(|n| n.id != own && n.older_than(floor))
        .partition(|n| n.live || !n.stopped());
    Ok(Older {
        not_stopped: (!not_stopped.is_empty()).then(|| named(&not_stopped)),
        stopped: (!stopped.is_empty()).then(|| named(&stopped)),
    })
}

/// The floor a whole-app restore raises its target's to (ADR 0043, section
/// 3, "A restore"); `None`: the target's (`existing`) is enough. An app's
/// floor is only ever raised, across a restore too: the target ends on the
/// higher of the floor it has and the floor the backup carries (`archived`).
/// The floor is the app's own: it is raised whatever the nodes of other apps
/// under the prefix run (as `finalize` does; [`shut_out`] names those it keeps
/// out of the app), but never above the restoring `wasmkeep` (`this`).
///
/// When both are below [`floor::OLDEST`], or absent (a backup made by an older
/// version, or of an app never finalized), the target gets the floor of a
/// first deploy ([`deploy_floor`]), so it never ends below what a node of this
/// version starts on. That the target holds nothing that needs its low floor
/// is the caller's to check ([`too_old`]).
///
/// # Errors
/// Why the restore is refused, and what to do.
pub fn restore_floor<'a>(
    this: Minor,
    existing: Result<Option<Minor>, floor::Unknown>,
    archived: Option<Minor>,
    live_on_prefix: impl IntoIterator<Item = &'a NodeInfo>,
) -> Result<Option<Minor>, String> {
    let existing = floor::in_force(existing.map_err(|e| {
        format!(
            "the target app's upgrade floor is unreadable ({} bytes); refusing to write",
            e.len
        )
    })?);
    let wanted = existing.max(floor::in_force(archived));
    if let Some(archived) = archived.filter(|a| *a > existing && this < *a) {
        return Err(format!(
            "this `wasmkeep` is older than the app in the backup: its upgrade was finalized at \
             {archived} and this is {this}. Restore with a `wasmkeep` of {archived} or later"
        ));
    }
    let wanted = if wanted < floor::OLDEST {
        deploy_floor(this, live_on_prefix)
    } else {
        wanted
    };
    Ok(Some(wanted).filter(|to| *to > existing))
}

/// The nodes among `live_on_prefix` that a floor of `floor` for the app
/// `served` keeps out of it: those of other apps on an older version, or
/// one that does not parse, each as `id (app, version)`. They keep
/// serving their own apps.
pub fn shut_out<'a>(
    floor: Minor,
    served: &str,
    live_on_prefix: impl IntoIterator<Item = &'a NodeInfo>,
) -> Vec<String> {
    live_on_prefix
        .into_iter()
        .filter(|n| !serves(n, served))
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < floor))
        .map(|n| format!("{} ({}, {})", n.id, n.app, n.version))
        .collect()
}

/// Raises `tenant/app`'s floor to `to` for a whole-app restore, by
/// conditional write and only upward ([`floor::raise`]). The caller
/// lists the nodes before and after ([`older_nodes`]).
///
/// # Errors
/// The record is unreadable, or the bucket did not answer.
pub async fn restore_raise<B: Bucket>(
    bucket: &B,
    tenant: &str,
    app: &str,
    to: Minor,
) -> Result<(), floor::RaiseError> {
    floor::raise(bucket, &floor::relative_key(tenant, app), to)
        .await
        .map(drop)
}

#[cfg(test)]
mod tests;
