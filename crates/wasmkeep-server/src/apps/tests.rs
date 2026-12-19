#![allow(clippy::unwrap_used)] // test code

use super::*;

fn two_classes() -> Manifest {
    Manifest {
        assets: None,
        previous: Some("abc".into()),
        classes: BTreeMap::from([
            ("chat".into(), "11".into()),
            ("counter".into(), "22".into()),
        ]),
        front: None,
        access: BTreeMap::new(),
        config: BTreeMap::new(),
        requires: BTreeMap::new(),
        expire: BTreeMap::new(),
        batched: std::collections::BTreeSet::new(),
        peer_held: std::collections::BTreeSet::new(),
        placing: Default::default(),
        limits: Default::default(),
        connections: BTreeMap::new(),
    }
}

/// An added class says its rule, and never a change from a rule it
/// never had (`access x: open -> internal` for a class just added).
#[test]
fn an_added_class_says_its_rule() {
    let before = two_classes();
    let mut after = two_classes();
    for class in ["pub", "priv", "some"] {
        after.classes.insert(class.into(), "33".into());
    }
    after.access.insert("pub".into(), "open".into());
    let mut rules = AccessRules::default();
    rules.replace("priv", "internal").unwrap();
    rules.replace("some", "existing:lobby").unwrap();
    rules.replace("chat", "existing").unwrap();
    let settings = Settings {
        access: rules,
        config: BTreeMap::new(),
    };
    let diff = Diff::between(Some((&before, &Settings::default())), (&after, &settings));
    let lines = diff.lines();
    for want in [
        "class priv: added (internal)",
        "class pub: added (open)",
        "class some: added (existing:lobby)",
        "access chat: open -> existing",
    ] {
        assert!(lines.contains(&want.to_owned()), "{want}: {lines:?}");
    }
    assert!(
        !lines.iter().any(|l| l.starts_with("access priv")
            || l.starts_with("access some")
            || l.starts_with("access pub")),
        "{lines:?}"
    );
    assert_eq!(diff.added_rule("priv"), "internal");
    assert_eq!(diff.added_rule("pub"), "open");
    // A first deploy: every class is added, with its rule.
    let diff = Diff::between(None, (&after, &settings));
    assert!(
        diff.lines()
            .contains(&"class chat: added (existing)".to_owned()),
        "{:?}",
        diff.lines()
    );
    assert!(diff.rules.is_empty(), "{:?}", diff.rules);
}

#[test]
fn required_names_are_part_of_the_version_and_strict() {
    let mut m = two_classes();
    m.requires.insert(
        "chat".into(),
        std::collections::BTreeSet::from(["TOKEN".into(), "KEY".into()]),
    );
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 2\n"), "{text}");
    assert!(
        text.contains("requires chat KEY\nrequires chat TOKEN\n"),
        "{text}"
    );
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    assert_ne!(m.version_id(), two_classes().version_id());
    for bad in ["requires chat 1BAD", "requires nope TOKEN", "requires chat"] {
        let text = format!("wasmkeep-manifest 2\nclass chat 11\n{bad}\n");
        assert_eq!(Manifest::parse(&text), None, "{bad}");
    }
    // Format 1 never carries them.
    assert_eq!(
        Manifest::parse("wasmkeep-manifest 1\nclass chat 11\nrequires chat TOKEN\n"),
        None
    );
}

#[test]
fn manifests_round_trip() {
    let m = two_classes();
    assert_eq!(Manifest::parse(&m.format()), Some(m));
    assert_eq!(Manifest::parse("something else"), None);
}

#[test]
fn a_manifest_without_rules_or_config_is_written_as_before() {
    let m = two_classes();
    assert_eq!(
        m.format(),
        "wasmkeep-manifest 1\nprevious abc\nclass chat 11\nclass counter 22\n"
    );
    // A first deploy without rules gets the id it had before ADR 0013
    // (computed independently: `printf ... | sha256sum`); later ones
    // add the version they replaced.
    let first = Manifest {
        assets: None,
        previous: None,
        ..m.clone()
    };
    assert_eq!(first.version_id(), "a6d0b3dd3883b630");
    assert_eq!(
        m.version_id(),
        hex(&Sha256::digest(
            b"class chat 11\nclass counter 22\nprevious abc\n"
        ))[..16]
    );
}

#[test]
fn the_version_it_replaced_is_part_of_the_id() {
    let after_a = Manifest {
        assets: None,
        previous: Some("aaaa".into()),
        ..two_classes()
    };
    let after_b = Manifest {
        assets: None,
        previous: Some("bbbb".into()),
        ..two_classes()
    };
    assert_eq!(after_a.identity(), after_b.identity());
    assert_ne!(after_a.version_id(), after_b.version_id());
}

#[test]
fn current_reads_the_marker_and_old_readers_would_refuse_it() {
    let plain = Current::parse(b"abc 7\n").unwrap();
    assert!(!plain.marked);
    assert_eq!(plain.format(), "abc 7\n");
    let marked = Current::parse(b"abc 8 2\n").unwrap();
    assert!(marked.marked);
    assert_eq!(marked.format(), "abc 8 2\n");
    assert!(!marked.rooted && !plain.rooted);
    // Token 3 (ADR 0022): marked, and the app's state under its root.
    let rooted = Current::parse(b"abc 9 3\n").unwrap();
    assert!(rooted.marked && rooted.rooted);
    assert_eq!(rooted.format(), "abc 9 3\n");
    assert_eq!(Current::parse(b"abc 8 4"), None);
    assert_eq!(Current::parse(b"abc 8 2 x"), None);
    assert_eq!(Current::parse(b"abc 8 3 x"), None);
    // What `current` was read with before ADR 0013: exactly two fields.
    let old = |t: &str| t.split_whitespace().count() == 2;
    assert!(old(&plain.format()) && !old(&marked.format()));
    // And before 0.4.0: two fields, or a third that is `2` only.
    let before_0_4 = |t: &str| {
        let parts: Vec<&str> = t.split_whitespace().collect();
        parts.len() == 2 || (parts.len() == 3 && parts[2] == "2")
    };
    assert!(before_0_4(&marked.format()) && !before_0_4(&rooted.format()));
}

#[test]
fn config_objects_are_canonical_and_read_back_unchanged() {
    let vars = crate::env::parse(
        "# a comment\n# TOKEN=commented-out\nZ = 'last'\nA=it's\nQ=\"quoted\"\nE=\nS=' spaced '\n",
    )
    .unwrap();
    let text = format_config(&vars);
    assert_eq!(text, "A='it's'\nE=''\nQ='quoted'\nS=' spaced '\nZ='last'\n");
    assert!(!text.contains("TOKEN"));
    assert_eq!(parse_config(text.as_bytes()).unwrap(), vars);
    let odd = Vars::from([
        ("D".to_owned(), "\"both\"".to_owned()),
        ("T".to_owned(), "a\tb".to_owned()),
        ("O".to_owned(), "'".to_owned()),
    ]);
    assert_eq!(parse_config(format_config(&odd).as_bytes()).unwrap(), odd);
}

#[test]
fn version_debug_shows_no_value() {
    let v = Version {
        assets: None,
        classes: vec![("c".into(), vec![0; 3])],
        access: AccessRules::default(),
        config: BTreeMap::from([(
            "c".to_owned(),
            Vars::from([("URL".to_owned(), "https://hidden.test".to_owned())]),
        )]),
        requires: BTreeMap::new(),
        expire: BTreeMap::new(),
        batched: std::collections::BTreeSet::new(),
        peer_held: std::collections::BTreeSet::new(),
        placing: Default::default(),
        limits: Default::default(),
        front: None,
        connections: BTreeMap::new(),
    };
    let shown = format!("{v:?}");
    assert!(
        shown.contains("URL") && !shown.contains("hidden"),
        "{shown}"
    );
}

#[test]
fn assets_format_7_round_trip_and_legacy_identity() {
    let old = two_classes();
    let text = format!(
        "wasmkeep-manifest 7\nclass chat 11\nclass counter 22\nassets {}\n",
        "a".repeat(64)
    );
    let m = Manifest::parse(&text).expect("format 7 with assets must parse");
    assert_eq!(m.format(), text);
    assert_ne!(m.version_id(), old.version_id());
    assert!(Manifest::parse(&text.replace("manifest 7", "manifest 6")).is_none());
    assert!(Manifest::parse(&(text.clone() + &format!("assets {}\n", "a".repeat(64)))).is_none());
    assert!(Manifest::parse("wasmkeep-manifest 7\nclass chat 11\n").is_none());
    assert_eq!(Manifest::parse(&old.format()), Some(old));
}

#[test]
fn rules_and_config_make_format_2_and_a_new_version() {
    let mut m = two_classes();
    m.access
        .insert("chat".into(), "existing:main,room 1".into());
    m.config.insert("counter".into(), "33".into());
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 2\n"), "{text}");
    assert!(
        text.contains("\naccess chat existing:main,room 1\n"),
        "{text}"
    );
    assert!(text.contains("\nconfig counter 33\n"), "{text}");
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    assert_ne!(m.version_id(), two_classes().version_id());
    let mut config_only = two_classes();
    config_only.config = m.config.clone();
    assert_ne!(config_only.version_id(), two_classes().version_id());
    assert_ne!(config_only.version_id(), m.version_id());
}

#[test]
fn manifests_with_unknown_or_inconsistent_lines_are_refused() {
    let base = "wasmkeep-manifest 2\nclass chat 11\n";
    for bad in [
        // A format after this version's (8, ADR 0043).
        "wasmkeep-manifest 9\nclass chat 11\n".to_owned(),
        format!("{base}secret chat 11\n"),
        // Idle limits (ADR 0028): format 4 only, a known class, once,
        // between an hour and the longest.
        format!("{base}expire chat 3600\n"),
        "wasmkeep-manifest 3\nclass chat 11\nexpire chat 3600\n".to_owned(),
        "wasmkeep-manifest 4\nclass chat 11\nexpire other 3600\n".to_owned(),
        "wasmkeep-manifest 4\nclass chat 11\nexpire chat 3599\n".to_owned(),
        "wasmkeep-manifest 4\nclass chat 11\nexpire chat 7d\n".to_owned(),
        "wasmkeep-manifest 4\nclass chat 11\nexpire chat 3600\nexpire chat 7200\n".to_owned(),
        format!("{base}access other existing\n"),
        format!("{base}config other 33\n"),
        format!("{base}access chat closed\n"),
        format!("{base}access chat open\n"),
        format!("{base}access chat existing:b,a\n"),
        format!("{base}access chat internal:main\n"),
        format!("{base}config chat 33 extra\n"),
        // Format 1 never has rules or configuration.
        "wasmkeep-manifest 1\nclass chat 11\naccess chat existing\n".to_owned(),
        "wasmkeep-manifest 1\nclass chat 11\nconfig chat 33\n".to_owned(),
    ] {
        assert_eq!(Manifest::parse(&bad), None, "{bad}");
    }
}

#[test]
fn a_batched_class_makes_format_5_and_reads_back() {
    // ADR 0034, section 15: without a batched class, the version keeps
    // its format, bytes and id (strict is written as absence).
    let mut m = two_classes();
    let before = (m.format(), m.version_id());
    m.batched.insert("chat".into());
    assert_eq!(m.format_number(), 5);
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 5\n"), "{text}");
    assert!(text.ends_with("writes chat batched\n"), "{text}");
    assert_ne!(m.version_id(), before.1);
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // With everything formats 2 to 4 carry: all of it reads back.
    m.front = Some("ff".into());
    m.access.insert("counter".into(), "open".into());
    m.config.insert("chat".into(), "cc".into());
    m.requires.insert(
        "chat".into(),
        std::collections::BTreeSet::from(["KEY".into()]),
    );
    m.expire.insert("chat".into(), 7 * 86_400);
    m.batched.insert("counter".into());
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 5\n"), "{text}");
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    let mut m = two_classes();
    m.batched.insert("chat".into());
    m.batched.clear();
    assert_eq!((m.format(), m.version_id()), before);
}

#[test]
fn writes_lines_are_refused_where_they_do_not_belong() {
    let ok = "wasmkeep-manifest 5\nclass chat 11\nwrites chat batched\n";
    assert!(Manifest::parse(ok).is_some());
    for bad in [
        // Strict is never written: absence says it.
        "wasmkeep-manifest 5\nclass chat 11\nwrites chat strict\n",
        "wasmkeep-manifest 5\nclass chat 11\nwrites chat gated\n",
        "wasmkeep-manifest 5\nclass chat 11\nwrites chat\n",
        "wasmkeep-manifest 5\nclass chat 11\nwrites chat batched extra\n",
        // A known class, once.
        "wasmkeep-manifest 5\nclass chat 11\nwrites nope batched\n",
        "wasmkeep-manifest 5\nclass chat 11\nwrites chat batched\nwrites chat batched\n",
        "wasmkeep-manifest 5\nclass chat 11\nwrites _front batched\n",
        // Not before format 5: a reader of format 4 stays as it was.
        "wasmkeep-manifest 4\nclass chat 11\nwrites chat batched\n",
        "wasmkeep-manifest 1\nclass chat 11\nwrites chat batched\n",
        // A format this version does not know.
        "wasmkeep-manifest 9\nclass chat 11\n",
    ] {
        assert_eq!(Manifest::parse(bad), None, "{bad}");
    }
    // Format 5 keeps the rules of the formats below it.
    for bad in [
        "wasmkeep-manifest 5\nclass chat 11\nexpire chat 1\nwrites chat batched\n",
        "wasmkeep-manifest 5\nclass chat 11\naccess nope open\nwrites chat batched\n",
    ] {
        assert_eq!(Manifest::parse(bad), None, "{bad}");
    }
}

/// ADR 0043, section 2: a per-class placement key makes format 8, the
/// first behind the upgrade floor. Without one the version keeps its
/// format, bytes and id, so a node of 0.8 still reads it.
#[test]
fn a_placement_key_makes_format_8_and_reads_back() {
    use wasmkeep_cluster::placement::APART_NONE;
    let mut m = two_classes();
    let before = (m.format(), m.version_id());
    assert_eq!(m.format_number(), 1);
    m.placing.apart.insert("chat".into(), "counter".into());
    assert_eq!(m.format_number(), 8);
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 8\n"), "{text}");
    assert!(text.ends_with("apart chat counter\n"), "{text}");
    assert_ne!(m.version_id(), before.1);
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // `spread` alone makes it too, on or off.
    for on in [true, false] {
        let mut m = two_classes();
        m.placing.spread.insert("counter".into(), on);
        let text = m.format();
        assert!(text.starts_with("wasmkeep-manifest 8\n"), "{text}");
        let line = if on {
            "spread counter on\n"
        } else {
            "spread counter off\n"
        };
        assert!(text.ends_with(line), "{text}");
        assert_eq!(Manifest::parse(&text), Some(m));
    }
    // `-`: apart from nothing. With everything the formats below carry.
    m.placing.apart.clear();
    m.placing.apart.insert("counter".into(), APART_NONE.into());
    m.placing.spread.insert("chat".into(), true);
    m.batched.insert("chat".into());
    m.expire.insert("chat".into(), 7 * 86_400);
    m.assets = Some("a".repeat(64));
    m.limits.insert(
        "login".into(),
        limits::Policy::parse("POST /login", "ip", None, "5/s", 10).unwrap(),
    );
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 8\n"), "{text}");
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // The keys removed: the format the rest of the version needs.
    m.placing = Default::default();
    assert_eq!(m.format_number(), 7);
    let mut m = two_classes();
    m.placing.spread.insert("chat".into(), true);
    m.placing = Default::default();
    assert_eq!((m.format(), m.version_id()), before);
}

#[test]
fn placement_lines_are_refused_where_they_do_not_belong() {
    let eight = "wasmkeep-manifest 8\nclass chat 11\nclass room 22\nclass fan 33\n";
    for ok in [
        "apart chat room\n",
        "apart chat room\napart room chat\n",
        "apart chat -\n",
        "spread chat on\n",
        "spread chat off\napart fan room\n",
    ] {
        assert!(Manifest::parse(&format!("{eight}{ok}")).is_some(), "{ok}");
    }
    for bad in [
        // Another class of the version, or `-`; once per class.
        "apart chat chat\n",
        "apart chat nope\n",
        "apart nope chat\n",
        "apart chat\n",
        "apart chat room x\n",
        "apart chat -\napart chat -\n",
        // One pair per class.
        "apart chat room\napart fan room\n",
        "apart chat room\napart room -\n",
        // `on` or `off`, a class of the version, once.
        "spread chat\n",
        "spread chat yes\n",
        "spread nope on\n",
        "spread chat on\nspread chat off\n",
        // One rule per class.
        "apart chat room\nspread chat on\n",
        "apart chat room\nspread room on\n",
        // Format 8 says it for a placement line.
        "",
    ] {
        assert_eq!(Manifest::parse(&format!("{eight}{bad}")), None, "{bad}");
    }
    // Not before format 8: an older reader never meets one.
    for line in ["apart chat -\n", "spread chat on\n"] {
        let five = format!("wasmkeep-manifest 5\nclass chat 11\n{line}");
        assert_eq!(Manifest::parse(&five), None, "{five}");
        let assets = format!("assets {}\n", "a".repeat(64));
        let seven = format!("wasmkeep-manifest 7\nclass chat 11\n{assets}{line}");
        assert_eq!(Manifest::parse(&seven), None, "{seven}");
        assert!(Manifest::parse(&seven.replace("manifest 7", "manifest 8")).is_some());
    }
}

/// A live heartbeat of a node of `version` serving `default/shop` with
/// these words.
pub(super) async fn heartbeat_of(
    store: &Arc<dyn ObjectStore>,
    id: &str,
    version: &str,
    words: &str,
) {
    let body = format!(
        "wasmkeep-node 3\nlive test\n{}\n{id}\nhttp://10.0.0.9:8080\n{version}\ndefault/shop\n\n\nserving\nsecrets\n{words}\n",
        crate::alarm::now_ms_i64()
    );
    store
        .put(
            &format!("nodes/{id}").as_str().into(),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
}

/// Format 8 goes through the one gate (ADR 0043, section 2), both halves:
/// the app's floor at 0.9 or above, and every live node at 0.9 or later
/// announcing `apart`. The writer is a `wasmkeep` of 0.9, whatever this
/// build's version.
#[tokio::test]
async fn format_8_needs_the_floor_and_apart_on_every_live_node() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let nine = Minor { major: 0, minor: 9 };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop").as_version(nine);
    let mut m = two_classes();
    m.placing.apart.insert("chat".into(), "counter".into());
    let every = "take front handoff ends flush rate_limits assets blobs";
    let with = format!("{every} apart");
    let set_floor = async |at: Minor| {
        store
            .put(
                &"formats/default/shop/floor".into(),
                floor::encode(at).into(),
            )
            .await
            .unwrap();
    };

    // No floor (what 0.8 means), then a floor at 0.8: the upgrade is not
    // finalized, whatever the nodes announce.
    heartbeat_of(&store, "n", "0.9.0", &with).await;
    for floor in [None, Some(Minor { major: 0, minor: 8 })] {
        if let Some(at) = floor {
            set_floor(at).await;
        }
        let e = app.check_readers(&m).await.unwrap_err().to_string();
        assert!(
            e.contains("wasmkeep-manifest 8 needs every node at 0.9")
                && e.contains("cluster upgrade finalize"),
            "{e}"
        );
    }
    set_floor(nine).await;
    app.check_readers(&m).await.unwrap();
    // A live node of 0.8.1 that started while the floor was written.
    heartbeat_of(&store, "old", "0.8.1", every).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("old (0.8.1)"), "{e}");
    // A node of 0.9 that does not announce the word.
    heartbeat_of(&store, "old", "0.9.0", every).await;
    let e = app.check_readers(&m).await.unwrap_err();
    assert!(
        matches!(&e, DeployError::NodesWithoutApart { nodes, .. } if nodes == "old"),
        "{e}"
    );
    assert!(e.to_string().contains("manifest format 8"), "{e}");
    // Every live node announces it: written.
    heartbeat_of(&store, "old", "0.9.0", &with).await;
    app.check_readers(&m).await.unwrap();
    // Without the keys the version is not format 8, and the wordless node
    // reads it as before.
    heartbeat_of(&store, "old", "0.9.0", every).await;
    app.check_readers(&two_classes()).await.unwrap();
    // This build's own `wasmkeep`: accepted exactly when it is 0.9 or
    // later, the version that introduced the format. The live nodes run
    // this build's version too, so the writer is within one minor version
    // of each (ADR 0043) whatever this build's minor version is.
    heartbeat_of(&store, "n", crate::VERSION, &with).await;
    heartbeat_of(&store, "old", crate::VERSION, &with).await;
    let own = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    assert_eq!(own.check_readers(&m).await.is_ok(), this >= nine);
}

/// A live heartbeat of a node serving `default/shop` with these words,
/// at this build's version (a writer refuses beside a live node more than
/// one minor version away, ADR 0043).
pub(super) async fn heartbeat(store: &Arc<dyn ObjectStore>, id: &str, words: &str) {
    let body = format!(
        "wasmkeep-node 3\nlive test\n{}\n{id}\nhttp://10.0.0.9:8080\n{}\ndefault/shop\n\n\nserving\nsecrets\n{words}\n",
        crate::alarm::now_ms_i64(),
        crate::VERSION
    );
    store
        .put(
            &format!("nodes/{id}").as_str().into(),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
}

/// Format 5 needs `flush` and inherits the reader checks of formats 4
/// (`ends`) and 3 (`front`), even without an idle limit or a front.
#[tokio::test]
async fn format_5_needs_flush_and_every_word_below_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let mut m = two_classes();
    m.batched.insert("chat".into());
    app.check_readers(&m).await.unwrap();
    heartbeat(&store, "n", "take front handoff ends flush").await;
    app.check_readers(&m).await.unwrap();
    heartbeat(&store, "n", "take front handoff ends").await;
    let e = app.check_readers(&m).await.unwrap_err();
    assert!(
        matches!(&e, DeployError::NodesWithoutFlush { nodes, .. } if nodes == "n"),
        "{e}"
    );
    assert!(e.to_string().contains("manifest format 5"), "{e}");
    heartbeat(&store, "n", "take front handoff flush").await;
    let e = app.check_readers(&m).await.unwrap_err();
    assert!(matches!(e, DeployError::NodesWithoutEnds { .. }), "{e}");
    heartbeat(&store, "n", "take handoff ends flush").await;
    let e = app.check_readers(&m).await.unwrap_err();
    assert!(matches!(e, DeployError::NodesWithoutFront { .. }), "{e}");
    // Strict classes only: format 1, read by every node as before.
    heartbeat(&store, "n", "take").await;
    app.check_readers(&two_classes()).await.unwrap();
}

#[test]
fn rate_limits_manifest_identity_and_legacy_bytes() {
    let mut m = two_classes();
    let old = (m.format(), m.version_id());
    m.limits.insert(
        "login".into(),
        limits::Policy::parse("POST /login", "ip", None, "5/s", 10).unwrap(),
    );
    assert_eq!(m.format_number(), 6);
    assert_eq!(Manifest::parse(&m.format()), Some(m.clone()));
    assert_ne!(m.version_id(), old.1);
    for bad in [
        m.format().replace("manifest 6", "manifest 5"),
        format!("{}limit login POST /login ip 5/s 10\n", m.format()),
        m.format().replace("5/s", "0/s"),
    ] {
        assert!(Manifest::parse(&bad).is_none(), "{bad}");
    }
    m.limits.clear();
    assert_eq!((m.format(), m.version_id()), old);
}

#[tokio::test]
async fn rate_limits_require_capable_readers() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let mut m = two_classes();
    m.limits.insert(
        "login".into(),
        limits::Policy::parse("/login", "ip", None, "1/s", 1).unwrap(),
    );
    heartbeat(&store, "old", "take front ends flush").await;
    assert!(
        app.check_readers(&m)
            .await
            .unwrap_err()
            .to_string()
            .contains("rate_limits")
    );
    heartbeat(&store, "old", "take front ends flush rate_limits").await;
    app.check_readers(&m).await.unwrap();
}

#[test]
fn modes_of_writes_parse_and_print() {
    for w in [Writes::Strict, Writes::Batched, Writes::PeerHeld] {
        assert_eq!(Writes::parse(w.as_str()), Ok(w));
    }
    assert_eq!(Writes::PeerHeld.as_str(), "peer-held");
    assert_eq!(Writes::default(), Writes::Strict);
    assert!(
        Writes::parse("gated")
            .unwrap_err()
            .contains("strict, batched, peer-held")
    );
}

/// ADR 0046: a `peer-held` class makes format 9 and reads back; without
/// one the version keeps its format, bytes and id, whatever else it has.
#[test]
fn a_peer_held_class_makes_format_9_and_reads_back() {
    let mut m = two_classes();
    let before = (m.format(), m.version_id());
    m.peer_held.insert("counter".into());
    assert_eq!(m.format_number(), 9);
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 9\n"), "{text}");
    assert!(text.ends_with("writes counter peer-held\n"), "{text}");
    assert_ne!(m.version_id(), before.1);
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // Beside every line formats 2 to 8 carry.
    m.batched.insert("chat".into());
    m.expire.insert("chat".into(), 7 * 86_400);
    m.placing.apart.insert("chat".into(), "counter".into());
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 9\n"), "{text}");
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    let mut m = two_classes();
    m.peer_held.insert("counter".into());
    m.peer_held.clear();
    assert_eq!((m.format(), m.version_id()), before);
    // A version 8 manifest keeps its number and id.
    let mut eight = two_classes();
    eight.placing.spread.insert("chat".into(), true);
    assert_eq!(eight.format_number(), 8);
}

#[test]
fn peer_held_lines_are_refused_where_they_do_not_belong() {
    let ok = "wasmkeep-manifest 9\nclass chat 11\nwrites chat peer-held\n";
    assert!(Manifest::parse(ok).is_some());
    for bad in [
        // Below format 9.
        "wasmkeep-manifest 8\nclass chat 11\nspread chat on\nwrites chat peer-held\n",
        "wasmkeep-manifest 5\nclass chat 11\nwrites chat peer-held\n",
        // Format 9 says it for a `peer-held` class.
        "wasmkeep-manifest 9\nclass chat 11\n",
        "wasmkeep-manifest 9\nclass chat 11\nwrites chat batched\n",
        // Twice, both modes, an unknown class.
        "wasmkeep-manifest 9\nclass chat 11\nwrites chat peer-held\nwrites chat peer-held\n",
        "wasmkeep-manifest 9\nclass chat 11\nwrites chat peer-held\nwrites chat batched\n",
        "wasmkeep-manifest 9\nclass chat 11\nwrites other peer-held\n",
        "wasmkeep-manifest 10\nclass chat 11\nwrites chat peer-held\n",
    ] {
        assert_eq!(Manifest::parse(bad), None, "{bad}");
    }
}

/// ADR 0046: a deploy of a `peer-held` class is refused beside a live
/// node without `witness` (named, a 0.11 node and a 0.12 node that does
/// not announce it alike), then below the floor at 0.12, then on an app
/// that writes version 1 ownership records, each naming what to do; it
/// is accepted once all three hold. The writer is a `wasmkeep` of 0.12.
#[tokio::test]
async fn format_9_names_the_node_the_floor_and_the_format() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let twelve = Minor {
        major: 0,
        minor: 12,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop").as_version(twelve);
    let mut m = two_classes();
    m.peer_held.insert("counter".into());
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head";
    let with = format!("{every} witness");
    let set_floor = async |at: Minor| {
        store
            .put(
                &"formats/default/shop/floor".into(),
                floor::encode(at).into(),
            )
            .await
            .unwrap();
    };
    set_floor(Minor {
        major: 0,
        minor: 11,
    })
    .await;
    heartbeat_of(&store, "n", "0.12.0", &with).await;
    // Beside a node of 0.11: named, though the floor blocks too.
    heartbeat_of(&store, "old", "0.11.0", every).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("old (0.11.0)") && e.contains("Upgrade each to 0.12") && e.contains("witness"),
        "{e}"
    );
    // A node of 0.12 without the word.
    heartbeat_of(&store, "old", "0.12.0", every).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("old (0.12.0)") && e.contains("cluster listener") && e.contains("--no-witness"),
        "{e}"
    );
    // Every node new: the floor and the finalize.
    heartbeat_of(&store, "old", "0.12.0", &with).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("upgrade floor at 0.12, and it is 0.11")
            && e.contains("cluster upgrade finalize"),
        "{e}"
    );
    // Finalized, version 1 records: `app format --enable`.
    set_floor(twelve).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("wasmkeep app format --enable"), "{e}");
    // Unreadable setting: refused.
    store
        .put(
            &"formats/default/shop/recorded-head".into(),
            b"junk".to_vec().into(),
        )
        .await
        .unwrap();
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("unreadable"), "{e}");
    store
        .put(
            &"formats/default/shop/recorded-head".into(),
            wasmkeep_cluster::app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    app.check_readers(&m).await.unwrap();
    // Without the line the version is not format 9: the wordless node
    // reads it as before.
    heartbeat_of(&store, "old", "0.12.0", every).await;
    app.check_readers(&two_classes()).await.unwrap();
}

#[test]
fn an_idle_limit_makes_format_4_and_reads_back() {
    // ADR 0028: without a limit, the version keeps its bytes and id.
    let mut m = two_classes();
    let before = (m.format(), m.version_id());
    m.expire.insert("chat".into(), 7 * 86_400);
    assert_eq!(m.format_number(), 4);
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 4\n"), "{text}");
    assert!(text.ends_with("expire chat 604800\n"), "{text}");
    assert_ne!(m.version_id(), before.1);
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    m.expire.clear();
    assert_eq!((m.format(), m.version_id()), before);
}

#[test]
fn a_version_with_rules_but_no_front_is_written_as_before() {
    // Format 2, byte for byte and id for id, as before ADR 0023
    // (the id computed independently: `printf ... | sha256sum`).
    let mut m = two_classes();
    m.access
        .insert("chat".into(), "existing:main,room 1".into());
    m.config.insert("counter".into(), "33".into());
    m.requires.insert(
        "chat".into(),
        std::collections::BTreeSet::from(["TOKEN".into()]),
    );
    assert_eq!(
        m.format(),
        "wasmkeep-manifest 2\nprevious abc\nclass chat 11\nclass counter 22\n\
         access chat existing:main,room 1\nconfig counter 33\nrequires chat TOKEN\n"
    );
    assert_eq!(m.version_id(), "f6d159f826d96085");
}

fn with_front() -> Manifest {
    let mut m = two_classes();
    m.front = Some("44".into());
    m.access.insert("chat".into(), "existing".into());
    m.config.insert(FRONT.into(), "55".into());
    m.config.insert("counter".into(), "33".into());
    m.requires.insert(
        FRONT.into(),
        std::collections::BTreeSet::from(["SESSION_KEY".into()]),
    );
    m
}

#[test]
fn a_front_makes_format_3_and_a_new_version() {
    let m = with_front();
    let text = m.format();
    assert_eq!(
        text,
        "wasmkeep-manifest 3\nprevious abc\nclass chat 11\nclass counter 22\n\
         front main 44\naccess chat existing\nconfig _front 55\nconfig counter 33\n\
         requires _front SESSION_KEY\n"
    );
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // The front line is part of the identity: a deploy changing only
    // the front gets a new id.
    let other = Manifest {
        front: Some("45".into()),
        ..m.clone()
    };
    assert_ne!(other.version_id(), m.version_id());
    let mut none = m.clone();
    none.front = None;
    none.config.remove(FRONT);
    none.requires.clear();
    assert_eq!(none.format_number(), 2);
    assert_ne!(none.version_id(), m.version_id());
    // A front alone, no class.
    let alone = Manifest {
        assets: None,
        previous: None,
        classes: BTreeMap::new(),
        front: Some("44".into()),
        access: BTreeMap::new(),
        config: BTreeMap::new(),
        requires: BTreeMap::new(),
        expire: BTreeMap::new(),
        batched: std::collections::BTreeSet::new(),
        peer_held: std::collections::BTreeSet::new(),
        placing: Default::default(),
        limits: Default::default(),
        connections: BTreeMap::new(),
    };
    assert_eq!(alone.format(), "wasmkeep-manifest 3\nfront main 44\n");
    assert_eq!(Manifest::parse(&alone.format()), Some(alone));
}

#[test]
fn format_3_says_open_and_earlier_formats_do_not() {
    // The project file writes every class's rule (ADR 0021).
    let text = "wasmkeep-manifest 3\nclass chat 11\naccess chat open\n";
    let m = Manifest::parse(text).unwrap();
    assert_eq!(m.access.get("chat").map(String::as_str), Some("open"));
    assert_eq!(m.format(), text, "read back as written");
    for format in [1, 2] {
        let old = format!("wasmkeep-manifest {format}\nclass chat 11\naccess chat open\n");
        assert_eq!(Manifest::parse(&old), None, "{old}");
    }
}

#[test]
fn front_lines_are_refused_where_they_do_not_belong() {
    let v3 = "wasmkeep-manifest 3\nclass chat 11\n";
    let front = format!("{v3}front main 44\n");
    for bad in [
        // Not before format 3.
        "wasmkeep-manifest 2\nclass chat 11\nfront main 44\n".to_owned(),
        "wasmkeep-manifest 1\nclass chat 11\nfront main 44\n".to_owned(),
        // One front, named main.
        format!("{front}front main 45\n"),
        format!("{v3}front other 44\n"),
        format!("{v3}front main\n"),
        format!("{v3}front main 44 extra\n"),
        // The front's scope only beside a front line.
        format!("{v3}config _front 55\n"),
        format!("{v3}requires _front KEY\n"),
        "wasmkeep-manifest 2\nclass chat 11\nconfig _front 55\n".to_owned(),
        // No rule for the front, ever.
        format!("{front}access _front existing\n"),
        format!("{front}access _front open\n"),
        // `_front` is never a class.
        format!("{v3}class _front 66\n"),
        "wasmkeep-manifest 1\nclass _front 66\n".to_owned(),
        "wasmkeep-manifest 2\nclass _front 66\nconfig _front 55\n".to_owned(),
        // Open for a class the version does not have.
        format!("{v3}access other open\n"),
    ] {
        assert_eq!(Manifest::parse(&bad), None, "{bad}");
    }
    assert!(Manifest::parse(&format!("{front}config _front 55\nrequires _front KEY\n")).is_some());
}

#[test]
fn config_errors_never_show_a_value() {
    let e = parse_config(b"OK=1\nnot a line secret-value\n").unwrap_err();
    assert!(e.starts_with("2:"), "{e}");
    assert!(!e.contains("secret"), "{e}");
    let big = vec![b'#'; usize::try_from(crate::env::MAX_FILE).unwrap() + 1];
    assert!(parse_config(&big).is_err());
    assert!(parse_config(&[0xff, 0xfe]).is_err());
}

/// A local marker this node cannot read (here a directory where the
/// file should be; in production EMFILE, EIO, EACCES) is not a
/// mismatch: `still_ours` fails, and the follow loop retries, rather
/// than stopping the app and removing its local files. Only a missing
/// marker, or one with other bytes, says the app is no longer ours.
#[tokio::test]
async fn an_unreadable_local_marker_is_an_error_not_a_mismatch() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let local = tempfile::tempdir().unwrap();
    let marker = local.path().join(RECREATED_LOCAL);
    // No remote marker: the legacy app's files are kept.
    assert!(app.still_ours(local.path()).await.unwrap());
    app.put_once(RECREATED, b"one".to_vec()).await.unwrap();
    // Missing locally: recreated since this node prepared its files.
    assert!(!app.still_ours(local.path()).await.unwrap());
    std::fs::write(&marker, b"two").unwrap();
    assert!(!app.still_ours(local.path()).await.unwrap());
    std::fs::write(&marker, b"one").unwrap();
    assert!(app.still_ours(local.path()).await.unwrap());
    std::fs::remove_file(&marker).unwrap();
    std::fs::create_dir(&marker).unwrap();
    let read = app.still_ours(local.path()).await;
    assert!(
        matches!(&read, Err(DeployError::Local(why)) if why.contains(RECREATED_LOCAL)),
        "{read:?}"
    );
}

/// What a witness store is told of the app follows the `recreated` marker
/// alone. A restore writes `restored` when it is prepared, and may be
/// called off: it changes the epoch of the app's files, not the one a
/// store is told, so the store keeps what it holds. A node whose local
/// `recreated` marker differs from the bucket's has not served the app
/// since it was created again, and says so, once.
#[tokio::test]
async fn a_restore_prepared_or_called_off_does_not_change_the_witness_epoch() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let data = tempfile::tempdir().unwrap();
    let local = data.path().join("app");
    let (files, witness) = app.prepare_local_and_witness(&local).await.unwrap();
    assert!(!witness.recreated_since);
    // A restore is prepared: the files' epoch changes, the witness's not.
    app.put_once("restored", b"r1".to_vec()).await.unwrap();
    let (restored_files, restored) = app.prepare_local_and_witness(&local).await.unwrap();
    assert_ne!(restored_files, files);
    assert_eq!(restored.epoch, witness.epoch);
    assert!(!restored.recreated_since);
    // The app created again, with no local marker to compare: nothing is
    // known of what this node served. Its local files also go when a
    // restore fences the app, so a missing marker is not "not served".
    app.put_once(RECREATED, b"one".to_vec()).await.unwrap();
    let (_, first) = app.prepare_local_and_witness(&local).await.unwrap();
    assert_ne!(first.epoch, witness.epoch);
    assert!(!first.recreated_since);
    assert_eq!(first.evidence, None);
    // Created again once more: the local marker is there and differs.
    store
        .put(&app.path(RECREATED), b"two".to_vec().into())
        .await
        .unwrap();
    let (_, again) = app.prepare_local_and_witness(&local).await.unwrap();
    assert_ne!(again.epoch, first.epoch);
    assert!(again.recreated_since);
    // A start that fails before the store acts on it does not use it up,
    // though the local marker is rewritten at once.
    assert_eq!(std::fs::read(local.join(RECREATED_LOCAL)).unwrap(), b"two");
    let (_, retried) = app.prepare_local_and_witness(&local).await.unwrap();
    assert_eq!(retried, again);
    std::fs::remove_file(again.evidence.unwrap()).unwrap();
    let (_, served) = app.prepare_local_and_witness(&local).await.unwrap();
    assert_eq!(served.epoch, again.epoch);
    assert!(!served.recreated_since);
}

/// An app created again long ago and served since, on a store that kept no
/// epoch (0.12.0). A restore is prepared, which fences the app (its nodes
/// stop and remove their local files), then called off; the node is
/// upgraded and starts. Its local marker is missing, not different: the
/// store keeps what it holds, which may be acknowledged writes a takeover
/// still needs.
#[tokio::test]
async fn a_restore_called_off_then_an_upgrade_keeps_what_the_store_holds() {
    use crate::cluster::witness::Witness;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let data = tempfile::tempdir().unwrap();
    let local = data.path().join("app");
    app.put_once(RECREATED, b"one".to_vec()).await.unwrap();
    app.prepare_local(&local).await.unwrap();
    // As 0.12.0 opened it: no epoch on record.
    let held = Witness::open_at(data.path(), "default/shop", None).unwrap();
    held.hold_for_test("counter/a", 4);
    assert!(!held.empty());
    drop(held);
    // The fence of the restore, as `stop_for_deleted_app` leaves the node.
    std::fs::remove_dir_all(&local).unwrap();
    app.put_once("restored", b"r1".to_vec()).await.unwrap();
    let (_, witness) = app.prepare_local_and_witness(&local).await.unwrap();
    assert!(!witness.recreated_since);
    let w = Witness::open_at(data.path(), "default/shop", Some(&witness)).unwrap();
    assert!(!w.empty(), "the store forgot what it held");
}

/// At start, too, a local marker this node cannot read is an error,
/// never a reason to remove the app's local files: only a missing
/// marker, or one with other bytes, is.
#[tokio::test]
async fn an_unreadable_local_marker_never_removes_local_files_at_start() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let data = tempfile::tempdir().unwrap();
    let local = data.path().join("app");
    app.put_once(RECREATED, b"one".to_vec()).await.unwrap();
    // Missing locally: the directory is replaced, the marker written.
    std::fs::create_dir_all(&local).unwrap();
    std::fs::write(local.join("state"), b"old").unwrap();
    app.prepare_local(&local).await.unwrap();
    assert!(!local.join("state").exists());
    assert_eq!(std::fs::read(local.join(RECREATED_LOCAL)).unwrap(), b"one");
    // Same bytes: kept.
    std::fs::write(local.join("state"), b"kept").unwrap();
    app.prepare_local(&local).await.unwrap();
    assert_eq!(std::fs::read(local.join("state")).unwrap(), b"kept");
    // Unreadable: an error, and nothing is removed.
    std::fs::remove_file(local.join(RECREATED_LOCAL)).unwrap();
    std::fs::create_dir(local.join(RECREATED_LOCAL)).unwrap();
    let prepared = app.prepare_local(&local).await;
    assert!(
        matches!(&prepared, Err(DeployError::Local(why)) if why.contains(RECREATED_LOCAL)),
        "{prepared:?}"
    );
    assert_eq!(std::fs::read(local.join("state")).unwrap(), b"kept");
    assert!(local.join(RECREATED_LOCAL).is_dir());
}

/// ADR 0043, section 2: a tombstone is one by its presence, and its
/// readers take its `id` line alone, so a later version may add lines (or
/// number its header) without an older node misreading it.
#[test]
fn a_tombstone_is_read_by_its_id_line_alone() {
    use super::delete::{TOMBSTONE_HEADER, tombstone_id};
    assert_eq!(TOMBSTONE_HEADER, "wasmkeep-app-deleted 1");
    let body = format!("{TOMBSTONE_HEADER}\nby ops\nat 5\nid 0a1b\n");
    assert_eq!(tombstone_id(&body), Some("0a1b"));
    for later in [
        "wasmkeep-app-deleted 2\nby ops\nat 5\nid 0a1b\n",
        "wasmkeep-app-deleted 1\nby ops\nat 5\nreason moved\nid 0a1b\nnext line\n",
    ] {
        assert_eq!(tombstone_id(later), Some("0a1b"), "{later:?}");
    }
    assert_eq!(tombstone_id("wasmkeep-app-deleted 1\nby ops\nat 5\n"), None);
}

/// A connection of `kind` for `classes`, with the defaults.
fn connection(kind: &str, classes: &[&str]) -> Connection {
    Connection {
        kind: kind.into(),
        pool: DEFAULT_POOL,
        max_rows: MAX_ROWS,
        read_only: false,
        pooler: None,
        mode: None,
        transaction_timeout_ms: None,
        pool_total: None,
        allow_connection: Vec::new(),
        max_bytes: MAX_BYTES,
        classes: classes.iter().map(|c| (*c).to_owned()).collect(),
    }
}

/// ADR 0032, section 3: a connection makes format 10, one line per
/// binding in name order, classes in name order, every field written, and
/// reads back; without one the version keeps its format, bytes and id.
#[test]
fn a_connection_makes_format_10_and_reads_back() {
    let mut m = two_classes();
    let before = (m.format(), m.version_id());
    m.connections
        .insert("main".into(), connection("postgres", &["counter", "chat"]));
    assert_eq!(m.format_number(), 10);
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 10\n"), "{text}");
    assert!(
        text.ends_with("connection main postgres 5 10000 8388608 chat,counter\n"),
        "{text}"
    );
    assert_ne!(m.version_id(), before.1);
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // Beside every line formats 2 to 9 carry, two bindings, the front.
    m.peer_held.insert("counter".into());
    m.batched.insert("chat".into());
    m.placing.apart.insert("chat".into(), "counter".into());
    m.front = Some("33".into());
    m.connections.insert(
        "cache".into(),
        Connection {
            pool: 2,
            max_rows: 10,
            max_bytes: 1024,
            ..connection("postgres", &["_front"])
        },
    );
    let text = m.format();
    assert!(text.starts_with("wasmkeep-manifest 10\n"), "{text}");
    assert!(
        text.contains("connection cache postgres 2 10 1024 _front\nconnection main "),
        "{text}"
    );
    assert_eq!(Manifest::parse(&text), Some(m.clone()));
    // No connection: the version is what it was.
    let mut m = two_classes();
    m.connections
        .insert("main".into(), connection("postgres", &["chat"]));
    m.connections.clear();
    assert_eq!((m.format(), m.version_id()), before);
    let mut nine = two_classes();
    nine.peer_held.insert("chat".into());
    assert_eq!(nine.format_number(), 9);
}

/// ADR 0032, sections 4 and 15: a connection of a kind the reader does not
/// carry makes the manifest unreadable to it, which is why a version with
/// a `redis` connection is written only once every live node announces
/// `connect-redis` (a node of 0.13 read `redis` as this one reads `oracle`).
#[test]
fn a_connection_of_a_kind_the_reader_does_not_carry_is_refused() {
    let head = "wasmkeep-manifest 10\nclass chat 11\n";
    let redis = format!("{head}connection cache redis 5 10000 8388608 chat\n");
    let parsed = Manifest::parse(&redis).expect("a redis connection is read");
    assert_eq!(parsed.connections["cache"].kind, "redis");
    assert_eq!(parsed.format(), redis);
    for kind in ["oracle", "kafka"] {
        let text = format!("{head}connection cache {kind} 5 10000 8388608 chat\n");
        assert_eq!(Manifest::parse(&text), None, "{kind}");
    }
    let e = connection("oracle", &["chat"]).check("cache").unwrap_err();
    assert!(
        e.contains("unknown kind") && e.contains("postgres, redis, mysql, nats"),
        "{e}"
    );
}

/// ADR 0032, section 3, from 0.15: `read-only` and `pooler=transaction`
/// follow the classes, once each and in that order, on a postgres line
/// only; a line without them keeps its bytes. A reader that does not know
/// a trailing token (a node of 0.14 knows none) refuses the manifest
/// whole, which is why a version with one is gated
/// (`upgrade::CONNECTION_KEYS`).
#[test]
fn a_connection_line_with_keys_an_older_reader_does_not_know_is_refused() {
    let head = "wasmkeep-manifest 10\nclass chat 11\n";
    let plain = format!("{head}connection main postgres 5 10000 8388608 chat\n");
    let parsed = Manifest::parse(&plain).unwrap();
    assert!(!parsed.connections["main"].has_keys());
    assert_eq!(parsed.format(), plain);
    for (keys, read_only, pooler) in [
        (" read-only", true, None),
        (" pooler=transaction", false, Some(Pooler::Transaction)),
        (
            " read-only pooler=transaction",
            true,
            Some(Pooler::Transaction),
        ),
    ] {
        let text = format!("{head}connection main postgres 5 10000 8388608 chat{keys}\n");
        let parsed = Manifest::parse(&text).unwrap_or_else(|| panic!("{keys}"));
        let c = &parsed.connections["main"];
        assert_eq!((c.read_only, c.pooler), (read_only, pooler), "{keys}");
        assert!(c.has_keys());
        assert_eq!(parsed.format(), text, "{keys}");
        assert_ne!(
            parsed.version_id(),
            Manifest::parse(&plain).unwrap().version_id()
        );
    }
    for keys in [
        " pooler=transaction read-only",
        " read-only read-only",
        " pooler=session",
        " pooler=",
        " readonly",
        " read-only ",
        " read-only pooler=transaction x",
    ] {
        let text = format!("{head}connection main postgres 5 10000 8388608 chat{keys}\n");
        assert_eq!(Manifest::parse(&text), None, "{keys:?}");
    }
    let redis = format!("{head}connection main redis 5 10000 8388608 chat read-only\n");
    assert_eq!(Manifest::parse(&redis), None);
    // `mode=cluster`: a redis line's, last.
    let cluster = format!("{head}connection main redis 5 10000 8388608 chat mode=cluster\n");
    let parsed = Manifest::parse(&cluster).unwrap();
    assert_eq!(parsed.connections["main"].mode, Some(RedisMode::Cluster));
    assert!(parsed.connections["main"].has_keys());
    assert_eq!(parsed.format(), cluster);
    // `mode=sentinel master=<name>`: the name of the primary the
    // sentinels are asked for, always with it.
    let sentinel = format!(
        "{head}connection main redis 5 10000 8388608 chat mode=sentinel master=my-primary.1\n"
    );
    let parsed = Manifest::parse(&sentinel).unwrap();
    assert_eq!(
        parsed.connections["main"].mode,
        Some(RedisMode::Sentinel {
            master: "my-primary.1".into()
        })
    );
    assert!(parsed.connections["main"].has_keys());
    assert_eq!(parsed.format(), sentinel);
    for line in [
        "connection main postgres 5 10000 8388608 chat mode=cluster",
        "connection main redis 5 10000 8388608 chat mode=sentinel",
        "connection main redis 5 10000 8388608 chat mode=sentinel master=",
        "connection main redis 5 10000 8388608 chat mode=sentinel master=a/b",
        "connection main redis 5 10000 8388608 chat mode=sentinel master=a master=a",
        "connection main redis 5 10000 8388608 chat master=a",
        "connection main redis 5 10000 8388608 chat mode=cluster master=a",
        "connection main postgres 5 10000 8388608 chat mode=sentinel master=a",
        "connection main redis 5 10000 8388608 chat mode=",
        "connection main redis 5 10000 8388608 chat mode=cluster mode=cluster",
        "connection main postgres 5 10000 8388608 chat mode=cluster read-only",
    ] {
        assert_eq!(Manifest::parse(&format!("{head}{line}\n")), None, "{line}");
    }
    // `transaction-timeout-ms=<ms>`: a postgres line's, after `pooler`.
    let timed = format!(
        "{head}connection main postgres 5 10000 8388608 chat pooler=transaction transaction-timeout-ms=2500\n"
    );
    let parsed = Manifest::parse(&timed).unwrap();
    let c = &parsed.connections["main"];
    assert_eq!(c.transaction_timeout_ms, Some(2500));
    assert_eq!(
        c.transaction_timeout(),
        std::time::Duration::from_millis(2500)
    );
    assert!(c.has_keys());
    assert_eq!(parsed.format(), timed);
    assert_eq!(
        Manifest::parse(&plain).unwrap().connections["main"].transaction_timeout(),
        std::time::Duration::from_secs(5)
    );
    for line in [
        "connection main postgres 5 10000 8388608 chat transaction-timeout-ms=10001",
        "connection main postgres 5 10000 8388608 chat transaction-timeout-ms=0",
        "connection main postgres 5 10000 8388608 chat transaction-timeout-ms=0500",
        "connection main postgres 5 10000 8388608 chat transaction-timeout-ms=",
        "connection main postgres 5 10000 8388608 chat transaction-timeout-ms=500 pooler=transaction",
        "connection main redis 5 10000 8388608 chat transaction-timeout-ms=500",
    ] {
        assert_eq!(Manifest::parse(&format!("{head}{line}\n")), None, "{line}");
    }
}

/// ADR 0032, section 3: a line the reader cannot parse, a binding named
/// twice or a class the manifest does not define makes the manifest
/// unreadable, as every other line does.
#[test]
fn connection_lines_are_refused_where_they_do_not_belong() {
    let head = "wasmkeep-manifest 10\nclass chat 11\nclass counter 22\n";
    let ok = format!("{head}connection main postgres 5 10000 8388608 chat,counter\n");
    assert!(Manifest::parse(&ok).is_some());
    let front = "wasmkeep-manifest 10\nclass chat 11\nfront main 33\n\
                 connection main postgres 5 10000 8388608 _front,chat\n";
    assert!(Manifest::parse(front).is_some());
    let line = |rest: &str| format!("{head}connection {rest}\n");
    let mut bad = vec![
        // Below format 10.
        "wasmkeep-manifest 9\nclass chat 11\nwrites chat peer-held\n\
         connection main postgres 5 10000 8388608 chat\n"
            .to_owned(),
        "wasmkeep-manifest 2\nclass chat 11\nconnection main postgres 5 10000 8388608 chat\n"
            .to_owned(),
        // Format 10 says it for a connection.
        head.to_owned(),
        // The front's scope without a front.
        line("main postgres 5 10000 8388608 _front"),
        // Twice, a class it does not define.
        format!(
            "{head}connection main postgres 5 10000 8388608 chat\n\
             connection main postgres 5 10000 8388608 chat\n"
        ),
        line("main postgres 5 10000 8388608 other"),
        // Fields missing or extra, empty or unsorted classes.
        line("main postgres 5 10000 8388608"),
        line("main postgres 5 10000 8388608 chat extra"),
        line("main postgres 5 10000 8388608 "),
        line("main postgres 5 10000 8388608 counter,chat"),
        line("main postgres 5 10000 8388608 chat,chat"),
        line("main postgres 5 10000 8388608 chat,"),
        // A kind this version does not carry, or no kind at all.
        line("main oracle 5 10000 8388608 chat"),
        line("main Postgres 5 10000 8388608 chat"),
        // Caps above the defaults, a zero, a number not canonical.
        line("main postgres 5 10001 8388608 chat"),
        line("main postgres 5 10000 8388609 chat"),
        line("main postgres 0 10000 8388608 chat"),
        line("main postgres 1025 10000 8388608 chat"),
        line("main postgres 05 10000 8388608 chat"),
        line("main postgres +5 10000 8388608 chat"),
        // A name that is no binding name.
        line("Main postgres 5 10000 8388608 chat"),
        line("ma-in postgres 5 10000 8388608 chat"),
        line("1main postgres 5 10000 8388608 chat"),
        line(&format!("{} postgres 5 10000 8388608 chat", "a".repeat(33))),
        // Two spaces.
        line("main  postgres 5 10000 8388608 chat"),
    ];
    // A ninth binding.
    let mut nine = head.to_owned();
    for i in 0..9 {
        nine.push_str(&format!("connection b{i} postgres 5 10000 8388608 chat\n"));
    }
    bad.push(nine);
    for bad in bad {
        assert_eq!(Manifest::parse(&bad), None, "{bad}");
    }
    let mut eight = head.to_owned();
    for i in 0..8 {
        eight.push_str(&format!("connection b{i} postgres 5 10000 8388608 chat\n"));
    }
    assert!(Manifest::parse(&eight).is_some());
}

/// ADR 0032, section 15: a deploy of a version with a connection is
/// refused beside a live node without `connect` (named, a 0.12 node and a
/// 0.13 node built without the connector alike), then below the floor at
/// 0.13, naming `finalize`; accepted after it. A node run without the
/// witness capability does not block it, unless the version also has a
/// `peer-held` class. The writer is a `wasmkeep` of 0.13 that carries the
/// connector.
#[tokio::test]
async fn format_10_names_the_node_the_floor_and_the_finalize() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let thirteen = Minor {
        major: 0,
        minor: 13,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(thirteen)
        .with_connections_built(true);
    let mut m = two_classes();
    m.connections
        .insert("main".into(), connection("postgres", &["counter"]));
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head";
    let with = format!("{every} witness connect");
    let set_floor = async |at: Minor| {
        store
            .put(
                &"formats/default/shop/floor".into(),
                floor::encode(at).into(),
            )
            .await
            .unwrap();
    };
    set_floor(Minor {
        major: 0,
        minor: 12,
    })
    .await;
    heartbeat_of(&store, "n", "0.13.0", &with).await;
    // Beside a node of 0.12: named, though the floor blocks too.
    heartbeat_of(&store, "old", "0.12.1", &format!("{every} witness")).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("old (0.12.1)") && e.contains("Upgrade each to 0.13") && e.contains("connect"),
        "{e}"
    );
    // A node of 0.13 without the word: built without the connector.
    heartbeat_of(&store, "old", "0.13.0", &format!("{every} witness")).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("old (0.13.0)") && e.contains("does not carry connections"),
        "{e}"
    );
    // Every node announces it: the floor and the finalize.
    heartbeat_of(&store, "old", "0.13.0", &with).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("upgrade floor at 0.13, and it is 0.12")
            && e.contains("cluster upgrade finalize"),
        "{e}"
    );
    // Finalized: accepted, beside a node run with `--no-witness` too.
    set_floor(thirteen).await;
    app.check_readers(&m).await.unwrap();
    heartbeat_of(&store, "old", "0.13.0", &format!("{every} connect")).await;
    app.check_readers(&m).await.unwrap();
    // With a `peer-held` class as well, that node blocks: `witness`.
    let mut both = m.clone();
    both.peer_held.insert("chat".into());
    assert_eq!(both.format_number(), 10);
    let e = app.check_readers(&both).await.unwrap_err().to_string();
    assert!(e.contains("old (0.13.0)") && e.contains("witness"), "{e}");
    // Each feature its own word, not the manifest's highest number: beside
    // a 0.12 node that announces `witness`, a version with both a
    // `peer-held` class and a connection is refused, naming it.
    heartbeat_of(&store, "old", "0.12.1", &format!("{every} witness")).await;
    let e = app.check_readers(&both).await.unwrap_err().to_string();
    assert!(e.contains("old (0.12.1)") && e.contains("`connect`"), "{e}");
    heartbeat_of(&store, "old", "0.13.0", &format!("{every} connect")).await;
    // A word of manifest 8 missing.
    heartbeat_of(
        &store,
        "old",
        "0.13.0",
        "take front handoff ends flush connect",
    )
    .await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("wasmkeep-manifest 10") && e.contains("`apart`"),
        "{e}"
    );
    // Without the line the version is not format 10: the node without the
    // word reads it as before.
    heartbeat_of(&store, "old", "0.13.0", every).await;
    app.check_readers(&two_classes()).await.unwrap();
}

/// ADR 0032, section 15: a `wasmkeep` without the connector refuses a
/// version with a connection, naming the release that carries it, even
/// on an app finalized at 0.13 whose nodes all announce `connect`; this
/// build is such a `wasmkeep` until the connector lands. Its nodes refuse
/// it too: none announces the word.
#[tokio::test]
async fn a_build_without_the_connector_refuses_a_connection_naming_the_release() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    use wasmkeep_cluster::upgrade::{CONNECTIONS_BUILT, CONNECTIONS_RELEASE};
    let thirteen = Minor {
        major: 0,
        minor: 13,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &"formats/default/shop/floor".into(),
            floor::encode(thirteen).into(),
        )
        .await
        .unwrap();
    let every =
        "take front handoff ends flush rate_limits assets blobs apart recorded-head witness";
    heartbeat_of(&store, "n", "0.13.0", &format!("{every} connect")).await;
    let mut m = two_classes();
    m.connections
        .insert("main".into(), connection("postgres", &["counter"]));
    let release = format!("arrive with WasmKeep {CONNECTIONS_RELEASE}");
    let without = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(thirteen)
        .with_connections_built(false);
    let e = without.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("does not carry connections") && e.contains(&release),
        "{e}"
    );
    // A node of 0.13 built without the connector announces no `connect`:
    // named, with the release.
    heartbeat_of(&store, "n", "0.13.0", every).await;
    let e = without.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("n (0.13.0)") && e.contains(&release), "{e}");
    // This build's own writer, as every command builds it.
    let own = AppRef::new(Arc::clone(&store), "", "default", "shop").as_version(thirteen);
    if !CONNECTIONS_BUILT {
        let e = own.check_readers(&m).await.unwrap_err().to_string();
        assert!(e.contains(&release), "{e}");
    } else {
        // This build carries the connector: once its node announces the
        // word, the version is accepted.
        heartbeat_of(&store, "n", "0.13.0", &format!("{every} connect")).await;
        own.check_readers(&m).await.unwrap();
    }
}

/// ADR 0032, section 15: a component that imports `wasmkeep:connect` is
/// refused at deploy while a live node lacks `connect`, whether or not the
/// version declares a connection; one that imports nothing of it is not.
#[tokio::test]
async fn an_import_of_the_connect_package_is_gated() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let thirteen = Minor {
        major: 0,
        minor: 13,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &"formats/default/shop/floor".into(),
            floor::encode(thirteen).into(),
        )
        .await
        .unwrap();
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(thirteen)
        .with_connections_built(true);
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head";
    heartbeat_of(&store, "n", "0.13.0", every).await;
    let importing = StorageImports {
        connect: true,
        ..StorageImports::default()
    };
    let given = [("counter".to_owned(), importing)];
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("class counter")
            && e.contains("imports `wasmkeep:connect`")
            && e.contains("n (0.13.0)"),
        "{e}"
    );
    let plain = [("counter".to_owned(), StorageImports::default())];
    app.check_imports(None, &plain, &[]).await.unwrap();
    heartbeat_of(&store, "n", "0.13.0", &format!("{every} connect")).await;
    app.check_imports(None, &given, &[]).await.unwrap();
}

/// ADR 0032, section 15: a real component importing `wasmkeep:connect`,
/// given to a deploy, is refused by the gate, naming what blocks it, and
/// never reaches the link check, which a build without the connector
/// fails.
#[tokio::test]
async fn a_deploy_of_a_component_importing_connect_names_the_gate() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let runtime = crate::test_runtime();
    let wasm =
        wat::parse_str(r#"(component (import "wasmkeep:connect/postgres@0.1.0" (instance)))"#)
            .unwrap();
    let component = runtime.compile(&wasm).unwrap();
    assert!(StorageImports::of(&runtime, &component).connect);
    let changes = Changes {
        classes: Some(vec![("counter".into(), wasm)]),
        ..Changes::default()
    };
    let e = app
        .deploy_changes(&runtime, changes)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("class counter") && e.contains("imports `wasmkeep:connect`"),
        "{e}"
    );
    if !wasmkeep_cluster::upgrade::CONNECTIONS_BUILT {
        assert!(e.contains("does not carry connections"), "{e}");
    }
}

/// ADR 0032, section 4: a version with a Redis connection, and a component
/// importing `wasmkeep:connect/redis`, are refused beside a node of 0.13
/// (which reads `redis` as a kind it does not carry, and cannot link the
/// interface) and before the finalize at 0.14; accepted once every live
/// node announces `connect-redis` on an app finalized at 0.14. A
/// PostgreSQL connection beside the same node is not held back.
#[tokio::test]
async fn a_redis_connection_and_its_import_are_gated() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (thirteen, fourteen) = (
        Minor {
            major: 0,
            minor: 13,
        },
        Minor {
            major: 0,
            minor: 14,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(thirteen).await;
    let every =
        "take front handoff ends flush rate_limits assets blobs apart recorded-head connect";
    heartbeat_of(&store, "old", "0.13.1", every).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(fourteen)
        .with_connections_built(true);
    let mut pg = two_classes();
    pg.connections
        .insert("main".into(), connection("postgres", &["counter"]));
    app.check_readers(&pg).await.unwrap();
    let mut redis = two_classes();
    redis
        .connections
        .insert("cache".into(), connection("redis", &["counter"]));
    let e = app.check_readers(&redis).await.unwrap_err().to_string();
    assert!(
        e.contains("connection cache (redis)") && e.contains("old (0.13.1)"),
        "{e}"
    );
    let importing = StorageImports {
        connect: true,
        connect_redis: true,
        ..StorageImports::default()
    };
    let given = [("counter".to_owned(), importing)];
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("class counter imports `wasmkeep:connect/redis`"),
        "{e}"
    );
    // Every node at 0.14, the floor still at 0.13: the floor, and the
    // finalize.
    heartbeat_of(&store, "old", "0.14.0", &format!("{every} connect-redis")).await;
    let e = app.check_readers(&redis).await.unwrap_err().to_string();
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(fourteen).await;
    // A node of 0.14 without the word: named with it.
    heartbeat_of(&store, "old", "0.14.0", every).await;
    let e = app.check_readers(&redis).await.unwrap_err().to_string();
    assert!(e.contains("`connect-redis`") && e.contains("old"), "{e}");
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("`connect-redis`"), "{e}");
    heartbeat_of(&store, "old", "0.14.0", &format!("{every} connect-redis")).await;
    app.check_readers(&redis).await.unwrap();
    app.check_imports(None, &given, &[]).await.unwrap();
}

/// ADR 0032, section 4: a version with a MySQL connection, and a component
/// importing `wasmkeep:connect/mysql`, are refused beside a node of 0.14
/// (which reads `mysql` as a kind it does not carry, and cannot link the
/// interface) and before the finalize at 0.15; accepted once every live
/// node announces `connect-mysql` on an app finalized at 0.15.
#[tokio::test]
async fn a_mysql_connection_and_its_import_are_gated() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (fourteen, fifteen) = (
        Minor {
            major: 0,
            minor: 14,
        },
        Minor {
            major: 0,
            minor: 15,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(fourteen).await;
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head connect connect-redis";
    heartbeat_of(&store, "old", "0.14.1", every).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(fifteen)
        .with_connections_built(true);
    let mut mysql = two_classes();
    mysql
        .connections
        .insert("main".into(), connection("mysql", &["counter"]));
    let e = app.check_readers(&mysql).await.unwrap_err().to_string();
    assert!(
        e.contains("connection main (mysql)") && e.contains("old (0.14.1)"),
        "{e}"
    );
    let importing = StorageImports {
        connect: true,
        connect_mysql: true,
        ..StorageImports::default()
    };
    let given = [("counter".to_owned(), importing)];
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("class counter imports `wasmkeep:connect/mysql`"),
        "{e}"
    );
    // Every node at 0.15, the floor still at 0.14: the floor, and the
    // finalize.
    heartbeat_of(&store, "old", "0.15.0", &format!("{every} connect-mysql")).await;
    let e = app.check_readers(&mysql).await.unwrap_err().to_string();
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(fifteen).await;
    // A node of 0.15 without the word: named with it.
    heartbeat_of(&store, "old", "0.15.0", every).await;
    let e = app.check_readers(&mysql).await.unwrap_err().to_string();
    assert!(e.contains("`connect-mysql`") && e.contains("old"), "{e}");
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("`connect-mysql`"), "{e}");
    heartbeat_of(&store, "old", "0.15.0", &format!("{every} connect-mysql")).await;
    app.check_readers(&mysql).await.unwrap();
    app.check_imports(None, &given, &[]).await.unwrap();
}

/// #631: at the server's deploy check, a component importing
/// `wasmkeep:connect/postgres-transactions` is refused beside a node of
/// 0.14 (which cannot link the interface), before the finalize at 0.15,
/// and beside a node of 0.15 that does not announce
/// `connect-postgres-transactions`; accepted once every live node does on
/// an app finalized at 0.15. A plain `wasmkeep:connect/postgres` import is
/// not held back by it.
#[tokio::test]
async fn a_postgres_transactions_import_is_refused_before_the_finalize() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (fourteen, fifteen) = (
        Minor {
            major: 0,
            minor: 14,
        },
        Minor {
            major: 0,
            minor: 15,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(fourteen).await;
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head connect connect-redis";
    heartbeat_of(&store, "old", "0.14.1", every).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(fifteen)
        .with_connections_built(true);
    let plain = [(
        "counter".to_owned(),
        StorageImports {
            connect: true,
            ..StorageImports::default()
        },
    )];
    let importing = StorageImports {
        connect: true,
        connect_postgres_transactions: true,
        ..StorageImports::default()
    };
    let given = [("counter".to_owned(), importing)];
    let refused = |e: String| {
        assert!(
            e.contains("class counter imports `wasmkeep:connect/postgres-transactions`"),
            "{e}"
        );
        e
    };
    // A node of 0.14: named.
    let e = refused(
        app.check_imports(None, &given, &[])
            .await
            .unwrap_err()
            .to_string(),
    );
    assert!(e.contains("old (0.14.1)"), "{e}");
    app.check_imports(None, &plain, &[]).await.unwrap();
    // Every node at 0.15 with the word, the floor still at 0.14: the
    // finalize.
    let words = format!("{every} connect-mysql connect-nats connect-postgres-transactions");
    heartbeat_of(&store, "old", "0.15.0", &words).await;
    let e = refused(
        app.check_imports(None, &given, &[])
            .await
            .unwrap_err()
            .to_string(),
    );
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(fifteen).await;
    // A node of 0.15 without the word: named with it.
    heartbeat_of(&store, "old", "0.15.0", every).await;
    let e = refused(
        app.check_imports(None, &given, &[])
            .await
            .unwrap_err()
            .to_string(),
    );
    assert!(e.contains("`connect-postgres-transactions`"), "{e}");
    heartbeat_of(&store, "old", "0.15.0", &words).await;
    app.check_imports(None, &given, &[]).await.unwrap();
}

/// A real component importing `wasmkeep:connect/mysql` is read as such.
#[test]
fn a_component_importing_mysql_is_read_as_such() {
    let runtime =
        wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig::default()).unwrap();
    let wasm = wat::parse_str(r#"(component (import "wasmkeep:connect/mysql@0.1.0" (instance)))"#)
        .unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let found = StorageImports::of(&runtime, &component);
    assert!(found.connect && found.connect_mysql && !found.connect_redis);
}

/// ADR 0032, section 4: a version with a NATS connection, and a component
/// importing `wasmkeep:connect/nats`, are refused beside a node of 0.14
/// (which reads `nats` as a kind it does not carry, and cannot link the
/// interface) and before the finalize at 0.15; accepted once every live
/// node announces `connect-nats` on an app finalized at 0.15.
#[tokio::test]
async fn a_nats_connection_and_its_import_are_gated() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (fourteen, fifteen) = (
        Minor {
            major: 0,
            minor: 14,
        },
        Minor {
            major: 0,
            minor: 15,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(fourteen).await;
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head connect connect-redis connect-mysql";
    heartbeat_of(&store, "old", "0.14.1", every).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(fifteen)
        .with_connections_built(true);
    let mut nats = two_classes();
    nats.connections
        .insert("main".into(), connection("nats", &["counter"]));
    let e = app.check_readers(&nats).await.unwrap_err().to_string();
    assert!(
        e.contains("connection main (nats)") && e.contains("old (0.14.1)"),
        "{e}"
    );
    let importing = StorageImports {
        connect: true,
        connect_nats: true,
        ..StorageImports::default()
    };
    let given = [("counter".to_owned(), importing)];
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("class counter imports `wasmkeep:connect/nats`"),
        "{e}"
    );
    // Every node at 0.15, the floor still at 0.14: the floor, and the
    // finalize.
    heartbeat_of(&store, "old", "0.15.0", &format!("{every} connect-nats")).await;
    let e = app.check_readers(&nats).await.unwrap_err().to_string();
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(fifteen).await;
    // A node of 0.15 without the word: named with it.
    heartbeat_of(&store, "old", "0.15.0", every).await;
    let e = app.check_readers(&nats).await.unwrap_err().to_string();
    assert!(e.contains("`connect-nats`") && e.contains("old"), "{e}");
    let e = app
        .check_imports(None, &given, &[])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("`connect-nats`"), "{e}");
    heartbeat_of(&store, "old", "0.15.0", &format!("{every} connect-nats")).await;
    app.check_readers(&nats).await.unwrap();
    app.check_imports(None, &given, &[]).await.unwrap();
}

/// A real component importing `wasmkeep:connect/nats` is read as such.
#[test]
fn a_component_importing_nats_is_read_as_such() {
    let runtime =
        wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig::default()).unwrap();
    let wasm =
        wat::parse_str(r#"(component (import "wasmkeep:connect/nats@0.1.0" (instance)))"#).unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let found = StorageImports::of(&runtime, &component);
    assert!(found.connect && found.connect_nats && !found.connect_mysql);
}

/// ADR 0032, section 3 (0.15): a version whose postgres connection says
/// `read-only` or `pooler` is refused beside a node of 0.14 (which refuses
/// the manifest whole) and before the finalize at 0.15; the same binding
/// without them is not held back.
#[tokio::test]
async fn connection_keys_are_gated_on_the_floor_at_0_15() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (fourteen, fifteen) = (
        Minor {
            major: 0,
            minor: 14,
        },
        Minor {
            major: 0,
            minor: 15,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(fourteen).await;
    let every = "take front handoff ends flush rate_limits assets blobs apart recorded-head \
                 connect connect-redis";
    heartbeat_of(&store, "old", "0.14.1", every).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(fifteen)
        .with_connections_built(true);
    let mut plain = two_classes();
    plain
        .connections
        .insert("main".into(), connection("postgres", &["counter"]));
    app.check_readers(&plain).await.unwrap();
    for keyed in [
        Connection {
            read_only: true,
            ..connection("postgres", &["counter"])
        },
        Connection {
            pooler: Some(Pooler::Transaction),
            ..connection("postgres", &["counter"])
        },
        Connection {
            mode: Some(RedisMode::Cluster),
            ..connection("redis", &["counter"])
        },
        Connection {
            mode: Some(RedisMode::Sentinel {
                master: "mymaster".into(),
            }),
            ..connection("redis", &["counter"])
        },
    ] {
        let mut m = two_classes();
        m.connections.insert("main".into(), keyed);
        let e = app.check_readers(&m).await.unwrap_err().to_string();
        assert!(
            e.contains("connection main") && e.contains("old (0.14.1)"),
            "{e}"
        );
    }
    let mut m = two_classes();
    m.connections.insert(
        "main".into(),
        Connection {
            read_only: true,
            ..connection("postgres", &["counter"])
        },
    );
    heartbeat_of(&store, "old", "0.15.0", every).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(fifteen).await;
    app.check_readers(&m).await.unwrap();
}

/// ADR 0055, section 1: `pool-total=<n>` is the line's last token, only
/// when set; a line without it keeps its bytes. A node of 0.15 knows no
/// such token and refuses the manifest whole, which is why a version with
/// one is gated (`upgrade::CONNECTION_TOTAL`).
#[test]
fn a_connection_line_with_a_total_an_older_reader_does_not_know_is_refused() {
    let head = "wasmkeep-manifest 10\nclass chat 11\nclass feed 12\n";
    let plain = format!("{head}connection main postgres 5 10000 8388608 chat\n");
    let parsed = Manifest::parse(&plain).unwrap();
    assert!(!parsed.connections["main"].has_total());
    assert_eq!(parsed.format(), plain);
    for (line, total) in [
        (
            "connection main postgres 5 10000 8388608 chat pool-total=40",
            40,
        ),
        (
            "connection main postgres 2 10000 8388608 chat,feed pool-total=2",
            2,
        ),
        (
            "connection main postgres 5 10000 8388608 chat read-only pooler=transaction \
             pool-total=12",
            12,
        ),
        (
            "connection cache redis 4 10000 8388608 chat mode=cluster pool-total=4",
            4,
        ),
    ] {
        let text = format!("{head}{line}\n");
        let parsed = Manifest::parse(&text).unwrap_or_else(|| panic!("{line}"));
        let c = parsed.connections.values().next().unwrap();
        assert_eq!(c.pool_total, Some(total), "{line}");
        assert!(c.has_total());
        assert_eq!(parsed.format(), text, "{line}");
    }
    for bad in [
        // Not last, twice, not canonical, out of range, below the pool,
        // below 2 for a shared binding.
        "connection main postgres 5 10000 8388608 chat pool-total=40 read-only",
        "connection main postgres 5 10000 8388608 chat pool-total=40 pool-total=40",
        "connection main postgres 5 10000 8388608 chat pool-total=040",
        "connection main postgres 5 10000 8388608 chat pool-total=0",
        "connection main postgres 5 10000 8388608 chat pool-total=4097",
        "connection main postgres 5 10000 8388608 chat pool-total=4",
        "connection main postgres 2 10000 8388608 chat,feed pool-total=1",
        "connection main postgres 5 10000 8388608 chat pool-total=",
        "connection main postgres 5 10000 8388608 chat pooltotal=8",
    ] {
        assert_eq!(Manifest::parse(&format!("{head}{bad}\n")), None, "{bad}");
    }
}

/// ADR 0055, section 10: a version with `pool-total` is refused beside a
/// node of 0.15 (which refuses the manifest whole and keeps no claim) and
/// before the finalize at 0.16; the same binding without it is not held
/// back.
#[tokio::test]
async fn a_pool_total_is_gated_on_the_floor_at_0_16() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (fifteen, sixteen) = (
        Minor {
            major: 0,
            minor: 15,
        },
        Minor {
            major: 0,
            minor: 16,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(fifteen).await;
    let old_words = "take front handoff ends flush rate_limits assets blobs apart recorded-head \
                     connect connect-redis";
    let new_words = "take front handoff ends flush rate_limits assets blobs apart recorded-head \
                     connect connect-redis pool-total";
    heartbeat_of(&store, "old", "0.15.1", old_words).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(sixteen)
        .with_connections_built(true);
    let mut plain = two_classes();
    plain
        .connections
        .insert("main".into(), connection("postgres", &["counter"]));
    app.check_readers(&plain).await.unwrap();
    let mut m = two_classes();
    m.connections.insert(
        "main".into(),
        Connection {
            pool_total: Some(12),
            ..connection("postgres", &["counter"])
        },
    );
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("connection main")
            && e.contains("old (0.15.1)")
            && e.contains("connection total"),
        "{e}"
    );
    // Every node of 0.16, the floor still 0.15: the finalize is named.
    heartbeat_of(&store, "old", "0.16.0", new_words).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(sixteen).await;
    app.check_readers(&m).await.unwrap();
    // ADR 0055, section 8: a total below what the live nodes need.
    heartbeat_of(&store, "b", "0.16.0", new_words).await;
    heartbeat_of(&store, "c", "0.16.0", new_words).await;
    let mut small = two_classes();
    small.connections.insert(
        "main".into(),
        Connection {
            pool: 2,
            pool_total: Some(2),
            ..connection("postgres", &["counter"])
        },
    );
    let e = app.check_readers(&small).await.unwrap_err().to_string();
    assert!(e.contains("below 1 x the 3 live nodes"), "{e}");
}

/// #627: `allow-connection=<a>,<b>` comes after the mode and before
/// `pool-total`, only when set, each entry in its one spelling, in name
/// order, each once; a line without it keeps its bytes. Anything else
/// refuses the line, and with it the manifest (fail closed). A node of
/// 0.15 knows no such token and refuses the manifest whole, which is why
/// a version with one is gated (`upgrade::CONNECTION_ALLOW`).
#[test]
fn a_connection_line_with_allow_connection_an_older_reader_does_not_know_is_refused() {
    let head = "wasmkeep-manifest 10\nclass chat 11\n";
    let plain = format!("{head}connection main postgres 5 10000 8388608 chat\n");
    let parsed = Manifest::parse(&plain).unwrap();
    assert!(!parsed.connections["main"].has_allow_connection());
    assert_eq!(parsed.format(), plain);
    for (line, entries) in [
        (
            "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.0/24",
            vec!["10.0.0.0/24"],
        ),
        (
            "connection cache redis 4 10000 8388608 chat mode=sentinel master=m \
             allow-connection=10.0.0.0/24,[10.0.1.5/32]:6379 pool-total=8",
            vec!["10.0.0.0/24", "[10.0.1.5/32]:6379"],
        ),
        (
            "connection main postgres 5 10000 8388608 chat read-only \
             allow-connection=[fd00::/8]:5432",
            vec!["[fd00::/8]:5432"],
        ),
    ] {
        let text = format!("{head}{line}\n");
        let parsed = Manifest::parse(&text).unwrap_or_else(|| panic!("{line}"));
        let c = parsed.connections.values().next().unwrap();
        assert!(c.has_allow_connection(), "{line}");
        let shown: Vec<String> = c.allow_connection.iter().map(ToString::to_string).collect();
        assert_eq!(shown, entries, "{line}");
        assert_eq!(parsed.format(), text, "{line}");
    }
    let seventeen: Vec<String> = (0..17).map(|i| format!("10.0.{i}.0/24")).collect();
    let mut seventeen_sorted = seventeen.clone();
    seventeen_sorted.sort();
    let too_many = format!(
        "connection main postgres 5 10000 8388608 chat allow-connection={}",
        seventeen_sorted.join(",")
    );
    for bad in [
        // Not in its one spelling: no prefix, an address past the prefix,
        // a port outside brackets, a name, a zero port.
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.5",
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.5/24",
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.5/32:5432",
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.5:5432",
        "connection main postgres 5 10000 8388608 chat allow-connection=db.internal",
        "connection main postgres 5 10000 8388608 chat allow-connection=[10.0.0.5/32]:0",
        // Out of order, twice, empty, an empty entry.
        "connection main postgres 5 10000 8388608 chat allow-connection=10.1.0.0/16,10.0.0.0/16",
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.0/16,10.0.0.0/16",
        "connection main postgres 5 10000 8388608 chat allow-connection=",
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.0/16,",
        // After `pool-total`, before the mode, twice.
        "connection main postgres 5 10000 8388608 chat pool-total=8 allow-connection=10.0.0.0/8",
        "connection cache redis 4 10000 8388608 chat allow-connection=10.0.0.0/8 mode=cluster",
        "connection main postgres 5 10000 8388608 chat allow-connection=10.0.0.0/8 \
         allow-connection=10.0.0.0/8",
        too_many.as_str(),
    ] {
        assert_eq!(Manifest::parse(&format!("{head}{bad}\n")), None, "{bad}");
    }
    // Sixteen is the most.
    let sixteen = format!(
        "{head}connection main postgres 5 10000 8388608 chat allow-connection={}\n",
        seventeen_sorted[..16].join(",")
    );
    assert_eq!(Manifest::parse(&sixteen).unwrap().format(), sixteen);
}

/// #627: a version with `allow-connection` is refused beside a node of
/// 0.15 (which refuses the manifest whole) and before the finalize at
/// 0.16, naming the binding and the key; the same binding without it is
/// not held back.
#[tokio::test]
async fn allow_connection_is_gated_on_the_floor_at_0_16() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let (fifteen, sixteen) = (
        Minor {
            major: 0,
            minor: 15,
        },
        Minor {
            major: 0,
            minor: 16,
        },
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let floor_at = |m: Minor| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(
                    &"formats/default/shop/floor".into(),
                    floor::encode(m).into(),
                )
                .await
                .unwrap();
        }
    };
    floor_at(fifteen).await;
    let words = "take front handoff ends flush rate_limits assets blobs apart recorded-head \
                 connect connect-redis";
    heartbeat_of(&store, "old", "0.15.1", words).await;
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop")
        .as_version(sixteen)
        .with_connections_built(true);
    let mut plain = two_classes();
    plain
        .connections
        .insert("main".into(), connection("postgres", &["counter"]));
    app.check_readers(&plain).await.unwrap();
    let mut m = two_classes();
    m.connections.insert(
        "main".into(),
        Connection {
            allow_connection: vec!["10.0.0.0/24".parse().unwrap()],
            ..connection("postgres", &["counter"])
        },
    );
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(
        e.contains("connection main (allow-connection)")
            && e.contains("old (0.15.1)")
            && e.contains("connection allow"),
        "{e}"
    );
    // Every node of 0.16, the floor still 0.15: the finalize is named.
    heartbeat_of(&store, "old", "0.16.0", words).await;
    let e = app.check_readers(&m).await.unwrap_err().to_string();
    assert!(e.contains("floor") && e.contains("finalize"), "{e}");
    floor_at(sixteen).await;
    app.check_readers(&m).await.unwrap();
}

/// A real component importing `wasmkeep:connect/redis` is read as such.
#[test]
fn an_import_of_the_redis_interface_is_read_from_the_component() {
    let runtime = Runtime::new(&wasmkeep_runtime::RuntimeConfig::default()).unwrap();
    let redis = wat::parse_str(r#"(component (import "wasmkeep:connect/redis@0.1.0" (instance)))"#)
        .unwrap();
    let found = StorageImports::of(&runtime, &runtime.compile(&redis).unwrap());
    assert!(found.connect && found.connect_redis);
    let pg = wat::parse_str(r#"(component (import "wasmkeep:connect/postgres@0.1.0" (instance)))"#)
        .unwrap();
    let found = StorageImports::of(&runtime, &runtime.compile(&pg).unwrap());
    assert!(found.connect && !found.connect_redis);
}

/// The follower's read of the upgrade floor (what the marker hook of the
/// cluster tests bypasses): absent is `Some(None)`; a record, its floor;
/// what this version cannot read, or no answer, `None` (proves nothing).
#[tokio::test]
async fn the_followers_floor_read_tells_absent_from_unreadable() {
    use wasmkeep_cluster::app_format::floor;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "pre", "acme", "shop");
    assert_eq!(app.upgrade_floor().await, Some(None));
    let key = StorePath::from(floor::key("pre/", "acme", "shop"));
    let v17 = wasmkeep_cluster::app_changed::SINCE;
    store
        .put(&key, PutPayload::from(floor::encode(v17)))
        .await
        .unwrap();
    assert_eq!(app.upgrade_floor().await, Some(Some(v17)));
    store
        .put(&key, PutPayload::from(b"not a floor".to_vec()))
        .await
        .unwrap();
    assert_eq!(app.upgrade_floor().await, None);
}
