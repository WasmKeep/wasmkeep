use super::*;
use std::sync::Arc;
use wasmkeep_cluster::control::Keys as _;
use wasmkeep_cluster::lease::Bucket as _;

fn v(major: u32, minor: u32) -> Minor {
    Minor { major, minor }
}

fn bucket() -> ObjectStoreBucket {
    ObjectStoreBucket::new(Arc::new(object_store::memory::InMemory::new()), "")
}

async fn put(bucket: &ObjectStoreBucket, app: &str, id: &str, version: &str, state: &str) {
    let body = format!(
        "wasmkeep-node 3\n{state} i-{id}\n{}\n{id}\nhttp://{id}\n{version}\n{app}\n\n\nserving\n\ntake front\n",
        crate::status::now_ms()
    );
    bucket
        .put_body(&format!("nodes/{id}"), body.into_bytes())
        .await
        .unwrap();
}

async fn floor(bucket: &ObjectStoreBucket, app: &str) -> Option<Vec<u8>> {
    bucket
        .get(&format!("formats/{app}/floor"))
        .await
        .unwrap()
        .map(|(body, _)| body)
}

async fn run(
    bucket: &ObjectStoreBucket,
    only: Option<&str>,
    target: Minor,
    yes: bool,
) -> (String, u8) {
    let mut said = String::new();
    let (out, code) = finalize(bucket, only, target, yes, Duration::ZERO, &mut |line| {
        said.push_str(&line);
        said.push('\n');
    })
    .await
    .unwrap();
    (said + &out, code)
}

/// ADR 0043, section 4: refused while a live node is older, naming
/// it, with nothing written; then written, idempotent, and the stopped
/// older node reported without failing.
#[tokio::test]
async fn finalize_is_refused_while_a_live_node_is_older_then_writes_the_floor() {
    let b = bucket();
    put(&b, "acme/shop", "a", "0.9.0", "live").await;
    put(&b, "acme/shop", "old", "0.8.1", "live").await;
    let (out, code) = run(&b, None, v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains("error: acme/shop: live nodes are older than 0.9: old (0.8.1)"),
        "{out}"
    );
    assert_eq!(floor(&b, "acme/shop").await, None);

    put(&b, "acme/shop", "old", "0.8.1", "released").await;
    // Without --yes: what it would do, exit code 2, nothing written.
    let (out, code) = run(&b, None, v(0, 9), false).await;
    assert_eq!(code, 2, "{out}");
    assert!(
        out.contains("acme/shop: would raise the upgrade floor from none (0.8) to 0.9"),
        "{out}"
    );
    assert!(out.ends_with("Nothing written. Pass --yes to finalize.\n"));
    assert_eq!(floor(&b, "acme/shop").await, None);

    let (out, code) = run(&b, None, v(0, 9), true).await;
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("acme/shop: upgrade floor raised from none (0.8) to 0.9"),
        "{out}"
    );
    assert!(out.contains("Waiting 0 s (one start check)"), "{out}");
    assert!(out.contains("acme/shop: finalized at 0.9"), "{out}");
    assert!(
        out.contains("stopped nodes still name an older version: old (0.8.1)"),
        "{out}"
    );
    assert_eq!(
        floor(&b, "acme/shop").await.as_deref(),
        Some(&b"wasmkeep-floor 1\n0.9\n"[..])
    );
    // Again: already there.
    let (out, code) = run(&b, Some("acme/shop"), v(0, 9), true).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("acme/shop: already finalized at 0.9"), "{out}");
    // An older wasmkeep is told so, and a newer live node needs its own.
    let (out, code) = run(&b, None, v(0, 8), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("older than the cluster"), "{out}");
}

/// From the change marker's floor (0.17), a finalize writes the
/// marker of each app it raises or finds raised, so its nodes read a
/// marker that exists from then on; below it, none.
#[tokio::test]
async fn finalize_at_the_markers_floor_writes_each_apps_marker() {
    use wasmkeep_cluster::app_changed;
    let marker = |app: &str| app_changed::key("", "acme", app);
    let b = bucket();
    put(&b, "acme/shop", "a", "0.16.0", "live").await;
    let (out, code) = run(&b, None, v(0, 16), true).await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(b.get(&marker("shop")).await.unwrap(), None);
    put(&b, "acme/shop", "a", "0.17.0", "live").await;
    put(&b, "acme/blog", "b", "0.17.0", "live").await;
    let (out, code) = run(&b, None, app_changed::SINCE, true).await;
    assert_eq!(code, 0, "{out}");
    let first = b.get(&marker("shop")).await.unwrap().unwrap().0;
    assert!(b.get(&marker("blog")).await.unwrap().is_some());
    // Again, already finalized: written again.
    let (out, code) = run(&b, Some("acme/shop"), app_changed::SINCE, true).await;
    assert_eq!(code, 0, "{out}");
    assert_ne!(b.get(&marker("shop")).await.unwrap().unwrap().0, first);
}

/// Each app has its own floor: one refused, the other finalized, and
/// the command fails as a whole. An older node live at the second
/// listing is an error, and the floor stays.
#[tokio::test]
async fn finalize_covers_every_app_and_reports_a_late_node() {
    let b = bucket();
    put(&b, "acme/shop", "a", "0.9.0", "live").await;
    put(&b, "acme/blog", "b", "0.9.0", "live").await;
    put(&b, "acme/blog", "c", "0.10.0", "live").await;
    let (out, code) = run(&b, None, v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains("error: acme/blog: live nodes run a newer version"),
        "{out}"
    );
    assert!(out.contains("acme/shop: finalized at 0.9"), "{out}");
    assert_eq!(floor(&b, "acme/blog").await, None);
    assert!(floor(&b, "acme/shop").await.is_some());
    // A node of 0.8 that never saw the floor, live at the listing.
    put(&b, "acme/shop", "late", "0.8.1", "live").await;
    let (out, code) = run(&b, Some("acme/shop"), v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains(
            "error: acme/shop: nodes older than the floor 0.9 are live, or stale without a \
             release or a fence: late (0.8.1)"
        ),
        "{out}"
    );
    assert!(floor(&b, "acme/shop").await.is_some(), "the floor stays");
    // M2: an older lease still `live` but stale is not a stopped node.
    // The finalize is refused and names the fence; once fenced or
    // released, it goes through.
    let c = bucket();
    put(&c, "acme/shop", "a", "0.9.0", "live").await;
    let stale = format!(
        "wasmkeep-node 3\nlive i-cut\n{}\ncut\nhttp://cut\n0.8.1\nacme/shop\n\n\nserving\n\ntake\n",
        crate::status::now_ms() - 3_600_000
    );
    c.put_body("nodes/cut", stale.clone().into_bytes())
        .await
        .unwrap();
    let (out, code) = run(&c, None, v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains(
            "their lease was never released, nor fenced for longer than a lease's ttl plus \
             grace: cut (0.8.1)"
        ) && out.contains("`wasmkeep cluster fence <id>` for each (cut)"),
        "{out}"
    );
    assert_eq!(floor(&c, "acme/shop").await, None, "nothing written");
    let apps = upgrade::read_statuses(&c, None, crate::status::now_ms(), horizon_ms())
        .await
        .unwrap();
    assert_eq!(apps[0].blocks, ["cut"]);
    assert!(
        status_text("s3://b", &apps, v(0, 9)).contains("no (stale, not fenced)"),
        "{}",
        status_text("s3://b", &apps, v(0, 9))
    );
    c.put_body(
        "nodes/cut",
        stale.replacen("\nlive ", "\nfenced ", 1).into_bytes(),
    )
    .await
    .unwrap();
    let (out, code) = run(&c, None, v(0, 9), true).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("stopped nodes still name an older version: cut (0.8.1)"));
    // No app at all.
    let empty = bucket();
    let mut say = |_: String| {};
    let refused = finalize(&empty, None, v(0, 9), true, Duration::ZERO, &mut say)
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("nothing to finalize"));
}

/// The offline finalize (ADR 0043, decided on 2026-11-27): with no
/// node of an app live, scoped and unscoped, the floor is raised only
/// where every lease of the app is stopped and names the target or a
/// later version. Every other app is named with its reason, and the
/// command fails as a whole.
#[tokio::test]
async fn finalize_without_a_live_node_raises_every_app_it_can() {
    let b = bucket();
    // Every node stopped cleanly after the upgrade to 0.9.
    put(&b, "acme/shop", "a", "0.9.0", "released").await;
    put(&b, "acme/shop", "b", "0.9.1", "released").await;
    // One app's leases still name 0.8, one is mixed and live.
    put(&b, "acme/blog", "c", "0.9.0", "released").await;
    put(&b, "acme/blog", "old", "0.8.1", "released").await;
    put(&b, "acme/wiki", "d", "0.9.0", "live").await;
    put(&b, "acme/wiki", "e", "0.8.1", "live").await;
    // Without --yes: the same answers, nothing written.
    let (out, code) = run(&b, None, v(0, 9), false).await;
    assert_eq!(code, 2, "{out}");
    assert!(
        out.contains("acme/shop: would raise the upgrade floor from none (0.8) to 0.9"),
        "{out}"
    );
    assert!(
        out.contains(
            "acme/blog: would be refused: no node of this app is live, and stopped nodes \
             name a version older than 0.9: old (0.8.1)"
        ),
        "{out}"
    );
    assert!(
        out.contains("acme/wiki: would be refused: live nodes are older than 0.9: e (0.8.1)"),
        "{out}"
    );
    assert_eq!(floor(&b, "acme/shop").await, None);

    let (out, code) = run(&b, None, v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("acme/shop: finalized at 0.9"), "{out}");
    assert!(
        out.contains("error: acme/blog: no node of this app is live")
            && out.contains("Released (old): start the app once on 0.9")
            && out.contains("`wasmkeep cluster forget <id>`"),
        "{out}"
    );
    assert!(
        out.contains("error: acme/wiki: live nodes are older than 0.9: e (0.8.1)"),
        "{out}"
    );
    assert!(
        out.contains(
            "2 of 3 apps refused, nothing written for them: acme/blog, acme/wiki. Each \
             `error:` line above says why and what to do"
        ),
        "{out}"
    );
    assert!(floor(&b, "acme/shop").await.is_some());
    assert_eq!(floor(&b, "acme/blog").await, None);
    assert_eq!(floor(&b, "acme/wiki").await, None);

    // Scoped: refused the same way while the older lease is there,
    // with no summary line; once it is forgotten, raised alone.
    let (out, code) = run(&b, Some("acme/blog"), v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains(
            "error: acme/blog: no node of this app is live, and stopped nodes name a \
             version older than 0.9: old (0.8.1)"
        ),
        "{out}"
    );
    assert!(!out.contains("apps refused"), "{out}");
    assert_eq!(floor(&b, "acme/blog").await, None);
    b.delete("nodes/old").await.unwrap();
    let (out, code) = run(&b, Some("acme/blog"), v(0, 9), true).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("acme/blog: finalized at 0.9"), "{out}");
    assert!(!out.contains("apps refused"), "{out}");
    assert!(floor(&b, "acme/blog").await.is_some());

    // An object under `nodes/` that does not decode refuses it,
    // scoped and unscoped, and the summary is for several apps only.
    let c = bucket();
    put(&c, "acme/shop", "a", "0.9.0", "released").await;
    c.put_body("nodes/junk", b"junk".to_vec()).await.unwrap();
    for only in [Some("acme/shop"), None] {
        let (out, code) = run(&c, only, v(0, 9), true).await;
        assert_eq!(code, 1, "{out}");
        assert!(
            out.contains(
                "error: acme/shop: no node of this app is live, and objects under `nodes/` \
                 do not decode: nodes/junk"
            ),
            "{out}"
        );
        assert!(!out.contains("apps refused"), "{out}");
    }
    assert_eq!(floor(&c, "acme/shop").await, None);
    c.delete("nodes/junk").await.unwrap();
    let (out, code) = run(&c, None, v(0, 9), true).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("acme/shop: finalized at 0.9"), "{out}");

    // Beside a live node the write does not look at an object that
    // does not decode; the listing after it does: the floor is written
    // and stays, and the command fails, naming it.
    let d = bucket();
    put(&d, "acme/shop", "a", "0.9.0", "live").await;
    d.put_body("nodes/junk", b"junk".to_vec()).await.unwrap();
    let (out, code) = run(&d, None, v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains(
            "error: acme/shop: objects under `nodes/` do not decode at the listing after \
             the write: nodes/junk"
        ) && !out.contains("acme/shop: finalized at 0.9"),
        "{out}"
    );
    assert!(floor(&d, "acme/shop").await.is_some(), "the floor stays");

    // An app named that has no lease: nothing proves its version.
    let (out, code) = run(&c, Some("acme/none"), v(0, 9), true).await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains("error: acme/none: no node of this app is live or registered"),
        "{out}"
    );
    assert_eq!(floor(&c, "acme/none").await, None);
}

/// `upgrade status`: versions, the floor, one state per app, what
/// blocks a finalize, and the exit code of the worst state.
#[tokio::test]
async fn status_shows_versions_the_floor_and_one_state() {
    let b = bucket();
    put(&b, "acme/shop", "a", "0.9.0", "live").await;
    put(&b, "acme/shop", "b", "0.8.1", "live").await;
    put(&b, "acme/blog", "c", "0.9.0", "live").await;
    let read = async |only: Option<&str>| {
        upgrade::read_statuses(&b, only, crate::status::now_ms(), horizon_ms())
            .await
            .unwrap()
    };
    let apps = read(None).await;
    assert_eq!(status_exit(&apps), 3);
    let text = status_text("s3://b", &apps, v(0, 9));
    assert_eq!(
        text,
        "Upgrade of s3://b (this wasmkeep: 0.9)\n\
         \n\
         acme/blog\n\
         \x20 floor: none (0.8)\n\
         \x20 state: finalize pending\n\
         \x20 every live node runs 0.9 and the floor is 0.8: run `wasmkeep cluster upgrade \
         finalize` to end the upgrade (no node of an older version can start after it)\n\
         \x20 NODE  VERSION  LIVE\n\
         \x20 c     0.9.0    yes\n\
         \n\
         acme/shop\n\
         \x20 floor: none (0.8)\n\
         \x20 state: mixed\n\
         \x20 b (0.8.1) on 0.8, a (0.9.0) on 0.9\n\
         \x20 blocks a finalize: b\n\
         \x20 NODE  VERSION  LIVE\n\
         \x20 a     0.9.0    yes\n\
         \x20 b     0.8.1    yes\n\
         \n"
    );
    let json = status_json(&apps, v(0, 9));
    assert_eq!(json["exit_code"], 3);
    assert_eq!(json["apps"][0]["state"], "finalize pending");
    assert_eq!(json["apps"][0]["finalize_pending"], true);
    assert_eq!(json["apps"][0]["floor"], Value::Null);
    assert_eq!(json["apps"][0]["floor_in_force"], "0.8");
    assert_eq!(json["apps"][1]["blocks"], json!(["b"]));
    assert_eq!(json["apps"][1]["nodes"][1]["minor"], "0.8");

    // Finalized: one version, exit 0. A node below the floor: 1.
    put(&b, "acme/shop", "b", "0.9.0", "live").await;
    for app in ["shop", "blog"] {
        upgrade::finalize_write(
            &b,
            "acme",
            app,
            v(0, 9),
            crate::status::now_ms(),
            horizon_ms(),
        )
        .await
        .unwrap();
    }
    let apps = read(None).await;
    assert_eq!(status_exit(&apps), 0);
    assert!(status_text("s3://b", &apps, v(0, 9)).contains("state: one version"));
    put(&b, "acme/shop", "late", "0.8.1", "live").await;
    let apps = read(Some("acme/shop")).await;
    assert_eq!(status_exit(&apps), 1);
    let text = status_text("s3://b", &apps, v(0, 9));
    assert!(text.contains("state: node below the floor"), "{text}");
    assert!(text.contains("keeps checking without serving"), "{text}");
    // A reader older than the cluster warns and goes on.
    let text = status_text("s3://b", &apps, v(0, 8));
    assert!(text.contains("warning: this `wasmkeep` (0.8) is older than the cluster"));
    // Nothing registered.
    assert_eq!(status_exit(&[]), 3);
    // An app named that has no node: no live node, exit 3.
    let apps = read(Some("acme/none")).await;
    assert_eq!(apps[0].state, State::NoLiveNode);
    assert_eq!(status_exit(&apps), 3);
}

/// The check before nodes of this version start (ADR 0045, section 6,
/// as built): every app's markers, dormant apps included (state, or a
/// deploy folder, and no registered node); the exit code is 1 while
/// one would be refused, 0 once each is cleaned, empty or deleted,
/// whatever version this `wasmkeep` reports. An app with nothing under
/// its state and no upgrade floor is empty only with no registered
/// node.
#[tokio::test]
async fn status_shows_each_apps_markers_and_fails_until_cleaned() {
    let b = bucket();
    let ten = v(0, 10);
    let eleven = v(0, 11);
    let raw = async |key: &str, body: &[u8]| b.put_body(key, body.to_vec()).await.unwrap();
    let floor_at = |m: Minor| wasmkeep_cluster::app_format::floor::encode(m);
    // A served app with a marker left.
    put(&b, "acme/shop", "a", "0.10.1", "live").await;
    raw("formats/acme/shop/floor", &floor_at(ten)).await;
    raw("state/acme/shop/leases/c/a", b"wasmkeep-lease 2\n3\n").await;
    // A dormant app, cleaned.
    raw("formats/acme/blog/floor", &floor_at(ten)).await;
    raw("state/acme/blog/owners/c/x", b"wasmkeep-owner 1\n- -\n4\n").await;
    raw("state/acme/blog/generation-floor", &gf::EMPTY.encode()).await;
    // Deployed, never served: nothing under its state.
    raw("formats/acme/new/floor", &floor_at(ten)).await;
    raw("apps/acme/new/current", b"0123456789abcdef 4\n").await;
    // Deleted before the upgrade to 0.10 was finalized.
    raw("formats/acme/gone/floor", &floor_at(v(0, 9))).await;
    raw("apps/acme/gone/deleted", b"x").await;
    // Secrets set before a first deploy: nothing under its state, no
    // upgrade floor yet; a starting node creates both.
    raw("apps/acme/early/secrets/x", b"x").await;
    // Dormant, with state, below the floor 0.10.
    raw("state/acme/stale/owners/c/x", b"wasmkeep-owner 1\n- -\n2\n").await;
    let statuses = upgrade::read_statuses(&b, None, crate::status::now_ms(), horizon_ms())
        .await
        .unwrap();
    assert_eq!(statuses.len(), 1, "only acme/shop has a node");
    let markers = read_markers(&b, None, &statuses).await.unwrap();
    let states: Vec<(&str, &str)> = markers
        .iter()
        .map(|m| (m.app.as_str(), m.state()))
        .collect();
    assert_eq!(
        states,
        [
            ("acme/blog", "cleaned"),
            ("acme/early", "empty"),
            ("acme/gone", "deleted"),
            ("acme/new", "empty"),
            ("acme/shop", "not cleaned"),
            ("acme/stale", "not cleaned"),
        ]
    );
    assert_eq!(markers_exit(&markers), 1, "whatever this wasmkeep reports");
    let text = markers_text("s3://b", &markers, eleven);
    assert!(
        text.contains(
            "per-actor markers may be left, and nodes of this version refuse the app: run `wasmkeep \
             cluster markers clean --bucket s3://b --app acme/shop --yes` with a `wasmkeep` \
             of 0.14"
        ),
        "{text}"
    );
    assert!(
        text.contains("the upgrade floor is 0.8: finish the upgrade to 0.10"),
        "{text}"
    );
    assert!(
        text.contains(
            "2 of 6 apps would be refused by a node of this version: clean them with a \
             `wasmkeep` of 0.14"
        ),
        "{text}"
    );
    let json = markers_json("s3://b", &markers);
    assert_eq!(json[0]["ready"], true);
    assert_eq!(json[0]["generation_floor"], 0);
    assert_eq!(json[4]["state"], "not cleaned");
    // One app named: only it.
    let one = read_markers(&b, Some("acme/blog"), &[]).await.unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(markers_exit(&one), 0);
    // Cleaned (as `cluster markers clean` of 0.14 leaves them): exit 0.
    for app in ["shop", "stale"] {
        raw(
            &format!("state/acme/{app}/generation-floor"),
            &gf::EMPTY.encode(),
        )
        .await;
    }
    let markers = read_markers(&b, None, &statuses).await.unwrap();
    assert_eq!(markers_exit(&markers), 0);
    assert!(!markers_text("s3://b", &markers, eleven).contains("would be refused"));
    // Nothing under its state and no upgrade floor, but a registered
    // node: its node creates neither, so it is not ready.
    put(&b, "acme/early", "e", "0.10.1", "released").await;
    let statuses = upgrade::read_statuses(
        &b,
        Some("acme/early"),
        crate::status::now_ms(),
        horizon_ms(),
    )
    .await
    .unwrap();
    let early = read_markers(&b, Some("acme/early"), &statuses)
        .await
        .unwrap();
    assert_eq!(early[0].state(), "not cleaned");
    assert!(
        early[0]
            .detail("s3://b")
            .contains("finish the upgrade to 0.10"),
        "{}",
        early[0].detail("s3://b")
    );
    // An unreadable generation floor is never ready.
    raw("state/acme/blog/generation-floor", b"junk").await;
    let markers = read_markers(&b, Some("acme/blog"), &[]).await.unwrap();
    assert_eq!(markers[0].state(), "unreadable");
    assert_eq!(markers_exit(&markers), 1);
}
