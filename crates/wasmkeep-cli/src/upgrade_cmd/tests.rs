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
    // A `stale` one is of a node that went away without a release.
    let (state, ago) = if state == "stale" {
        ("live", 60_000)
    } else {
        (state, 0)
    };
    let body = format!(
        "wasmkeep-node 3\n{state} i-{id}\n{}\n{id}\nhttp://{id}\n{version}\n{app}\n\n\nserving\n\ntake front\n",
        crate::status::now_ms() - ago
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
    let (out, code) = finalize(
        bucket,
        only,
        target,
        yes,
        Duration::ZERO,
        &mut |line| {
            said.push_str(&line);
            said.push('\n');
        },
        |_| None,
    )
    .await
    .unwrap();
    (said + &out, code)
}

/// The plan of a finalize to 0.27 or above names the apps that are marked as
/// encrypted, and what that means for older backups; without one, and below
/// 0.27, it says nothing of it.
#[tokio::test]
async fn the_plan_warns_of_older_backups_only_for_an_encrypted_app_from_0_27() {
    let b = bucket();
    // Every live node at the version that finalizes.
    let nodes = async |version: &str| {
        put(&b, "acme/shop", "a", version, "live").await;
        put(&b, "acme/plain", "b", version, "live").await;
    };
    nodes("0.27.0").await;
    let at = |minor, sealed| {
        floor::encode_record(floor::Record {
            sealed,
            ..floor::Record::plain(v(0, minor))
        })
    };
    let warning = "Encrypted: acme/shop. From a floor of 0.27";
    b.put_body("formats/acme/plain/floor", at(26, false))
        .await
        .unwrap();
    b.put_body("formats/acme/shop/floor", at(26, false))
        .await
        .unwrap();
    let (out, code) = run(&b, None, v(0, 27), false).await;
    assert_eq!(code, 2, "{out}");
    assert!(!out.contains("Encrypted"), "{out}");
    // Marked: shown, with what to do, and for that app alone.
    let (_, version) = b.get("formats/acme/shop/floor").await.unwrap().unwrap();
    b.replace("formats/acme/shop/floor", at(26, true), &version)
        .await
        .unwrap();
    let (out, code) = run(&b, None, v(0, 27), false).await;
    assert_eq!(code, 2, "{out}");
    assert!(out.contains(warning), "{out}");
    assert!(
        out.contains("Upgrade the machines that make backups first"),
        "{out}"
    );
    assert!(out.ends_with("Nothing written. Pass --yes to finalize.\n"));
    assert_eq!(floor(&b, "acme/shop").await, Some(at(26, true)));
    let (out, _) = run(&b, Some("acme/plain"), v(0, 27), false).await;
    assert!(!out.contains("Encrypted"), "{out}");
    nodes("0.28.0").await;
    let (out, _) = run(&b, None, v(0, 28), false).await;
    assert!(out.contains(warning), "{out}");
    // A floor that numbers nothing yet.
    nodes("0.26.0").await;
    let (out, _) = run(&b, None, v(0, 26), false).await;
    assert!(
        out.contains("acme/shop: already finalized at 0.26"),
        "{out}"
    );
    assert!(!out.contains("Encrypted"), "{out}");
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

/// A finalize writes the change marker of each app it raises or finds raised,
/// so its nodes read a marker that exists from then on.
#[tokio::test]
async fn finalize_writes_each_apps_change_marker() {
    use wasmkeep_cluster::app_changed;
    let marker = |app: &str| app_changed::key("", "acme", app);
    let b = bucket();
    put(&b, "acme/shop", "a", "0.20.0", "live").await;
    put(&b, "acme/blog", "b", "0.20.0", "live").await;
    let (out, code) = run(&b, None, v(0, 20), true).await;
    assert_eq!(code, 0, "{out}");
    let first = b.get(&marker("shop")).await.unwrap().unwrap().0;
    assert!(b.get(&marker("blog")).await.unwrap().is_some());
    // Again, already finalized: written again.
    let (out, code) = run(&b, Some("acme/shop"), v(0, 20), true).await;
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
    let refused = finalize(
        &empty,
        None,
        v(0, 9),
        true,
        Duration::ZERO,
        &mut say,
        |_| None,
    )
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
    assert_eq!(status_exit(&apps, v(0, 9)), 3);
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
    assert_eq!(status_exit(&apps, v(0, 9)), 0);
    assert!(status_text("s3://b", &apps, v(0, 9)).contains("state: one version"));
    put(&b, "acme/shop", "late", "0.8.1", "live").await;
    let apps = read(Some("acme/shop")).await;
    assert_eq!(status_exit(&apps, v(0, 9)), 1);
    let text = status_text("s3://b", &apps, v(0, 9));
    assert!(text.contains("state: node below the floor"), "{text}");
    assert!(text.contains("keeps checking without serving"), "{text}");
    // A reader older than the cluster warns and goes on.
    let text = status_text("s3://b", &apps, v(0, 8));
    assert!(text.contains("warning: this `wasmkeep` (0.8) is older than the cluster"));
    // Nothing registered.
    assert_eq!(status_exit(&[], v(0, 9)), 3);
    // An app named that has no node: no live node, exit 3.
    let apps = read(Some("acme/none")).await;
    assert_eq!(apps[0].state, State::NoLiveNode);
    assert_eq!(status_exit(&apps, v(0, 9)), 3);
}

/// The check before nodes of this version start: every app that they would
/// refuse for its floor is named, dormant ones included; one that holds
/// nothing, or is at 0.19, is not.
#[tokio::test]
async fn status_names_every_app_too_old_for_this_version() {
    let b = bucket();
    let raw = async |key: &str, body: &[u8]| b.put_body(key, body.to_vec()).await.unwrap();
    let floor_at = |minor| wasmkeep_cluster::app_format::floor::encode(v(0, minor));
    // Served, not finalized at 0.19.
    put(&b, "acme/shop", "a", "0.19.1", "live").await;
    raw("formats/acme/shop/floor", &floor_at(18)).await;
    // Dormant, never finalized; and one that was.
    raw("state/acme/stale/owners/c/x", b"x").await;
    raw("state/acme/blog/owners/c/x", b"x").await;
    raw("formats/acme/blog/floor", &floor_at(19)).await;
    // A deploy only, a deleted app, secrets before a first deploy.
    raw("formats/acme/new/floor", &floor_at(17)).await;
    raw("apps/acme/new/current", b"x").await;
    raw("apps/acme/gone/deleted", b"x").await;
    raw("apps/acme/early/secrets/x", b"x").await;
    let status = read_status(&b, None).await.unwrap();
    assert_eq!(status.apps.len(), 1, "only acme/shop has a node");
    let old = status.old;
    let names: Vec<&str> = old.iter().map(|(app, _)| app.as_str()).collect();
    assert_eq!(names, ["acme/shop", "acme/stale"]);
    let text = too_old_text(&old);
    assert!(
        text.contains("acme/shop: ")
            && text.contains("upgrade floor is 0.18 and it has registered nodes (a;")
            && text.contains("upgrade floor is not set and it has actors in the bucket"),
        "{text}"
    );
    // One app named: only it.
    let one = read_status(&b, Some("acme/blog")).await.unwrap().old;
    assert_eq!(too_old_text(&one), "");
}

/// Asked before the first node of a version that is more than one minor version above the
/// floor: an app where a node of another version runs, or may still run, is named, with what
/// to do first, and the exit code is 1. One whose nodes all stopped starts, and the way on is
/// said. One that was finalized in between is not named, nor one that a node of this version
/// serves already.
#[tokio::test]
async fn status_says_which_app_the_next_version_does_not_start_for() {
    let b = bucket();
    for (app, floor, node, state) in [
        ("behind", 19, "0.20.1", "live"),
        ("cut-off", 19, "0.20.1", "stale"),
        ("in-place", 19, "0.20.1", "stale"),
        ("stopped", 19, "0.20.1", "released"),
        ("ready", 20, "0.20.1", "live"),
        ("begun", 19, "0.21.0", "live"),
    ] {
        put(&b, &format!("acme/{app}"), app, node, state).await;
        let at = format!("formats/acme/{app}/floor");
        let floor = wasmkeep_cluster::app_format::floor::encode(v(0, floor));
        b.put_body(&at, floor).await.unwrap();
    }
    // A second node of `cut-off`: neither starts before the other is fenced.
    put(&b, "acme/cut-off", "cut-too", "0.20.1", "stale").await;
    let read = async |only: &str| {
        let now = crate::status::now_ms();
        upgrade::read_statuses(&b, Some(only), now, horizon_ms())
            .await
            .unwrap()
    };
    for (app, says) in [
        ("behind", "finalize` with the `wasmkeep` of 0.20"),
        ("cut-off", "`wasmkeep cluster fence <id>`"),
    ] {
        let apps = read(&format!("acme/{app}")).await;
        let text = status_text("s3://b", &apps, v(0, 21));
        let begins = format!("  warning: no node of 0.21 starts for acme/{app}: ");
        let warning = text.lines().find(|l| l.starts_with(&begins));
        let warning = warning.unwrap_or_else(|| panic!("{text}"));
        assert!(
            warning.contains(&format!("{app} (0.20.1)")) && warning.contains(says),
            "{warning}"
        );
        let json = status_json(&apps, v(0, 21));
        assert_eq!(json["exit_code"], 1, "{app}");
        assert_eq!(json["warnings"].as_array().unwrap().len(), 1, "{app}");
        assert_eq!(json["notes"].as_array().unwrap().len(), 0, "{app}");
        // 0.20 starts for it.
        assert_eq!(start_warning(&apps[0], v(0, 20)), None, "{app}");
        assert_eq!(status_exit(&apps, v(0, 20)), 3, "{app}");
    }
    let apps = read("acme/stopped").await;
    let text = status_text("s3://b", &apps, v(0, 21));
    assert!(
        text.contains(
            "  every node is stopped, so nodes of 0.21 start for acme/stopped over its floor of \
             0.19: install 0.21 on every node, start them all, then run `wasmkeep cluster \
             upgrade finalize` once. The first one raises the floor to 0.20, and no older node \
             starts after that\n"
        ) && !text.contains("warning"),
        "{text}"
    );
    let json = status_json(&apps, v(0, 21));
    assert_eq!(json["notes"].as_array().unwrap().len(), 1);
    assert_eq!(status_exit(&apps, v(0, 21)), 3);
    // Its only node was killed: it starts under its own id, though another would not.
    let apps = read("acme/in-place").await;
    let text = status_text("s3://b", &apps, v(0, 21));
    assert!(
        text.contains("node `in-place` (0.20.1) starts for acme/in-place on 0.21 in its own place")
            && text.contains("`wasmkeep cluster fence in-place`")
            && !text.contains("warning"),
        "{text}"
    );
    assert_eq!(status_exit(&apps, v(0, 21)), 3);
    // One minor version up is any upgrade.
    assert!(!status_text("s3://b", &apps, v(0, 20)).contains("every node is stopped"));
    for (app, code) in [("ready", 0), ("begun", 3)] {
        let apps = read(&format!("acme/{app}")).await;
        assert_eq!(start_warning(&apps[0], v(0, 21)), None, "{app}");
        assert_eq!(status_exit(&apps, v(0, 21)), code, "{app}");
    }
}

#[tokio::test]
async fn status_names_an_unreadable_dormant_floor_alongside_the_other_apps() {
    let b = bucket();
    let this = v(0, 29);
    put(&b, "acme/shop", "a", "0.29.0", "live").await;
    b.put_body("formats/acme/shop/floor", floor::encode(this))
        .await
        .unwrap();
    b.put_body("state/acme/quiet/owners/c/x", vec![1])
        .await
        .unwrap();
    b.put_body("formats/acme/quiet/floor", b"junk".to_vec())
        .await
        .unwrap();
    let status = read_status(&b, None).await.unwrap();
    let text = status_text("s3://b", &status.apps, this);
    assert!(
        text.contains("acme/quiet") && text.contains("unreadable (4 bytes)"),
        "{text}"
    );
    let json = status_json(&status.apps, this);
    assert_eq!(json["apps"][0]["app"], "acme/quiet");
    assert_eq!(json["apps"][0]["state"], "refused");
    assert_eq!(json["apps"][0]["floor_unreadable_bytes"], 4);
    assert_eq!(json["apps"][1]["app"], "acme/shop");
    assert_eq!(json["apps"][1]["state"], "one version");
    assert_eq!(json["exit_code"], 1);
    assert!(status.old.is_empty() && status.errors.is_empty());
}

#[tokio::test]
async fn restart_advice_checks_the_floor_and_the_other_nodes() {
    for (floor, live, stale, command, advice, code) in [
        (28, Some(28), 27, 29, "own", 0),
        (28, None, 25, 27, "refuse", 1),
        (28, None, 27, 29, "own", 3),
        (28, Some(28), 28, 29, "none", 0),
        (27, Some(28), 27, 29, "refuse", 1),
        (27, None, 27, 29, "own", 3),
        (28, Some(27), 26, 29, "refuse", 1),
        (28, Some(29), 27, 29, "none", 3),
    ] {
        let b = bucket();
        b.put_body("formats/t/a/floor", floor::encode(v(0, floor)))
            .await
            .unwrap();
        put(&b, "t/a", "cut", &format!("0.{stale}.0"), "stale").await;
        if let Some(live) = live {
            put(&b, "t/a", "up", &format!("0.{live}.0"), "live").await;
        }
        let apps = upgrade::read_statuses(&b, None, crate::status::now_ms(), horizon_ms())
            .await
            .unwrap();
        let this = v(0, command);
        let json = status_json(&apps, this);
        let note = json["notes"].to_string();
        let warning = json["warnings"].to_string();
        assert_eq!(note.contains("in its own place"), advice == "own", "{json}");
        assert_eq!(warning.contains("no node of"), advice == "refuse", "{json}");
        assert_eq!(json["exit_code"], code, "{json}");
    }
}
