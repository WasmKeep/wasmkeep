#![allow(clippy::unwrap_used, clippy::panic)] // test code

use std::collections::HashMap;
use std::sync::Arc;

use object_store::ObjectStore;
use object_store::memory::InMemory;
use wasmkeep_cluster::store::ObjectMeta;

use super::*;

fn quick() -> Options {
    Options {
        list_wait: Duration::from_millis(300),
        large_bytes: 1 << 20,
        paging_keys: Some(1_001),
        modified_gap: Duration::from_millis(20),
        lease: LeaseConfig::default_safe(),
        check_timeout: Duration::from_secs(30),
        settle: Duration::from_millis(10),
    }
}

fn memory(prefix: &str) -> (Arc<dyn ObjectStore>, ObjectStoreBucket) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    (Arc::clone(&store), ObjectStoreBucket::new(store, prefix))
}

/// What a broken store gets wrong.
#[derive(Default)]
struct Faults {
    /// Creates ignore `If-None-Match` (plain writes).
    lax_create: bool,
    /// Replaces ignore `If-Match` (plain writes).
    lax_replace: bool,
    /// `If-Match` checked, then written, not atomically: simultaneous
    /// replaces of one version all win.
    racy_replace: bool,
    /// A plain overwrite does not change the version `If-Match` takes.
    keeps_version: bool,
    /// A create or replace of these keys that succeeds answers 412, as
    /// a client's retry of a write that landed but whose answer was
    /// lost does.
    landed: &'static [&'static str],
    /// ... and the object is then gone (not explained by a retry).
    wipe: bool,
    /// Listings show a key only this long after its last write.
    list_lag: Option<Duration>,
    /// Listings give `mod/b` a time this much earlier than it is.
    shift_b_ms: u64,
    /// Every listing takes this long, and shows every write.
    slow_list: Option<Duration>,
    /// Listings of this prefix fail.
    list_fails: Option<&'static str>,
    /// Listings of this prefix never answer.
    list_hangs: Option<&'static str>,
    /// A plain write of this key lands this long after it was sent,
    /// and its answer never comes.
    late_put: Option<(&'static str, Duration)>,
}

struct Fake {
    store: Arc<dyn ObjectStore>,
    prefix: &'static str,
    inner: ObjectStoreBucket,
    f: Faults,
    written: RefCell<HashMap<String, Instant>>,
    versions: RefCell<HashMap<String, Version>>,
    lock: tokio::sync::Mutex<()>,
}

fn fake(f: Faults) -> (Arc<dyn ObjectStore>, Fake) {
    let (store, inner) = memory("scratch");
    let fake = Fake {
        store: Arc::clone(&store),
        prefix: "scratch",
        inner,
        f,
        written: RefCell::default(),
        versions: RefCell::default(),
        lock: tokio::sync::Mutex::new(()),
    };
    (store, fake)
}

impl Fake {
    async fn overwrite(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        Store::put(&self.inner, key, body).await?;
        Ok(Bucket::get(&self.inner, key)
            .await?
            .map(|(_, v)| v)
            .unwrap_or(Version(String::new())))
    }

    fn wrote(&self, key: &str, r: Result<Version, BucketError>) -> Result<Version, BucketError> {
        let v = r?;
        self.written
            .borrow_mut()
            .insert(key.to_owned(), Instant::now());
        self.versions.borrow_mut().insert(key.to_owned(), v.clone());
        Ok(v)
    }

    async fn after(
        &self,
        key: &str,
        r: Result<Version, BucketError>,
    ) -> Result<Version, BucketError> {
        let v = self.wrote(key, r)?;
        if self.f.landed.contains(&key) {
            if self.f.wipe {
                Store::delete(&self.inner, key).await?;
            }
            return Err(BucketError::Conflict);
        }
        Ok(v)
    }
}

impl Bucket for Fake {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        Bucket::get(&self.inner, key).await
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        let r = if self.f.lax_create {
            self.overwrite(key, body).await
        } else {
            self.inner.create(key, body).await
        };
        self.after(key, r).await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        let r = if self.f.lax_replace {
            self.overwrite(key, body).await
        } else if self.f.racy_replace {
            let current = Bucket::get(&self.inner, key).await?.map(|(_, v)| v);
            tokio::task::yield_now().await;
            if current.as_ref() == Some(expected) {
                self.overwrite(key, body).await
            } else {
                Err(BucketError::Conflict)
            }
        } else if self.f.keeps_version {
            let _one_at_a_time = self.lock.lock().await;
            let known = self.versions.borrow().get(key).cloned();
            if known.as_ref() == Some(expected) {
                self.overwrite(key, body).await
            } else {
                self.inner.replace(key, body, expected).await
            }
        } else {
            self.inner.replace(key, body, expected).await
        };
        self.after(key, r).await
    }
}

impl Store for Fake {
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError> {
        if self.f.list_fails == Some(prefix) {
            return Err(BucketError::Unavailable("503".into()));
        }
        if self.f.list_hangs == Some(prefix) {
            return std::future::pending().await;
        }
        if let Some(slow) = self.f.slow_list {
            tokio::time::sleep(slow).await;
        }
        let mut listed = Store::list(&self.inner, prefix).await?;
        if let Some(lag) = self.f.list_lag {
            let written = self.written.borrow();
            listed.retain(|m| written.get(&m.key).is_none_or(|at| at.elapsed() >= lag));
        }
        for m in &mut listed {
            if m.key == "mod/b" {
                m.modified_ms -= self.f.shift_b_ms;
            }
        }
        Ok(listed)
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<wasmkeep_cluster::store::Page, BucketError> {
        let listed = Store::list(self, prefix).await?;
        Ok(wasmkeep_cluster::store::page_of(listed, after, max))
    }
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
        self.inner.list_dirs(prefix).await
    }
    async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
        self.inner.copy(from, to).await
    }
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        if let Some((late, after)) = self.f.late_put
            && late == key
        {
            let bucket = ObjectStoreBucket::new(Arc::clone(&self.store), self.prefix);
            let key = key.to_owned();
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                Store::put(&bucket, &key, body).await
            });
            return std::future::pending().await;
        }
        Store::put(&self.inner, key, body).await?;
        self.written
            .borrow_mut()
            .insert(key.to_owned(), Instant::now());
        // A plain write makes a new version, unless the store is broken.
        if !self.f.keeps_version {
            self.versions.borrow_mut().remove(key);
        }
        Ok(())
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        self.versions.borrow_mut().remove(key);
        Store::delete(&self.inner, key).await
    }
    async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
        wasmkeep_cluster::store::Store::delete(self, key).await
    }
}

impl Target for Fake {
    async fn head_modified_ms(&self, key: &str) -> Result<Option<u64>, BucketError> {
        self.inner.head_modified_ms(key).await
    }
}

fn of<'a>(report: &'a Report, name: &str) -> &'a Check {
    report
        .checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("no check {name}: {report:?}"))
}

fn status_of(report: &Report, name: &str) -> Status {
    of(report, name).status
}

async fn everything_under(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    store
        .list(None)
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test]
async fn the_in_memory_store_is_safe_and_left_empty() {
    let (store, bucket) = memory("wk/diagnose/run-1");
    let report = run(&bucket, &quick()).await.unwrap();
    assert_eq!(report.verdict(), Verdict::Observed, "{report:#?}");
    assert!(
        report.checks.iter().all(|c| c.status == Status::Pass),
        "{report:#?}"
    );
    assert!(
        report
            .checks
            .iter()
            .any(|c| c.name == "concurrent-replaces"),
        "{report:#?}"
    );
    assert_eq!(report.left, Some(0));
    assert_eq!(everything_under(&store).await, Vec::<String>::new());
    let text = report.to_text("s3://b/wk", "s3://b/wk/diagnose/run-1/");
    assert!(
        text.ends_with("required behaviour observed by these checks (not a proof of safety)\n"),
        "{text}"
    );
    assert_eq!(report.exit_code(), 0);
    let json = report.to_json("s3://b/wk", "s3://b/wk/diagnose/run-1/");
    assert_eq!(json["verdict"], "safe");
    assert_eq!(
        json["checks"].as_array().unwrap().len(),
        report.checks.len()
    );
}

/// Runs against a broken store: exactly `broken` fail, and it is left
/// empty all the same.
async fn unsafe_with(f: Faults, broken: &[&str]) -> Report {
    let (store, bucket) = fake(f);
    let report = run(&bucket, &quick()).await.unwrap();
    for name in broken {
        assert_eq!(
            status_of(&report, name),
            Status::Fail,
            "{name}: {report:#?}"
        );
    }
    let Verdict::Unsafe(failed) = report.verdict() else {
        panic!("{report:#?}");
    };
    assert_eq!(failed, broken, "{report:#?}");
    assert_eq!(report.exit_code(), 1);
    let text = report.to_text("s3://b", "s3://b/scratch/");
    assert!(text.contains(&format!("not safe: {}", broken[0])), "{text}");
    assert_eq!(
        report.to_json("s3://b", "s3://b/scratch/")["verdict"],
        "unsafe"
    );
    // Cleaned up even though it failed.
    assert_eq!(everything_under(&store).await, Vec::<String>::new());
    report
}

#[tokio::test]
async fn a_store_that_ignores_conditions_is_not_safe() {
    let replaces = [
        "replace-if-match",
        "concurrent-replaces",
        "read-after-overwrite",
    ];
    let creates = ["start-check", "create-if-absent", "concurrent-creates"];
    let both: Vec<&str> = creates.iter().chain(&replaces).copied().collect();
    let f = Faults {
        lax_create: true,
        lax_replace: true,
        ..Faults::default()
    };
    unsafe_with(f, &both).await;
    let f = Faults {
        lax_create: true,
        ..Faults::default()
    };
    unsafe_with(f, &creates).await;
    let f = Faults {
        lax_replace: true,
        ..Faults::default()
    };
    let mut broken = vec!["start-check"];
    broken.extend(replaces);
    unsafe_with(f, &broken).await;
}

/// The lease takeover race: a store that checks `If-Match` and then
/// writes, not atomically, passes every sequential check.
#[tokio::test]
async fn simultaneous_replaces_that_all_win_are_not_safe() {
    let f = Faults {
        racy_replace: true,
        ..Faults::default()
    };
    let report = unsafe_with(f, &["concurrent-replaces"]).await;
    let value = &of(&report, "concurrent-replaces").value;
    assert!(value.contains("8 of 8 simultaneous replaces"), "{value}");
}

#[tokio::test]
async fn a_version_that_survives_an_overwrite_is_not_safe() {
    let f = Faults {
        keeps_version: true,
        ..Faults::default()
    };
    let report = unsafe_with(f, &["read-after-overwrite"]).await;
    let value = &of(&report, "read-after-overwrite").value;
    assert!(value.contains("before a plain overwrite"), "{value}");
}

/// A write that landed, lost its answer (a 503) and was retried by the
/// client gets a 412 for the retry: read back, it is the write's own
/// body, so it is no refusal.
#[tokio::test]
async fn a_write_that_landed_before_its_retry_got_412_is_no_failure() {
    let f = Faults {
        landed: &["create/k", "race/0", "replace/k", "swap/1", "rao/k"],
        ..Faults::default()
    };
    let (store, bucket) = fake(f);
    let report = run(&bucket, &quick()).await.unwrap();
    assert_eq!(report.verdict(), Verdict::Observed, "{report:#?}");
    for name in [
        "create-if-absent",
        "concurrent-creates",
        "replace-if-match",
        "concurrent-replaces",
        "read-after-overwrite",
    ] {
        let c = of(&report, name);
        assert_eq!(c.status, Status::Pass, "{c:?}");
        assert!(c.value.contains("but had landed"), "{c:?}");
    }
    assert_eq!(everything_under(&store).await, Vec::<String>::new());
}

/// A 412 the object does not explain (it holds neither the new body
/// nor the old one) is no verdict, not a failure.
#[tokio::test]
async fn an_unexplained_412_is_an_error() {
    let f = Faults {
        landed: &["create/k", "replace/k"],
        wipe: true,
        ..Faults::default()
    };
    let (_, bucket) = fake(f);
    let report = run(&bucket, &quick()).await.unwrap();
    assert_eq!(
        report.verdict(),
        Verdict::Incomplete(vec!["create-if-absent", "replace-if-match"]),
        "{report:#?}"
    );
    assert_eq!(report.exit_code(), 2);
}

/// A store whose listings hide a just-written object for a moment
/// (150 ms: less than the second the checks once tolerated), while its
/// reads and conditional writes are right, is not compatible: a restore
/// plans from one listing, so a new owner could restore an older head.
/// Every check that lists fails, and the run is unsafe.
#[tokio::test]
async fn a_listing_that_hides_a_new_write_fails() {
    let (store, bucket) = fake(Faults {
        list_lag: Some(Duration::from_millis(150)),
        ..Faults::default()
    });
    let report = run(&bucket, &quick()).await.unwrap();
    for name in [
        "list-new-key",
        "large-object",
        "last-modified",
        "list-paging",
    ] {
        assert_eq!(
            status_of(&report, name),
            Status::Fail,
            "{name}: {report:#?}"
        );
        let value = &of(&report, name).value;
        assert!(
            value.contains("missing from a listing started after its write was acknowledged")
                && value.contains("fork"),
            "{name}: {value}"
        );
    }
    for name in [
        "start-check",
        "create-if-absent",
        "concurrent-creates",
        "replace-if-match",
        "concurrent-replaces",
        "read-after-write",
        "read-after-overwrite",
        "delete-absent",
    ] {
        assert_eq!(
            status_of(&report, name),
            Status::Pass,
            "{name}: {report:#?}"
        );
    }
    assert!(
        matches!(&report.verdict(), Verdict::Unsafe(names) if names.contains(&"list-new-key")),
        "{report:#?}"
    );
    assert_eq!(report.exit_code(), 1);
    assert_eq!(everything_under(&store).await, Vec::<String>::new());
}

/// A slow listing that shows the write passes: what counts is that it
/// started after the write's acknowledgement, not how long it took.
#[tokio::test]
async fn a_slow_listing_that_shows_the_write_passes() {
    let (_, bucket) = fake(Faults {
        slow_list: Some(Duration::from_millis(1_200)),
        ..Faults::default()
    });
    let options = Options {
        paging_keys: None,
        ..quick()
    };
    let report = run(&bucket, &options).await.unwrap();
    for name in ["list-new-key", "large-object", "last-modified"] {
        assert_eq!(
            status_of(&report, name),
            Status::Pass,
            "{name}: {report:#?}"
        );
    }
    assert_eq!(report.verdict(), Verdict::Observed, "{report:#?}");
}

/// A listing that fails, or does not answer in time, is no verdict,
/// never unsafe: only a listing that answers without the write fails.
#[tokio::test]
async fn a_listing_that_fails_or_hangs_gives_no_verdict() {
    let (_, bucket) = fake(Faults {
        list_fails: Some("list/"),
        ..Faults::default()
    });
    let report = run(&bucket, &quick()).await.unwrap();
    assert_eq!(
        status_of(&report, "list-new-key"),
        Status::Error,
        "{report:#?}"
    );
    assert!(
        matches!(&report.verdict(), Verdict::Incomplete(names) if names.contains(&"list-new-key")),
        "{report:#?}"
    );
    assert_eq!(report.exit_code(), 2);

    let (_, bucket) = fake(Faults {
        list_hangs: Some("list/"),
        ..Faults::default()
    });
    let options = Options {
        check_timeout: Duration::from_millis(500),
        paging_keys: None,
        ..quick()
    };
    let report = run(&bucket, &options).await.unwrap();
    assert_eq!(
        status_of(&report, "list-new-key"),
        Status::Error,
        "{report:#?}"
    );
    assert!(
        of(&report, "list-new-key").value.contains("no answer"),
        "{report:#?}"
    );
    assert!(
        matches!(report.verdict(), Verdict::Incomplete(_)),
        "{report:#?}"
    );
}

/// Two writes back to back may list out of order by less than the
/// allowed skew (a warning); by more, the order is broken.
#[tokio::test]
async fn back_to_back_writes_may_list_slightly_out_of_order() {
    let (_, bucket) = fake(Faults {
        shift_b_ms: 300,
        ..Faults::default()
    });
    let c = last_modified(
        &Tracked {
            inner: &bucket,
            written: RefCell::default(),
        },
        &quick(),
    )
    .await;
    assert_eq!(c.status, Status::Warn, "{c:?}");
    assert!(c.value.contains("out of order"), "{c:?}");
    let (_, bucket) = fake(Faults {
        shift_b_ms: 1_500,
        ..Faults::default()
    });
    let c = last_modified(
        &Tracked {
            inner: &bucket,
            written: RefCell::default(),
        },
        &quick(),
    )
    .await;
    assert_eq!(c.status, Status::Fail, "{c:?}");
}

/// A write a check's timeout cut short may land after the cleanup:
/// it is listed and deleted again.
#[tokio::test]
async fn a_write_landing_after_the_cleanup_is_deleted_too() {
    let f = Faults {
        // Lands after the checks that follow and the cleanup's listing.
        late_put: Some(("large/k", Duration::from_secs(4))),
        ..Faults::default()
    };
    let (store, bucket) = fake(f);
    let options = Options {
        check_timeout: Duration::from_secs(1),
        settle: Duration::from_secs(4),
        paging_keys: None,
        ..quick()
    };
    let report = run(&bucket, &options).await.unwrap();
    assert_eq!(status_of(&report, "large-object"), Status::Error);
    assert_eq!((report.left, &report.cleanup_error), (Some(0), &None));
    // Past the late write, whenever the run ended: nothing is left.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(everything_under(&store).await, Vec::<String>::new());
}

/// A store that never answers a delete: the cleanup gives up, says so,
/// and a run otherwise safe exits 2.
#[tokio::test]
async fn a_cleanup_that_hangs_is_given_up() {
    struct Hangs(ObjectStoreBucket);
    impl Bucket for Hangs {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            Bucket::get(&self.0, key).await
        }
        async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
            self.0.create(key, body).await
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            self.0.replace(key, body, expected).await
        }
    }
    impl Store for Hangs {
        async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError> {
            Store::list(&self.0, prefix).await
        }
        async fn list_page(
            &self,
            prefix: &str,
            after: Option<&str>,
            max: usize,
        ) -> Result<wasmkeep_cluster::store::Page, BucketError> {
            self.0.list_page(prefix, after, max).await
        }
        async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
            self.0.list_dirs(prefix).await
        }
        async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
            self.0.copy(from, to).await
        }
        async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
            Store::put(&self.0, key, body).await
        }
        async fn delete(&self, _: &str) -> Result<(), BucketError> {
            std::future::pending().await
        }
        async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
            wasmkeep_cluster::store::Store::delete(self, key).await
        }
    }
    impl Target for Hangs {
        async fn head_modified_ms(&self, key: &str) -> Result<Option<u64>, BucketError> {
            self.0.head_modified_ms(key).await
        }
    }
    let (_, inner) = memory("scratch");
    let bucket = Hangs(inner);
    let t = Tracked {
        inner: &bucket,
        written: RefCell::default(),
    };
    t.put("mine", b"x".to_vec()).await.unwrap();
    let options = Options {
        check_timeout: Duration::from_millis(200),
        ..quick()
    };
    let (left, why) = bounded_cleanup(&t, &options).await;
    assert_eq!(left, None);
    assert!(why.unwrap().contains("no answer"));
}

#[tokio::test]
async fn cleanup_deletes_only_what_the_run_wrote() {
    let (store, bucket) = memory("scratch");
    let t = Tracked {
        inner: &bucket,
        written: RefCell::new(BTreeSet::new()),
    };
    t.put("mine", b"x".to_vec()).await.unwrap();
    Store::put(&bucket, "theirs", b"y".to_vec()).await.unwrap();
    let (left, why) = cleanup(&t, &quick()).await;
    assert_eq!((left, why), (Some(1), None));
    assert_eq!(everything_under(&store).await, ["scratch/theirs"]);
}

#[tokio::test]
async fn a_scratch_prefix_that_holds_anything_is_refused_untouched() {
    let (store, bucket) = memory("scratch");
    Store::put(&bucket, "theirs", b"keep".to_vec())
        .await
        .unwrap();
    assert_eq!(
        run(&bucket, &quick()).await.unwrap_err(),
        NotRun::NotEmpty(1)
    );
    assert_eq!(everything_under(&store).await, ["scratch/theirs"]);
}

#[tokio::test]
async fn only_the_scratch_prefix_is_written() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cluster = ObjectStoreBucket::new(Arc::clone(&store), "wk");
    Store::put(&cluster, "nodes/a", b"lease".to_vec())
        .await
        .unwrap();
    let scratch = ObjectStoreBucket::new(Arc::clone(&store), "wk/diagnose/run-1");
    let report = run(&scratch, &quick()).await.unwrap();
    assert_eq!(report.verdict(), Verdict::Observed, "{report:#?}");
    assert_eq!(everything_under(&store).await, ["wk/nodes/a"]);
}

/// Two runs given one `--prefix-for-test` at once: each in its own
/// folder, both safe, and neither deletes the other's keys.
#[tokio::test]
async fn two_runs_at_once_do_not_meet() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    Store::put(
        &ObjectStoreBucket::new(Arc::clone(&store), "wk/shared"),
        "theirs",
        b"keep".to_vec(),
    )
    .await
    .unwrap();
    let bucket = |run: &str| {
        let scratch = scratch_for(Some("shared"), run).unwrap();
        ObjectStoreBucket::new(Arc::clone(&store), scratch_prefix("wk", &scratch).unwrap())
    };
    let (one, two) = (bucket("run-1-1"), bucket("run-1-2"));
    let options = Options {
        paging_keys: None,
        ..quick()
    };
    let (a, b) = tokio::join!(run(&one, &options), run(&two, &options));
    for report in [a.unwrap(), b.unwrap()] {
        assert_eq!(report.verdict(), Verdict::Observed, "{report:#?}");
        assert_eq!(report.left, Some(0), "{report:#?}");
    }
    assert_eq!(everything_under(&store).await, ["wk/shared/theirs"]);
}

#[tokio::test]
async fn paging_can_be_skipped() {
    let (_, bucket) = memory("scratch");
    let options = Options {
        paging_keys: None,
        ..quick()
    };
    let report = run(&bucket, &options).await.unwrap();
    assert_eq!(status_of(&report, "list-paging"), Status::Skipped);
    assert_eq!(report.verdict(), Verdict::Observed);
}

#[test]
fn an_error_without_a_failure_is_no_verdict() {
    let report = Report {
        checks: vec![
            check("a", Status::Pass, ""),
            check("b", Status::Error, "no answer"),
            check("c", Status::Warn, "slow"),
        ],
        left: Some(0),
        cleanup_error: None,
    };
    assert_eq!(report.verdict(), Verdict::Incomplete(vec!["b"]));
    assert_eq!(report.exit_code(), 2);
    let report = Report {
        checks: vec![check("b", Status::Error, ""), check("d", Status::Fail, "")],
        ..report
    };
    assert_eq!(report.verdict(), Verdict::Unsafe(vec!["d"]));
}

/// A failed cleanup keeps the verdict, but a safe run exits 2: objects
/// are left to delete by hand. An unsafe one still exits 1.
#[test]
fn a_failed_cleanup_says_where_it_wrote_and_exits_2() {
    let report = Report {
        checks: vec![check("a", Status::Pass, "")],
        left: Some(3),
        cleanup_error: Some("deleting x: bucket unavailable: 503".into()),
    };
    let text = report.to_text("s3://b/p", "s3://b/p/diagnose/run-1/");
    assert!(
        text.contains("cleanup FAILED: 3 object(s) left under s3://b/p/diagnose/run-1/"),
        "{text}"
    );
    assert!(
        text.ends_with("required behaviour observed by these checks (not a proof of safety)\n"),
        "{text}"
    );
    assert_eq!(report.exit_code(), 2);
    let json = report.to_json("s3://b/p", "s");
    assert_eq!(json["cleanup"]["ok"], false);
    assert_eq!(json["exit_code"], 2);
    let left_only = Report {
        cleanup_error: None,
        left: Some(1),
        ..report.clone()
    };
    assert_eq!(left_only.exit_code(), 2);
    let failed = Report {
        checks: vec![check("a", Status::Fail, "")],
        ..report
    };
    assert_eq!(failed.exit_code(), 1);
}

#[test]
fn skew_is_judged_on_the_whole_interval() {
    let max = 1_000;
    // Whole seconds, written within 200 ms: within tolerance.
    let judge = |stamp, precision, before, after| {
        let (lo, hi) = skew_window(stamp, precision, before, after);
        judge_skew("s", lo, hi, max).status
    };
    assert_eq!(judge(10_000, 1_000, 10_100, 10_300), Status::Pass);
    // The bucket 3 s ahead whatever the rounding.
    assert_eq!(judge(13_000, 1_000, 10_000, 10_200), Status::Fail);
    // 3 s behind.
    assert_eq!(judge(7_000, 1_000, 10_000, 10_200), Status::Fail);
    // Maybe beyond: part of the interval is out.
    assert_eq!(judge(11_000, 1_000, 10_000, 10_200), Status::Warn);
    // A second boundary between the readings widens one window past
    // the tolerance; intersected with the next, it is back within.
    assert_eq!(skew_window(10_000, 1_000, 9_900, 10_100), (-100, 1_100));
    assert_eq!(skew_window(10_000, 1_000, 10_250, 10_300), (-300, 750));
    let both = narrow(Some((-100, 1_100)), (-300, 750));
    assert_eq!(both, (-100, 750));
    assert_eq!(judge_skew("s", both.0, both.1, max).status, Status::Pass);
    assert_eq!(narrow(Some((0, 100)), (500, 600)), (0, 600));
}

#[test]
fn the_scratch_prefix_is_never_the_root() {
    assert_eq!(
        scratch_prefix("wk", "diagnose/x").as_deref(),
        Some("wk/diagnose/x")
    );
    assert_eq!(scratch_prefix("", "/d/").as_deref(), Some("d"));
    for bad in ["", "/", "a//b", "../x", "a/./b"] {
        assert_eq!(scratch_prefix("wk", bad), None, "{bad:?}");
    }
}

/// Every run gets its own folder, under `--prefix-for-test` too.
#[test]
fn every_run_writes_in_its_own_folder() {
    assert_eq!(
        scratch_for(None, "run-1").as_deref(),
        Some("diagnose/run-1")
    );
    assert_eq!(
        scratch_for(Some("/diagnose/today/"), "run-1").as_deref(),
        Some("diagnose/today/run-1")
    );
    for bad in ["", "/", "a//b", "../x"] {
        assert_eq!(scratch_for(Some(bad), "run-1"), None, "{bad:?}");
    }
    assert!(run_folder().starts_with("run-"));
    assert_ne!(run_folder().split('-').nth(2), None, "run-<ms>-<pid>");
}
