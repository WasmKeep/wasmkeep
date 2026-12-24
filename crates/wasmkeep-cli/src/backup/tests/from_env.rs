//! `backup restore --from-env` (#892): the archive under its own settings,
//! the target under the environment's. The two stores are S3 servers with
//! different keys, regions and endpoints, each refusing the other's requests.
use super::s3::S3;
use super::*;

/// As `run` opens the two sides.
fn open(
    args: &Restore,
    environment: &Settings,
    settle: &Arc<wasmkeep_server::settle::Settle>,
) -> anyhow::Result<RestoreSides> {
    let file = args.from_env.as_deref();
    restore_sides(&args.from, file, &args.bucket, environment, Some(settle))
}

/// The live bucket under `prod`, the archive under `fleet`.
struct Sides {
    dir: tempfile::TempDir,
    live: Arc<S3>,
    archive: Arc<S3>,
}
impl Sides {
    /// Both servers, and the run in the archive of an app that `f` holds.
    async fn new(f: &Fixture) -> (Self, String) {
        let sides = Self {
            dir: tempfile::tempdir().unwrap(),
            live: S3::start("live", "us-east-1").await,
            archive: S3::start("archive", "eu-west-3").await,
        };
        std::fs::write(sides.env_file(), sides.archive.env_file()).unwrap();
        let mut args = f.args();
        args.to = "s3://archive/fleet".into();
        let id = create(&args, &f.source, "", &sides.archive.store, "fleet")
            .await
            .unwrap();
        (sides, id)
    }
    fn env_file(&self) -> PathBuf {
        self.dir.path().join("archive.env")
    }
    fn args(&self, id: &str, in_place: bool) -> Restore {
        Restore {
            from: "s3://archive/fleet".into(),
            bucket: "s3://live/prod".into(),
            from_env: Some(self.env_file()),
            ..restore_args(id, in_place)
        }
    }
    /// What the CLI does, without the process's environment and with no
    /// late-write wait.
    async fn restore(&self, args: &Restore) -> anyhow::Result<()> {
        let settle = wasmkeep_server::settle::Settle::new();
        let environment = Settings::of(self.live.settings());
        let sides = open(args, &environment, &settle)?;
        restore::execute_settled(
            args,
            &sides.archive,
            &sides.ap,
            sides.archive_endpoint.as_deref(),
            &sides.target,
            &sides.tp,
            std::time::Duration::ZERO,
            settle,
        )
        .await
    }
    /// No request went to a store under the other's settings, and each
    /// holds only its own side's keys.
    async fn kept_apart(&self) {
        assert_eq!(self.live.refused(), [""; 0]);
        assert_eq!(self.archive.refused(), [""; 0]);
        for key in self.live.keys().await {
            assert!(
                key.starts_with("prod/apps/")
                    || key.starts_with("prod/state/")
                    || key.starts_with("prod/formats/"),
                "{key} in the target"
            );
        }
        for key in self.archive.keys().await {
            let family = key.strip_prefix("fleet/").unwrap();
            assert!(
                [
                    "data/",
                    "runs/",
                    "restoring/",
                    "before-restore/",
                    "latest",
                    "prune-lock"
                ]
                .iter()
                .any(|own| family.starts_with(own)),
                "{key} in the archive"
            );
        }
    }
    async fn journal(&self) -> Value {
        let bytes = read(&self.live.store, "prod/apps/acme/shop/restoring", META_MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
    async fn restored_txid(&self) -> u64 {
        let tmp = tempfile::tempdir().unwrap();
        history::replay(
            &self.live.store,
            "prod/state/acme/shop/actors/counter/alice/",
            &tmp.path().join("actor.db"),
            MAX,
        )
        .await
        .unwrap()
        .position
        .txid
    }
}

#[tokio::test]
async fn each_side_of_a_restore_uses_its_own_settings() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let (sides, id) = Sides::new(&f).await;
    sides.restore(&sides.args(&id, false)).await.unwrap();
    sides.kept_apart().await;
    assert_eq!(sides.restored_txid().await, 2);
    assert!(
        sides
            .archive
            .keys()
            .await
            .contains(&format!("fleet/restoring/{id}"))
    );
    let live = sides.live.keys().await;
    assert!(live.contains(&"prod/apps/acme/shop/current".to_owned()));
    assert!(!live.contains(&"prod/apps/acme/shop/restoring".to_owned()));
}

/// As before the flag: one environment for both sides, so an archive under
/// other keys is refused, before the target is written.
#[tokio::test]
async fn without_the_flag_both_sides_use_the_environment() {
    let f = Fixture::new().await;
    let (sides, id) = Sides::new(&f).await;
    let mut args = sides.args(&id, false);
    args.from_env = None;
    // The environment's endpoint is the target's server, which has no such
    // bucket.
    assert!(sides.restore(&args).await.is_err());
    assert_eq!(sides.archive.taken(), [""; 0]);
    assert!(!sides.live.refused().is_empty());
    assert_eq!(sides.live.keys().await, [""; 0]);
}

/// The undo run, its pin and its label go to the archive, and undo from it.
#[tokio::test]
async fn an_in_place_restore_writes_its_undo_run_to_the_archive() {
    let mut f = Fixture::new().await;
    let (sides, id) = Sides::new(&f).await;
    sides.restore(&sides.args(&id, false)).await.unwrap();
    assert_eq!(sides.restored_txid().await, 1);
    // A write since, at the next position of the restored history.
    f.increment().await;
    for (tail, meta) in list_bounded(&f.source, "state/acme/shop/actors/")
        .await
        .unwrap()
    {
        let bytes = read(&f.source, meta.location.as_ref(), MAX).await.unwrap();
        let to = format!("prod/state/acme/shop/actors/{tail}");
        put(&sides.live.store, &to, bytes, true).await.unwrap();
    }
    assert_eq!(sides.restored_txid().await, 2);

    sides.restore(&sides.args(&id, true)).await.unwrap();
    sides.kept_apart().await;
    assert_eq!(sides.restored_txid().await, 1);
    let labels = list_bounded(&sides.archive.store, "fleet/before-restore/")
        .await
        .unwrap();
    let label = labels.values().next().unwrap().location.clone();
    let undo = read(&sides.archive.store, label.as_ref(), META_MAX)
        .await
        .unwrap();
    let undo = String::from_utf8(undo).unwrap();
    assert_ne!(undo, id);
    let archived = sides.archive.keys().await;
    assert!(archived.contains(&format!("fleet/restoring/{undo}")));
    assert!(archived.contains(&format!("fleet/runs/{undo}/root")));

    sides.restore(&sides.args(&undo, true)).await.unwrap();
    sides.kept_apart().await;
    assert_eq!(sides.restored_txid().await, 2);
}

#[tokio::test]
async fn a_restore_that_failed_in_its_copy_resumes_with_the_same_file() {
    let f = Fixture::new().await;
    let (sides, id) = Sides::new(&f).await;
    let mut args = sides.args(&id, false);
    sides.live.fail_puts(Some("prod/state/"));
    assert!(sides.restore(&args).await.is_err());
    sides.live.fail_puts(None);
    let journal = sides.journal().await;
    assert_eq!(journal["phase"], "copy");
    args.resume = Some(text(&journal, "nonce").unwrap().to_owned());

    // Without the file, the archive is not the environment's: nothing moves.
    let mut bare = sides.args(&id, false);
    bare.resume = args.resume.clone();
    bare.from_env = None;
    assert!(sides.restore(&bare).await.is_err());
    assert_eq!(sides.journal().await, journal);

    sides.restore(&args).await.unwrap();
    assert_eq!(sides.archive.refused(), [""; 0]);
    assert_eq!(sides.restored_txid().await, 1);
    // Done: a resume answers from the target alone.
    let archive = sides.archive.taken().len();
    sides.restore(&args).await.unwrap();
    assert_eq!(sides.archive.taken().len(), archive);
}

/// `--abort` empties the target and asks the archive nothing, whichever
/// settings it is given for it.
#[tokio::test]
async fn an_abort_sends_the_archive_no_request() {
    let f = Fixture::new().await;
    let (sides, id) = Sides::new(&f).await;
    for with_file in [true, false] {
        sides.live.fail_puts(Some("prod/state/acme/shop/alarms/"));
        assert!(
            sides.restore(&sides.args(&id, false)).await.is_err(),
            "the alarm index was not written"
        );
        sides.live.fail_puts(None);
        assert_eq!(sides.journal().await["phase"], "copy");
        assert_eq!(sides.restored_txid().await, 1);
        let archive = (sides.archive.taken(), sides.archive.keys().await);

        let mut args = sides.args(&id, false);
        args.run = None;
        args.abort = true;
        if !with_file {
            args.from_env = None;
        }
        sides.restore(&args).await.unwrap();
        assert_eq!(archive, (sides.archive.taken(), sides.archive.keys().await));
        sides.kept_apart().await;
        let live = sides.live.keys().await;
        assert!(!live.iter().any(|key| key.starts_with("prod/state/")));
        assert!(!live.contains(&"prod/apps/acme/shop/restoring".to_owned()));
    }
}

fn sides_of(
    from: &str,
    file: &str,
    bucket: &str,
    environment: &[(&str, &str)],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("archive.env");
    std::fs::write(&path, format!("AWS_REGION=us-east-1\n{file}\n")).unwrap();
    let args = Restore {
        from: from.into(),
        bucket: bucket.into(),
        from_env: Some(path),
        ..restore_args("run", false)
    };
    let environment = environment
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let environment = Settings::of(environment);
    open(&args, &environment, &wasmkeep_server::settle::Settle::new()).map(drop)
}

/// The refusals of `create --to-env`, one for one
/// (`rereview_destination_refuses_ambiguous_addressing`).
#[test]
fn the_archives_settings_are_refused_as_a_destinations_are() {
    for (settings, why) in [
        ("AWS_BUCKET=other", "bucket override"),
        ("AWS_BUCKET_NAME=other", "bucket override"),
        ("bucket=other", "bucket override"),
        ("bucket_name=other", "bucket override"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true", "virtual-hosted"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false", "virtual-hosted"),
        (
            "AWS_ENDPOINT=https://archive.s3.us-east-1.amazonaws.com",
            "bucket-hosted",
        ),
        (
            "AWS_ENDPOINT=https://other.s3.us-east-1.amazonaws.com",
            "bucket-hosted",
        ),
        (
            "AWS_ENDPOINT=https://archive.storage.example.com",
            "bucket-hosted",
        ),
        // The target's bucket.
        (
            "AWS_ENDPOINT=https://LIVE.storage.example.com./",
            "bucket-hosted",
        ),
        ("AWS_ENDPOINT=https://minio.example.com/bucket", "origin"),
        ("AWS_ENDPOINT=https://minio.example.com/?bucket=x", "origin"),
        (
            "AWS_ENDPOINT=https://user:password@minio.example.com",
            "origin",
        ),
        ("AWS_NOT_A_SETTING=1", "unsupported S3 setting"),
        ("no equals sign", "NAME=value"),
    ] {
        let error = sides_of(
            "s3://archive/fleet",
            settings,
            "s3://live/prod",
            &[("AWS_REGION", "us-east-1")],
        )
        .expect_err(settings);
        let error = format!("{error:#}");
        assert!(error.contains(why), "{settings}: {error}");
        assert!(!error.contains("password"), "{error}");
    }
}

/// With two endpoints, the target's may be the one that names the other
/// side's bucket: its writes would land in the archive.
#[test]
fn a_target_endpoint_that_names_the_archives_bucket_is_refused() {
    let environment = |endpoint| [("AWS_REGION", "us-east-1"), ("AWS_ENDPOINT", endpoint)];
    let file = "AWS_ENDPOINT=https://archive-store.example.com";
    let error = sides_of(
        "s3://archive/fleet",
        file,
        "s3://live/prod",
        &environment("https://archive.storage.example.com"),
    )
    .expect_err("accepted the archive's bucket host");
    assert!(error.to_string().contains("bucket-hosted"), "{error:#}");
    sides_of(
        "s3://archive/fleet",
        file,
        "s3://live/prod",
        &environment("https://storage.example.com"),
    )
    .unwrap();
}

#[test]
fn overlapping_sides_are_refused_whatever_the_endpoints() {
    let environment = [
        ("AWS_REGION", "us-east-1"),
        ("AWS_ENDPOINT", "https://one.example.com"),
    ];
    let file = "AWS_ENDPOINT=https://two.example.com";
    for from in ["s3://live", "s3://live/prod", "s3://live/prod/archive"] {
        let error = sides_of(from, file, "s3://live/prod", &environment).expect_err(from);
        assert!(error.to_string().contains("may overlap"), "{error:#}");
    }
    sides_of("s3://live/fleet", file, "s3://live/prod", &environment).unwrap();
    // Two AWS partitions never hold the same bucket.
    let china = "AWS_ENDPOINT=https://s3.cn-north-1.amazonaws.com.cn";
    let aws = [("AWS_REGION", "us-east-1")];
    sides_of("s3://live/prod", china, "s3://live/prod", &aws).unwrap();
}

#[test]
fn a_missing_settings_file_is_named() {
    let args = Restore {
        from_env: Some("no-such-archive.env".into()),
        ..restore_args("run", false)
    };
    let settle = wasmkeep_server::settle::Settle::new();
    let error = open(&args, &Settings::of(Vec::new()), &settle)
        .map(drop)
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("no-such-archive.env"),
        "{error:#}"
    );
}

/// No part of a settings file's line is ever in an error, whichever part a
/// typing slip made of a secret: the file and the line are named instead.
#[test]
fn an_error_names_the_line_of_a_settings_file_and_none_of_its_text() {
    let f = tempfile::tempdir().unwrap();
    let path = f.path().join("archive.env");
    for (line, why) in [
        // The `=` is the token's own padding: the token is the "name".
        ("AWS_SESSION_TOKEN: FQoGsecretZXIvYXdzE==", "unsupported"),
        ("AWS_SECRET_ACCESS_KEY secret/abc=", "unsupported"),
        ("AWS_SECRET_ACCESS_KEY: secret-with-no-equals", "NAME=value"),
        ("secret", "NAME=value"),
        ("secret=", "unsupported"),
        ("AWS_BUCKET=secret", "bucket override"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST=secret", "virtual-hosted"),
        // Two settings on one line, which the first one's value swallows.
        (
            "AWS_ALLOW_HTTP=true AWS_SECRET_ACCESS_KEY=secret",
            "malformed value",
        ),
        ("AWS_TIMEOUT=secret", "malformed value"),
        (
            "AWS_REGION=eu-west-3 AWS_SECRET_ACCESS_KEY=secret",
            "malformed value",
        ),
    ] {
        // Line 4, after a comment, a blank line and a good one.
        std::fs::write(
            &path,
            format!("# the archive\n\nAWS_ACCESS_KEY_ID=AKID\n  {line}\n"),
        )
        .unwrap();
        let mut create = Create {
            bucket: "s3://live/prod".into(),
            to: "s3://archive/fleet".into(),
            app: None,
            all: true,
            history: History::Head,
            require_continuous: None,
            history_retention_secs: 3600,
            cache: None,
            to_env: None,
            secrets: Default::default(),
            endpoint: None,
        };
        create.to_env = Some(path.clone());
        let restore = Restore {
            from: "s3://archive/fleet".into(),
            bucket: "s3://live/prod".into(),
            from_env: Some(path.clone()),
            ..restore_args("run", false)
        };
        let environment = Settings::of(vec![("AWS_REGION".to_owned(), "us-east-1".to_owned())]);
        let settle = wasmkeep_server::settle::Settle::new();
        for (flag, error) in [
            ("--to-env", destination(&create).map(drop).unwrap_err()),
            (
                "--from-env",
                open(&restore, &environment, &settle).map(drop).unwrap_err(),
            ),
        ] {
            let error = format!("{error:#} {error:?}");
            assert!(!error.contains("secret"), "{flag}: {error}");
            assert!(!error.contains("AWS_"), "{flag}: {error}");
            assert!(error.contains("archive.env:4: "), "{flag}: {error}");
            assert!(error.contains(why), "{flag}, {line}: {error}");
        }
    }
    // A key without its secret is no one line's fault.
    std::fs::write(&path, "AWS_REGION=eu-west-3\nAWS_ACCESS_KEY_ID=AKID\n").unwrap();
    let error = configured("s3://archive/fleet", Some(&path), None)
        .map(drop)
        .unwrap_err();
    let error = format!("{error:#} {error:?}");
    assert!(error.contains("archive.env: "), "{error}");
    assert!(!error.contains("AKID"), "{error}");
}

/// The same URL may name a bucket at each of two endpoints. A restore begun
/// with `--from-env` goes on with the archive it began with: a resume that
/// opens another one, even a whole copy of it, is refused before anything
/// is written to either.
#[tokio::test]
async fn a_resume_from_another_endpoints_copy_is_refused() {
    let f = Fixture::new().await;
    let mut create_args = f.args();
    create_args.to = "s3://archive/fleet".into();
    let own = S3::start("archive", "eu-west-3").await;
    // The environment's endpoint: its bucket has the archive's name, and
    // holds the target and a copy of the archive.
    let env = S3::start("archive", "us-east-1").await;
    let id = create(&create_args, &f.source, "", &own.store, "fleet")
        .await
        .unwrap();
    for (tail, meta) in list_bounded(&own.store, "fleet/").await.unwrap() {
        let bytes = read(&own.store, meta.location.as_ref(), MAX).await.unwrap();
        put(&env.store, &format!("fleet/{tail}"), bytes, true)
            .await
            .unwrap();
    }
    let sides = Sides {
        dir: tempfile::tempdir().unwrap(),
        live: env,
        archive: own,
    };
    std::fs::write(sides.env_file(), sides.archive.env_file()).unwrap();
    let other = sides.dir.path().join("other.env");
    std::fs::write(&other, sides.live.env_file()).unwrap();
    let with = |from_env: Option<PathBuf>, resume: Option<&str>| Restore {
        bucket: "s3://archive/prod".into(),
        from_env,
        resume: resume.map(str::to_owned),
        ..sides.args(&id, false)
    };
    for begun_with_file in [true, false] {
        let right = begun_with_file.then(|| sides.env_file());
        sides.live.fail_puts(Some("prod/state/"));
        assert!(sides.restore(&with(right.clone(), None)).await.is_err());
        sides.live.fail_puts(None);
        let journal = sides.journal().await;
        let nonce = text(&journal, "nonce").unwrap().to_owned();
        let before = (sides.live.keys().await, sides.archive.keys().await);
        let (wrong, says): (Vec<_>, _) = if begun_with_file {
            let address = sides.archive.settings()[3].1.clone();
            assert_eq!(journal["binding"]["from_endpoint"], json!(address));
            let says = format!("pass --from-env with the settings of {address}");
            (vec![None, Some(other.clone())], says)
        } else {
            // As every older version writes and reads it.
            let fields: Vec<_> = journal["binding"].as_object().unwrap().keys().collect();
            assert_eq!(
                fields,
                ["app", "bucket", "deploy", "from", "in_place", "root", "run"]
            );
            let says = "rerun without --from-env".to_owned();
            (vec![Some(sides.env_file()), Some(other.clone())], says)
        };
        for wrong in wrong {
            for resume in [Some(nonce.as_str()), None] {
                let error = sides
                    .restore(&with(wrong.clone(), resume))
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains(&says), "{error:#}");
                assert_eq!(sides.journal().await, journal);
                let after = (sides.live.keys().await, sides.archive.keys().await);
                assert_eq!(before, after);
            }
        }
        // A key may change meanwhile, the endpoint not.
        sides.restore(&with(right, Some(&nonce))).await.unwrap();
        assert_eq!(sides.restored_txid().await, 1);
        for (_, meta) in list_bounded(&sides.live.store, "prod/").await.unwrap() {
            sides.live.store.delete(&meta.location).await.unwrap();
        }
    }
}
