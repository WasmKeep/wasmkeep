use std::path::{Path, PathBuf};

use super::{NodeFile, parse, parse_any};

const SHOP: &str = r#"
[process]
id = "edge-1"
data-dir = ".wasmkeep/data"

[listen]
public = "0.0.0.0:8080"
public-advertise = "http://10.0.0.11:8080"
cluster = "0.0.0.0:7443"
cluster-advertise = "https://10.0.0.11:7443"
metrics = "127.0.0.1:9100"
metrics-hosts = ["Node1.Internal.", "node1.internal"]

[limits]
max-sockets-per-node = 50000
sqlite-heap-bytes = 2147483648

[[app]]
name = "acme/shop"
node-id = "shop-1"
hostnames = ["Shop.Example.com."]
secrets-key = ["keys/shop.key"]
max-sockets = 20000
min-resident = 200
max-resident = 800
max-front-requests = 32
front-cpu-budget-ms = 50
max-app-blob-bytes = 1073741824
allow-outbound = ["127.0.0.1/32"]
allow-outbound-port = [587]
allow-connection = ["10.1.0.0/16:5432"]
outbound-ca = ["ca/internal.pem"]
front-env = ["env/shop-front.env"]

[app.env]
cart = ["env/cart.env", "env/cart-2.env"]

[app.access]
cart = "existing"
"#;

const BLOG: &str = r#"
[[app]]
name = "acme/blog"
node-id = "blog-1"
hostnames = ["blog.example.com", "www.blog.example.com"]
data-dir = "data/blog"
no-secrets = true
"#;

/// A cluster node's `[listen]`, for entries with a node id.
const LISTEN: &str = "[listen]\npublic-advertise = \"http://10.0.0.1:8080\"\ncluster = \"0.0.0.0:7443\"\ncluster-advertise = \"https://10.0.0.1:7443\"\n";
/// The same without a cluster listener.
const PLAIN: &str = "[listen]\npublic-advertise = \"http://10.0.0.1:8080\"\n";

fn at() -> &'static Path {
    Path::new("/etc/wasmkeep/wasmkeep-node.toml")
}

fn err_any(text: &str) -> String {
    match parse_any(text, at()) {
        Ok(f) => panic!("expected a refusal, parsed {} apps", f.apps.len()),
        Err(e) => e,
    }
}

fn err(text: &str) -> String {
    match parse(text, at()) {
        Ok(f) => panic!("expected a refusal, parsed {} apps", f.apps.len()),
        Err(e) => e,
    }
}

/// One entry of the app `name` with `node-id` and `rest`.
fn app(name: &str, node: &str, rest: &str) -> String {
    format!("[[app]]\nname = \"{name}\"\nnode-id = \"{node}\"\nno-secrets = true\n{rest}\n")
}

#[test]
fn the_adr_example_parses_every_field_with_paths_from_the_file() {
    let f = parse(SHOP, at()).unwrap();
    let dir = Path::new("/etc/wasmkeep");
    assert_eq!(f.process.id.as_deref(), Some("edge-1"));
    assert_eq!(f.process.data_dir, Some(dir.join(".wasmkeep/data")));
    assert_eq!(f.listen.public, Some("0.0.0.0:8080".parse().unwrap()));
    assert_eq!(
        f.listen.public_advertise.as_deref(),
        Some("http://10.0.0.11:8080")
    );
    assert_eq!(f.listen.cluster, Some("0.0.0.0:7443".parse().unwrap()));
    assert_eq!(
        f.listen.cluster_advertise.as_deref(),
        Some("https://10.0.0.11:7443")
    );
    assert_eq!(f.listen.metrics, Some("127.0.0.1:9100".parse().unwrap()));
    assert_eq!(f.listen.metrics_hosts, ["node1.internal"]);
    assert_eq!(f.limits.max_sockets_per_node, Some(50_000));
    assert_eq!(f.limits.sqlite_heap_bytes, Some(2 << 30));
    assert_eq!(f.apps.len(), 1);
    let a = &f.apps[0];
    assert_eq!((a.tenant.as_str(), a.name.as_str()), ("acme", "shop"));
    assert_eq!(a.node_id.as_deref(), Some("shop-1"));
    assert_eq!(a.hostnames, ["shop.example.com"]);
    assert_eq!(a.secrets_keys, [dir.join("keys/shop.key")]);
    assert!(!a.no_secrets);
    assert_eq!(a.max_sockets, Some(20_000));
    assert_eq!((a.min_resident, a.max_resident), (Some(200), Some(800)));
    assert_eq!(a.max_front_requests, Some(32));
    assert_eq!(a.front_cpu_budget_ms, Some(50));
    assert_eq!(a.max_app_blob_bytes, Some(1 << 30));
    assert_eq!(a.allow_outbound, ["127.0.0.1/32".parse().unwrap()]);
    assert_eq!(a.allow_outbound_port, [587]);
    assert_eq!(a.allow_connection, ["10.1.0.0/16:5432".parse().unwrap()]);
    assert_eq!(a.outbound_ca, [dir.join("ca/internal.pem")]);
    assert_eq!(a.front_env, [dir.join("env/shop-front.env")]);
    assert_eq!(
        a.env,
        [
            ("cart".to_owned(), dir.join("env/cart.env")),
            ("cart".to_owned(), dir.join("env/cart-2.env")),
        ]
    );
    assert_eq!(a.access, [("cart".to_owned(), "existing".to_owned())]);
    assert!(
        a.at.starts_with("/etc/wasmkeep/wasmkeep-node.toml:"),
        "{}",
        a.at
    );
}

#[test]
fn a_second_app_is_served_and_each_entry_maps_as_its_flags() {
    // SHOP has a cluster listener; BLOG names its own data directory.
    let two = format!("{SHOP}{BLOG}");
    let file = parse(&two, at()).unwrap();
    assert_eq!(file.apps.len(), 2);
    assert!(file.several());
    let mut base = serve(&["--bucket", "s3://b", "--node-file", "unused.toml"]).unwrap();
    file.apply_entry(1, &mut base).unwrap();
    assert_eq!(base.app, Some(("acme".to_owned(), "blog".to_owned())));
    assert_eq!(base.node_id.as_deref(), Some("blog-1"));
    assert_eq!(base.data_dir, PathBuf::from("/etc/wasmkeep/data/blog"));
    assert!(base.no_secrets);
    assert_eq!(base.cluster_listen, Some("0.0.0.0:7443".parse().unwrap()));
    // An entry's resident floor and cap are the pool's business, not a
    // flag: the entry still maps.
    let mut base = serve(&["--bucket", "s3://b", "--node-file", "unused.toml"]).unwrap();
    file.apply_entry(0, &mut base).unwrap();
    assert_eq!(base.app, Some(("acme".to_owned(), "shop".to_owned())));
    // One app with no hostname table is served as one app.
    let one = parse(
        &app("acme/shop", "x", "").replace("node-id = \"x\"\n", ""),
        at(),
    )
    .unwrap();
    assert!(!one.several());
    // A mistake in the second entry is reported as that mistake.
    let e = err(&format!(
        "{SHOP}{}",
        BLOG.replace("no-secrets", "no-secret")
    ));
    assert!(e.contains("unknown key \"no-secret\""), "{e}");
}

#[test]
fn no_app_is_refused() {
    let e = err("[process]\nid = \"edge-1\"\n");
    assert!(e.contains("[[app]]"), "{e}");
}

#[test]
fn unknown_keys_are_refused_with_the_file_line_and_key() {
    for (text, key, line) in [
        (
            "colour = 1\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "colour",
            1,
        ),
        (
            "[process]\nids = \"a\"\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "ids",
            2,
        ),
        (
            "[listen]\npublik = \"0.0.0.0:1\"\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "publik",
            2,
        ),
        (
            "[limits]\nmax-sockets = 1\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "max-sockets",
            2,
        ),
        (
            app("acme/shop", "shop-1", "hostname = \"a.b\""),
            "hostname",
            5,
        ),
    ] {
        let e = err(&text);
        assert!(e.contains(&format!("unknown key {key:?}")), "{e}");
        assert!(
            e.starts_with(&format!("/etc/wasmkeep/wasmkeep-node.toml:{line}:")),
            "{e}"
        );
    }
}

#[test]
fn invalid_values_are_refused_naming_the_field() {
    for (rest, field) in [
        ("hostnames = [\"shop.example.com:443\"]", "hostnames"),
        ("hostnames = [\"-shop.example.com\"]", "hostnames"),
        ("hostnames = [\"shop..example.com\"]", "hostnames"),
        ("hostnames = [\"a.com\", \"A.com.\"]", "hostnames"),
        ("max-sockets = -1", "max-sockets"),
        ("max-sockets = 60000", "max-sockets"),
        ("min-resident = 900\nmax-resident = 800", "min-resident"),
        ("front-cpu-budget-ms = 0", "front-cpu-budget-ms"),
        ("max-front-requests = 0", "max-front-requests"),
        ("max-app-blob-bytes = 0", "max-app-blob-bytes"),
        ("max-app-blob-bytes = \"1G\"", "max-app-blob-bytes"),
        ("allow-outbound = [\"not-a-range\"]", "allow-outbound"),
        ("allow-outbound-port = [0]", "allow-outbound-port"),
        ("allow-connection = [\"10.0.0.0/8:0\"]", "allow-connection"),
        ("allow-outbound-port = [70000]", "allow-outbound-port"),
        ("no-alarms = \"yes\"", "no-alarms"),
        ("blob-link-base = \"shop.example.com\"", "blob-link-base"),
        (
            "blob-link-base = \"https://shop.example.com/files\"",
            "blob-link-base",
        ),
        (
            "blob-link-base = \"https://user@shop.example.com\"",
            "blob-link-base",
        ),
        ("[app.env]\n_front = [\"f.env\"]", "env"),
        ("[app.env]\ncart = \"f.env\"", "env"),
        ("[app.access]\ncart = \"everyone\"", "access"),
    ] {
        let e = err(&format!("{LISTEN}{}", app("acme/shop", "shop-1", rest)));
        assert!(e.contains(field), "{rest}: {e}");
        assert!(e.starts_with("/etc/wasmkeep/wasmkeep-node.toml:"), "{e}");
    }
    for (text, field) in [
        (app("acme", "shop-1", ""), "name"),
        (app("acme/Shop", "shop-1", ""), "name"),
        (app("acme/shop", "Shop_1", ""), "node-id"),
        (
            "[[app]]\nname = \"acme/shop\"\nsecrets-key = [\"k\"]\nno-secrets = true\n".into(),
            "no-secrets",
        ),
        (
            "[[app]]\nname = \"acme/shop\"\nsecrets-key = [\"a\", \"b\", \"c\"]\n".into(),
            "secrets-key",
        ),
        (
            "[process]\nid = \"Edge 1\"\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "id",
        ),
        (
            "[listen]\npublic = \"localhost\"\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "public",
        ),
        (
            "[listen]\npublic-advertise = \"10.0.0.1:8080\"\n".to_owned()
                + &app("acme/shop", "shop-1", ""),
            "public-advertise",
        ),
        (
            "[listen]\ncluster = \"0.0.0.0:7443\"\n".to_owned() + &app("acme/shop", "shop-1", ""),
            "cluster-advertise",
        ),
        (
            "[listen]\ncluster = \"0.0.0.0:7443\"\ncluster-advertise = \"http://10.0.0.1:7443\"\n"
                .to_owned()
                + &app("acme/shop", "shop-1", ""),
            "cluster-advertise",
        ),
        (
            "[[app]]\nname = \"acme/shop\"\nnode-id = \"a\"\n".into(),
            "public-advertise",
        ),
        (
            format!("[limits]\nmax-sockets-per-node = 10\n{LISTEN}")
                + &app("acme/shop", "shop-1", "max-sockets = 11"),
            "max-sockets",
        ),
        (
            format!("[limits]\nsqlite-heap-bytes = 1048576\n{LISTEN}")
                + &app("acme/shop", "shop-1", ""),
            "sqlite-heap-bytes",
        ),
        (
            format!("[limits]\nsqlite-heap-bytes = \"4 GiB\"\n{LISTEN}")
                + &app("acme/shop", "shop-1", ""),
            "sqlite-heap-bytes",
        ),
        ("app = 1\n".into(), "[[app]]"),
    ] {
        let e = err(&text);
        assert!(e.contains(field), "{text}: {e}");
        assert!(e.starts_with("/etc/wasmkeep/wasmkeep-node.toml:"), "{e}");
    }
}

#[test]
fn hostnames_are_normalized() {
    let f = parse(
        &format!(
            "{LISTEN}{}",
            app(
                "acme/shop",
                "shop-1",
                "hostnames = [\"WWW.Shop.Example.COM.\", \"xn--bcher-kva.example\"]",
            )
        ),
        at(),
    )
    .unwrap();
    assert_eq!(
        f.apps[0].hostnames,
        ["www.shop.example.com", "xn--bcher-kva.example"]
    );
}

#[test]
fn entries_are_compared_whatever_the_number_of_apps() {
    let listen = LISTEN;
    for (apps, why) in [
        (
            app("acme/shop", "shop-1", "") + &app("acme/shop", "shop-2", ""),
            "acme/shop is listed twice",
        ),
        (
            app("acme/shop", "n-1", "") + &app("acme/blog", "n-1", ""),
            "node id n-1 is listed twice",
        ),
        (
            app("acme/shop", "shop-1", "hostnames = [\"a.example\"]")
                + &app("acme/blog", "blog-1", "hostnames = [\"A.example.\"]"),
            "hostname a.example is listed twice",
        ),
        (
            app("acme/shop", "shop-1", "data-dir = \"/srv/d\"")
                + &app(
                    "acme/blog",
                    "blog-1",
                    "data-dir = \"/srv/d/state/acme/shop\"",
                ),
            "overlap",
        ),
        (
            "[process]\ndata-dir = \"/srv/d\"\n".to_owned()
                + &app("acme/shop", "shop-1", "")
                + &app(
                    "acme/blog",
                    "blog-1",
                    "data-dir = \"/srv/d/state/acme/shop/x\"",
                ),
            "overlap",
        ),
    ] {
        let e = err_any(&format!("{listen}{apps}"));
        assert!(e.contains(why), "{why}: {e}");
        assert!(e.starts_with("/etc/wasmkeep/wasmkeep-node.toml:"), "{e}");
    }
    // Two node ids of different apps, different roots: fine.
    let ok = format!(
        "{listen}{}{}",
        app("acme/shop", "shop-1", ""),
        app("acme/blog", "blog-1", "")
    );
    assert_eq!(parse_any(&ok, at()).unwrap().apps.len(), 2);
}

#[test]
fn resident_floors_must_fit_the_process_limit() {
    let listen = LISTEN;
    let f = parse_any(
        &format!(
            "{listen}{}{}",
            app("acme/shop", "shop-1", "min-resident = 600"),
            app("acme/blog", "blog-1", "min-resident = 500")
        ),
        at(),
    )
    .unwrap();
    assert!(f.check_resident_floors(1_100).is_ok());
    let e = f.check_resident_floors(1_000).unwrap_err();
    assert!(e.contains("min-resident"), "{e}");
    assert!(e.contains("1100") && e.contains("1000"), "{e}");
}

/// `wasmkeep serve` with `argv`.
fn serve(argv: &[&str]) -> Result<crate::ServeArgs, String> {
    use clap::Parser as _;
    let mut all = vec!["wasmkeep", "serve"];
    all.extend_from_slice(argv);
    match crate::Cli::try_parse_from(all).map_err(|e| e.to_string())? {
        crate::Cli {
            command: crate::Command::Serve(args),
            ..
        } => Ok(*args),
        _ => unreachable!(),
    }
}

/// `args` through a node file, set on a command line that has only the
/// process flags and `--node-file`.
fn through_file(file: &NodeFile) -> crate::ServeArgs {
    let mut base = serve(&["--bucket", "s3://b", "--node-file", "unused.toml"]).unwrap();
    file.apply_to(&mut base).unwrap();
    base.node_file = None;
    base
}

const EVERY_APP_FLAG: &[&str] = &[
    "--bucket",
    "s3://b",
    "--app",
    "acme/shop",
    "--node-id",
    "shop-1",
    "--advertise",
    "http://10.0.0.11:8080",
    "--listen",
    "0.0.0.0:8080",
    "--cluster-listen",
    "0.0.0.0:7443",
    "--cluster-advertise",
    "https://10.0.0.11:7443",
    "--metrics-listen",
    "127.0.0.1:9100",
    "--max-sockets-per-node",
    "40000",
    "--sqlite-heap-bytes",
    "1073741824",
    "--max-queued-bytes-per-client",
    "0",
    "--max-sockets-per-app",
    "20000",
    "--data-dir",
    "/srv/data",
    "--secrets-key",
    "/k/shop.key",
    "--secrets-key",
    "/k/shop-next.key",
    "--env",
    "cart=/e/cart.env",
    "--env",
    "cart=/e/cart-2.env",
    "--front-env",
    "/e/front.env",
    "--access",
    "cart=existing",
    "--allow-outbound",
    "127.0.0.1/32",
    "--allow-outbound-port",
    "587",
    "--outbound-ca",
    "/ca.pem",
    "--max-front-requests",
    "32",
    "--front-cpu-budget-ms",
    "70",
    "--max-app-blob-bytes",
    "4096",
    "--no-alarms",
];

#[test]
fn serve_app_is_a_one_entry_file_with_the_same_meaning() {
    for argv in [
        EVERY_APP_FLAG.to_vec(),
        vec!["--bucket", "s3://b", "--app", "acme/shop"],
        vec!["--bucket", "s3://b", "--app", "acme/shop", "--no-secrets"],
        // Flags the file does not take stay flags.
        vec![
            "--bucket",
            "s3://b/p",
            "--app",
            "acme/shop",
            "--max-instances",
            "64",
            "--idle-timeout-secs",
            "5",
        ],
    ] {
        let flags = serve(&argv).unwrap();
        let file = NodeFile::from_serve(&flags).expect("--app is a one-entry file");
        assert_eq!(file.apps.len(), 1);
        assert!(file.apps[0].hostnames.is_empty(), "no hostname table");
        let mut base = serve(&{
            let mut v = vec!["--node-file", "unused.toml"];
            // The process flags of this command line.
            let mut i = 0;
            while i < argv.len() {
                if matches!(
                    argv[i],
                    "--bucket" | "--max-instances" | "--idle-timeout-secs"
                ) {
                    v.push(argv[i]);
                    v.push(argv[i + 1]);
                }
                i += 1;
            }
            v
        })
        .unwrap();
        file.apply_to(&mut base).unwrap();
        base.node_file = None;
        assert_eq!(format!("{base:?}"), format!("{flags:?}"), "{argv:?}");
    }
    // Without --app there is no app to describe.
    let actors = serve(&["--actor", "counter=c.wasm"]).unwrap();
    assert!(NodeFile::from_serve(&actors).is_none());
}

#[test]
fn every_field_of_a_file_maps_as_its_flag() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().display().to_string();
    let text = r#"
[process]
data-dir = "data"

[listen]
public = "0.0.0.0:8080"
public-advertise = "http://10.0.0.11:8080"
cluster = "0.0.0.0:7443"
cluster-advertise = "https://10.0.0.11:7443"
metrics = "127.0.0.1:9100"

[limits]
max-sockets-per-node = 40000
sqlite-heap-bytes = 1073741824
max-queued-bytes-per-client = 0

[[app]]
name = "acme/shop"
node-id = "shop-1"
secrets-key = ["k/shop.key", "k/shop-next.key"]
max-sockets = 20000
max-front-requests = 32
front-cpu-budget-ms = 70
max-app-blob-bytes = 4096
no-alarms = true
allow-outbound = ["127.0.0.1/32"]
allow-outbound-port = [587]
outbound-ca = ["ca.pem"]
front-env = ["e/front.env"]

[app.env]
cart = ["e/cart.env", "e/cart-2.env"]

[app.access]
cart = "existing"
"#;
    let path = dir.path().join("wasmkeep-node.toml");
    std::fs::write(&path, text).unwrap();
    let file = super::read(&path).unwrap();
    let got = through_file(&file);
    let p = |rel: &str| format!("{d}/{rel}");
    let (k1, k2, e1, e2, fe, ca, data) = (
        p("k/shop.key"),
        p("k/shop-next.key"),
        format!("cart={}", p("e/cart.env")),
        format!("cart={}", p("e/cart-2.env")),
        p("e/front.env"),
        p("ca.pem"),
        p("data"),
    );
    let mut argv: Vec<&str> = EVERY_APP_FLAG.to_vec();
    for (flag, value) in [
        ("/k/shop.key", k1.as_str()),
        ("/k/shop-next.key", k2.as_str()),
        ("cart=/e/cart.env", e1.as_str()),
        ("cart=/e/cart-2.env", e2.as_str()),
        ("/e/front.env", fe.as_str()),
        ("/ca.pem", ca.as_str()),
        ("/srv/data", data.as_str()),
    ] {
        let at = argv.iter().position(|a| *a == flag).unwrap();
        argv[at] = value;
    }
    let want = serve(&argv).unwrap();
    assert_eq!(format!("{got:?}"), format!("{want:?}"));
    // An app's own data-dir wins over the process's.
    let own = parse(
        &format!(
            "[process]\ndata-dir = \"data\"\n{}",
            app("acme/shop", "a", "data-dir = \"/srv/shop\"").replace("node-id = \"a\"\n", "")
        ),
        &path,
    )
    .unwrap();
    assert_eq!(through_file(&own).data_dir, PathBuf::from("/srv/shop"));
}

#[test]
fn fields_this_version_cannot_honour_are_refused_when_serving() {
    for rest in [
        "hostnames = [\"shop.example.com\"]",
        "min-resident = 1",
        "max-resident = 10",
    ] {
        let text = app("acme/shop", "x", rest).replace("node-id = \"x\"\n", "");
        let file = parse(&text, at()).expect(rest);
        let mut base = serve(&["--bucket", "s3://b", "--node-file", "f"]).unwrap();
        let e = file.apply_to(&mut base).unwrap_err().to_string();
        let field = rest.split(' ').next().unwrap();
        assert!(e.contains(field), "{rest}: {e}");
        assert!(e.contains("not available"), "{rest}: {e}");
    }
}

#[test]
fn the_node_file_flag_refuses_the_flags_it_replaces() {
    assert!(
        serve(&["--node-file", "f"])
            .unwrap_err()
            .contains("--bucket")
    );
    for extra in [
        &["--app", "acme/shop"][..],
        &["--node-id", "a"],
        &["--listen", "127.0.0.1:1"],
        &["--data-dir", "d"],
        &["--secrets-key", "k"],
        &["--env", "c=f"],
        &["--front-cpu-budget-ms", "5"],
        &["--max-sockets-per-app", "5"],
        &["--sqlite-heap-bytes", "1073741824"],
        &["--no-alarms"],
        &["--otlp-endpoint", "http://collector:4318"],
        &["--trace-sample", "0.25"],
        &["--trace-trust-incoming"],
        &["--actor", "c=c.wasm"],
    ] {
        let mut argv = vec!["--bucket", "s3://b", "--node-file", "f"];
        argv.extend_from_slice(extra);
        let e = serve(&argv).unwrap_err();
        assert!(e.contains("cannot be used with"), "{extra:?}: {e}");
    }
    // The heap cap has a floor, as in the file.
    for low in ["0", "1048576"] {
        assert!(serve(&["--sqlite-heap-bytes", low]).is_err(), "{low}");
    }
    assert!(serve(&["--sqlite-heap-bytes", "67108864"]).is_ok());
    // Process flags stay.
    assert!(
        serve(&[
            "--bucket",
            "s3://b",
            "--node-file",
            "f",
            "--max-instances",
            "8"
        ])
        .is_ok()
    );
}

/// Several apps in one process (ADR 0038, section 5): node hops use the
/// cluster port only, so a file of several apps needs a cluster listener,
/// and `--cluster-plaintext accept` is refused with it.
#[test]
fn several_apps_need_the_cluster_port_and_refuse_plain_http_between_nodes() {
    let two = format!(
        "{PLAIN}{}{}",
        app("acme/shop", "shop-1", ""),
        app("acme/blog", "blog-1", "")
    );
    let e = err_any(&two);
    assert!(e.contains("cluster listener"), "{e}");
    let tls = "[listen]\npublic-advertise = \"http://10.0.0.1:8080\"\ncluster = \"0.0.0.0:7443\"\ncluster-advertise = \"https://10.0.0.1:7443\"\n";
    let two = format!(
        "{tls}{}{}",
        app("acme/shop", "shop-1", ""),
        app("acme/blog", "blog-1", "")
    );
    let file = parse_any(&two, at()).unwrap();
    assert!(file.check_plaintext(false).is_ok());
    let e = file.check_plaintext(true).unwrap_err();
    assert!(e.contains("--cluster-plaintext accept"), "{e}");
    // One app routed by hostname is served as several are: refused too.
    let hosts = parse(
        &format!(
            "{LISTEN}{}",
            app("acme/shop", "shop-1", "hostnames = [\"a.test\"]")
        ),
        at(),
    )
    .unwrap();
    assert!(hosts.check_plaintext(true).is_err());
    // One app keeps today's behaviour in both modes.
    let one = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert!(one.check_plaintext(true).is_ok());
}

/// Several apps and none sets a socket ceiling: one app can take every
/// session, which start logs (ADR 0038, section 8).
#[test]
fn several_apps_without_a_socket_ceiling_are_warned_about() {
    let tls = "[listen]\npublic-advertise = \"http://10.0.0.1:8080\"\ncluster = \"0.0.0.0:7443\"\ncluster-advertise = \"https://10.0.0.1:7443\"\n";
    let none = parse_any(
        &format!(
            "{tls}{}{}",
            app("acme/shop", "shop-1", ""),
            app("acme/blog", "blog-1", "")
        ),
        at(),
    )
    .unwrap();
    let w = none.warnings();
    assert_eq!(w.len(), 3, "{w:?}");
    assert!(w[1].contains("acme/shop") && w[2].contains("acme/blog"));
    assert!(w[0].contains("max-sockets"), "{w:?}");
    let some = parse_any(
        &format!(
            "{tls}{}{}",
            app("acme/shop", "shop-1", "max-sockets = 100"),
            app("acme/blog", "blog-1", "")
        ),
        at(),
    )
    .unwrap();
    let w = some.warnings();
    assert_eq!(w.len(), 2, "{w:?}");
    assert!(w.iter().all(|line| line.contains("requests-per-second")));
    let one = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert!(one.warnings().is_empty());
}

#[test]
fn blob_link_base_is_an_apps_field() {
    let file = parse(
        &format!(
            "{LISTEN}{}",
            app(
                "acme/shop",
                "shop-1",
                "blob-link-base = \"https://files.example.net/\""
            )
        ),
        at(),
    )
    .unwrap();
    assert_eq!(
        file.apps[0].blob_link_base.as_deref(),
        Some("https://files.example.net")
    );
}

/// ADR 0042: `[process] idle-compaction = false` turns idle compaction off
/// for every app of the process, as `serve --no-idle-compaction` does; on
/// by default, and a value that is not a boolean is refused.
#[test]
fn idle_compaction_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.idle_compaction, None);
    assert!(!through_file(&on).no_idle_compaction);
    let off = parse(
        &format!(
            "[process]\nidle-compaction = false\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(off.process.idle_compaction, Some(false));
    assert!(through_file(&off).no_idle_compaction);
    let e = err(&format!(
        "[process]\nidle-compaction = 0\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("idle-compaction"), "{e}");
    assert!(serve(&["--no-idle-compaction"]).unwrap().no_idle_compaction);
    assert!(!serve(&[]).unwrap().no_idle_compaction);
}

/// ADR 0020, amendment of 2026-11-27: `[process] lease-removal = false`
/// keeps released node leases for every app of the process, as `serve
/// --no-lease-removal` does; on by default, and a value that is not a
/// boolean is refused.
#[test]
fn lease_removal_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.lease_removal, None);
    assert!(!through_file(&on).no_lease_removal);
    let off = parse(
        &format!(
            "[process]\nlease-removal = false\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(off.process.lease_removal, Some(false));
    assert!(through_file(&off).no_lease_removal);
    let e = err(&format!(
        "[process]\nlease-removal = 0\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("lease-removal"), "{e}");
    assert!(serve(&["--no-lease-removal"]).unwrap().no_lease_removal);
    assert!(!serve(&[]).unwrap().no_lease_removal);
}

/// ADR 0041, section 9: `[process] placement = false` turns placement off
/// for every app of the process, as `serve --no-placement` does; on by
/// default, and a value that is not a boolean is refused.
#[test]
fn placement_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.placement, None);
    assert!(!through_file(&on).no_placement);
    let off = parse(
        &format!(
            "[process]\nplacement = false\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(off.process.placement, Some(false));
    assert!(through_file(&off).no_placement);
    let e = err(&format!(
        "[process]\nplacement = \"no\"\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("placement"), "{e}");
    // The flag.
    assert!(serve(&["--no-placement"]).unwrap().no_placement);
    assert!(!serve(&[]).unwrap().no_placement);
}

/// ADR 0040, section 14: `[process] rebalance = false` stops spread actors
/// being moved home for every app of the process, as `serve
/// --no-rebalance` does; on by default, and a value that is not a boolean
/// is refused.
#[test]
fn rebalance_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.rebalance, None);
    assert!(!through_file(&on).no_rebalance);
    let off = parse(
        &format!(
            "[process]\nrebalance = false\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(off.process.rebalance, Some(false));
    let args = through_file(&off);
    assert!(args.no_rebalance);
    assert!(!args.no_placement, "placement stays on");
    let e = err(&format!(
        "[process]\nrebalance = 1\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("rebalance"), "{e}");
    assert!(serve(&["--no-rebalance"]).unwrap().no_rebalance);
    assert!(!serve(&[]).unwrap().no_rebalance);
}

/// ADR 0057: `[process] rebalance-by-load = true` moves running actors by
/// load for every app of the process, as `serve --rebalance-by-load` does;
/// off by default, and a value that is not a boolean is refused.
#[test]
fn rebalance_by_load_is_a_process_switch_off_by_default() {
    let off = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(off.process.rebalance_by_load, None);
    assert!(!through_file(&off).rebalance_by_load);
    let on = parse(
        &format!(
            "[process]\nrebalance-by-load = true\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(on.process.rebalance_by_load, Some(true));
    let args = through_file(&on);
    assert!(args.rebalance_by_load);
    assert!(!args.no_rebalance, "rebalancing stays on");
    let e = err(&format!(
        "[process]\nrebalance-by-load = \"yes\"\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("rebalance-by-load"), "{e}");
    assert!(serve(&["--rebalance-by-load"]).unwrap().rebalance_by_load);
    assert!(!serve(&[]).unwrap().rebalance_by_load);
}

/// ADR 0046: `[process] witness = false` withholds the capability word
/// `witness` for every app of the process, as `serve --no-witness` does;
/// announced by default, and a value that is not a boolean is refused.
#[test]
fn witness_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.witness, None);
    assert!(!through_file(&on).no_witness);
    let off = parse(
        &format!(
            "[process]\nwitness = false\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(off.process.witness, Some(false));
    let args = through_file(&off);
    assert!(args.no_witness);
    assert!(!args.no_rebalance, "rebalancing stays on");
    let e = err(&format!(
        "[process]\nwitness = 1\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("witness"), "{e}");
    assert!(serve(&["--no-witness"]).unwrap().no_witness);
    assert!(!serve(&[]).unwrap().no_witness);
}

#[test]
fn traces_node_file_settings_and_ratio_validation() {
    let text = "[process]\notlp-endpoint = 'http://localhost:4318'\ntrace-sample = 0.5\ntrace-trust-incoming = true\n[[app]]\nname = 'acme/shop'\n";
    let file = parse_any(text, at()).unwrap();
    assert_eq!(
        file.process.otlp_endpoint.as_deref(),
        Some("http://localhost:4318")
    );
    assert_eq!(file.process.trace_sample, Some(0.5));
    assert_eq!(file.process.trace_trust_incoming, Some(true));
    for invalid in ["-0.1", "1.1", "nan", "inf", "'0.5'"] {
        assert!(err_any(&text.replace("0.5", invalid)).contains("trace-sample"));
    }
    for ratio in ["0", "1", "0.0", "1.0"] {
        assert!(parse_any(&text.replace("0.5", ratio), at()).is_ok());
    }
}

#[test]
fn traces_cli_defaults_overrides_and_node_round_trip() {
    let args = serve(&[]).unwrap();
    assert!(args.otlp_endpoint.is_none());
    assert_eq!(args.trace_sample, 0.01);
    assert!(!args.trace_trust_incoming);
    for value in ["NaN", "inf", "1.1", "-0.1"] {
        assert!(serve(&["--trace-sample", value]).is_err());
    }
    let args = serve(&[
        "--bucket",
        "s3://b",
        "--app",
        "acme/shop",
        "--otlp-endpoint",
        "http://collector:4318",
        "--trace-sample",
        "0.25",
        "--trace-trust-incoming",
    ])
    .unwrap();
    let round = through_file(&NodeFile::from_serve(&args).unwrap());
    assert_eq!(round.otlp_endpoint, args.otlp_endpoint);
    assert_eq!(round.trace_sample, args.trace_sample);
    assert!(round.trace_trust_incoming);
}

#[test]
fn idle_sweep_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.idle_sweep, None);
    assert!(!through_file(&on).no_idle_sweep);
    let off = parse(
        &format!(
            "[process]\nidle-sweep = false\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(off.process.idle_sweep, Some(false));
    assert!(through_file(&off).no_idle_sweep);
    let e = err(&format!(
        "[process]\nidle-sweep = 0\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("idle-sweep"), "{e}");
    assert!(serve(&["--no-idle-sweep"]).unwrap().no_idle_sweep);
    assert!(!serve(&[]).unwrap().no_idle_sweep);
}

#[test]
fn resealing_is_a_process_switch_on_by_default() {
    let on = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(on.process.resealing, None);
    assert!(!through_file(&on).no_resealing);
    let app = app("acme/shop", "shop-1", "");
    let off = format!("[process]\nresealing = false\n{LISTEN}{app}");
    let off = parse(&off, at()).unwrap();
    assert_eq!(off.process.resealing, Some(false));
    assert!(through_file(&off).no_resealing);
    let e = err(&format!("[process]\nresealing = 0\n{LISTEN}{app}"));
    assert!(e.contains("resealing"), "{e}");
    assert!(serve(&["--no-resealing"]).unwrap().no_resealing);
    assert!(!serve(&[]).unwrap().no_resealing);
}

/// ADR 0032, section 3: `connection` is a key of an app's table, never of
/// the process, mapping a binding to the file of its URL, as
/// `--connection NAME=FILE` gives it; a name that is not a binding name
/// and a value that is not a file are refused.
#[test]
fn connection_is_an_app_key_naming_a_file_per_binding() {
    let f = parse(
        &format!(
            "{LISTEN}{}",
            app(
                "acme/shop",
                "shop-1",
                "[app.connection]\nmain = \"pg/main.url\"\n"
            )
        ),
        at(),
    )
    .unwrap();
    assert_eq!(
        f.apps[0].connection,
        [(
            "main".to_owned(),
            PathBuf::from("/etc/wasmkeep/pg/main.url")
        )]
    );
    assert_eq!(
        through_file(&f).connection,
        [(
            "main".to_owned(),
            PathBuf::from("/etc/wasmkeep/pg/main.url")
        )]
    );
    let e = err(&format!(
        "{LISTEN}{}",
        app("acme/shop", "shop-1", "[app.connection]\nma-in = \"x\"\n")
    ));
    assert!(e.contains("binding name"), "{e}");
    let e = err(&format!(
        "{LISTEN}{}",
        app("acme/shop", "shop-1", "[app.connection]\nmain = 1\n")
    ));
    assert!(e.contains("expected a file name"), "{e}");
    let e = err(&format!(
        "[process]\nconnection = {{ main = \"x\" }}\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("connection"), "{e}");
    // The flag, and its grammar.
    let args = serve(&["--connection", "main=/run/pg.url"]).unwrap();
    assert_eq!(
        args.connection,
        [("main".to_owned(), PathBuf::from("/run/pg.url"))]
    );
    for bad in ["main", "Main=x", "main=", "ma-in=x"] {
        assert!(serve(&["--connection", bad]).is_err(), "{bad}");
    }
}

/// ADR 0048, amendment of 2026-12-05: `[process] experimental-wasi-0-3 =
/// true` runs components built for WASI 0.3 for every app of the process,
/// as `serve --experimental-wasi-0-3` does; off by default, and a value
/// that is not a boolean is refused.
#[test]
fn the_wasi_0_3_opt_in_is_a_process_switch_off_by_default() {
    let off = parse(&format!("{LISTEN}{}", app("acme/shop", "shop-1", "")), at()).unwrap();
    assert_eq!(off.process.experimental_wasi_0_3, None);
    assert!(!through_file(&off).experimental_wasi_0_3);
    let on = parse(
        &format!(
            "[process]\nexperimental-wasi-0-3 = true\n{LISTEN}{}",
            app("acme/shop", "shop-1", "")
        ),
        at(),
    )
    .unwrap();
    assert_eq!(on.process.experimental_wasi_0_3, Some(true));
    assert!(through_file(&on).experimental_wasi_0_3);
    let e = err(&format!(
        "[process]\nexperimental-wasi-0-3 = \"yes\"\n{LISTEN}{}",
        app("acme/shop", "shop-1", "")
    ));
    assert!(e.contains("experimental-wasi-0-3"), "{e}");
    // The flag.
    assert!(
        serve(&["--experimental-wasi-0-3"])
            .unwrap()
            .experimental_wasi_0_3
    );
    assert!(!serve(&[]).unwrap().experimental_wasi_0_3);
}

/// What a node's own flags or file say its addresses are, which guests'
/// outbound HTTP is refused: IP addresses only, a name being possibly a
/// proxy's or a CDN's.
#[test]
fn a_node_is_told_its_addresses_by_what_it_listens_on_and_advertises() {
    let told = |args: &crate::ServeArgs| -> Vec<String> {
        let told = crate::serve::told_addresses(args);
        told.iter().map(ToString::to_string).collect()
    };
    let args = serve(&[
        "--app=acme/shop",
        "--bucket=s3://b",
        "--node-id=n1",
        "--listen=198.51.100.1:8080",
        "--advertise=http://198.51.100.2:8080",
        "--cluster-listen=198.51.100.3:7443",
        "--cluster-advertise=https://[2001:db8::4]:7443",
        "--metrics-listen=198.51.100.5:9100",
        "--blob-link-base=https://198.51.100.6",
    ])
    .unwrap();
    let mut all = told(&args);
    all.sort();
    assert_eq!(
        all,
        [
            "198.51.100.1",
            "198.51.100.2",
            "198.51.100.3",
            "198.51.100.5",
            "198.51.100.6",
            "2001:db8::4",
        ]
    );

    let named = serve(&[
        "--app=acme/shop",
        "--bucket=s3://b",
        "--node-id=n1",
        "--listen=127.0.0.1:8080",
        "--advertise=http://node1.example.com:8080",
        "--cluster-plaintext=accept",
        "--blob-link-base=https://shop.example.com",
    ])
    .unwrap();
    assert_eq!(told(&named), ["127.0.0.1"]);
}

#[test]
fn a_file_names_the_https_port_and_its_certificates() {
    let https = LISTEN.replace("[listen]", "[listen]\nhttps = \"0.0.0.0:443\"");
    let certificate = "[[certificate]]\ncert = \"tls/a.pem\"\nkey = \"/k/a.key\"\n";
    let apps = app("acme/shop", "s1", "");
    let text = format!("{https}\n{certificate}{certificate}{apps}");
    let file = parse(&text, at()).unwrap();
    assert_eq!(file.edge.https_listen, Some("0.0.0.0:443".parse().unwrap()));
    assert_eq!(
        file.edge.tls_cert,
        [Path::new("/etc/wasmkeep/tls/a.pem"); 2]
    );
    assert_eq!(file.edge.tls_key, [Path::new("/k/a.key"); 2]);
    assert_eq!(file.edge.max_connections_per_address, 256);
    let both = https.replace(
        "[listen]",
        "[listen]\nhttp = \"0.0.0.0:80\"\nacme-webroot = \"w\"\nhttps-public-port = 8443",
    );
    let file = parse(&format!("{both}\n{certificate}{apps}"), at()).unwrap();
    assert_eq!(file.edge.http_listen, Some("0.0.0.0:80".parse().unwrap()));
    assert_eq!(file.edge.https_public_port, Some(8_443));
    let webroot = file.edge.acme_webroot.unwrap();
    assert_eq!(webroot, Path::new("/etc/wasmkeep/w"));
    let limits = "[limits]\nmax-connections-per-address = 0\n";
    let file = parse(&format!("{text}\n{limits}"), at()).unwrap();
    assert_eq!(file.edge.max_connections_per_address, 0);

    let listen = |key: &str| LISTEN.replace("[listen]", &format!("[listen]\n{key}"));
    for (text, why) in [
        (
            format!("{}\n{apps}", listen("http = \"0.0.0.0:80\"")),
            "http needs https",
        ),
        (
            format!("{}\n{apps}", listen("acme-webroot = \"w\"")),
            "acme-webroot needs http",
        ),
        (format!("{https}\n{apps}"), "needs a [[certificate]]"),
        (
            format!("{LISTEN}\n{certificate}{apps}"),
            "is for [listen] https",
        ),
        (
            format!("{https}\n[[certificate]]\ncert = \"a.pem\"\n{apps}"),
            "key is required",
        ),
        (
            format!("{https}\n[certificate]\ncert = \"a.pem\"\n{apps}"),
            "expected [[certificate]]",
        ),
        (
            format!("{https}\n{certificate}name = \"x\"\n{apps}"),
            "unknown key",
        ),
    ] {
        let e = err(&text);
        assert!(e.contains(why), "{e}");
    }
}

/// `[certificates]`: three lines for certificates of its own accord, and each thing that is
/// missing is told with what to write.
#[test]
fn a_file_has_certificates_ordered() {
    let listen = |keys: &str| LISTEN.replace("[listen]", &format!("[listen]\n{keys}"));
    let https = "https = \"0.0.0.0:443\"\n";
    let both = format!("{https}http = \"0.0.0.0:80\"\n");
    let apps = app("acme/shop", "s1", "hostnames = [\"Shop.Example.com\"]");
    let auto = "[certificates]\nauto = true\nterms-agreed = true\n";
    let file = parse(&format!("{}{auto}{apps}", listen(&both)), at()).unwrap();
    assert!(file.edge.auto && file.edge.acme_terms_agreed);
    assert_eq!((&file.edge.authority, &file.edge.contact), (&None, &None));
    let more = "authority = \"letsencrypt-staging\"\ncontact = \"ops@example.com\"\n";
    let file = parse(&format!("{}{auto}{more}{apps}", listen(&both)), at()).unwrap();
    assert_eq!(
        file.edge.authority.unwrap(),
        "https://acme-staging-v02.api.letsencrypt.org/directory"
    );
    assert_eq!(file.edge.contact.unwrap(), "mailto:ops@example.com");
    // Beside one that is brought; and turned off, with the rest left as it is.
    let brought = "[[certificate]]\ncert = \"a.pem\"\nkey = \"a.key\"\n";
    assert!(parse(&format!("{}{auto}{brought}{apps}", listen(&both)), at()).is_ok());
    let off = auto.replace("auto = true", "auto = false");
    assert!(parse(&format!("{}{off}{brought}{apps}", listen(&both)), at()).is_ok());

    let nameless = app("acme/shop", "s1", "");
    for (text, why) in [
        (
            format!("{}{auto}{apps}", listen(https)),
            "needs [listen] http, e.g. \"0.0.0.0:80\"",
        ),
        (format!("{LISTEN}{auto}{apps}"), "needs [listen] https"),
        (
            format!("{}{auto}{nameless}", listen(&both)),
            "hostnames = [",
        ),
        (
            format!("{}{off}{apps}", listen(&both)),
            "[certificates] with auto = true",
        ),
        (
            format!(
                "{}{auto}authority = \"http://ca.test\"\n{apps}",
                listen(&both)
            ),
            "letsencrypt-staging",
        ),
        (
            format!("{}{auto}contact = \"ops\"\n{apps}", listen(&both)),
            "one e-mail address",
        ),
        (
            format!("{}{auto}email = \"ops\"\n{apps}", listen(&both)),
            "unknown key",
        ),
    ] {
        let e = err(&text);
        assert!(e.contains(why) && e.starts_with("/etc/wasmkeep/"), "{e}");
    }
}

#[test]
fn operator_limits_are_local_to_each_app() {
    let caps = "requests-per-second = 100\nrequest-burst = 20\nactor-cpu-budget-ms = 25";
    let shop = app("acme/shop", "a", caps);
    let blog = app("beta/shop", "b", "max-sockets = 100");
    let file = parse(&format!("{LISTEN}{shop}{blog}"), at()).unwrap();
    let warnings = file.warnings().join("\n");
    assert!(warnings.contains("beta/shop"), "{warnings}");
    assert!(!warnings.contains("acme/shop"), "{warnings}");
    let one = parse(&format!("{LISTEN}{shop}"), at()).unwrap();
    assert!(one.check_plaintext(true).is_err());
    assert!(err_any(&format!("{PLAIN}{shop}")).contains("cluster listener"));
    let mut args = through_file(&one);
    let budget = Some(std::time::Duration::from_millis(25));
    assert_eq!(args.app_limits.actor_cpu, budget);
    assert!(args.app_limits.limits_requests());
    args.cpu_budget_ms = 24;
    for err in [one.apply_to(&mut args), file.apply_entry(0, &mut args)] {
        assert!(err.unwrap_err().to_string().contains("--cpu-budget-ms"));
    }
    args.cpu_budget_ms = 25;
    file.apply_entry(0, &mut args).unwrap();
    assert!(args.app_limits.limits_requests());
    assert_eq!(args.app_limits.actor_cpu, budget);
    file.apply_entry(1, &mut args).unwrap();
    assert!(!args.app_limits.limits_requests());
    assert_eq!(args.app_limits.actor_cpu, None);
}

#[test]
fn operator_limits_need_positive_integers_and_a_rate_pair() {
    for bad in [
        "requests-per-second = 100",
        "request-burst = 1",
        "requests-per-second = 0\nrequest-burst = 1",
        "requests-per-second = 2\nrequest-burst = -1",
        "requests-per-second = 2.5\nrequest-burst = 1",
        "actor-cpu-budget-ms = 0",
        "actor-cpu-budget-ms = \"10\"",
    ] {
        let error = err_any(&format!("{LISTEN}{}", app("acme/shop", "a", bad)));
        assert!(!error.contains("unknown"), "{bad}: {error}");
    }
}

#[test]
fn the_two_app_example_sets_separate_limits() {
    let doc = include_str!("../../../docs/deploy/several-apps.md");
    let (_, example) = doc.split_once("```toml\n").unwrap();
    let file = parse(example.split_once("```").unwrap().0, at()).unwrap();
    assert_eq!(file.apps.len(), 2);
    assert!(file.warnings().is_empty());
    for (i, ms) in [25, 10].into_iter().enumerate() {
        let mut args = serve(&["--bucket", "s3://b", "--node-file", "node.toml"]).unwrap();
        file.apply_entry(i, &mut args).unwrap();
        assert_eq!(
            args.app_limits.actor_cpu,
            Some(std::time::Duration::from_millis(ms))
        );
        assert!(args.app_limits.limits_requests());
        assert_eq!(
            args.app_limits.sql_cpu,
            (i == 0).then_some(std::time::Duration::from_millis(40))
        );
        assert_eq!(args.app_limits.max_sql_in_flight(), (i == 0).then_some(2));
    }
}

#[test]
fn only_a_rate_on_a_cluster_node_needs_mutual_tls() {
    let cpu = app("acme/shop", "a", "actor-cpu-budget-ms = 25");
    let file = parse(&format!("{PLAIN}{cpu}"), at()).unwrap();
    file.check_plaintext(true).unwrap();
    assert!(through_file(&file).app_limits.actor_cpu.is_some());

    let solo = "[[app]]\nname = \"acme/shop\"\nno-secrets = true\nrequests-per-second = 3\nrequest-burst = 1";
    let file = parse(solo, at()).unwrap();
    file.check_plaintext(true).unwrap();
    let args = through_file(&file);
    assert!(args.node_id.is_none());
    assert!(args.app_limits.limits_requests());
}

#[test]
fn sql_limits_can_only_tighten_the_nodes_budget() {
    let caps = "sql-cpu-budget-ms = 20\nmax-sql-in-flight = 2";
    let shop = app("acme/shop", "a", caps);
    let one = parse(&format!("{PLAIN}{shop}"), at()).unwrap();
    one.check_plaintext(true).unwrap();
    let mut args = through_file(&one);
    let budget = Some(std::time::Duration::from_millis(20));
    assert_eq!(args.app_limits.sql_cpu, budget);
    assert_eq!(args.app_limits.max_sql_in_flight(), Some(2));
    let blog = app("beta/shop", "b", "");
    let two = parse(&format!("{LISTEN}{shop}{blog}"), at()).unwrap();
    args.sql_cpu_budget_ms = 19;
    for err in [one.apply_to(&mut args), two.apply_entry(0, &mut args)] {
        assert!(err.unwrap_err().to_string().contains("--sql-cpu-budget-ms"));
    }
    args.sql_cpu_budget_ms = 20;
    two.apply_entry(0, &mut args).unwrap();
    assert_eq!(args.app_limits.sql_cpu, budget);
    two.apply_entry(1, &mut args).unwrap();
    assert_eq!(args.app_limits.sql_cpu, None);
    assert_eq!(args.app_limits.max_sql_in_flight(), None);
    for bad in [
        "sql-cpu-budget-ms = 0",
        "max-sql-in-flight = 0",
        "max-sql-in-flight = 9223372036854775807",
    ] {
        let error = err_any(&format!("{PLAIN}{}", app("acme/shop", "a", bad)));
        assert!(
            error.contains(bad.split_once(' ').unwrap().0) && !error.contains("unknown"),
            "{error}"
        );
    }
}

#[test]
fn resident_floors_after_descriptor_budgeting() {
    let mut file = parse_any(
        &format!(
            "{LISTEN}{}{}",
            app("acme/shop", "shop-1", "min-resident = 63"),
            app("acme/blog", "blog-1", "min-resident = 63")
        ),
        at(),
    )
    .unwrap();
    let wanted = wasmkeep_server::fds::resident_limit(1000, 100);
    let requested = wasmkeep_server::fds::Budget {
        public_connections: 1024,
        cluster_connections: wasmkeep_server::fds::CLUSTER_CONNECTIONS,
        resident_actors: wanted,
        socket_sessions: 50_000,
    };
    let budget = |file: &NodeFile| crate::serve_many::process_budget(file, requested, Some(1024));
    let err = budget(&file).unwrap_err().to_string();
    for detail in ["min-resident", "126", "1024", "63"] {
        assert!(err.contains(detail), "{err}");
    }
    file.apps[0].min_resident = Some(31);
    file.apps[1].min_resident = Some(32);
    assert_eq!(budget(&file).unwrap().0.resident_actors, 63);
}

#[test]
fn local_copy_retention_parses_seconds_or_never() {
    let file = |value: &str| {
        format!(
            "[process]\nlocal-copy-retention-secs = {value}\n{LISTEN}{}",
            app("t/shop", "shop-1", "")
        )
    };
    let flag = |value: &str| serve(&["--local-copy-retention-secs", value]);
    for bad in ["0", "3599", "-1", "false"] {
        assert!(flag(bad).is_err());
        assert!(err(&file(bad)).contains("local-copy-retention-secs"));
    }
    for (value, toml) in [("3600", "3_600"), ("never", "\"never\"")] {
        flag(value).unwrap();
        parse(&file(toml), at()).unwrap();
    }
}

#[test]
fn local_copy_retention_reaches_serving() {
    let week = Some(std::time::Duration::from_secs(604800));
    assert_eq!(serve(&[]).unwrap().local_copy_retention_secs.0, week);
    for (value, toml, want) in [
        ("3600", "3600", Some(std::time::Duration::from_secs(3600))),
        ("never", "\"never\"", None),
    ] {
        let file = parse(
            &format!(
                "[process]\nlocal-copy-retention-secs = {toml}\n{LISTEN}{}",
                app("t/shop", "shop-1", "")
            ),
            at(),
        )
        .unwrap();
        assert_eq!(through_file(&file).local_copy_retention_secs.0, want);
        let mut disabled = serve(&[
            "--bucket",
            "s3://b",
            "--node-file",
            "f",
            "--local-copy-retention-secs",
            "never",
        ])
        .unwrap();
        file.apply_to(&mut disabled).unwrap();
        assert_eq!(disabled.local_copy_retention_secs.0, None);
        assert_eq!(
            serve(&["--local-copy-retention-secs", value])
                .unwrap()
                .local_copy_retention_secs
                .0,
            want
        );
    }
}
