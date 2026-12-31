use super::*;

fn parse_ok(text: &str) -> Project {
    parse(text, Path::new("app/wasmkeep.toml")).unwrap()
}

fn parse_err(text: &str) -> String {
    parse(text, Path::new("wasmkeep.toml")).unwrap_err()
}

const FULL: &str = r#"
[app]
tenant = "acme"
name = "todo"

[front]
component = "front/front.wasm"
build = "cd front && make"
config = "front.config"
requires = ["TOKENS"]
watch = ["front/src"]

[classes.todos]
component = "../shared/todos.wasm"

[classes.rooms]
component = "/abs/rooms.wasm"
access = "existing:lobby"
requires = ["API_KEY", "OTHER"]

[classes.pub]
component = "pub.wasm"
access = "open"

[dev]
port = 9090
data-dir = "state"
env = ".env.dev"
"#;

#[test]
fn assets_project_fields_and_prefix_refusal() {
    parse_ok(
        "[app]\ntenant = 'acme'\nname = 'shop'\n[assets]\ndir = 'web/dist'\nbuild = 'true'\nnot-found = 'spa'\nfront-first = ['api/']\nimmutable = ['assets/']\nwatch = ['web/src']\n",
    );
    assert!(
        parse_err(
            "[app]\ntenant = 'acme'\nname = 'shop'\n[assets]\ndir = 'web'\nfront-first = ['api']\n"
        )
        .contains("prefix")
    );
}

#[test]
fn ingress_limits_project_grammar() {
    let base = "[app]\ntenant = \"acme\"\nname = \"shop\"\n[front]\ncomponent = \"f.wasm\"\n";
    let good =
        "[limits.login]\nmatch = \"POST /login\"\nkey = \"ip\"\nrate = \"5/s\"\nburst = 10\n";
    assert!(parse_with(&format!("{base}{good}"), Path::new("wasmkeep.toml"), false).is_ok());
    for bad in [
        good.replace("5/s", "0/s"),
        good.replace("POST", "post"),
        good.replace("burst = 10", "burst = 0"),
        good.replace("key = \"ip\"", "key = \"header\""),
        format!("{good}typo = true\n"),
    ] {
        let e = parse_with(&format!("{base}{bad}"), Path::new("wasmkeep.toml"), false).unwrap_err();
        assert!(e.starts_with("wasmkeep.toml:"), "{e}");
    }
}

#[test]
fn ingress_limits_are_canonical_and_shared_by_dev_and_deploy() {
    let base = "[app]\ntenant='acme'\nname='shop'\n[front]\ncomponent='f.wasm'\n";
    let rule = |name: &str| {
        format!(
            "[limits.{name}]\nmatch='/api/*'\nkey='header'\nheader='x-client-id'\nrate='60/m'\nburst=2\n"
        )
    };
    let p = parse_ok(&format!("{base}{}{}", rule("z"), rule("a")));
    let reversed = parse_ok(&format!("{base}{}{}", rule("a"), rule("z")));
    assert_eq!(p.limits, reversed.limits);
    let changes = to_changes(
        &p,
        Parts {
            front: Some(vec![]),
            classes: vec![],
            config: Default::default(),
        },
        Default::default(),
    );
    assert_eq!(changes.limits.as_ref(), Some(&p.limits));
    assert_eq!(
        p.limits.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["a", "z"]
    );
    for text in [
        format!("{base}{}{}", rule("a"), rule("a")),
        format!("{base}{}header='x-other'\n", rule("a")),
        format!("{base}{}", rule("INVALID")),
        format!(
            "{base}{}",
            (0..33)
                .map(|i| rule(&format!("rule-{i}")))
                .collect::<String>()
        ),
    ] {
        assert!(parse_with(&text, Path::new("wasmkeep.toml"), false).is_err());
    }
}

#[test]
fn writes_is_a_class_key() {
    // ADR 0034: `strict` (the default) or `batched`; classes only. A
    // deploy names each class's mode in the version (section 15).
    use wasmkeep_server::apps::Writes;
    let base =
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.carts]\ncomponent = \"c.wasm\"\n";
    assert_eq!(parse_ok(base).classes["carts"].writes, Writes::Strict);
    for (line, want) in [
        ("writes = \"strict\"\n", Writes::Strict),
        ("writes = \"batched\"\n", Writes::Batched),
        ("writes = \"peer-held\"\n", Writes::PeerHeld),
        ("writes = \"gated\"\n", Writes::Gated),
    ] {
        let p = parse_ok(&format!("{base}{line}"));
        assert_eq!(p.classes["carts"].writes, want, "{line}");
    }
    for (bad, why) in [
        ("writes = \"held\"\n", "strict, batched, peer-held, gated"),
        ("writes = true\n", "writes"),
    ] {
        let err = parse_err(&format!("{base}{bad}"));
        assert!(err.contains(why), "{bad}: {err}");
    }
    let err = parse_err(
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n[front]\ncomponent = \"f.wasm\"\nwrites = \"strict\"\n",
    );
    assert!(err.contains("writes"), "{err}");
}

#[test]
fn apart_from_and_spread_are_class_keys() {
    // ADR 0043, section 2: `apart-from` names another class of the
    // file, or is false for none (`-` in the version); `spread` is
    // true or false; classes only. Absent: the built-in rules, and
    // nothing written.
    let base = "[app]\ntenant = \"acme\"\nname = \"shop\"\n\
                [classes.feed]\ncomponent = \"f.wasm\"\n\
                [classes.leaf]\ncomponent = \"l.wasm\"\n\
                [classes.fan]\ncomponent = \"g.wasm\"\n";
    let p = parse_ok(base);
    assert!(
        p.classes
            .values()
            .all(|c| c.apart.is_none() && c.spread.is_none())
    );
    assert!(placing(&p.classes).is_empty());
    for (line, want) in [
        ("apart-from = \"feed\"\n", "feed"),
        ("apart-from = false\n", "-"),
    ] {
        let p = parse_ok(&format!("{base}{line}"));
        assert_eq!(p.classes["fan"].apart.as_deref(), Some(want), "{line}");
        assert_eq!(p.classes["feed"].apart, None);
    }
    for (line, want) in [("spread = true\n", true), ("spread = false\n", false)] {
        let p = parse_ok(&format!("{base}{line}"));
        assert_eq!(p.classes["fan"].spread, Some(want), "{line}");
        assert_eq!(p.classes["leaf"].spread, None);
    }
    // Into the deploy, as the version's entries; a class that says
    // nothing has its entry removed.
    let p = parse_ok(&format!("{base}apart-from = \"feed\"\nspread = false\n"));
    let parts = Parts {
        front: None,
        classes: ["fan", "feed", "leaf"]
            .map(|c| (c.to_owned(), vec![]))
            .to_vec(),
        config: BTreeMap::new(),
    };
    let changes = to_changes(&p, parts, Default::default());
    let fan = "fan".to_owned();
    assert!(
        changes
            .apart
            .contains(&(fan.clone(), Some("feed".to_owned())))
    );
    assert!(changes.apart.contains(&("feed".to_owned(), None)));
    assert!(changes.spread.contains(&(fan, Some(false))));
    assert!(changes.spread.contains(&("leaf".to_owned(), None)));
    for (bad, why) in [
        ("apart-from = \"fan\"\n", "not another class"),
        ("apart-from = \"nope\"\n", "not another class"),
        ("apart-from = true\n", "a class of this file, or false"),
        ("apart-from = \"\"\n", "must not be empty"),
        ("spread = \"yes\"\n", "expected true or false"),
    ] {
        let err = parse_err(&format!("{base}{bad}"));
        assert!(err.contains(why), "{bad}: {err}");
    }
    // One rule per class: not both keys.
    let err = parse_err(&format!("{base}apart-from = \"feed\"\nspread = true\n"));
    assert!(
        err.contains("[classes.fan] spread: and kept apart from feed"),
        "{err}"
    );
    // One pair per class: feed cannot be apart from fan and from leaf.
    let err = parse_err(&format!(
        "{base}apart-from = \"feed\"\n[classes.other]\ncomponent = \"o.wasm\"\n\
         apart-from = \"feed\"\n"
    ));
    assert!(err.contains("one class at most"), "{err}");
    for key in ["apart-from = \"x\"", "spread = true"] {
        let err = parse_err(&format!(
            "[app]\ntenant = \"acme\"\nname = \"shop\"\n[front]\ncomponent = \"f.wasm\"\n{key}\n"
        ));
        assert!(err.contains(key.split(' ').next().unwrap()), "{err}");
    }
}

#[test]
fn expire_after_idle_is_a_class_key() {
    // ADR 0028: a duration, at least an hour; classes only.
    let base =
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.carts]\ncomponent = \"c.wasm\"\n";
    let p = parse_ok(&format!("{base}expire-after-idle = \"7d\"\n"));
    assert_eq!(p.classes["carts"].expire_after_idle, Some(7 * 86_400));
    assert_eq!(parse_ok(base).classes["carts"].expire_after_idle, None);
    for (bad, why) in [
        ("expire-after-idle = \"30m\"\n", "one hour"),
        ("expire-after-idle = \"7\"\n", "unit"),
        ("expire-after-idle = 7\n", "expire-after-idle"),
    ] {
        let err = parse_err(&format!("{base}{bad}"));
        assert!(err.contains(why), "{bad}: {err}");
    }
    let err = parse_err(
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n[front]\ncomponent = \"f.wasm\"\nexpire-after-idle = \"7d\"\n",
    );
    assert!(err.contains("expire-after-idle"), "{err}");
}

#[test]
fn a_full_file_parses_with_paths_from_its_directory() {
    let p = parse_ok(FULL);
    assert_eq!((p.tenant.as_str(), p.name.as_str()), ("acme", "todo"));
    let front = p.front.as_ref().unwrap();
    assert_eq!(front.component, PathBuf::from("app/front/front.wasm"));
    assert_eq!(front.config, Some(PathBuf::from("app/front.config")));
    assert_eq!(front.build.as_deref(), Some("cd front && make"));
    assert_eq!(front.watch, vec![PathBuf::from("app/front/src")]);
    assert_eq!(front.requires, ["TOKENS".to_owned()].into());
    // The default rule is internal; `..` and absolute paths are kept.
    let todos = &p.classes["todos"];
    assert_eq!(todos.access, "internal");
    assert_eq!(
        todos.item.component,
        PathBuf::from("app/../shared/todos.wasm")
    );
    assert_eq!(p.classes["rooms"].access, "existing:lobby");
    assert_eq!(
        p.classes["rooms"].item.component,
        PathBuf::from("/abs/rooms.wasm")
    );
    assert_eq!(p.classes["pub"].access, "open");
    assert_eq!(p.dev.port, Some(9090));
    assert_eq!(p.dev.data_dir, Some(PathBuf::from("app/state")));
    assert_eq!(p.dev.env, PathBuf::from("app/.env.dev"));
    assert!(p.dev.env_named);
}

#[test]
fn the_dev_env_defaults_to_env_local() {
    let p = parse_ok("[app]\ntenant='a'\nname='b'\n[classes.c]\ncomponent='c.wasm'\n");
    assert_eq!(p.dev.env, PathBuf::from("app/.env.local"));
    assert!(!p.dev.env_named);
    assert!(p.front.is_none());
    let p = parse(
        "[app]\ntenant='a'\nname='b'\n[front]\ncomponent='f.wasm'\n",
        Path::new("wasmkeep.toml"),
    )
    .unwrap();
    assert_eq!(p.dir, PathBuf::from("."));
    assert!(p.classes.is_empty());
}

#[test]
fn typos_are_refused_with_the_line_column_and_key() {
    let base = "[app]\ntenant = \"acme\"\nname = \"todo\"\n";
    let cases = [
        (
            "[classes.todos]\ncomponent = \"t.wasm\"\nacess = \"open\"\n",
            "wasmkeep.toml:6:1",
            "unknown key \"acess\" in [classes.todos]",
        ),
        (
            "[clases.todos]\ncomponent = \"t.wasm\"\n",
            "wasmkeep.toml:4:2",
            "unknown key \"clases\" in the file",
        ),
        (
            "[front]\ncomponent = \"f.wasm\"\naccess = \"open\"\n",
            "wasmkeep.toml:6:1",
            "unknown key \"access\" in [front]",
        ),
        (
            "[dev]\nprot = 1\n[front]\ncomponent='f'\n",
            "wasmkeep.toml:5:1",
            "unknown key \"prot\" in [dev]",
        ),
        (
            "[classes.todos]\ncomponent = \"t.wasm\"\nrequires = \"A\"\n",
            "wasmkeep.toml:6:1",
            "expected a list of strings",
        ),
        (
            "[classes.todos]\ncomponent = \"t.wasm\"\naccess = \"opne\"\n",
            "wasmkeep.toml:6:10",
            "access \"opne\"",
        ),
        (
            "[classes.todos]\naccess = \"open\"\n",
            "wasmkeep.toml:4:10",
            "component is required",
        ),
        (
            "[classes.Todos]\ncomponent = \"t.wasm\"\n",
            "wasmkeep.toml:4:10",
            "class name must match",
        ),
        (
            "[classes._front]\ncomponent = \"t.wasm\"\n",
            "wasmkeep.toml:4:10",
            "the front's scope",
        ),
        (
            "[classes.\"../x\"]\ncomponent = \"t.wasm\"\n",
            "wasmkeep.toml:4:10",
            "class name must match",
        ),
        (
            "[classes.t]\ncomponent = \"t.wasm\"\nrequires = [\"A\", \"A\"]\n",
            "wasmkeep.toml:6:18",
            "A is named twice",
        ),
        (
            "[classes.t]\ncomponent = \"t.wasm\"\nrequires = [\"1A\"]\n",
            "wasmkeep.toml:6:13",
            "invalid name \"1A\"",
        ),
        (
            "[classes.t]\ncomponent = \"\"\n",
            "wasmkeep.toml:5:13",
            "must not be empty",
        ),
        (
            "[classes.t]\ncomponent = 3\n",
            "wasmkeep.toml:5:1",
            "expected a string, got integer",
        ),
        (
            "[classes.t]\ncomponent = \"t\"\n[classes.t]\ncomponent = \"u\"\n",
            "wasmkeep.toml:6:",
            "duplicate",
        ),
        (
            "[dev]\nport = \"80\"\n[front]\ncomponent='f'\n",
            "wasmkeep.toml:5:1",
            "[dev] port",
        ),
        (
            "[dev]\nport = 70000\n[front]\ncomponent='f'\n",
            "wasmkeep.toml:5:1",
            "[dev] port",
        ),
        ("", "wasmkeep.toml", "nothing to deploy"),
        (
            "[classes.t]\ncomponent = 't'\nsecret = 'hunter2'\n",
            "wasmkeep.toml:6:1",
            "unknown key \"secret\"",
        ),
    ];
    for (rest, at, want) in cases {
        let err = parse_err(&format!("{base}{rest}"));
        assert!(err.starts_with(at), "{rest:?}: {err}");
        assert!(err.contains(want), "{rest:?}: {err}");
        assert!(!err.contains("hunter2"), "a value leaked: {err}");
    }
    // [app] itself: at the file's start, or at the table.
    let err = parse_err("[classes.t]\ncomponent='t'\n");
    assert!(err.starts_with("wasmkeep.toml:1:1: "), "{err}");
    assert!(err.contains("[app] is required"), "{err}");
    let err = parse_err("[app]\ntenant='acme'\n[classes.t]\ncomponent='t'\n");
    assert!(err.starts_with("wasmkeep.toml:1:2: "), "{err}");
    assert!(err.contains("[app] name is required"), "{err}");
    let err = parse_err("[app]\ntenant='acme'\nname='x'\n");
    assert!(err.starts_with("wasmkeep.toml:1:1: "), "{err}");
    assert!(err.contains("nothing to deploy"), "{err}");
    assert!(err.contains("[assets]"), "{err}");
    let err = parse_err("[app]\ntenant='Acme'\nname='x'\n[classes.t]\ncomponent='t'\n");
    assert!(err.starts_with("wasmkeep.toml:2:8"), "{err}");
    let err =
        parse_err("[app]\ntenant='a'\nname='x'\nbucket='s3://b'\n[classes.t]\ncomponent='t'\n");
    assert!(err.contains("unknown key \"bucket\" in [app]"), "{err}");
    // Not TOML.
    let err = parse_err("[app\n");
    assert!(err.starts_with("wasmkeep.toml:1:"), "{err}");
}

fn parts(front: bool, config: &[(&str, &str)]) -> Parts {
    Parts {
        front: front.then(|| b"front".to_vec()),
        classes: vec![
            ("pub".to_owned(), b"p".to_vec()),
            ("rooms".to_owned(), b"r".to_vec()),
            ("todos".to_owned(), b"t".to_vec()),
        ],
        config: config
            .iter()
            .map(|(s, text)| ((*s).to_owned(), wasmkeep_server::env::parse(text).unwrap()))
            .collect(),
    }
}

#[test]
fn the_changes_are_the_whole_file() {
    use wasmkeep_server::apps::FrontChange;
    let p = parse_ok(FULL);
    let c = to_changes(
        &p,
        parts(true, &[("_front", "A=1"), ("rooms", "B=2")]),
        Default::default(),
    );
    assert!(c.every_rule);
    let names: Vec<&str> = c
        .classes
        .as_ref()
        .unwrap()
        .iter()
        .map(|(n, _)| n.as_str())
        .collect();
    assert_eq!(names, ["pub", "rooms", "todos"]);
    // Every class's rule, open included.
    assert_eq!(
        c.access,
        [
            ("pub".to_owned(), "open".to_owned()),
            ("rooms".to_owned(), "existing:lobby".to_owned()),
            ("todos".to_owned(), "internal".to_owned()),
        ]
    );
    // Every class's configuration: removed where the file has none.
    let config: Vec<(&str, bool)> = c
        .config
        .iter()
        .map(|(n, v)| (n.as_str(), v.is_some()))
        .collect();
    assert_eq!(config, [("pub", false), ("rooms", true), ("todos", false)]);
    // Every class's required names, empty removing them.
    let requires: Vec<(&str, usize)> = c
        .requires
        .iter()
        .map(|(n, r)| (n.as_str(), r.len()))
        .collect();
    assert_eq!(requires, [("pub", 0), ("rooms", 2), ("todos", 0)]);
    assert!(matches!(c.front, FrontChange::Set(ref b) if b == b"front"));
    assert!(c.front_config.as_ref().unwrap().is_some());
    assert_eq!(c.front_requires, Some(["TOKENS".to_owned()].into()));

    // No [front]: the front is removed, with nothing of its own.
    let mut p = p;
    p.front = None;
    let c = to_changes(&p, parts(false, &[]), Default::default());
    assert!(matches!(c.front, FrontChange::Remove));
    assert!(c.front_config.is_none() && c.front_requires.is_none());
    // A front without config removes the front's configuration.
    let mut p = parse_ok(FULL);
    if let Some(f) = p.front.as_mut() {
        f.config = None;
        f.requires.clear();
    }
    let c = to_changes(&p, parts(true, &[]), Default::default());
    assert_eq!(c.front_config, Some(None));
    assert_eq!(c.front_requires, Some(BTreeSet::new()));
}

#[test]
fn the_examples_files_parse() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    for example in ["todo-front", "ts-todo-front"] {
        let p = load_with(&root.join(example).join(FILE_NAME), false).unwrap();
        assert_eq!(p.classes["todos"].access, "internal", "{example}");
        assert!(
            p.front.as_ref().unwrap().requires.contains("TOKENS"),
            "{example}"
        );
        assert!(p.front.as_ref().unwrap().build.is_some(), "{example}");
    }
}

#[test]
fn a_rollback_reads_only_the_app() {
    let text =
        "[app]\ntenant='acme'\nname='todo'\n[classes.a]\ncomponent='a'\nacess='open'\n[nonsense]\n";
    assert!(parse(text, Path::new("wasmkeep.toml")).is_err());
    let p = parse_with(text, Path::new("wasmkeep.toml"), true).unwrap();
    assert_eq!((p.tenant.as_str(), p.name.as_str()), ("acme", "todo"));
    assert!(p.classes.is_empty() && p.front.is_none());
    // [app] alone is enough, and still checked.
    assert!(parse_with("[app]\ntenant='acme'\nname='todo'\n", Path::new("w"), true).is_ok());
    let err = parse_with("[app]\ntenant='acme'\nnmae='todo'\n", Path::new("w"), true).unwrap_err();
    assert!(err.contains("unknown key \"nmae\""), "{err}");
    // Only the rest's schema is not read: the file must still be
    // TOML, and the error says how to roll back without it.
    let err = parse_with(
        "[app]\ntenant='acme'\nname='todo'\n[classes.a\n",
        Path::new("w"),
        true,
    )
    .unwrap_err();
    assert!(err.starts_with("w:4:"), "{err}");
    assert!(
        err.ends_with("or pass --no-project --app TENANT/APP --rollback"),
        "{err}"
    );
    // A normal deploy has no such hint.
    let err = parse(
        "[app]\ntenant='acme'\nname='todo'\n[classes.a\n",
        Path::new("w"),
    )
    .unwrap_err();
    assert!(!err.contains("--rollback"), "{err}");
}

#[test]
fn the_local_values_file_is_not_configuration() {
    let base = "[app]\ntenant='a'\nname='b'\n";
    let err = parse_err(&format!(
        "{base}[classes.c]\ncomponent='c'\nconfig='.env.local'\n"
    ));
    assert!(err.contains("[classes.c] config is"), "{err}");
    let err = parse_err(&format!(
        "{base}[front]\ncomponent='f'\nconfig='local.env'\n[dev]\nenv='local.env'\n"
    ));
    assert!(err.contains("[front] config is"), "{err}");
    // The same file however it is spelled.
    let abs = std::env::current_dir().unwrap().join("app/.env.local");
    for spelled in [
        "x/../.env.local",
        "./.env.local",
        "sub/./../.env.local",
        abs.to_str().unwrap(),
    ] {
        let err = parse(
            &format!("{base}[classes.c]\ncomponent='c'\nconfig='{spelled}'\n"),
            Path::new("app/wasmkeep.toml"),
        )
        .unwrap_err();
        assert!(err.contains("[classes.c] config is"), "{spelled}: {err}");
    }
    // Another file of the same name elsewhere is not it.
    assert!(
        parse(
            &format!("{base}[classes.c]\ncomponent='c'\nconfig='sub/.env.local'\n"),
            Path::new("app/wasmkeep.toml"),
        )
        .is_ok()
    );
}

/// Where the configuration is read, a link to the local values file
/// (or another spelling the file check cannot see) is refused too.
#[cfg(unix)]
#[test]
fn a_link_to_the_local_values_file_is_not_configuration() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("c.wasm"), b"c").unwrap();
    std::fs::write(dir.path().join(".env.local"), "TOKEN=hunter2\n").unwrap();
    std::os::unix::fs::symlink(".env.local", dir.path().join("sym.env")).unwrap();
    std::fs::hard_link(dir.path().join(".env.local"), dir.path().join("hard.env")).unwrap();
    for config in ["sym.env", "hard.env"] {
        let text = format!(
            "[app]\ntenant='a'\nname='b'\n[classes.c]\ncomponent='c.wasm'\nconfig='{config}'\n"
        );
        let p = parse(&text, &dir.path().join(FILE_NAME)).unwrap();
        let err = read_parts(&p, &mut |_| {}).err().unwrap().to_string();
        assert!(err.contains("the [dev] env file"), "{config}: {err}");
        assert!(!err.contains("hunter2"), "{err}");
    }
    // A file of its own is read.
    std::fs::write(dir.path().join("own.env"), "MODE=x\n").unwrap();
    let text = "[app]\ntenant='a'\nname='b'\n[classes.c]\ncomponent='c.wasm'\nconfig='own.env'\n";
    let p = parse(text, &dir.path().join(FILE_NAME)).unwrap();
    assert!(read_parts(&p, &mut |_| {}).is_ok());
}

#[test]
fn app_flag_must_name_the_file_app() {
    let p = parse_ok(FULL);
    assert!(app(&p, Some(&("acme".into(), "todo".into()))).is_ok());
    let err = app(&p, Some(&("acme".into(), "shop".into())))
        .unwrap_err()
        .to_string();
    assert!(err.contains("acme/todo"), "{err}");
    let err = refuse_flags(&p, &["--actor", "--access"])
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("--actor, --access") && err.contains("--no-project"),
        "{err}"
    );
}

#[test]
fn the_plan_names_what_the_file_removes() {
    let diff = wasmkeep_server::apps::Diff {
        removed: vec![("rooms".into(), Some("internal".into()))],
        front: Some("removed"),
        ..Default::default()
    };
    let lines = plan_lines("wasmkeep.toml", "acme", "todo", &diff);
    assert_eq!(lines[0], "acme/todo from wasmkeep.toml, before switching:");
    for want in [
        "  class rooms: removed (it was internal)",
        "  front: removed",
        "  class rooms is not in wasmkeep.toml: it is removed; its actors' state stays in the bucket",
        "  the front is not in wasmkeep.toml: it is removed",
    ] {
        assert!(lines.contains(&want.to_owned()), "{want}: {lines:?}");
    }
}

#[cfg(unix)]
#[test]
fn assets_build_before_front_and_classes() {
    let dir = tempfile::tempdir().unwrap();
    let p = parse("[app]\ntenant='a'\nname='b'\n[assets]\ndir='web'\nbuild='echo assets >> order'\n[front]\ncomponent='f.wasm'\nbuild='echo front >> order'\n[classes.c]\ncomponent='c.wasm'\nbuild='echo class >> order'\n", &dir.path().join(FILE_NAME)).unwrap();
    run_builds(&p).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("order")).unwrap(),
        "assets\nfront\nclass\n"
    );
}

#[cfg(unix)]
#[test]
fn builds_run_in_the_file_directory_and_failures_stop() {
    let dir = tempfile::tempdir().unwrap();
    run_build(dir.path(), "class t", "echo built > out.txt").unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("out.txt"))
            .unwrap()
            .trim(),
        "built"
    );
    let err = run_build(dir.path(), "class t", "exit 3")
        .unwrap_err()
        .to_string();
    assert!(err.contains("the build of class t failed"), "{err}");
}

/// ADR 0032, section 3: `[connections.<binding>]` takes `kind` and
/// `classes`, required, and `pool`, `max-rows` and `max-bytes`; a class
/// listed must be the file's, or `_front` beside a `[front]`; the deploy
/// replaces the version's connections with the file's.
#[test]
fn connections_are_bindings_with_a_kind_and_classes() {
    let base = "[app]\ntenant = \"acme\"\nname = \"shop\"\n\
                [front]\ncomponent = \"f.wasm\"\n\
                [classes.orders]\ncomponent = \"o.wasm\"\n";
    let p = parse_ok(base);
    assert!(p.connections.is_empty());
    let p = parse_ok(&format!(
        "{base}[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\", \"_front\"]\n\
         [connections.slow]\nkind = \"postgres\"\nclasses = [\"orders\"]\npool = 2\n\
         max-rows = 100\nmax-bytes = 1024\n"
    ));
    let main = &p.connections["main"];
    assert_eq!(main.kind, "postgres");
    assert_eq!(main.pool, wasmkeep_server::apps::DEFAULT_POOL);
    assert_eq!(main.max_rows, wasmkeep_server::apps::MAX_ROWS);
    assert_eq!(main.max_bytes, wasmkeep_server::apps::MAX_BYTES);
    assert_eq!(
        main.classes.iter().map(String::as_str).collect::<Vec<_>>(),
        ["_front", "orders"]
    );
    let slow = &p.connections["slow"];
    assert_eq!((slow.pool, slow.max_rows, slow.max_bytes), (2, 100, 1024));
    assert!(!main.read_only && main.pooler.is_none());
    assert_eq!(main.transaction_timeout_ms, None);
    // `transaction-timeout-ms` (0.15), a postgres binding's.
    let p = parse_ok(&format!(
        "{base}[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\n\
         transaction-timeout-ms = 2500\n"
    ));
    assert_eq!(p.connections["main"].transaction_timeout_ms, Some(2500));
    // `read-only` and `pooler` (0.15), a postgres binding's.
    let p = parse_ok(&format!(
        "{base}[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\n\
         read-only = true\npooler = \"transaction\"\n"
    ));
    let main = &p.connections["main"];
    assert!(main.read_only);
    assert_eq!(
        main.pooler,
        Some(wasmkeep_server::apps::Pooler::Transaction)
    );
    // `mode` (0.15), a redis binding's.
    let p = parse_ok(&format!(
        "{base}[connections.cache]\nkind = \"redis\"\nclasses = [\"orders\"]\n\
         mode = \"cluster\"\n"
    ));
    assert_eq!(
        p.connections["cache"].mode,
        Some(wasmkeep_server::apps::RedisMode::Cluster)
    );
    // `mode = "sentinel"` with the name the sentinels know the
    // primary by.
    let p = parse_ok(&format!(
        "{base}[connections.cache]\nkind = \"redis\"\nclasses = [\"orders\"]\n\
         mode = \"sentinel\"\nmaster = \"mymaster\"\n"
    ));
    assert_eq!(
        p.connections["cache"].mode,
        Some(wasmkeep_server::apps::RedisMode::Sentinel {
            master: "mymaster".into()
        })
    );
    let parts = Parts {
        front: Some(Vec::new()),
        classes: vec![("orders".into(), Vec::new())],
        config: BTreeMap::new(),
    };
    assert_eq!(
        to_changes(&p, parts, Default::default())
            .connections
            .as_ref(),
        Some(&p.connections)
    );
    for (bad, says) in [
        (
            "[connections.main]\nclasses = [\"orders\"]\n",
            "kind is required",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\n",
            "classes is required",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = []\n",
            "classes is required",
        ),
        (
            "[connections.main]\nkind = \"oracle\"\nclasses = [\"orders\"]\n",
            "unknown kind",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"other\"]\n",
            "not a class",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\npool = 0\n",
            "pool",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\nmax-rows = 10001\n",
            "max-rows",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\nmax-bytes = 8388609\n",
            "max-bytes",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\nurl = \"x\"\n",
            "unknown key",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\ntransaction-timeout-ms = 10001\n",
            "transaction-timeout-ms: expected a number from 1 to 10000",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\ntransaction-timeout-ms = 500\n",
            "transaction-timeout-ms applies to a postgres connection only",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\nread-only = \"yes\"\n",
            "read-only: expected true or false",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\npooler = \"session\"\n",
            "pooler: expected \"transaction\"",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\nread-only = true\n",
            "a postgres or mysql connection only",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\nmode = \"sentinel\"\n",
            "mode = \"sentinel\" needs master",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\nmaster = \"m\"\n",
            "master applies to mode = \"sentinel\" only",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\nmode = \"cluster\"\nmaster = \"m\"\n",
            "master applies to mode = \"sentinel\" only",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\nmode = \"sentinel\"\nmaster = \"my master\"\n",
            "master name",
        ),
        (
            "[connections.main]\nkind = \"redis\"\nclasses = [\"orders\"]\nmode = \"ring\"\n",
            "mode: expected \"cluster\" or \"sentinel\"",
        ),
        (
            "[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\nmode = \"cluster\"\n",
            "redis connection only",
        ),
        (
            "[connections.ma-in]\nkind = \"postgres\"\nclasses = [\"orders\"]\n",
            "binding name",
        ),
        (
            "[connections.Main]\nkind = \"postgres\"\nclasses = [\"orders\"]\n",
            "binding name",
        ),
    ] {
        let e = parse_err(&format!("{base}{bad}"));
        assert!(e.contains(says), "{bad}: {e}");
    }
    // `_front` without a front.
    let e = parse_err(
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.orders]\ncomponent = \"o.wasm\"\n\
         [connections.main]\nkind = \"postgres\"\nclasses = [\"_front\"]\n",
    );
    assert!(e.contains("there is no [front]"), "{e}");
    // At most eight.
    let mut nine = base.to_owned();
    for i in 0..9 {
        nine.push_str(&format!(
            "[connections.b{i}]\nkind = \"postgres\"\nclasses = [\"orders\"]\n"
        ));
    }
    assert!(parse_err(&nine).contains("at most 8"));
    // `[dev] connections`: a file of URLs, never configuration.
    let p = parse_ok(&format!(
        "{base}[dev]\nconnections = \".connections.local\"\n"
    ));
    assert_eq!(
        p.dev.connections.as_deref(),
        Some(Path::new("app/.connections.local"))
    );
    let e = parse_err(
        "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.orders]\ncomponent = \"o.wasm\"\n\
         config = \"urls\"\n[dev]\nconnections = \"urls\"\n",
    );
    assert!(e.contains("[dev] connections file"), "{e}");
}

/// #627: a binding's `allow-connection` takes `--allow-connection`'s
/// forms, is kept in its one spelling, in name order, each once, and
/// refuses a name, an address past its prefix, an empty list and more
/// than sixteen entries.
#[test]
fn a_binding_narrows_where_its_connections_go() {
    let base = "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.orders]\ncomponent = \
                \"o.wasm\"\n";
    let p = parse_ok(&format!(
        "{base}[connections.cache]\nkind = \"redis\"\nclasses = [\"orders\"]\n\
         mode = \"sentinel\"\nmaster = \"m\"\nallow-connection = [\"10.0.1.5:26379\", \
         \"10.0.0.0/24\", \"10.0.0.0/24\", \"fd00::/8\"]\n"
    ));
    let shown: Vec<String> = p.connections["cache"]
        .allow_connection
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(shown, ["10.0.0.0/24", "[10.0.1.5/32]:26379", "fd00::/8"]);
    let parts = Parts {
        front: Some(Vec::new()),
        classes: vec![("orders".into(), Vec::new())],
        config: BTreeMap::new(),
    };
    assert_eq!(
        to_changes(&p, parts, Default::default())
            .connections
            .as_ref(),
        Some(&p.connections)
    );
    let seventeen: Vec<String> = (0..17).map(|i| format!("\"10.0.{i}.0/24\"")).collect();
    for (bad, says) in [
        ("[\"db.internal\"]", "names are not accepted"),
        ("[\"10.0.0.5/24\"]", "past its prefix"),
        ("[]", "at least one"),
        ("\"10.0.0.0/24\"", "expected a list"),
        (&format!("[{}]", seventeen.join(", ")), "at most 16"),
    ] {
        let e = parse_err(&format!(
            "{base}[connections.main]\nkind = \"postgres\"\nclasses = [\"orders\"]\n\
             allow-connection = {bad}\n"
        ));
        assert!(e.contains(says), "{bad}: {e}");
    }
}

/// The `[dev] connections` file is never published: not inside the
/// `[assets]` directory, and not a configuration file through a link.
#[cfg(unix)]
#[test]
fn the_dev_connections_file_is_never_deployed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("web")).unwrap();
    std::fs::write(root.join("web/db.urls"), "main=postgres://u:p@h/d\n").unwrap();
    std::fs::write(root.join("o.wasm"), b"\0asm").unwrap();
    let text = "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.orders]\ncomponent = \"o.wasm\"\n\
                [assets]\ndir = \"web\"\n[dev]\nconnections = \"web/db.urls\"\n";
    let p = parse(text, &root.join("wasmkeep.toml")).unwrap();
    let e = read_parts(&p, &mut |_| {}).err().unwrap().to_string();
    assert!(e.contains("inside the [assets] directory"), "{e}");
    // A configuration file that is the connections file through a link.
    std::fs::write(root.join("urls"), "main=postgres://u:p@h/d\n").unwrap();
    std::os::unix::fs::symlink(root.join("urls"), root.join("orders.env")).unwrap();
    let text = "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.orders]\ncomponent = \"o.wasm\"\n\
                config = \"orders.env\"\n[dev]\nconnections = \"urls\"\n";
    let p = parse(text, &root.join("wasmkeep.toml")).unwrap();
    let e = read_parts(&p, &mut |_| {}).err().unwrap().to_string();
    assert!(e.contains("[dev] connections file of URLs"), "{e}");
}

#[test]
fn s3_connection_options_are_explicit() {
    let base = "[app]\ntenant = \"acme\"\nname = \"shop\"\n[front]\ncomponent = \"f.wasm\"\n[connections.photos]\nkind = \"s3\"\nclasses = [\"_front\"]\n";
    let p = parse_ok(base);
    let binding = &p.connections["photos"];
    assert!(!binding.signed_size && !binding.conditional_writes);
    assert_eq!(binding.max_bytes, 16 << 20);
    let p = parse_ok(&format!(
        "{base}signed-size = true\nconditional-writes = true\n"
    ));
    let binding = &p.connections["photos"];
    assert!(binding.signed_size && binding.conditional_writes);
    for key in ["signed-size", "conditional-writes"] {
        assert!(parse_err(&format!("{base}{key} = 1\n")).contains("true or false"));
        assert!(
            parse_err(&format!(
                "{}{key} = false\n",
                base.replace("\"s3\"", "\"redis\"")
            ))
            .contains("s3 only")
        );
    }
}

const JOB: &str = "[app]\ntenant = 'acme'\nname = 'news'\n\
    [classes.worker]\ncomponent = 'worker.wasm'\n\
    [jobs.digest]\ncron = '30 2 * * *'\nactor = 'worker/main'\npath = '/digest'\n";

#[test]
fn job_errors_point_to_the_key_and_show_a_correction() {
    for (old, new, line, hint) in [
        ("jobs.digest", "jobs.XXX", 6, "[jobs.name]"),
        ("30 2 * * *", "0 30 2 * * *", 7, "without seconds"),
        ("30 2 * * *", "30 2 31 FEB *", 7, "day that exists"),
        ("30 2 * * *", "30 2 * * MOW", 7, "SUN-SAT"),
        ("cron =", "crn =", 7, "cron, timezone, actor, path"),
        (
            "actor = 'worker/main'",
            "actor = 123",
            8,
            "actor = \"worker/one\"",
        ),
        ("worker/main", "_front", 8, "CLASS/NAME"),
        ("worker/main", "_front/main", 8, "internal class"),
        ("worker/main", "missing/a", 8, "internal class"),
        ("worker/main", "worker/..", 8, "CLASS/NAME"),
        ("worker/main", "worker/a/b", 8, "CLASS/NAME"),
        ("worker/main", "worker/", 8, "CLASS/NAME"),
        ("path = '/digest'", "", 6, "path = \"/summary\""),
        ("/digest", "relative", 9, "/summary"),
        ("/digest", "//example.org", 9, "/summary"),
        ("/digest", "/bad path", 9, "/summary"),
        ("/digest", "/x#frag", 9, "/summary"),
        (
            "worker.wasm'",
            "worker.wasm'\naccess = 'open'",
            9,
            "internal class",
        ),
    ] {
        let err = parse_err(&JOB.replace(old, new));
        assert!(
            err.contains(&format!("wasmkeep.toml:{line}:")) && err.contains(hint),
            "{new}: {err}"
        );
    }
    for zone in [
        "EST",
        "/etc/localtime",
        "../UTC",
        "Europe/../UTC",
        "Etc//GMT",
        "right/UTC",
        "posix/UTC",
    ] {
        let err = parse_err(&format!("{JOB}timezone = '{zone}'"));
        assert!(
            err.contains("wasmkeep.toml:10:") && err.contains("Europe/Paris"),
            "{err}"
        );
    }
    assert!(
        parse_with(JOB, Path::new("wasmkeep.toml"), true)
            .unwrap()
            .jobs
            .is_empty()
    );
}

fn job_preview(project: &Project, root: &Path, now: i64) -> anyhow::Result<Vec<String>> {
    jobs::resolve(project, root)?.plan(now)
}

#[test]
fn named_zone_resolution_and_preview_need_no_host_database() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let project = parse_ok(&format!(
        "{JOB}timezone = 'America/Toronto'\n\
        [jobs.archive]\ncron = '15 0 * * *'\nactor = 'worker/other'\npath = '/archive'\n"
    ));
    let now = chrono::DateTime::parse_from_rfc3339("2024-03-09T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let utc = job_preview(&parse_ok(JOB), path, now).unwrap().join("\n");
    assert!(
        utc.contains("2024-03-10T02:30:00 UTC  2024-03-10T02:30:00Z"),
        "{utc}"
    );
    let missing = job_preview(&project, path, now).unwrap_err().to_string();
    assert!(
        missing.contains("wasmkeep.toml:10:") && missing.contains("use UTC"),
        "{missing}"
    );
    std::fs::create_dir(path.join("America")).unwrap();
    let file = path.join("America/Toronto");
    std::fs::write(
        &file,
        vec![0; wasmkeep_server::apps::jobs::Zone::MAX_BYTES + 1],
    )
    .unwrap();
    let err = job_preview(&project, path, now).unwrap_err();
    assert!(format!("{err:#}").contains("128 KiB"));
    // Empty tables with a recurring rule so the test needs no host database.
    let mut bytes = Vec::new();
    for _ in 0..2 {
        bytes.extend(b"TZif2");
        bytes.extend([0; 31]);
        bytes.extend(1u32.to_be_bytes());
        bytes.extend(4u32.to_be_bytes());
        bytes.extend((-18000i32).to_be_bytes());
        bytes.extend(b"\0\0EST\0");
    }
    bytes.extend(b"\nEST5EDT,M3.2.0,M11.1.0\n");
    std::fs::write(&file, &bytes).unwrap();
    std::fs::write(path.join("tzdata.zi"), "# version test123\n").unwrap();
    let lines = job_preview(&project, path, now).unwrap().join("\n");
    assert!(lines.contains("tzdata test123"));
    assert!(lines.contains(&format!("SHA-256 {:x}", Sha256::digest(&bytes))));
    assert_eq!(
        lines.matches("Z\n").count() + usize::from(lines.ends_with('Z')),
        6
    );
    assert!(lines.contains("2024-03-09T02:30:00 America/Toronto  2024-03-09T07:30:00Z"));
    assert!(lines.contains("2024-03-11T02:30:00 America/Toronto  2024-03-11T06:30:00Z"));
    assert!(lines.contains("2024-03-12T02:30:00 America/Toronto  2024-03-12T06:30:00Z"));
    assert!(lines.find("archive").unwrap() < lines.find("digest").unwrap());
}

#[test]
#[cfg(unix)]
fn zone_alias_must_stay_inside_the_zone_database() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("database");
    std::fs::create_dir_all(root.join("Etc")).unwrap();
    let other = base.path().join("other");
    std::fs::write(&other, "outside").unwrap();
    std::os::unix::fs::symlink(other, root.join("Etc/Alias")).unwrap();
    let project = parse_ok(&format!("{JOB}timezone = 'Etc/Alias'\n"));
    let err = job_preview(&project, &root, 0).unwrap_err();
    assert!(format!("{err:#}").contains("expected a file under"));
}

#[test]
fn the_project_and_the_exact_zone_file_determine_the_version_identity() {
    use wasmkeep_server::apps::Manifest;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("Etc")).unwrap();
    let file = root.path().join("Etc/GMT+5");
    let fixture = include_str!("../../../../scripts/mixed-version/manifest-11");
    let manifest = Manifest::parse(fixture).unwrap();
    let mut bytes = manifest.zones["Etc/GMT+5"].to_vec();
    std::fs::write(&file, &bytes).unwrap();
    let project = format!("{JOB}timezone = 'Etc/GMT+5'\n");
    let identity = |text: &str| {
        let project = parse_ok(text);
        let mut m =
            Manifest::parse("wasmkeep-manifest 2\nclass worker 11\naccess worker internal\n")
                .unwrap();
        let schedules = jobs::resolve(&project, root.path())
            .unwrap()
            .into_schedules();
        m.zones = schedules.zones;
        m.jobs = schedules.jobs;
        m.job_continuity = m.jobs.keys().map(|name| (name.clone(), 1)).collect();
        m.identity()
    };
    let before = identity(&project);
    assert_eq!(identity(&project), before);
    assert_ne!(identity(&project.replace("30 2", "31 2")), before);
    assert_eq!(identity(&project.replace("30 2", "30  2")), before);
    assert_eq!(
        identity(&project.replace("30 2 * * *", " 30\t2 * * * ")),
        before
    );
    assert_eq!(
        identity(&format!("{project}attempts = 12\ntimeout_seconds = 25")),
        before
    );
    assert_ne!(identity(&format!("{project}attempts = 1")), before);
    assert_ne!(identity(&format!("{project}timeout_seconds = 2")), before);
    // Change only the future rule in this valid test file.
    let hour = bytes.len() - 2;
    bytes[hour] = b'6';
    std::fs::write(&file, &bytes).unwrap();
    assert_ne!(identity(&project), before);
}

#[test]
fn job_preview_uses_stored_limits_and_cron() {
    let plan = |text: &str| {
        job_preview(&parse_ok(text), Path::new("unused"), 0)
            .unwrap()
            .join("\n")
    };
    let custom = format!("{JOB}attempts = 100\ntimeout_seconds = 1\n");
    let out = plan(
        &custom
            .replace("30 2", "  30  \t2")
            .replace("/digest", "/digest?day=1"),
    );
    assert!(
        out.contains("30 2 * * *  UTC  POST worker/main /digest?day=1"),
        "{out}"
    );
    assert!(out.contains("attempts 100  timeout_seconds 1"), "{out}");
    let out = plan(JOB);
    assert!(out.contains("attempts 12  timeout_seconds 25"), "{out}");
    assert!(!out.contains("SHA-256"), "{out}");
    for bad in [
        "attempts = 0",
        "attempts = 101",
        "timeout_seconds = 0",
        "timeout_seconds = 26",
        "attempts = '5'",
        "timeout_seconds = 1.5",
    ] {
        let err = parse_err(&format!("{JOB}{bad}"));
        assert!(
            err.contains("wasmkeep.toml:10:") && err.contains("integer"),
            "{err}"
        );
    }
}

#[test]
fn job_project_bounds() {
    let entries = |n| {
        (0..n)
            .map(|i| {
                format!("[jobs.j{i}]\ncron = '0 0 * * *'\nactor = 'worker/main'\npath = '/'\n")
            })
            .collect::<String>()
    };
    assert_eq!(parse_ok(&format!("{JOB}{}", entries(255))).jobs.len(), 256);
    assert!(parse_err(&format!("{JOB}{}", entries(256))).contains("256"));
    assert!(parse_err(&JOB.replace("30", &"0".repeat(249))).contains("256"));
    assert!(parse_err(&JOB.replace("'30 2 * * *'", "\"30\\r2 * * *\"")).contains("cron"));
    assert!(parse_err(&JOB.replace("/digest", &format!("/{}", "a".repeat(1024)))).contains("1024"));
}

#[test]
fn scheduler_is_outside_the_class_grammar() {
    let text = JOB.replace("worker", "wk-jobs");
    parse_ok(text.split_once("[jobs.").unwrap().0);
    parse_ok(&text);
    parse_err(&JOB.replace("worker", "_jobs"));
}

#[test]
fn resolved_jobs_share_exact_rules_between_preview_and_deployment() {
    use wasmkeep_server::apps::Manifest;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("Etc")).unwrap();
    let file = root.path().join("Etc/GMT+5");
    let fixture = include_str!("../../../../scripts/mixed-version/manifest-11");
    let original = Manifest::parse(fixture).unwrap().zones["Etc/GMT+5"].clone();
    std::fs::write(&file, &original).unwrap();
    std::fs::write(root.path().join("tzdata.zi"), "# version selected\n").unwrap();
    let project = parse_ok(&format!(
        "{JOB}timezone = 'Etc/GMT+5'\n\
        [jobs.archive]\ncron = '15 0 * * *'\nactor = 'worker/other'\n\
        path = '/archive'\ntimezone = 'Etc/GMT+5'\n"
    ));
    let resolved = jobs::resolve(&project, root.path()).unwrap();
    // Neither preview nor deployment may reread this file or the tzdata label.
    std::fs::remove_file(&file).unwrap();
    std::fs::write(root.path().join("tzdata.zi"), "# version replaced\n").unwrap();
    let preview = resolved.plan(0).unwrap().join("\n");
    let digest = wasmkeep_server::assets::digest(&original);
    assert_eq!(preview.matches(&format!("SHA-256 {digest}")).count(), 2);
    assert!(preview.contains("tzdata selected"));
    assert!(!preview.contains("tzdata replaced"));
    let changes = to_changes(
        &project,
        Parts {
            front: None,
            classes: vec![("worker".into(), vec![])],
            config: Default::default(),
        },
        resolved.into_schedules(),
    );
    let schedules = changes.schedules.unwrap();
    assert_eq!(schedules.zones.len(), 1);
    assert_eq!(schedules.zones["Etc/GMT+5"], original);
    assert_eq!(schedules.jobs.len(), 2);
    for (name, job) in &project.jobs {
        assert_eq!(schedules.jobs[name], job.stored);
    }
}

#[test]
fn utc_and_empty_projects_resolve_without_a_zone_directory() {
    let root = tempfile::tempdir().unwrap();
    let missing = root.path().join("not-a-zone-directory");
    let project = parse_ok(JOB);
    let resolved = jobs::resolve(&project, &missing).unwrap();
    assert!(resolved.plan(0).unwrap().join("\n").contains("UTC"));
    let schedules = resolved.into_schedules();
    assert_eq!(schedules.jobs["digest"], project.jobs["digest"].stored);
    assert!(schedules.zones.is_empty());

    let project = parse_ok(FULL);
    let schedules = jobs::resolve(&project, &missing).unwrap().into_schedules();
    let changes = to_changes(&project, parts(true, &[]), schedules);
    assert_eq!(changes.schedules, Some(Default::default()));
    assert!(!missing.exists());
}

#[test]
fn job_resolution_refuses_missing_and_invalid_rules_with_source_context() {
    let root = tempfile::tempdir().unwrap();
    let project = parse_ok(&format!("{JOB}timezone = 'Etc/Missing'\n"));
    let missing = jobs::resolve(&project, root.path()).unwrap_err();
    assert!(missing.to_string().contains("wasmkeep.toml:10:"));
    assert!(
        missing
            .to_string()
            .contains("[jobs.digest] timezone Etc/Missing")
    );
    std::fs::create_dir(root.path().join("Etc")).unwrap();
    std::fs::write(root.path().join("Etc/Missing"), b"not a TZif file").unwrap();
    let invalid = jobs::resolve(&project, root.path()).unwrap_err();
    assert!(invalid.to_string().contains("wasmkeep.toml:10:"));
    assert!(
        invalid
            .to_string()
            .contains("install its zone data or use UTC")
    );
}

#[test]
fn assets_site_tables_and_local_defaults() {
    let base = "[app]\ntenant='acme'\nname='shop'\n[assets]\ndir='web'\n";
    let settings = r#"
html-extension = false
[[assets.headers]]
path = "/"
set = { "Content-Security-Policy" = "default-src 'self'", "Cache-Control" = "public" }
[[assets.redirects]]
from = "/old"
to = "/new"
"#;
    let rules = parse_ok(&format!("{base}{settings}")).assets.unwrap().rules;
    let text = String::from_utf8(rules.bytes()).unwrap();
    assert!(text.contains("html-extension false\n"));
    assert!(text.contains("header / content-security-policy default-src%20%27self%27\n"));
    assert!(text.contains("redirect /old /new 308\n"));
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("about.html"), "hello").unwrap();
    let defaults = parse_ok(base).assets.unwrap().rules;
    let local = crate::assets::scan_dev(dir.path(), defaults).unwrap();
    assert!(
        String::from_utf8(local.bundle.index.bytes())
            .unwrap()
            .contains("html-extension true\n")
    );
    let hidden = parse_ok(&format!(
        "{base}{}",
        settings.replace("/old", "/about.html")
    ))
    .assets
    .unwrap();
    assert!(crate::assets::scan_dev(dir.path(), hidden.rules.clone()).is_err());
    assert!(crate::assets::scan(dir.path(), hidden.rules).is_err());
    for bad in [
        "html-extension = 'false'",
        "headers = [1]",
        "headers = {}",
        "redirects = 'x'",
        "[[assets.headers]]\npath='/'\nset={}",
        "[[assets.headers]]\npath='/'\nset={X=3}",
        "[[assets.headers]]\npath='/'\nset={X='1',x='2'}",
        "[[assets.headers]]\npath='/x'\nset={X='v'}",
        "[[assets.redirects]]\nfrom='/old'\nto='/new'\nstatus='301'",
        "[[assets.redirects]]\nfrom='/old'\nto='/new'\nstatu=301",
        "[[assets.redirects]]\nfrom='/old'",
    ] {
        assert!(
            parse_err(&format!("{base}{bad}")).contains("assets"),
            "{bad}"
        );
    }
    for (key, value) in [
        ("Content-Length", "1"),
        ("Bad Name", "v"),
        ("X-Test", "bad\\tvalue"),
    ] {
        let msg = parse_err(&format!(
            "{base}[[assets.headers]]\npath='/'\nset={{'{key}'=\"{value}\"}}"
        ));
        assert!(msg.contains(key), "{msg}");
    }
}

#[test]
fn assets_settings_are_documented_and_the_examples_parse() {
    let reference = include_str!("../../../../docs/reference/project-file.md");
    let section = reference
        .split_once("### `[assets]`")
        .unwrap()
        .1
        .split_once("### ")
        .unwrap()
        .0;
    for key in [
        "dir",
        "build",
        "watch",
        "not-found",
        "front-first",
        "immutable",
        "html-extension",
        "headers",
        "redirects",
    ] {
        assert!(section.contains(key), "missing {key}");
    }
    for doc in [
        section,
        include_str!("../../../../docs/build/static-assets.md"),
        include_str!("../../../../docs/build/static-site.md"),
    ] {
        let mut seen = 0;
        for block in doc.split("```toml\n").skip(1) {
            let example = block.split_once("```").unwrap().0;
            if !example.contains("[[assets.") {
                continue;
            }
            let base = if example.contains("[assets]") {
                ""
            } else {
                "[assets]\ndir='build'\n"
            };
            parse_ok(&format!(
                "[app]\ntenant='acme'\nname='site'\n{base}{example}"
            ));
            seen += example.matches("[[assets.").count();
        }
        assert_eq!(seen, 2);
    }
}
