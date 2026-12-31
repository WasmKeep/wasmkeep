use super::*;

#[test]
fn index_parser_requires_canonical_bytes() {
    let hash = digest(b"abc");
    let text = format!(
        "wasmkeep-assets 1\nnot-found front\nfront-first api/\nimmutable static/\nfile a.bin application/octet-stream identity:{hash}:3\n"
    );
    let index = Index::parse(text.as_bytes()).unwrap();
    assert_eq!(index.bytes(), text.as_bytes());
    for bad in [
        text.replace("assets 1", "assets 2"),
        text.replace("api/", "api"),
        text.replace(":3", ":03"),
        text.replace("a.bin", "../a.bin"),
        text.replace("a.bin", "%61.bin"),
        text.replace("identity:", "gzip:"),
        text.replace("not-found front\n", "not-found front\nnot-found front\n"),
        text.replace("file a.bin", "unknown a.bin"),
        text.trim_end().to_owned(),
    ] {
        assert!(Index::parse(bad.as_bytes()).is_err(), "{bad}");
    }
}

#[test]
fn index_order_and_duplicate_files_are_refused() {
    let h = digest(b"x");
    let header = "wasmkeep-assets 1\nnot-found front\n";
    let a = format!("file a.bin application/octet-stream identity:{h}:1\n");
    let b = format!("file b.bin application/octet-stream identity:{h}:1\n");
    assert!(Index::parse(format!("{header}{a}{b}").as_bytes()).is_ok());
    for text in [
        format!("{header}{b}{a}"),
        format!("{header}{a}{a}"),
        format!("{header}immutable z/\nfront-first a/\n{a}"),
        format!("{header}front-first z/\nfront-first a/\n{a}"),
    ] {
        assert!(Index::parse(text.as_bytes()).is_err());
    }
}

/// `wasmkeep-assets 2` (#487): the first index with `protected` lines,
/// canonical as the first. A header this build does not know, `protected`
/// lines under the first header, and the second header without one are
/// all refused: a node of 0.13 refuses the second as this one refuses a
/// third.
#[test]
fn an_index_of_a_later_form_is_refused() {
    let hash = digest(b"abc");
    let old = digest(b"old");
    let text = format!(
        "wasmkeep-assets 2\nnot-found front\nimmutable static/\nprotected 7 static/a%20b.js {old}\nprotected 3 static/c.js {old}\nfile a.bin application/octet-stream identity:{hash}:3\n"
    );
    let index = Index::parse(text.as_bytes()).unwrap();
    assert_eq!(index.bytes(), text.as_bytes());
    assert_eq!(
        index.protected.get("static/a b.js"),
        Some(&Protected {
            seq: 7,
            digest: old.clone()
        })
    );
    for bad in [
        text.replace("assets 2", "assets 3"),
        text.replace("assets 2", "assets 1"),
        text.replace("protected 7", "protected 07"),
        text.replace("protected 7", "protected -7"),
        text.replace(&format!("c.js {old}"), "c.js nothex"),
        text.replace("static/c.js", "static/a%20b.js"),
        text.replace("static/c.js", "../c.js"),
        // Out of order: protected lines before immutable ones.
        text.replace("immutable static/\n", "")
            .replace("file a.bin", "immutable static/\nfile a.bin"),
    ] {
        assert!(Index::parse(bad.as_bytes()).is_err(), "{bad}");
    }
    // The second header with no `protected` line is not canonical.
    let bare = Index {
        protected: BTreeMap::new(),
        ..index
    };
    let one = String::from_utf8(bare.bytes()).unwrap();
    assert!(one.starts_with("wasmkeep-assets 1\n"));
    assert!(Index::parse(one.replace("assets 1", "assets 2").as_bytes()).is_err());
}

fn file(body: &[u8]) -> File {
    File {
        content_type: "application/octet-stream".into(),
        identity: Content {
            digest: digest(body),
            size: body.len() as u64,
        },
        br: None,
        gzip: None,
    }
}
fn index(immutable: &[&str], files: &[(&str, &[u8])]) -> Index {
    Index {
        immutable: immutable.iter().map(|p| (*p).to_owned()).collect(),
        files: files
            .iter()
            .map(|(n, b)| ((*n).to_owned(), file(b)))
            .collect(),
        ..Index::default()
    }
}

/// What a deploy carries (#487): the old index's protected names and the
/// names it served immutable, less those the new one serves immutable
/// with the same bytes; a changed name is refused.
#[test]
fn protected_names_are_carried_until_served_immutable_again() {
    let mut old = index(&["s/"], &[("s/a", b"a"), ("s/b", b"b"), ("t/c", b"c")]);
    old.protected.insert(
        "s/gone".into(),
        Protected {
            seq: 2,
            digest: digest(b"g"),
        },
    );
    // Nothing kept immutable: every old immutable name is carried at the
    // old version's seq, the older entry at its own.
    let set = carry(&old, &index(&[], &[("s/a", b"a")]), 9).unwrap();
    assert_eq!(
        set.iter()
            .map(|(n, p)| (n.as_str(), p.seq))
            .collect::<Vec<_>>(),
        [("s/a", 9), ("s/b", 9), ("s/gone", 2)]
    );
    // Served immutable again with the same bytes: not carried.
    let set = carry(&old, &index(&["s/"], &[("s/a", b"a"), ("s/gone", b"g")]), 9).unwrap();
    assert_eq!(set.keys().collect::<Vec<_>>(), ["s/b"]);
    // Changed bytes at a carried name, an old immutable name, or under a
    // new prefix over an old name: refused.
    for new in [
        index(&[], &[("s/gone", b"x")]),
        index(&[], &[("s/b", b"x")]),
        index(&["t/"], &[("t/c", b"x")]),
    ] {
        let e = carry(&old, &new, 9).unwrap_err();
        assert!(e.contains("changed contents"), "{e}");
    }
    // A name never immutable may change.
    assert!(carry(&old, &index(&[], &[("t/c", b"x")]), 9).is_ok());
}

/// The set is bounded: the oldest entries go first, by seq then name.
#[test]
fn trimming_drops_the_oldest_protected_names_first() {
    let mut index = Index::default();
    for i in 0..MAX_PROTECTED + 3 {
        index.protected.insert(
            format!("s/{i:06}"),
            Protected {
                seq: if i < 5 { 100 } else { i as u64 },
                digest: digest(b"x"),
            },
        );
    }
    assert!(index.validate().is_err());
    assert_eq!(index.trim_protected(), Some((3, 7)));
    assert_eq!(index.protected.len(), MAX_PROTECTED);
    // Seq 5, 6 and 7 went; the five at seq 100 stayed.
    assert!(!index.protected.contains_key("s/000005"));
    assert!(!index.protected.contains_key("s/000007"));
    assert!(index.protected.contains_key("s/000000"));
    assert!(index.protected.contains_key("s/000008"));
    index.validate().unwrap();
    assert_eq!(index.trim_protected(), None);
}

#[test]
fn site_index_is_canonical_and_refuses_unknown_forms() {
    let text = format!(
        "wasmkeep-assets 3\nnot-found front\nhtml-extension true\nheader / x-page a%20b\nredirect /old /new 308\nprotected 1 a {}\n",
        digest(b"x")
    );
    let parsed = Index::parse(text.as_bytes()).unwrap();
    assert_eq!(parsed.bytes(), text.as_bytes());
    for bad in [
        text.replace("assets 3", "assets 2"),
        text.replace("html-extension true\n", ""),
        text.replace("true", "true\nhtml-extension false"),
        text.replace("true", "1"),
        text.replace("x-page", "X-Page"),
        text.replace("x-page", "connection"),
        text.replace("%20", "%0D"),
        text.replace("308", "0308"),
        text.replace("308", "308\nredirect /a /b 301"),
        text.replace("308", "308\nredirect /old /new 308"),
        text.replace("/new", "//evil.example"),
        text.replace("a%20b", "%61%20b"),
        text.replace("protected", "other"),
    ] {
        assert!(Index::parse(bad.as_bytes()).is_err(), "{bad}");
    }
    let bad = text.replace("assets 3", "assets 4");
    assert!(
        Index::parse(bad.as_bytes())
            .unwrap_err()
            .contains("wasmkeep-assets 4")
    );
}

#[path = "assets/site_tests.rs"]
mod site_tests;
