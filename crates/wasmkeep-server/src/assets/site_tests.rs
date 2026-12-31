use super::*;

#[test]
fn site_headers_reserve_server_names_and_bound_the_whole_set() {
    let mut rules = Site::default();
    for name in [
        "Content-Length",
        "Content-Type",
        "Content-Encoding",
        "Content-Range",
        "Accept-Ranges",
        "ETag",
        "Vary",
        "Date",
        "Transfer-Encoding",
        "Connection",
        "Keep-Alive",
        "Proxy-Connection",
        "Proxy-Authenticate",
        "Proxy-Authorization",
        "TE",
        "Trailer",
        "Upgrade",
        "Location",
        "Set-Cookie",
        "X-Content-Type-Options",
        "X-WasmKeep-Node",
        "Retry-After",
        "bad name",
        "cr\r",
        "lf\n",
        "x:y",
        "",
        &"x".repeat(129),
    ] {
        let e = rules.header("/", name, "v").unwrap_err();
        assert!(
            e.to_lowercase().contains(&name.to_lowercase()) || name.contains(['\r', '\n']),
            "{e}"
        );
    }
    for value in [
        "a\rb",
        "a\nb",
        "a\tb",
        "\0",
        "\u{7f}",
        "\u{85}",
        &"a".repeat(4097),
    ] {
        assert!(
            rules
                .header("/", "X-Test", value)
                .unwrap_err()
                .contains("X-Test")
        );
    }
    for name in [
        "Content-Security-Policy",
        "Strict-Transport-Security",
        "Cache-Control",
    ] {
        rules.header("/", name, "value").unwrap();
    }
    for path in ["/my%20docs/", "/%64ocs/", "/docs", "docs/", "/../"] {
        assert!(rules.header(path, "X-Test", "v").is_err(), "{path}");
    }
    rules.header("/my docs/", "X-Test", "v").unwrap();
    let mut total = Site::default();
    for _ in 0..4 {
        total.header("/", "x", &"a".repeat(4000)).unwrap();
    }
    assert!(total.header("/", "x", &"a".repeat(4000)).is_err());
    let mut count = Site::default();
    for _ in 0..64 {
        count.header("/", "x", "a").unwrap();
    }
    assert!(count.header("/", "x", "a").is_err());
}

#[test]
fn site_redirect_targets_and_sources_are_checked_once() {
    let mut rules = Site::default();
    for (from, to) in [
        ("/old", "//evil.example"),
        ("/old", "/%2f%2fevil.example"),
        ("/old", "/\\evil.example"),
        ("/old", "/new\r"),
        ("/old", "/new\n"),
        ("/old", "/new%0D"),
        ("/old", "/new%0A"),
        ("/old", "https://user@evil.example/"),
        ("/old", "https://good.example\\@evil.example/a"),
        ("/old", "http://localhost.evil.example/a"),
        ("/old", "http://127.0.0.1@evil.example/a"),
        ("/old", "http://example.org"),
        ("/old", "javascript:alert(1)"),
        ("/old", "ftp://localhost/a"),
        ("/old", "https:////evil.example"),
        ("/old", "relative"),
        ("old", "/new"),
        ("/a/*/b", "/new"),
        ("/old", "/new/*"),
        ("/old", "/new*"),
        ("/old/*", "/new"),
        ("/old", "/old?q"),
        ("/old", "/%6Fld"),
        ("/old/*", "/old/*"),
        ("/old/*", "/old/sub/*"),
        ("/old/../x", "/new"),
        ("/old?x", "/new"),
    ] {
        assert!(
            Site::default().redirect(from, to, 308).is_err(),
            "{from} -> {to}"
        );
    }
    for status in [0, 200, 303, 304, 309, 400] {
        assert!(rules.redirect("/old", "/new", status).is_err());
    }
    for to in [
        "/actor/counter/one",
        "https://example.org/a",
        "http://localhost:8080/a",
        "http://[::1]/a",
        "http://127.0.0.2/b",
    ] {
        Site::default().redirect("/old", to, 308).unwrap();
    }
    rules.redirect("/old", "/new", 308).unwrap();
    for from in ["/old", "/%6Fld"] {
        assert!(rules.redirect(from, "/other", 302).is_err());
    }
}

#[test]
fn site_redirects_cannot_hide_files_or_html_aliases() {
    let mut assets = index(
        &[],
        &[
            ("index.html", b"x"),
            ("guide/index.html", b"a"),
            ("docs/about.html", b"b"),
        ],
    );
    for from in [
        "/",
        "/index.html",
        "/guide",
        "/guide/",
        "/guide/*",
        "/docs/about",
        "/docs/*",
    ] {
        let mut site = Site::default();
        site.redirect(
            from,
            if from.ends_with('*') {
                "/new/*"
            } else {
                "/new"
            },
            308,
        )
        .unwrap();
        assets.site = Some(Box::new(site));
        assert!(assets.validate().unwrap_err().contains("hides"), "{from}");
    }
}
