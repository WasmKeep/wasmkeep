#![allow(clippy::unwrap_used)] // test code

use super::*;

fn place() -> Place<'static> {
    Place::new("prod", "acme", "shop")
}

fn set() -> SecretSet {
    let mut s = SecretSet::default();
    s.set("api", "STRIPE_KEY", "sk_live_123").unwrap();
    s.set(
        "api",
        "TLS_KEY",
        "-----BEGIN KEY-----\nAAAA\n-----END KEY-----\n",
    )
    .unwrap();
    s.set("web", "EMPTY", "").unwrap();
    s
}

/// The sealed bytes of an object (its fourth line, unhexed).
fn sealed_bytes(object: &[u8]) -> Vec<u8> {
    let text = std::str::from_utf8(object).unwrap();
    unhex(text.lines().nth(3).unwrap()).unwrap()
}

#[test]
fn a_sealed_set_opens_at_its_place() {
    let key = SecretsKey::generate().unwrap();
    let object = seal(&key, &place(), 7, &set()).unwrap();
    assert_eq!(
        open(std::slice::from_ref(&key), &place(), 7, &object).unwrap(),
        set()
    );
    assert_eq!(sealed_with(&object).unwrap(), key.id());
    // Two seals of the same set differ (random nonce).
    assert_ne!(object, seal(&key, &place(), 7, &set()).unwrap());
}

#[test]
fn neither_names_nor_values_appear_in_the_sealed_bytes() {
    let key = SecretsKey::generate().unwrap();
    let object = seal(&key, &place(), 1, &set()).unwrap();
    let sealed = sealed_bytes(&object);
    let plain = set().encode();
    assert_ne!(&sealed[..plain.len()], plain.as_slice(), "not encrypted");
    for needle in [
        "STRIPE_KEY",
        "sk_live_123",
        "TLS_KEY",
        "BEGIN",
        "api ",
        "web ",
    ] {
        assert!(
            !sealed.windows(needle.len()).any(|w| w == needle.as_bytes()),
            "{needle} in the sealed bytes"
        );
    }
}

/// Pins the format: objects already in buckets must keep opening.
/// Fixed key, place, seq and nonce give exactly these bytes.
#[test]
fn a_known_object_still_opens_and_seals_the_same() {
    let key = SecretsKey::from_text(&"11".repeat(32), "k").unwrap();
    let mut s = SecretSet::default();
    s.set("api", "TOKEN", "t0k3n\n").unwrap();
    let object = seal_with_nonce(&key, &place(), 3, &s, [7; NONCE_LEN]).unwrap();
    let expected = include_str!("../secrets_known_object.txt");
    assert_eq!(String::from_utf8(object).unwrap(), expected);
    assert_eq!(open(&[key], &place(), 3, expected.as_bytes()).unwrap(), s);
}

#[test]
fn each_place_has_its_own_key() {
    // Same key, nonce, seq and set: another place gives other bytes,
    // even though the associated data alone would already differ.
    let key = SecretsKey::generate().unwrap();
    let a = seal_with_nonce(&key, &place(), 1, &set(), [1; NONCE_LEN]).unwrap();
    let b = seal_with_nonce(
        &key,
        &Place::new("prod", "acme", "shop2"),
        1,
        &set(),
        [1; NONCE_LEN],
    )
    .unwrap();
    let (a, b) = (sealed_bytes(&a), sealed_bytes(&b));
    let tag = CHACHA20_POLY1305.tag_len();
    assert_ne!(a[..a.len() - tag], b[..b.len() - tag], "same keystream");
}

#[test]
fn an_object_opens_nowhere_else() {
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let object = seal(&key, &place(), 7, &set()).unwrap();
    let elsewhere = [
        (Place::new("staging", "acme", "shop"), 7),
        (Place::new("prod", "acme2", "shop"), 7),
        (Place::new("prod", "acme", "shop2"), 7),
        (place(), 8),
        (place(), 6),
    ];
    for (place, seq) in elsewhere {
        assert_eq!(
            open(keys, &place, seq, &object),
            Err(SecretsError::Tampered),
            "{place:?} {seq}"
        );
    }
    // Fields are length-prefixed: moving a boundary is another place.
    let object = seal(&key, &Place::new("", "ab", "c"), 1, &set()).unwrap();
    assert_eq!(
        open(keys, &Place::new("", "a", "bc"), 1, &object),
        Err(SecretsError::Tampered)
    );
}

#[test]
fn slashes_around_the_prefix_do_not_make_another_place() {
    let key = SecretsKey::generate().unwrap();
    let object = seal(&key, &Place::new("prod/", "acme", "shop"), 1, &set()).unwrap();
    for prefix in ["prod", "/prod", "prod/"] {
        assert!(
            open(
                std::slice::from_ref(&key),
                &Place::new(prefix, "acme", "shop"),
                1,
                &object
            )
            .is_ok()
        );
    }
}

#[test]
fn a_changed_or_cut_object_does_not_open() {
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let object = String::from_utf8(seal(&key, &place(), 1, &set()).unwrap()).unwrap();
    let lines: Vec<&str> = object.lines().collect();
    let rebuild = |sealed: &[u8]| {
        format!(
            "{}\n{}\n{}\n{}\n",
            lines[0],
            lines[1],
            lines[2],
            hex(sealed)
        )
    };
    let sealed = unhex(lines[3]).unwrap();
    // One bit of the ciphertext body (not the tag).
    let mut body = sealed.clone();
    body[0] ^= 1;
    assert_eq!(
        open(keys, &place(), 1, rebuild(&body).as_bytes()),
        Err(SecretsError::Tampered)
    );
    // Cut short by one byte.
    assert_eq!(
        open(
            keys,
            &place(),
            1,
            rebuild(&sealed[..sealed.len() - 1]).as_bytes()
        ),
        Err(SecretsError::Tampered)
    );
    // Shorter than a tag.
    assert_eq!(
        open(keys, &place(), 1, rebuild(&sealed[..4]).as_bytes()),
        Err(SecretsError::Malformed)
    );
    assert_eq!(
        open(keys, &place(), 1, b"not an object\n"),
        Err(SecretsError::Malformed)
    );
    let crlf = object.replace('\n', "\r\n");
    assert_eq!(
        open(keys, &place(), 1, crlf.as_bytes()),
        Err(SecretsError::Malformed)
    );
    assert_eq!(
        open(keys, &place(), 1, &vec![b'a'; MAX_OBJECT + 1]),
        Err(SecretsError::TooLarge)
    );
}

#[test]
fn the_wrong_key_says_which_key_it_needs_and_two_keys_open_either() {
    let (old, new) = (
        SecretsKey::generate().unwrap(),
        SecretsKey::generate().unwrap(),
    );
    let object = seal(&old, &place(), 1, &set()).unwrap();
    assert_eq!(
        open(std::slice::from_ref(&new), &place(), 1, &object),
        Err(SecretsError::UnknownKey(old.id().to_owned()))
    );
    let both = [new.clone(), old.clone()];
    assert_eq!(open(&both, &place(), 1, &object).unwrap(), set());
    let forged = String::from_utf8(object)
        .unwrap()
        .replacen(old.id(), new.id(), 1);
    assert_eq!(
        open(std::slice::from_ref(&new), &place(), 1, forged.as_bytes()),
        Err(SecretsError::Tampered)
    );
}

#[test]
fn the_plaintext_holds_any_value() {
    let mut s = SecretSet::default();
    s.set("api", "MULTI", "line one\nline two\n\n").unwrap();
    s.set("api", "SPACES", "  a b  ").unwrap();
    s.set("api", "UNICODE", "é = ü").unwrap();
    s.set("api", "HEADERLIKE", "api X 1\ny").unwrap();
    s.set("api", "CONTROL", "a\r\nb\0c\td").unwrap();
    let every: String = (1..=0x7f_u8).map(char::from).collect();
    s.set("web", "EVERY", &every).unwrap();
    assert_eq!(SecretSet::decode(&s.encode()).unwrap(), s);
}

#[test]
fn the_front_has_its_own_scope_and_nothing_else_is_one() {
    // ADR 0023: `_front <name> <length>`, beside the classes.
    let mut s = set();
    assert!(!s.has_front());
    s.set("_front", "SESSION_KEY", "k").unwrap();
    assert!(s.has_front());
    let back = SecretSet::decode(&s.encode()).unwrap();
    assert_eq!(back, s);
    assert_eq!(back.class("_front").unwrap()["SESSION_KEY"], "k");
    assert!(
        back.names()
            .iter()
            .any(|(c, n)| c == "_front" && n == &["SESSION_KEY"])
    );
    assert!(
        SecretSet::decode(b"_front TOKEN 1\nx\n")
            .unwrap()
            .has_front()
    );
    // The last `_front` entry removed: no scope left.
    assert!(s.unset("_front", "SESSION_KEY"));
    assert!(!s.has_front());
    // Only that name: no other underscore scope, and not a class.
    for bad in ["_frontx", "_other", "_", "_Front", "front_"] {
        let mut t = SecretSet::default();
        assert!(t.set(bad, "NAME", "v").is_err(), "{bad}");
    }
    assert!(SecretSet::decode(b"_admin TOKEN 1\nx\n").is_err());
    // Sealing does not change: the scope seals and opens as a class.
    let key = SecretsKey::generate().unwrap();
    let mut f = SecretSet::default();
    f.set("_front", "SESSION_KEY", "k").unwrap();
    let object = seal(&key, &place(), 3, &f).unwrap();
    assert_eq!(open(&[key], &place(), 3, &object).unwrap(), f);
}

#[test]
fn junk_plaintext_is_refused_without_quoting_it() {
    for junk in [
        &b"api NAME 3\nab\n"[..],
        b"api NAME 1\nab\n",
        b"api NAME\nx\n",
        b"Api NAME 1\nx\n",
        b"api 1NAME 1\nx\n",
        b"api NAME 1\nx\napi NAME 1\ny\n",
        b"api NAME 1\nx",
        b"api NAME +1\nx\n",
        b"api NAME 01\nx\n",
        b"api NAME 1\n\xff\n",
    ] {
        assert!(
            SecretSet::decode(junk).is_err(),
            "{:?}",
            String::from_utf8_lossy(junk)
        );
    }
    // A value cut short by a wrong length: its rest reads as a header,
    // and the error must not show it.
    let err = SecretSet::decode(b"api PW 3\nabc\nHunter2 x 1\ny\n").unwrap_err();
    assert!(!err.to_string().contains("Hunter2"), "{err}");
    assert_eq!(SecretSet::decode(b"").unwrap(), SecretSet::default());
}

#[test]
fn debug_and_errors_never_show_a_name_value_or_key() {
    let key = SecretsKey::generate().unwrap();
    let object = seal(&key, &place(), 1, &set()).unwrap();
    let errors = [
        open(&[SecretsKey::generate().unwrap()], &place(), 1, &object).unwrap_err(),
        open(std::slice::from_ref(&key), &place(), 2, &object).unwrap_err(),
    ];
    let shown = format!("{:?} {key:?} {errors:?} {}", set(), errors[0]);
    for needle in ["STRIPE_KEY", "sk_live", "BEGIN", key.to_text().trim()] {
        assert!(!shown.contains(needle), "{shown}");
    }
}

/// A FIFO named as the key file is refused at once: opening it must not
/// wait for a writer and hold the start.
#[cfg(unix)]
#[test]
fn a_fifo_key_file_is_refused_without_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("secrets.key");
    crate::fds::fifo::make(&path);
    let loaded = crate::fds::fifo::within_seconds(move || {
        matches!(SecretsKey::load(&path), Err(SecretsError::BadKey(_)))
    });
    assert_eq!(loaded, Some(true), "the load blocked, or took the FIFO");
}

#[test]
fn key_files_are_strict_and_private() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("secrets.key");
    let key = SecretsKey::generate().unwrap();
    key.write_new(&path).unwrap();
    assert_eq!(SecretsKey::load(&path).unwrap().id(), key.id());
    assert!(
        key.write_new(&path).is_err(),
        "an existing file is never overwritten"
    );
    assert!(
        SecretsKey::load(dir.path()).is_err(),
        "a directory is not a key file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        for mode in [0o640, 0o604, 0o620] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            assert!(matches!(
                SecretsKey::load(&path),
                Err(SecretsError::KeyFileOpen(_))
            ));
        }
    }
    let text = key.to_text();
    assert!(
        SecretsKey::from_text(text.trim_end(), "k").is_ok(),
        "no newline"
    );
    for bad in [
        "",
        "zz",
        &text[..62],
        &format!("{text}x"),
        &text.to_uppercase(),
        &format!(" {text}"),
    ] {
        assert!(SecretsKey::from_text(bad, "k").is_err(), "{bad:?}");
    }
}

#[test]
fn object_names_sort_by_seq() {
    assert_eq!(object_name(10), "000000000000000a");
    assert_eq!(parse_object_name("000000000000000a"), Some(10));
    for bad in ["current", "a", "000000000000000A", "0000000000000000a"] {
        assert_eq!(parse_object_name(bad), None, "{bad}");
    }
}

/// ADR 0043, section 2: an object under another header is refused, never
/// opened as the format this version knows (a new one needs a gate).
#[test]
fn an_object_under_another_header_is_refused() {
    let key = SecretsKey::generate().unwrap();
    let object = String::from_utf8(seal(&key, &place(), 1, &set()).unwrap()).unwrap();
    assert!(object.starts_with("wasmkeep-secrets 1\n"), "{object}");
    assert!(open(std::slice::from_ref(&key), &place(), 1, object.as_bytes()).is_ok());
    for later in ["wasmkeep-secrets 2", "wasmkeep-secrets 10"] {
        let other = object.replacen("wasmkeep-secrets 1", later, 1);
        assert!(
            open(std::slice::from_ref(&key), &place(), 1, other.as_bytes()).is_err(),
            "{later}"
        );
    }
}

/// A URL whose user, password, host and database are distinctive, so a
/// test can look for each part in what it is shown.
const SENTINEL: &str =
    "postgres://zq7user:Zq7Secret%40pw@zq7host.example:5432/zq7db?sslmode=verify-full";

/// The parts of [`SENTINEL`] no message may show.
const SENTINEL_PARTS: &[&str] = &["zq7user", "Zq7Secret", "zq7host", "zq7db", "%40pw"];

/// ADR 0032, section 15: a set with a `_connection` entry cannot be opened
/// by a reader from before the scope, as any underscore scope it does not
/// know makes the whole set unreadable (here `_other` stands for it); this
/// version reads the scope, and the gate keeps the entry from an older
/// reader.
#[test]
fn a_connection_entry_is_refused_by_a_reader_without_the_scope() {
    assert!(SecretSet::decode(b"_other main 3\nabc\n").is_err());
    let back = SecretSet::decode(b"_connection main 3\nabc\napi KEY 1\nx\n").unwrap();
    assert!(back.has_connection());
    assert_eq!(back.connection("main"), Some("abc"));
    assert_eq!(back.class("api").unwrap()["KEY"], "x");
    // The name is a binding name: no `-`, lowercase, at most 32 bytes.
    for bad in ["Main", "ma-in", "1main", "", &"a".repeat(33)] {
        let mut s = SecretSet::default();
        assert!(s.set(CONNECTION_SCOPE, bad, "v").is_err(), "{bad:?}");
    }
    let mut s = SecretSet::default();
    s.set(CONNECTION_SCOPE, &"a".repeat(32), "v").unwrap();
}

/// ADR 0032, section 3: `env.get` never returns a connection's URL, in
/// any class or the front: the scope is never a class's values.
#[test]
fn a_connection_url_is_never_a_class_value() {
    let mut s = set();
    s.set(CONNECTION_SCOPE, "main", SENTINEL).unwrap();
    s.set(FRONT_SCOPE, "TOKEN", "t").unwrap();
    assert_eq!(s.class(CONNECTION_SCOPE), None);
    for scope in ["api", "web", FRONT_SCOPE] {
        let values = s.class(scope).unwrap();
        assert!(values.values().all(|v| v != SENTINEL), "{scope}");
    }
    assert_eq!(s.connection("main"), Some(SENTINEL));
    assert_eq!(s.connection("other"), None);
    // Listed by name, never by value; sealed and opened like the others.
    assert!(
        s.names()
            .iter()
            .any(|(c, n)| c == CONNECTION_SCOPE && n == &["main"])
    );
    let key = SecretsKey::generate().unwrap();
    let object = seal(&key, &place(), 4, &s).unwrap();
    assert_eq!(open(&[key], &place(), 4, &object).unwrap(), s);
    let shown = format!("{s:?}");
    for part in SENTINEL_PARTS {
        assert!(!shown.contains(part), "{shown}");
    }
    // The last entry removed: no scope left.
    assert!(s.unset(CONNECTION_SCOPE, "main"));
    assert!(!s.has_connection());
    // Copied whole by `set_all`.
    let mut one = SecretSet::default();
    one.set(CONNECTION_SCOPE, "main", SENTINEL).unwrap();
    let mut t = set();
    t.set_all(&one).unwrap();
    assert_eq!(t.connection("main"), Some(SENTINEL));
}

/// ADR 0032, section 9: the closed grammar of a connection's URL, and a
/// refusal that names the binding and the reason, never a part of the URL.
#[test]
fn a_connection_url_follows_the_closed_grammar_and_is_never_quoted() {
    for ok in [
        SENTINEL,
        "postgres://u:p@db/app",
        "postgresql://u:p@db.internal:6543/app",
        "postgres://u:p@10.0.0.5/app",
        "postgres://u:p@[2001:db8::1]:5432/app",
        "postgres://u:p@[::1]/app",
        "postgres://u:p%3Aq@db/app%2Dx",
        "postgres://u:p@db/app?sslmode=disable",
        "postgres://u:p@db/app?sslmode=require&application_name=shop&connect_timeout=5",
        "postgres://u:p@db/app?sslmode=verify-ca",
    ] {
        check_connection_url("main", ok).unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
    for (bad, why) in [
        ("http://zq7user:Zq7Secret@zq7host/zq7db", "postgres://"),
        ("oracle://zq7user:Zq7Secret@zq7host/zq7db", "nats://"),
        ("zq7host", "postgres://"),
        ("postgres://zq7user:Zq7Secret@zq7host", "no database"),
        ("postgres://zq7user:Zq7Secret@zq7host/", "one database"),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db/x",
            "one database",
        ),
        ("postgres://zq7host/zq7db", "no user"),
        ("postgres://zq7user@zq7host/zq7db", "no password"),
        ("postgres://zq7user:@zq7host/zq7db", "no password"),
        ("postgres://:Zq7Secret@zq7host/zq7db", "no user"),
        (
            "postgres://zq7user:Zq7@Secret@zq7host/zq7db",
            "percent-encode",
        ),
        ("postgres://zq7user:Zq7Secret@zq7host,/zq7db", "empty entry"),
        ("postgres://zq7user:Zq7Secret@,zq7alt/zq7db", "empty entry"),
        (
            "postgres://zq7user:Zq7Secret@zq7host,ZQ7HOST:5432/zq7db",
            "same host and port twice",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host,zq7alt:0/zq7db",
            "port",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host,zq7_alt/zq7db",
            "not a name",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host,%2Ftmp/zq7db",
            "path as host",
        ),
        (
            "postgres://zq7user:Zq7Secret@a,b,c,d,e,f,g,h,zq7alt/zq7db",
            "more than 8 hosts",
        ),
        ("postgres://zq7user:Zq7Secret@%2Ftmp/zq7db", "path as host"),
        ("postgres://zq7user:Zq7Secret@/zq7db", "no host"),
        ("postgres://zq7user:Zq7Secret@zq7_host/zq7db", "not a name"),
        ("postgres://zq7user:Zq7Secret@zq7host:0/zq7db", "port"),
        ("postgres://zq7user:Zq7Secret@zq7host:99999/zq7db", "port"),
        ("postgres://zq7user:Zq7Secret@zq7host:/zq7db", "port"),
        ("postgres://zq7user:Zq7Secret@[zq7host]/zq7db", "IPv6"),
        ("postgres://zq7user:Zq7Secret@[::1/zq7db", "closing bracket"),
        (
            "postgres://zq7user:Zq7Secret@[::1]x/zq7db",
            "after its IPv6",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?host=x",
            "host as a parameter",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?hostaddr=x",
            "host as a parameter",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?options=x",
            "options",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?sslrootcert=x",
            "sslrootcert",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?zq7param=x",
            "unknown parameter",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?sslmode=prefer",
            "sslmode",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?sslmode=disable&sslmode=disable",
            "twice",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?connect_timeout=zq7",
            "connect_timeout",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db#zq7frag",
            "fragment",
        ),
        (
            "postgres://zq7user:Zq7%00Secret@zq7host/zq7db",
            "does not decode",
        ),
        (
            "postgres://zq7user%0A:Zq7Secret@zq7host/zq7db",
            "does not decode",
        ),
        (
            "postgres://zq7user:Zq7Secret%zz@zq7host/zq7db",
            "does not decode",
        ),
        (
            "postgres://zq7user:Zq7Secret@zq7host/zq7db?application_name=%07",
            "does not decode",
        ),
    ] {
        let e = check_connection_url("main", bad).unwrap_err().to_string();
        assert!(e.starts_with("connection main: the URL "), "{bad}: {e}");
        assert!(e.contains(why), "{bad}: {e}");
        for part in SENTINEL_PARTS
            .iter()
            .chain(&["Zq7", "zq7param", "zq7frag", "zq7alt", "tmp"])
        {
            assert!(!e.contains(part), "{bad}: {e}");
        }
    }
    // What a write runs on what it was given: every `_connection` entry.
    let mut s = set();
    s.set(CONNECTION_SCOPE, "cache", "rediss://:p@cache/1")
        .unwrap();
    s.set(CONNECTION_SCOPE, "main", SENTINEL).unwrap();
    s.check_connections().unwrap();
    s.set(
        CONNECTION_SCOPE,
        "other",
        "postgres://zq7user:Zq7Secret@zq7host/zq7db?x=1",
    )
    .unwrap();
    let e = s.check_connections().unwrap_err().to_string();
    assert!(e.starts_with("connection other: "), "{e}");
    // A set that does not decode says which entry, never the URL.
    let e =
        SecretSet::decode(format!("_connection Ma {}\n{SENTINEL}\n", SENTINEL.len()).as_bytes())
            .unwrap_err()
            .to_string();
    for part in SENTINEL_PARTS {
        assert!(!e.contains(part), "{e}");
    }
}

/// ADR 0032, section 9 as amended for 0.15: a URL may list up to eight
/// hosts, each with its own port or the kind's default, in the URL's
/// order; the list is the same grammar for both kinds, and only a URL of
/// several hosts says so (what the floor gates).
#[test]
fn a_url_may_list_several_hosts_each_with_its_port() {
    use crate::secrets::{Endpoint, MAX_HOSTS, parse_connection_url};
    let at = |host: &str, port| Endpoint {
        host: host.to_owned(),
        port,
    };
    let url = parse_connection_url(
        "main",
        "postgres://u:p@db1:6543,db2,[2001:db8::1]:5433,10.0.0.5/app?sslmode=verify-full",
    )
    .unwrap();
    assert_eq!(
        url.hosts,
        [
            at("db1", 6543),
            at("db2", 5432),
            at("2001:db8::1", 5433),
            at("10.0.0.5", 5432)
        ]
    );
    assert!(url.has_several_hosts());
    let url = parse_connection_url("cache", "rediss://:p@r1,r2:6380,[::1]/2").unwrap();
    assert_eq!(url.hosts, [at("r1", 6379), at("r2", 6380), at("::1", 6379)]);
    assert_eq!(url.database, "2");
    // One host is one endpoint, as before.
    let one = parse_connection_url("main", SENTINEL).unwrap();
    assert_eq!(one.hosts.len(), 1);
    assert!(!one.has_several_hosts());
    // The same name on two ports is two hosts; eight is the most.
    let eight: Vec<String> = (1..=MAX_HOSTS).map(|i| format!("db:{i}")).collect();
    let url =
        parse_connection_url("main", &format!("postgres://u:p@{}/app", eight.join(","))).unwrap();
    assert_eq!(url.hosts.len(), MAX_HOSTS);
    // A set knows whether it holds such a URL, for the gate.
    let mut s = set();
    s.set(CONNECTION_SCOPE, "main", SENTINEL).unwrap();
    assert!(!s.has_several_hosts());
    s.set(CONNECTION_SCOPE, "cache", "redis://r1,r2").unwrap();
    assert!(s.has_several_hosts());
    // Neither type shows a host in its `Debug`.
    let shown = format!("{url:?} {:?}", url.hosts);
    assert!(!shown.contains("db"), "{shown}");
}

/// ADR 0032, section 2: the planned kinds are refused by name, naming the
/// release that adds them, by the URL parser and by the manifest alike.
#[test]
fn a_planned_kind_is_refused_naming_its_release() {
    use crate::secrets::{PLANNED_KINDS, planned_kind};
    for (kind, release) in PLANNED_KINDS {
        assert_eq!(planned_kind(kind), Some(*release));
        let e = check_connection_url("main", &format!("{kind}://zq7user:Zq7Secret@zq7host/x"))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(&format!("a {kind} URL")) && e.contains(&format!("WasmKeep {release} adds")),
            "{e}"
        );
        assert!(!e.contains("zq7") && !e.contains("Zq7"), "{e}");
    }
    assert_eq!(planned_kind("postgres"), None);
    assert_eq!(planned_kind("oracle"), None);
    // 0.15 carries every kind ADR 0032 plans.
    assert_eq!(planned_kind("nats"), None);
}

/// ADR 0032, sections 4 and 9: the closed grammar of a MySQL URL, the
/// parts the connector opens, and refusals that never quote the URL.
#[test]
fn a_mysql_url_follows_its_closed_grammar_and_is_never_quoted() {
    use crate::secrets::{ConnectionKind, parse_connection_url};
    let url = parse_connection_url(
        "main",
        "mysql://zq7user:Zq7%40Secret@zq7host,zq7alt:3307/zq7db?ssl-mode=disabled&connect_timeout=4",
    )
    .unwrap();
    assert_eq!(url.kind, ConnectionKind::Mysql);
    assert_eq!(
        (
            url.user.as_str(),
            url.password.as_str(),
            url.database.as_str()
        ),
        ("zq7user", "Zq7@Secret", "zq7db")
    );
    assert_eq!(
        url.hosts
            .iter()
            .map(|h| (h.host.as_str(), h.port))
            .collect::<Vec<_>>(),
        [("zq7host", 3306), ("zq7alt", 3307)]
    );
    assert!(url.plain);
    assert_eq!(url.connect_timeout, Some(4));
    for tls in ["REQUIRED", "verify_ca", "VERIFY_IDENTITY"] {
        let url =
            parse_connection_url("main", &format!("mysql://u:p@db/x?ssl-mode={tls}")).unwrap();
        assert!(!url.plain, "{tls}");
    }
    assert!(
        !parse_connection_url("main", "mysql://u:p@db/x")
            .unwrap()
            .plain
    );
    for (bad, why) in [
        ("mysql://zq7user:Zq7Secret@zq7host", "no database"),
        ("mysql://zq7user:Zq7Secret@zq7host/", "one database"),
        ("mysql://zq7host/zq7db", "no user"),
        ("mysql://zq7user@zq7host/zq7db", "no password"),
        (
            "mysql://zq7user:Zq7Secret@zq7host/zq7db?ssl-mode=PREFERRED",
            "ssl-mode",
        ),
        (
            "mysql://zq7user:Zq7Secret@zq7host/zq7db?ssl-mode=DISABLED&ssl-mode=DISABLED",
            "twice",
        ),
        (
            "mysql://zq7user:Zq7Secret@zq7host/zq7db?socket=/tmp/zq7.sock",
            "host as a parameter",
        ),
        (
            "mysql://zq7user:Zq7Secret@zq7host/zq7db?allowPublicKeyRetrieval=true",
            "unknown parameter",
        ),
        (
            "mysql://zq7user:Zq7Secret@zq7host/zq7db?connect_timeout=zq7",
            "not a number",
        ),
        (
            "mysql://zq7user:Zq7Secret@%2Ftmp%2Fzq7.sock/zq7db",
            "percent-encoded host",
        ),
        ("mysql://zq7user:Zq7Secret@zq7host,zq7host/zq7db", "twice"),
        ("mysql://zq7user:Zq7Secret@zq7host/zq7db#zq7", "fragment"),
    ] {
        let e = check_connection_url("main", bad).unwrap_err().to_string();
        assert!(e.contains(why), "{bad}: {e}");
        assert!(!e.contains("zq7") && !e.contains("Zq7"), "{e}");
    }
}

/// ADR 0032, sections 4 and 9: the closed grammar of a NATS URL (`nats://`
/// plain, `tls://` verified), the parts the connector opens, and refusals
/// that never quote the URL.
#[test]
fn a_nats_url_follows_its_closed_grammar_and_is_never_quoted() {
    use crate::secrets::{ConnectionKind, parse_connection_url};
    let url =
        parse_connection_url("main", "nats://zq7user:Zq7%40Secret@zq7host,zq7alt:4333").unwrap();
    assert_eq!(url.kind, ConnectionKind::Nats);
    assert_eq!(
        (
            url.user.as_str(),
            url.password.as_str(),
            url.database.as_str()
        ),
        ("zq7user", "Zq7@Secret", "")
    );
    assert_eq!(
        url.hosts
            .iter()
            .map(|h| (h.host.as_str(), h.port))
            .collect::<Vec<_>>(),
        [("zq7host", 4222), ("zq7alt", 4333)]
    );
    assert!(url.plain);
    // A token: no user, the token as the password.
    let url = parse_connection_url("main", "tls://Zq7Token@zq7host/").unwrap();
    assert_eq!((url.user.as_str(), url.password.as_str()), ("", "Zq7Token"));
    assert!(!url.plain);
    let url = parse_connection_url("main", "nats://[::1]").unwrap();
    assert_eq!((url.user.as_str(), url.password.as_str()), ("", ""));
    for (bad, why) in [
        ("nats://zq7host/zq7subject", "has a path"),
        ("nats://zq7host?zq7=1", "takes none"),
        ("nats://zq7host#zq7", "fragment"),
        ("nats://:Zq7Secret@zq7host", "no user"),
        ("nats://zq7user:@zq7host", "no password"),
        ("nats://@zq7host", "empty token"),
        ("nats://zq7host,zq7host", "twice"),
        ("nats://zq7host,", "empty entry"),
        ("nats://%2Ftmp%2Fzq7.sock", "percent-encoded host"),
        ("nats://zq7host:0", "1 to 65535"),
        ("tls://zq7%00token@zq7host", "does not decode"),
    ] {
        let e = check_connection_url("main", bad).unwrap_err().to_string();
        assert!(e.contains(why), "{bad}: {e}");
        assert!(!e.contains("zq7") && !e.contains("Zq7"), "{e}");
    }
}

/// ADR 0032, sections 4 and 9: the closed grammar of a Redis URL, the
/// parts the connector opens, and refusals that never quote the URL.
#[test]
fn a_redis_url_follows_its_closed_grammar_and_is_never_quoted() {
    use crate::secrets::{ConnectionKind, parse_connection_url};
    let url =
        parse_connection_url("cache", "rediss://zq7user:Zq7%40Secret@zq7host:6380/3").unwrap();
    assert_eq!(url.kind, ConnectionKind::Redis);
    assert_eq!(
        (
            url.user.as_str(),
            url.password.as_str(),
            url.hosts[0].host.as_str(),
            url.hosts[0].port,
            url.hosts.len(),
            url.database.as_str(),
            url.plain
        ),
        ("zq7user", "Zq7@Secret", "zq7host", 6380, 1, "3", false)
    );
    let url = parse_connection_url("cache", "redis://10.0.0.5").unwrap();
    assert_eq!(
        (
            url.user.as_str(),
            url.password.as_str(),
            url.hosts[0].port,
            url.database.as_str(),
            url.plain
        ),
        ("", "", 6379, "0", true)
    );
    for ok in [
        "redis://:p@cache",
        "redis://cache/0",
        "redis://cache:6379/15",
        "rediss://u:p@[2001:db8::1]:6380/9999",
        "redis://[::1]",
    ] {
        check_connection_url("cache", ok).unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
    for (bad, why) in [
        ("redis://zq7user@zq7host", "without a password"),
        ("redis://zq7user:@zq7host", "no password"),
        ("redis://:Zq7Secret@zq7host/zq7db", "index"),
        ("redis://:Zq7Secret@zq7host/10000", "index"),
        ("redis://:Zq7Secret@zq7host/01", "index"),
        ("redis://:Zq7Secret@zq7host/1/2", "index"),
        ("redis://:Zq7Secret@zq7host?db=1", "parameter"),
        ("redis://:Zq7Secret@zq7host#zq7frag", "fragment"),
        ("redis://:Zq7Secret@zq7host,", "empty entry"),
        ("redis://:Zq7Secret@zq7host,zq7host:6379", "twice"),
        ("redis://:Zq7Secret@zq7host,[zq7alt]", "IPv6"),
        ("redis://:Zq7Secret@%2Ftmp%2Fzq7.sock", "path as host"),
        ("redis://:Zq7Secret@", "no host"),
        ("redis://:Zq7Secret@zq7_host", "not a name"),
        ("redis://:Zq7Secret@zq7host:0", "port"),
        ("redis://:Zq7Secret@zq7host:99999", "port"),
        ("redis://:Zq7%00Secret@zq7host", "does not decode"),
        ("redis://zq7user:Zq7@Secret@zq7host", "percent-encode"),
    ] {
        let e = check_connection_url("cache", bad).unwrap_err().to_string();
        assert!(e.starts_with("connection cache: the URL "), "{bad}: {e}");
        assert!(e.contains(why), "{bad}: {e}");
        for part in ["Zq7", "zq7"] {
            assert!(!e.contains(part), "{bad}: {e}");
        }
    }
}

/// Who may open the key: its owner alone, or the group of a file of root's,
/// to read it. A secret mounted by Kubernetes is root's: `0644` by default,
/// `0440` with a `defaultMode` and an `fsGroup`. The rule before 0.18, no
/// bit for the group at all, left a server that is not root no mode it
/// could use.
#[test]
fn a_key_of_roots_may_be_read_by_its_group() {
    const ROOT: u32 = 0;
    const SERVER: u32 = 65532;
    for (mode, owner) in [
        (0o600, SERVER),
        (0o400, SERVER),
        (0o600, ROOT),
        (0o400, ROOT),
        (0o440, ROOT),
        (0o640, ROOT),
    ] {
        assert!(key_is_private(mode, owner), "{mode:o} {owner}");
    }
    for (mode, owner) in [
        // Kubernetes' and Swarm's defaults.
        (0o644, ROOT),
        (0o444, ROOT),
        (0o660, ROOT),
        (0o450, ROOT),
        (0o441, ROOT),
        // Not root's: the server's own, or another user's.
        (0o440, SERVER),
        (0o640, SERVER),
    ] {
        assert!(!key_is_private(mode, owner), "{mode:o} {owner}");
    }
}
