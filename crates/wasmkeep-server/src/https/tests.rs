use super::*;

use std::os::unix::fs::PermissionsExt as _;

#[path = "../../tests/support/certificates.rs"]
mod certificates;
use certificates::{made, made_for};
#[path = "../../tests/support/acme.rs"]
mod acme;
#[path = "../../tests/support/hooked_bucket.rs"]
mod hooked_bucket;

mod authority;
mod in_bucket;
mod new_secrets_key;
mod orders;

struct Files {
    _dir: tempfile::TempDir,
    files: CertificateFiles,
}

impl Files {
    fn of((cert, key): &(String, String)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let files = CertificateFiles {
            cert: dir.path().join("cert.pem"),
            key: dir.path().join("key.pem"),
        };
        let this = Self { _dir: dir, files };
        this.cert(cert);
        this.key(key);
        this
    }

    fn cert(&self, text: &str) {
        std::fs::write(&self.files.cert, text).unwrap();
    }

    fn key(&self, text: &str) {
        std::fs::write(&self.files.key, text).unwrap();
        self.mode(0o600);
    }

    fn mode(&self, mode: u32) {
        let mode = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(&self.files.key, mode).unwrap();
    }
}

fn load(files: &Files, hostnames: &[&str]) -> Result<Certificates, String> {
    let hostnames = hostnames.iter().map(|h| (*h).to_owned()).collect();
    Certificates::load(vec![files.files.clone()], hostnames)
}

fn served(all: &Certificates) -> String {
    all.pairs[0].now().fingerprint.clone()
}

fn refused(all: &Certificates) -> Option<String> {
    all.pairs[0].looked.lock().unwrap().why.clone()
}

/// Nothing of the key's body, nor of a line of it, is in `text`.
fn holds_no_key(text: &str, key: &str) {
    for line in key.lines().filter(|l| !l.starts_with("-----")) {
        for part in line.as_bytes().chunks(12).filter(|p| p.len() == 12) {
            let part = std::str::from_utf8(part).unwrap();
            assert!(!text.contains(part), "{text}");
        }
    }
}

#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl Logs {
    fn catch(&self) -> tracing::subscriber::DefaultGuard {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Logs {
    fn write(&mut self, some: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(some);
        Ok(some.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_start_refuses_a_pair_that_cannot_work() {
    let good = made(&["shop.test"], (-1, 90));
    let other = made(&["shop.test"], (-1, 90));
    let files = Files::of(&good);
    load(&files, &[]).unwrap();
    assert!(Certificates::load(vec![], vec![]).is_err());

    let short = good.1.rfind("-----END").unwrap();
    let broken = good
        .1
        .replacen("-----BEGIN PRIVATE KEY-----\n", "-----BEGIN ", 1);
    for (key, why) in [
        (other.1.as_str(), "not the key of"),
        (&good.1[..short], "no whole private key"),
        (broken.as_str(), "no whole private key"),
        ("", "no whole private key"),
        (good.0.as_str(), "no whole private key"),
    ] {
        files.key(key);
        let e = load(&files, &[]).unwrap_err();
        assert!(e.contains(why), "{e}");
        holds_no_key(&e, &good.1);
    }
    files.key(&good.1);
    for (cert, why) in [
        ("", "no certificate"),
        (good.1.as_str(), "no certificate"),
        (&good.0[..200], "not whole"),
    ] {
        files.cert(cert);
        let e = load(&files, &[]).unwrap_err();
        assert!(e.contains(why), "{e}");
        holds_no_key(&e, &good.1);
    }
    files.cert(&good.0);
    for mode in [0o644, 0o660, 0o604] {
        files.mode(mode);
        let e = load(&files, &[]).unwrap_err();
        assert!(e.contains("holds a private key"), "{mode:o}: {e}");
    }
    files.mode(0o600);
    let all = load(&files, &[]).unwrap();
    holds_no_key(&format!("{all:?} {:?}", all.pairs[0].now()), &good.1);
}

/// An expired one is served, and told: a node that restarts then does not take the plain
/// port down with it.
#[test]
fn an_expired_certificate_does_not_stop_a_start() {
    let files = Files::of(&made(&["shop.test"], (-90, -1)));
    let all = load(&files, &[]).unwrap();
    assert!(all.pairs[0].now().not_after < now());
}

#[test]
fn the_dates_are_read_from_the_certificate() {
    let day = |at: i64| at.div_euclid(86_400);
    let files = Files::of(&made(&["shop.test"], (-3, 45)));
    let all = load(&files, &[]).unwrap();
    let of = all.pairs[0].now();
    assert_eq!(
        (day(of.not_before), day(of.not_after)),
        (day(now()) - 3, day(now()) + 45)
    );
    // After 2049 the date is written in another form.
    let files = Files::of(&made(&["shop.test"], (0, 40 * 365)));
    let all = load(&files, &[]).unwrap();
    assert_eq!(day(all.pairs[0].now().not_after), day(now()) + 40 * 365);
    assert_eq!(utc(1_803_902_400), "2027-03-01 12:00 UTC");
}

#[test]
fn a_changed_pair_is_taken_when_it_is_whole_and_good() {
    let first = made(&["shop.test", "www.shop.test"], (-60, 30));
    let next = made(&["shop.test", "www.shop.test"], (-1, 90));
    for cert_first in [true, false] {
        let files = Files::of(&first);
        let all = load(&files, &["shop.test"]).unwrap();
        let old = served(&all);
        all.look_again();
        assert_eq!((served(&all), refused(&all)), (old.clone(), None));
        // One file is there before the other.
        if cert_first {
            files.cert(&next.0);
        } else {
            files.key(&next.1);
        }
        all.look_again();
        assert_eq!(served(&all), old);
        assert!(refused(&all).unwrap().contains("not the key of"));
        if cert_first {
            files.key(&next.1);
        } else {
            files.cert(&next.0);
        }
        all.look_again();
        assert_ne!(served(&all), old);
        assert_eq!(refused(&all), None);
    }

    let files = Files::of(&first);
    let all = load(&files, &["shop.test"]).unwrap();
    let old = served(&all);
    let gone = made(&["shop.test"], (-90, -1));
    let early = made(&["shop.test"], (2, 90));
    let stranger = made(&["other.test"], (-1, 90));
    let cut = (next.0[..300].to_owned(), next.1.clone());
    let cases = [
        (&gone, "it has expired"),
        (&early, "it is not valid yet"),
        (&stranger, "not for shop.test"),
        (&cut, "not whole"),
    ];
    for ((cert, key), why) in cases {
        files.cert(cert);
        files.key(key);
        all.look_again();
        assert_eq!(served(&all), old, "{why}");
        let said = refused(&all).unwrap();
        assert!(said.contains(why), "{said}");
        holds_no_key(&said, key);
    }
    // Open to others, or gone.
    files.cert(&next.0);
    files.key(&next.1);
    files.mode(0o644);
    all.look_again();
    assert!(refused(&all).unwrap().contains("holds a private key"));
    std::fs::remove_file(&files.files.key).unwrap();
    all.look_again();
    assert!(refused(&all).is_some());
    assert_eq!(served(&all), old);
    files.key(&next.1);
    all.look_again();
    assert_ne!(served(&all), old);
}

/// A pair that is refused for its dates alone is taken once they are right: its files do not
/// change again.
#[test]
fn a_certificate_of_a_little_later_is_taken_then() {
    let files = Files::of(&made(&["shop.test"], (-60, 30)));
    let all = load(&files, &[]).unwrap();
    let old = served(&all);
    let (cert, key) = made_for(&["shop.test"], (2, 86_400));
    files.cert(&cert);
    files.key(&key);
    all.look_again();
    assert_eq!(refused(&all).as_deref(), Some("it is not valid yet"));
    std::thread::sleep(Duration::from_secs(3));
    all.look_again();
    assert_eq!(refused(&all), None);
    assert_ne!(served(&all), old);
}

#[test]
fn a_renewal_cannot_drop_a_served_name_until_restart() {
    for hosts in [&[][..], &["www.shop.test", "old.test"]] {
        let files = Files::of(&made(&["www.shop.test", "old.test"], (-1, 30)));
        let all = Arc::new(load(&files, hosts).unwrap());
        *SERVED.lock().unwrap() = Arc::downgrade(&all);
        let old = served(&all);
        for names in [&["www.shop.test"][..], &["other.test"], &["*.shop.test"]] {
            let (cert, key) = made(names, (-1, 90));
            files.cert(&cert);
            files.key(&key);
            all.look_again();
            assert_eq!(served(&all), old, "{names:?}");
            assert!(all.covers("old.test"));
            assert!(refused(&all).unwrap().contains("old.test"));
            let page = crate::metrics::render(crate::metrics::Gauges::default());
            assert!(page.contains(r#"wasmkeep_https_certificate_refused{name="old.test"} 1"#));
        }
        let restarted = load(&files, &["www.shop.test"]).unwrap();
        assert!(!restarted.covers("old.test"));
        let (cert, key) = made(&["*.shop.test", "old.test"], (-1, 90));
        files.cert(&cert);
        files.key(&key);
        all.look_again();
        assert_ne!(served(&all), old);
        assert!(all.states().iter().all(|s| !s.refused));
    }
}

#[test]
fn another_pair_can_keep_a_name_but_the_last_one_cannot_drop_it() {
    let a = Files::of(&made(&["shop.test", "www.shop.test"], (-1, 30)));
    let b = Files::of(&made(&["*.shop.test"], (-1, 30)));
    let all = Certificates::load(vec![a.files.clone(), b.files.clone()], vec![]).unwrap();
    let old = served(&all);
    for files in [&a, &b] {
        let (cert, key) = made(&["shop.test"], (-1, 90));
        files.cert(&cert);
        files.key(&key);
    }
    all.look_again();
    assert_ne!(served(&all), old);
    assert!(all.covers("www.shop.test"));
    assert!(
        all.states()
            .iter()
            .any(|s| s.name == "*.shop.test" && s.refused)
    );
}

#[test]
fn an_expired_fallback_cannot_keep_a_name_working() {
    let a = Files::of(&made(&["shop.test", "www.shop.test"], (-1, 30)));
    let b = Files::of(&made(&["*.shop.test"], (-90, -1)));
    let all = Certificates::load(vec![a.files.clone(), b.files.clone()], vec![]).unwrap();
    let old = served(&all);
    let (cert, key) = made(&["shop.test"], (-1, 90));
    a.cert(&cert);
    a.key(&key);
    all.look_again();
    assert_eq!(served(&all), old);
}

#[test]
fn a_name_gets_its_own_certificate_then_a_wildcard_then_the_first() {
    let of = |names: &[&str]| Files::of(&made(names, (-1, 90)));
    let files = [
        of(&["first.test"]),
        of(&["*.shop.test"]),
        of(&["www.shop.test"]),
    ];
    let pairs = files.iter().map(|f| f.files.clone()).collect();
    let all = Certificates::load(pairs, vec![]).unwrap();
    let nth = |name: Option<&str>| {
        let key = all.choose(name).unwrap();
        let is = |p: &Pair| Arc::ptr_eq(&p.now().key, &key);
        all.pairs.iter().position(is).unwrap()
    };
    for (name, want) in [
        (None, 0),
        (Some("first.test"), 0),
        (Some("unknown.test"), 0),
        (Some("www.shop.test"), 2),
        (Some("WWW.Shop.test"), 2),
        (Some("a.shop.test"), 1),
        // One label, no more and no fewer.
        (Some("a.b.shop.test"), 0),
        (Some("shop.test"), 0),
    ] {
        assert_eq!(nth(name), want, "{name:?}");
    }
    assert!(all.covers("a.shop.test") && !all.covers("shop.test"));
}

/// Of two certificates for one name the page has one line, or it would not be read.
#[test]
fn a_name_has_one_state() {
    let (a, b) = (
        Files::of(&made(&["shop.test"], (-1, 90))),
        Files::of(&made(&["shop.test"], (-1, 10))),
    );
    let pairs = vec![a.files.clone(), b.files.clone()];
    let all = Certificates::load(pairs, vec![]).unwrap();
    b.key("");
    all.look_again();
    let states = all.states();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].not_after, all.pairs[1].now().not_after);
    assert!(states[0].refused);
}

/// As a client may write the name, with the dot of a full one; and by address, for a
/// certificate that is for one.
#[test]
fn a_full_name_and_an_address_are_known() {
    let of = |names: &[&str]| Files::of(&made(names, (-1, 90)));
    let files = [
        of(&["first.test"]),
        of(&["shop.test"]),
        of(&["192.0.2.1", "2001:db8::1"]),
    ];
    let pairs = files.iter().map(|f| f.files.clone()).collect();
    let all = Certificates::load(pairs, vec![]).unwrap();
    let key = all.choose(Some("Shop.test.")).unwrap();
    assert!(Arc::ptr_eq(&key, &all.pairs[1].now().key));
    for (host, ours) in [
        ("192.0.2.1", true),
        ("[2001:db8::1]", true),
        ("192.0.2.2", false),
        ("[2001:db8::2]", false),
        ("shop.test", true),
        ("other.test", false),
    ] {
        assert_eq!(all.covers(host), ours, "{host}");
    }
}

/// The key is private and its folder is not: somebody could exchange it.
#[test]
fn a_folder_that_others_write_in_is_refused() {
    let files = Files::of(&made(&["shop.test"], (-1, 90)));
    let folder = files.files.key.parent().unwrap();
    let set = |mode| {
        let mode = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(folder, mode).unwrap();
    };
    set(0o777);
    let e = load(&files, &[]).unwrap_err();
    assert!(e.contains("can be exchanged"), "{e}");
    // Also where a link leads to it.
    let other = Files::of(&made(&["shop.test"], (-1, 90)));
    std::fs::remove_file(&other.files.key).unwrap();
    std::os::unix::fs::symlink(&files.files.key, &other.files.key).unwrap();
    other.cert(&std::fs::read_to_string(&files.files.cert).unwrap());
    let e = load(&other, &[]).unwrap_err();
    assert!(e.contains("can be exchanged"), "{e}");
    set(0o755);
    load(&other, &[]).unwrap();
}

#[test]
fn a_renewal_cannot_drop_the_last_ip_address() {
    for ip in ["192.0.2.1", "2001:db8::1"] {
        for hosts in [&[][..], &["shop.test", ip]] {
            let files = Files::of(&made(&["shop.test", ip], (-1, 30)));
            let all = Arc::new(load(&files, hosts).unwrap());
            *SERVED.lock().unwrap() = Arc::downgrade(&all);
            let old = served(&all);
            let (cert, key) = made(&["shop.test"], (-1, 90));
            files.cert(&cert);
            files.key(&key);
            all.look_again();
            assert_eq!(served(&all), old);
            assert!(all.covers(ip));
            assert!(refused(&all).unwrap().contains(ip));
            let page = crate::metrics::render(crate::metrics::Gauges::default());
            assert!(page.contains(&format!(
                r#"wasmkeep_https_certificate_refused{{name="{ip}"}} 1"#
            )));
            let (cert, key) = made(&["shop.test", ip], (-1, 90));
            files.cert(&cert);
            files.key(&key);
            all.look_again();
            assert_ne!(served(&all), old);
            assert!(all.states().iter().all(|state| !state.refused));
        }
    }
}

#[test]
fn an_ip_fallback_must_be_current() {
    for valid in [false, true] {
        let ip = "192.0.2.1";
        let files = Files::of(&made(&["shop.test", ip], (-1, 30)));
        let other = Files::of(&made(&[ip], if valid { (-1, 30) } else { (-30, -1) }));
        let all =
            Certificates::load(vec![files.files.clone(), other.files.clone()], vec![]).unwrap();
        let old = served(&all);
        let (cert, key) = made(&["shop.test"], (-1, 90));
        files.cert(&cert);
        files.key(&key);
        all.look_again();
        assert_eq!(served(&all) != old, valid);
    }
}
