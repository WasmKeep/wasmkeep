#![allow(clippy::unwrap_used)] // test code

use super::*;

const LIMIT: u64 = 1 << 20;
const OBJECT: &str = "wal/0000000000000002-0000000000000001-0000000000000001.ltx";
const SECRET: [u8; KEY_LEN] = [0xc7; KEY_LEN];
const ID: DataKeyId = DataKeyId::new([0xa1; 16]);
const NUMBER: u64 = 5;

fn root() -> StateRoot {
    StateRoot::new("prod", "acme", "shop")
}

fn name() -> ObjectName {
    ObjectName::history(&root(), "counter", "alice", OBJECT)
}

fn key() -> DataKey {
    DataKey::new(NUMBER, ID, &SECRET)
}

fn file() -> Vec<u8> {
    b"LTX1 what the actor of a patient wrote".to_vec()
}

fn sealed() -> Vec<u8> {
    seal(&key(), &name(), file()).unwrap()
}

fn open_with(key: &DataKey, name: &ObjectName, object: &[u8]) -> Result<Opened, SealedError> {
    open([key], name, object.to_vec(), LIMIT, Accept::SealedOnly)
}

fn has(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

#[test]
fn a_sealed_object_opens_as_itself() {
    let object = sealed();
    assert_eq!(object.len(), file().len() + OVERHEAD);
    assert_eq!(OVERHEAD, 80);
    let form = Form::Sealed {
        number: NUMBER,
        id: ID,
    };
    assert_eq!(peek(&object[..PEEK_LEN]), Ok(form));
    assert_eq!(peek(&object), Ok(form));
    assert_eq!(
        open_with(&key(), &name(), &object),
        Ok(Opened::Sealed {
            number: NUMBER,
            ltx: file()
        })
    );
    // Found among an app's other keys.
    let others = [DataKey::new(4, ID, &[1; 32]), key()];
    assert!(open(&others, &name(), object, LIMIT, Accept::SealedOnly).is_ok());
}

/// Every byte of what a sealing draws is random: over 1,000 draws each of the
/// 32 positions takes many values. The salts would vary with fewer.
#[test]
fn every_byte_drawn_for_a_sealing_varies() {
    let mut seen = vec![std::collections::BTreeSet::new(); SALT_LEN];
    for _ in 0..1000 {
        for (seen, byte) in seen.iter_mut().zip(draw().unwrap()) {
            seen.insert(byte);
        }
    }
    // 251 are expected of 256.
    let fewest = seen.iter().map(std::collections::BTreeSet::len).min();
    assert!(fewest > Some(200), "{fewest:?}");
}

/// A machine that draws the same bytes again, as one started twice from one
/// snapshot of its memory does: another name, another content or another
/// data key still has another salt, so another key. Only the same file under
/// the same name repeats, and it is the same object.
#[test]
fn randomness_that_repeats_repeats_no_key() {
    let random = [4; SALT_LEN];
    let salt = |key: &DataKey, name: &ObjectName, file: Vec<u8>, random: &[u8; SALT_LEN]| {
        let object = seal_with_random(key, name, file, random).unwrap();
        assert!(open_with(key, name, &object).is_ok());
        object[PEEK_LEN..HEADER_LEN].to_vec()
    };
    let mut other_file = file();
    *other_file.last_mut().unwrap() ^= 1;
    let mut longer = file();
    longer.push(0);
    let bob = ObjectName::history(&root(), "counter", "bob", OBJECT);
    let mut salts = vec![
        salt(&key(), &name(), file(), &random),
        salt(&key(), &bob, file(), &random),
        salt(&key(), &name(), other_file, &random),
        salt(&key(), &name(), longer, &random),
        salt(&DataKey::new(6, ID, &SECRET), &name(), file(), &random),
        salt(
            &DataKey::new(NUMBER, ID, &[1; 32]),
            &name(),
            file(),
            &random,
        ),
    ];
    // Each of the random bytes counts.
    for at in 0..SALT_LEN {
        let mut random = random;
        random[at] ^= 1;
        salts.push(salt(&key(), &name(), file(), &random));
    }
    // And none of them is the randomness itself.
    salts.push(random.to_vec());
    let all = salts.len();
    salts.sort_unstable();
    salts.dedup();
    assert_eq!(salts.len(), all);
    assert_eq!(
        seal_with_random(&key(), &name(), file(), &random),
        seal_with_random(&key(), &name(), file(), &random)
    );
}

/// Two sealings of one object share no salt, so no key and no nonce.
#[test]
fn two_sealings_of_one_object_differ() {
    let mut salts = std::collections::BTreeSet::new();
    let mut bodies = std::collections::BTreeSet::new();
    for _ in 0..1000 {
        let object = sealed();
        salts.insert(object[PEEK_LEN..HEADER_LEN].to_vec());
        bodies.insert(object[HEADER_LEN..].to_vec());
    }
    assert_eq!((salts.len(), bodies.len()), (1000, 1000));
}

#[test]
fn what_was_sealed_is_nowhere_in_the_object() {
    let object = sealed();
    assert!(!has(&object, ltx::MAGIC));
    for part in file().windows(6) {
        assert!(!has(&object, part));
    }
    for part in SECRET.windows(4) {
        assert!(!has(&object, part));
    }
}

/// The format, pinned: `scripts/test_sealed_object.py` makes the same
/// objects on its own. Objects already in buckets must keep opening.
#[test]
fn the_known_objects_still_open_and_seal_the_same() {
    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }
    let text = include_str!("../sealed_known_objects.txt");
    let (mut count, mut salted) = (0, 0);
    for block in text.split("\n\n").skip(1) {
        let field = |name: &str| {
            let line = block.lines().find_map(|l| l.strip_prefix(name)).unwrap();
            line.strip_prefix(' ').unwrap()
        };
        let known = ObjectName {
            tenant: field("tenant").to_owned(),
            app: field("app").to_owned(),
            key: field("key").to_owned(),
            holds: Holds::Ltx,
        };
        let number = field("number").parse().unwrap();
        let id = DataKeyId::new(unhex(field("id")).try_into().unwrap());
        let key = DataKey::new(number, id, &unhex(field("data-key")).try_into().unwrap());
        let salt = unhex(field("salt")).try_into().unwrap();
        let (ltx, object) = (unhex(field("ltx")), unhex(field("sealed")));
        assert_eq!(
            seal_with_salt(&key, &known, ltx.clone(), &salt).unwrap(),
            object
        );
        // One is made from the random bytes, so its salt is pinned too.
        if let Some(random) = block.lines().find_map(|l| l.strip_prefix("random ")) {
            let random = unhex(random).try_into().unwrap();
            let sealed = seal_with_random(&key, &known, ltx.clone(), &random);
            assert_eq!(sealed.unwrap(), object);
            salted += 1;
        }
        assert_eq!(
            open_with(&key, &known, &object),
            Ok(Opened::Sealed { number, ltx })
        );
        count += 1;
    }
    assert_eq!((count, salted), (4, 1));
}

/// The names the known objects use are the ones the bucket's keys give.
#[test]
fn a_name_is_the_key_under_the_apps_state_root() {
    let encoded = wasmkeep_storage::encode_segment("Room 1 é");
    let history = ObjectName::history(&root(), "chat", &encoded, OBJECT);
    assert_eq!(
        history.key,
        format!("actors/chat/%52oom%201%20%C3%A9/{OBJECT}")
    );
    let staged = ObjectName::staged(&root(), "cart/78/0123456789abcdef.ltx");
    assert_eq!(staged.key, "restores/cart/78/0123456789abcdef.ltx");
    for (name, family, tail) in [
        (
            &history,
            Family::History,
            format!("chat/{encoded}/{OBJECT}"),
        ),
        (
            &staged,
            Family::Restores,
            "cart/78/0123456789abcdef.ltx".to_owned(),
        ),
    ] {
        assert_eq!(
            root().bucket_key(family, &tail),
            format!("prod/state/acme/shop/{}", name.key)
        );
    }
    // What a command asks is not under it, nor named as anything there. Its reader is
    // another version some day.
    let asked = ObjectName::asked(&root(), "0123456789abcdef");
    assert_eq!(asked.key, "control/asks/0123456789abcdef/request");
    let answered = ObjectName::answered(&root(), "0123456789abcdef", "n1");
    assert_eq!(answered.key, "control/asks/0123456789abcdef/answer/n1");
    // The bucket prefix is not part of it.
    let moved = StateRoot::new("elsewhere", "acme", "shop");
    assert_eq!(
        ObjectName::history(&moved, "counter", "alice", OBJECT),
        name()
    );
}

#[test]
fn an_object_does_not_open_as_another() {
    let object = sealed();
    let other_app = StateRoot::new("prod", "acme", "blog");
    let other_tenant = StateRoot::new("prod", "acmf", "shop");
    // Field boundaries count: the same characters, split elsewhere.
    let shifted = StateRoot::new("prod", "acmes", "hop");
    let position = "wal/0000000000000003-0000000000000001-0000000000000001.ltx";
    let snapshot = "snapshot/0000000000000002-0000000000000001.ltx";
    for (what, other) in [
        (
            "actor",
            ObjectName::history(&root(), "counter", "bob", OBJECT),
        ),
        (
            "class",
            ObjectName::history(&root(), "cart", "alice", OBJECT),
        ),
        (
            "position",
            ObjectName::history(&root(), "counter", "alice", position),
        ),
        (
            "kind",
            ObjectName::history(&root(), "counter", "alice", snapshot),
        ),
        (
            "app",
            ObjectName::history(&other_app, "counter", "alice", OBJECT),
        ),
        (
            "tenant",
            ObjectName::history(&other_tenant, "counter", "alice", OBJECT),
        ),
        (
            "split",
            ObjectName::history(&shifted, "counter", "alice", OBJECT),
        ),
        (
            "staged",
            ObjectName::staged(&root(), &format!("counter/alice/{OBJECT}")),
        ),
    ] {
        assert_eq!(
            open_with(&key(), &other, &object),
            Err(SealedError::Altered),
            "{what}"
        );
    }
}

/// A reader without the key learns which one it lacks, and nothing else:
/// never "plain", never bytes.
#[test]
fn without_the_key_the_answer_is_no_key_for_its_number() {
    let missing = SealedError::NoKey {
        number: NUMBER,
        id: ID,
    };
    let none: [DataKey; 0] = [];
    assert_eq!(
        open(&none, &name(), sealed(), LIMIT, Accept::SealedOnly),
        Err(missing.clone())
    );
    // Another number, even with the same bytes and id, is not it.
    let other = DataKey::new(NUMBER + 1, ID, &SECRET);
    assert_eq!(open_with(&other, &name(), &sealed()), Err(missing.clone()));
    // Nor does an altered body change the answer.
    let mut object = sealed();
    *object.last_mut().unwrap() ^= 1;
    assert_eq!(
        open(&none, &name(), object, LIMIT, Accept::SealedOnly),
        Err(missing.clone())
    );
    assert!(missing.to_string().starts_with("no key for number 5 "));
}

#[test]
fn a_key_with_another_id_or_other_bytes_does_not_open() {
    let other_id = DataKeyId::new([0xb2; 16]);
    assert_eq!(
        open_with(&DataKey::new(NUMBER, other_id, &SECRET), &name(), &sealed()),
        Err(SealedError::OtherKey {
            number: NUMBER,
            sealed: ID,
            held: other_id
        })
    );
    let other_bytes = DataKey::new(NUMBER, ID, &[0xc8; KEY_LEN]);
    assert_eq!(
        open_with(&other_bytes, &name(), &sealed()),
        Err(SealedError::Altered)
    );
}

/// The number and the id are authenticated, not only used to find the key.
#[test]
fn a_header_renamed_to_another_key_with_the_same_bytes_does_not_open() {
    let other = DataKey::new(NUMBER + 1, DataKeyId::new([0xb2; 16]), &SECRET);
    let mut object = sealed();
    object[8..16].copy_from_slice(&other.number.to_be_bytes());
    assert_eq!(
        open_with(&DataKey::new(NUMBER + 1, ID, &SECRET), &name(), &object),
        Err(SealedError::Altered)
    );
    object[16..32].copy_from_slice(&other.id.0);
    assert_eq!(
        open_with(&other, &name(), &object),
        Err(SealedError::Altered)
    );
}

/// Every bit of an object counts, whatever field it is in.
#[test]
fn a_flipped_bit_anywhere_does_not_open() {
    let object = sealed();
    for at in 0..object.len() {
        for bit in 0..8 {
            let mut flipped = object.clone();
            flipped[at] ^= 1 << bit;
            let error = open_with(&key(), &name(), &flipped).unwrap_err();
            let expected = match at {
                0..7 => matches!(error, SealedError::Unknown),
                7 => matches!(error, SealedError::LaterForm(_)),
                8..16 => matches!(error, SealedError::NoKey { .. }),
                16..32 => matches!(error, SealedError::OtherKey { .. }),
                // The salt, the ciphertext, the tag.
                _ => error == SealedError::Altered,
            };
            assert!(expected, "byte {at}, bit {bit}: {error:?}");
        }
    }
}

/// Cut at every length, field boundaries included, or made longer.
#[test]
fn a_cut_or_longer_object_does_not_open() {
    let object = sealed();
    for len in 0..object.len() {
        let expected = match len {
            0..7 => SealedError::Unknown,
            7..OVERHEAD => SealedError::CutShort(len as u64),
            _ => SealedError::Altered,
        };
        assert_eq!(
            open_with(&key(), &name(), &object[..len]),
            Err(expected),
            "{len} bytes"
        );
    }
    let mut longer = object;
    longer.push(0);
    assert_eq!(
        open_with(&key(), &name(), &longer),
        Err(SealedError::Altered)
    );
    assert_eq!(peek(&sealed()[..31]), Err(SealedError::CutShort(31)));
}

/// The limit is the LTX file's, sealed or not.
#[test]
fn an_object_over_the_limit_is_refused_before_it_is_opened() {
    let len = file().len() as u64;
    assert!(open([&key()], &name(), sealed(), len, Accept::SealedOnly).is_ok());
    assert_eq!(
        open([&key()], &name(), sealed(), len - 1, Accept::SealedOnly),
        Err(SealedError::TooLong {
            len: len + 80,
            limit: len + 79
        })
    );
    assert!(open([&key()], &name(), file(), len, Accept::PlainToo).is_ok());
    assert_eq!(
        open([&key()], &name(), file(), len - 1, Accept::PlainToo),
        Err(SealedError::TooLong {
            len,
            limit: len - 1
        })
    );
    // A caller without a limit still has the cipher's.
    assert!(open([&key()], &name(), sealed(), u64::MAX, Accept::SealedOnly).is_ok());
    assert_eq!(MAX_LTX_LEN, ((1 << 39) - 256) / 8);
    assert_eq!(within(MAX_LTX_LEN, MAX_LTX_LEN), Ok(()));
    assert!(within(MAX_LTX_LEN + 1, MAX_LTX_LEN).is_err());
}

/// A caller that takes only sealed objects is never handed a plain file: it
/// is refused as what it is, whether or not a key is held.
#[test]
fn a_plain_file_is_refused_where_only_sealed_objects_are_taken() {
    let none: [DataKey; 0] = [];
    for keys in [&[key()][..], &none] {
        assert_eq!(
            open(keys, &name(), file(), LIMIT, Accept::SealedOnly),
            Err(SealedError::NotSealed)
        );
    }
    // And one that takes both still opens a sealed one.
    let opened = open([&key()], &name(), sealed(), LIMIT, Accept::PlainToo);
    assert!(matches!(opened, Ok(Opened::Sealed { .. })), "{opened:?}");
}

#[test]
fn a_plain_file_is_plain_and_junk_is_neither() {
    assert_eq!(peek(&file()), Ok(Form::Plain));
    let none: [DataKey; 0] = [];
    assert_eq!(
        open(&none, &name(), file(), LIMIT, Accept::PlainToo),
        Ok(Opened::Plain(file()))
    );
    for junk in [
        &b""[..],
        b"LTX",
        b"LTX2 a later file",
        b"WKSEA",
        b"wkseal\x00\x01",
        &[0; 200],
    ] {
        assert_eq!(peek(junk), Err(SealedError::Unknown));
        assert_eq!(open_with(&key(), &name(), junk), Err(SealedError::Unknown));
    }
}

/// The gate table's test of an unknown form: refused as a form of a later
/// version, never read as this one or as a plain file.
#[test]
fn a_sealed_object_of_a_later_form_is_refused() {
    let mut object = sealed();
    object[7] = 2;
    assert_eq!(peek(&object), Err(SealedError::LaterForm(2)));
    assert_eq!(
        open_with(&key(), &name(), &object),
        Err(SealedError::LaterForm(2))
    );
}

/// What today's decoders say of a sealed object: not an LTX file.
#[test]
fn the_ltx_decoder_refuses_a_sealed_object() {
    assert!(ltx::decode(&sealed()).is_err());
    assert!(ltx::Header::decode(&sealed()).is_err());
}

/// What is not sealed comes back as it was.
#[test]
fn only_an_ltx_file_is_sealed() {
    for ltx in [sealed(), Vec::new(), b"junk".to_vec()] {
        let failed = seal(&key(), &name(), ltx.clone()).unwrap_err();
        let error = SealedError::NotLtx;
        assert_eq!(failed, SealFailed { error, ltx });
        assert_eq!(failed.to_string(), "not an LTX file: not sealed");
        assert!(!format!("{failed:?}").contains("106, 117"), "{failed:?}");
    }
}

/// Neither way allocates a second object: the largest snapshot stays in the
/// buffer it came in, one that came as `Bytes` too.
#[test]
fn sealing_and_opening_stay_in_the_buffer_they_are_given() {
    let mut ltx = Vec::with_capacity((8 << 20) + OVERHEAD);
    ltx.extend_from_slice(&file());
    ltx.resize(8 << 20, 0x5a);
    let expected = ltx.clone();
    let at = ltx.as_ptr();
    let object = seal(&key(), &name(), ltx).unwrap();
    assert_eq!(object.as_ptr(), at, "sealed elsewhere");
    let object = Vec::from(bytes::Bytes::from(object));
    assert_eq!(object.as_ptr(), at, "copied from its `Bytes`");
    let Ok(Opened::Sealed { ltx, .. }) =
        open([&key()], &name(), object, 8 << 20, Accept::SealedOnly)
    else {
        unreachable!("it opens")
    };
    assert_eq!(ltx.as_ptr(), at, "opened elsewhere");
    assert!(ltx == expected);
}

/// Neither a key nor a file's content is in any `Debug` or error.
#[test]
fn no_debug_and_no_error_shows_a_key_or_a_file() {
    let missing = open_with(&DataKey::new(9, ID, &SECRET), &name(), &sealed()).unwrap_err();
    let other = open_with(
        &DataKey::new(NUMBER, DataKeyId::new([2; 16]), &SECRET),
        &name(),
        &sealed(),
    )
    .unwrap_err();
    let altered = open_with(&key(), &ObjectName::staged(&root(), "x"), &sealed()).unwrap_err();
    let mut shown = format!(
        "{:?} {:#?} {:?} {:?}",
        key(),
        key(),
        open_with(&key(), &name(), &sealed()).unwrap(),
        open([&key()], &name(), file(), LIMIT, Accept::PlainToo).unwrap(),
    );
    for error in [missing, other, altered] {
        shown.push_str(&format!(" {error} {error:?}"));
    }
    let shown = shown.to_lowercase();
    // 0xc7 as hex and as a list of numbers.
    for secret in [
        "c7c7",
        "199, 199",
        "199,\n",
        "patient",
        "ltx1",
        "112, 97, 116",
    ] {
        assert!(!shown.contains(secret), "{secret} in {shown}");
    }
    assert!(shown.contains(&ID.to_string()), "the id is shown: {shown}");
}

/// The key's own bytes are in a type that wipes them when it is dropped,
/// wherever that is: held to by the type, since nothing may read them after.
#[test]
fn a_data_key_is_held_in_a_type_that_wipes_it() {
    fn wiped<T: zeroize::ZeroizeOnDrop>(_: &T) {}
    let key = key();
    let bytes: &Zeroizing<[u8; KEY_LEN]> = &key.bytes;
    wiped(bytes);
    assert_eq!(**bytes, SECRET);
}
