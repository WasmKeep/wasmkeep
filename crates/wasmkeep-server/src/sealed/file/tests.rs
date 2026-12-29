use super::*;

const SECRET: [u8; KEY_LEN] = [0x5a; KEY_LEN];
const ID: DataKeyId = DataKeyId([0x1d; 16]);
const KIND: &str = "image/png";
const C: usize = CHUNK;
/// The header of a file with a short content type.
const HEADER: usize = FIXED + 64 + TAG_LEN;
/// Around what is special: nothing, a byte, and each side of one, two and three chunks.
const SIZES: [usize; 12] = [
    0,
    1,
    17,
    C - 1,
    C,
    C + 1,
    2 * C - 1,
    2 * C,
    2 * C + 1,
    3 * C - 1,
    3 * C,
    3 * C + 1,
];

fn key() -> DataKey {
    DataKey::new(7, ID, &SECRET)
}

fn root(tenant: &str, app: &str) -> StateRoot {
    StateRoot::new("p", tenant, app)
}

fn name() -> ObjectName {
    ObjectName::file(&root("acme", "shop"), "_front/main/0", "a/photo.png")
}

/// No two chunks of it are alike. As in scripts/test_sealed_file.py.
fn content(size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| (i * 31 + (i >> 8) * 7 + (i >> 16) * 3 + 5) as u8)
        .collect()
}

fn sealed(size: usize) -> Vec<u8> {
    seal_file(&key(), &name(), KIND, &content(size)).unwrap()
}

/// Opens the bytes `[start, start + length)` as a server does: the header first, then the
/// chunks around them, which come in pieces of `piece` bytes.
fn part(
    key: &DataKey,
    name: &ObjectName,
    object: &[u8],
    (start, length): (u64, u64),
    piece: usize,
) -> Result<Vec<u8>, SealedError> {
    let first = first_of(object);
    let file = SealedFile::open([key], name, first, object.len() as u64, 0)?;
    let Some(span) = file.span(start, length)? else {
        return Ok(Vec::new());
    };
    let range = span.object.start as usize..span.object.end as usize;
    let mut opening = file.read(span);
    let mut out = Vec::new();
    for piece in object[range].chunks(piece) {
        opening.push(Bytes::copy_from_slice(piece));
        while let Some(bytes) = opening.next()? {
            out.extend_from_slice(&bytes);
        }
    }
    opening.end()?;
    Ok(out)
}

/// What a reader has of an object once it knows its form: its first bytes, or all of a header
/// that is longer.
fn first_of(object: &[u8]) -> &[u8] {
    let first = &object[..object.len().min(FIRST)];
    match form(first) {
        Ok(FileForm::Sealed { header, .. }) if header > first.len() => {
            &object[..header.min(object.len())]
        }
        _ => first,
    }
}

/// The whole file: of the size that the header says.
fn whole(key: &DataKey, name: &ObjectName, object: &[u8]) -> Result<Vec<u8>, SealedError> {
    let first = first_of(object);
    let size = SealedFile::open([key], name, first, object.len() as u64, 0)?.size();
    part(key, name, object, (0, size), 100_000)
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

/// The contract for later versions: these files open, whatever is written then, and are
/// made again byte for byte as long as this form is written.
#[test]
fn the_known_files_still_open_and_seal_the_same() {
    use sha2::Digest as _;
    let text = include_str!("../../sealed_known_files.txt");
    let mut count = 0;
    for block in text.split("\n\n").skip(1) {
        let field = |name: &str| {
            let line = |l: &'static str| l.strip_prefix(name)?.strip_prefix(' ');
            block.lines().find_map(line)
        };
        let need = |name: &str| field(name).unwrap();
        let fixed = |text: &str| -> [u8; 32] { unhex(text).try_into().unwrap() };
        let id = DataKeyId(unhex(need("id")).try_into().unwrap());
        let number = need("number").parse().unwrap();
        let key = DataKey::new(number, id, &fixed(need("data-key")));
        let known = ObjectName {
            tenant: need("tenant").into(),
            app: need("app").into(),
            key: need("key").into(),
            holds: Holds::File,
        };
        let size: usize = need("size").parse().unwrap();
        let (kind, plain) = (need("type"), content(size));
        let mut sealer = match field("random") {
            Some(random) => {
                let random = fixed(random);
                let mut salting =
                    Salting::with_random(&key, known.clone(), kind, size as u64, &random).unwrap();
                // Cut anywhere.
                plain.chunks(999).for_each(|c| salting.read(c));
                salting.finish().unwrap()
            }
            None => {
                let salt = fixed(need("salt"));
                // Of a later version, with more than this one knows.
                let details = field("details").map_or_else(|| details(kind).unwrap(), unhex);
                Sealer::with_salt(&key, &known, details, size as u64, &salt).unwrap()
            }
        };
        let mut object = sealer.header().to_vec();
        for chunk in plain.chunks(C) {
            sealer.chunk(chunk, &mut object).unwrap();
        }
        assert_eq!(object.len().to_string(), need("length"));
        assert_eq!(object.len() as u64, sealer.object_len());
        if let Some(sealed) = field("sealed") {
            assert_eq!(object, unhex(sealed));
        }
        let sha = sha2::Sha256::digest(&object);
        assert_eq!(sha.as_slice(), unhex(need("sha256")), "{known:?}");
        assert_eq!(whole(&key, &known, &object).unwrap(), plain);
        let first = first_of(&object);
        let file = SealedFile::open([&key], &known, first, object.len() as u64, 0).unwrap();
        assert_eq!((file.kind(), file.number()), (kind, number));
        count += 1;
    }
    assert_eq!(count, 8);
}

#[test]
fn a_file_of_every_size_opens_however_its_bytes_come() {
    for size in SIZES {
        let (object, plain) = (sealed(size), content(size));
        let header = HEADER;
        assert_eq!(object.len(), header + size + size.div_ceil(C) * TAG_LEN);
        for piece in [7_777, C, SEALED_CHUNK, SEALED_CHUNK + 1, 1 << 30] {
            let got = part(&key(), &name(), &object, (0, size as u64), piece);
            assert_eq!(got.unwrap(), plain, "{size} {piece}");
        }
    }
    let object = sealed(20);
    assert_eq!(
        part(&key(), &name(), &object, (0, 20), 1).unwrap(),
        content(20)
    );
}

/// Every start and end around the edges of chunks, against the file itself: and no chunk is
/// asked for that has nothing of the range.
#[test]
fn a_part_is_the_same_part_of_the_file() {
    for size in SIZES {
        let (object, plain) = (sealed(size), content(size));
        let first = &object[..object.len().min(FIRST)];
        let open = || SealedFile::open([&key()], &name(), first, object.len() as u64, 0).unwrap();
        let mut edges: Vec<usize> = (0..=4)
            .flat_map(|n| [(n * C).saturating_sub(1), n * C, n * C + 1])
            .chain([size.saturating_sub(1), size])
            .filter(|e| *e <= size)
            .collect();
        edges.sort_unstable();
        edges.dedup();
        for &start in &edges {
            for &end in edges.iter().filter(|e| **e >= start) {
                let length = (end - start) as u64;
                let got = part(&key(), &name(), &object, (start as u64, length), C);
                assert_eq!(got.unwrap(), plain[start..end], "{size}: {start}..{end}");
                if let Some(span) = open().span(start as u64, length).unwrap() {
                    let read = span.object.end - span.object.start;
                    let chunks = ((end - 1) / C - start / C + 1) as u64;
                    assert!(read <= chunks * SEALED_CHUNK as u64);
                    assert!(span.object.end <= object.len() as u64);
                }
            }
        }
        // Past the end, or so far that the sum has no number.
        for (start, length) in [(0, size as u64 + 1), (size as u64, 1), (1, u64::MAX)] {
            let size = size as u64;
            assert_eq!(
                open().span(start, length),
                Err(SealedError::Outside { size })
            );
        }
        assert_eq!(open().span(0, 0), Ok(None));
        assert_eq!(open().span(size as u64, 0), Ok(None));
    }
}

/// Of a file of 5 GiB, and of the largest that there can be: sizes and places alone.
#[test]
fn the_places_in_a_huge_file_are_right() {
    let of = |size: u64| {
        let salt = [9; SALT_LEN];
        let sealer =
            Sealer::with_salt(&key(), &name(), details(KIND).unwrap(), size, &salt).unwrap();
        let len = sealer.object_len();
        let file = SealedFile::open([&key()], &name(), sealer.header(), len, 0).unwrap();
        (file, len, sealer.header().len() as u64)
    };
    const G5: u64 = 5 << 30;
    let (file, len, header) = of(G5);
    assert_eq!(len, header + G5 + 81_920 * 16);
    // What a backup of 0.25 refuses: whoever writes has to keep below it (ADR 0063,
    // section 4).
    assert_eq!(G5, crate::blobs::MAX_FILE_CEILING);
    assert!(len > crate::blobs::MAX_FILE_CEILING);
    let last = file.span(G5 - 1, 1).unwrap().unwrap();
    let chunk = SEALED_CHUNK as u64;
    assert_eq!(last.object, len - chunk..len);
    assert_eq!((last.chunk, last.skip), (81_919, C - 1));
    let over = file.span((4 << 30) - 1, 2).unwrap().unwrap();
    assert_eq!(
        over.object,
        header + 65_535 * chunk..header + 65_537 * chunk
    );
    assert_eq!(file.span(0, G5).unwrap().unwrap().object, header..len);
    let (_, len, header) = of(G5 + 1);
    assert_eq!(len, header + G5 + 1 + 81_921 * 16);

    // No build's limit is applied, only the form's.
    let (file, len, _) = of(LARGEST);
    let last = file.span(LARGEST - 1, 1).unwrap().unwrap();
    assert_eq!(last.object.end, len);
    for size in [LARGEST + 1, u64::MAX] {
        let key = key();
        let new = Salting::with_random(&key, name(), KIND, size, &[0; 32]);
        assert!(matches!(new, Err(SealedError::TooLong { .. })), "{size}");
    }

    // One that says it is larger, sealed with the app's key by something else.
    for size in [LARGEST + 1, u64::MAX] {
        let (key, salt) = (key(), [9; SALT_LEN]);
        let details = details(KIND).unwrap();
        let sealer = Sealer::with_salt(&key, &name(), details, size, &salt).unwrap();
        let open = SealedFile::open([&key], &name(), sealer.header(), u64::MAX, 0);
        let too_long = SealedError::TooLong {
            len: size,
            limit: LARGEST,
        };
        assert_eq!(open.map(|f| f.size()), Err(too_long));
    }

    // The largest file that a writer takes for an object of so many bytes.
    for most in [G5, 1 << 20, HEADER as u64 + 17, HEADER as u64 + 16, 10] {
        let size = largest_in(KIND, most);
        assert!(
            size == 0 || object_len(size, HEADER as u64) <= most,
            "{most}"
        );
        assert!(object_len(size + 1, HEADER as u64) > most, "{most}");
    }
    assert_eq!(largest_in(KIND, G5), 5_367_398_550);
}

/// What nobody may do to an object without being seen, each to a file of three chunks and
/// a bit. Whole, and by the part that the change is in.
#[test]
fn every_change_to_an_object_is_refused() {
    let object = sealed(3 * C + 100);
    let header = HEADER;
    let chunk = |n: usize| {
        let at = header + n * SEALED_CHUNK;
        at..(at + SEALED_CHUNK).min(object.len())
    };
    let put = |parts: &[usize]| {
        let mut made = object[..header].to_vec();
        for n in parts {
            made.extend_from_slice(&object[chunk(*n)]);
        }
        made
    };
    assert_eq!(put(&[0, 1, 2, 3]), object);
    let older = sealed(3 * C + 100);
    let mut mixed = object.clone();
    mixed[chunk(1)].copy_from_slice(&older[chunk(1)]);
    let other = ObjectName::file(&root("acme", "shop"), "_front/main/0", "b");
    let other = seal_file(&key(), &other, KIND, &content(3 * C + 100)).unwrap();
    let mut from_another = object.clone();
    from_another[chunk(1)].copy_from_slice(&other[chunk(1)]);
    let mut other_header = older[..header].to_vec();
    other_header.extend_from_slice(&object[header..]);
    let mut longer = object.clone();
    longer.push(0);
    let cases = [
        ("two chunks change places", put(&[1, 0, 2, 3])),
        ("a chunk in place of another", put(&[0, 0, 2, 3])),
        ("a chunk is left out", put(&[0, 2, 3])),
        ("the first is left out", put(&[1, 2, 3])),
        ("a chunk twice", put(&[0, 1, 1, 2, 3])),
        ("the last is left out", put(&[0, 1, 2])),
        ("the header alone", put(&[])),
        ("a chunk of an older version", mixed),
        ("a chunk of another file", from_another),
        ("the header of an older version", other_header),
        ("a byte more", longer),
        ("another file", other),
    ];
    for (what, made) in cases {
        let got = whole(&key(), &name(), &made);
        assert!(
            matches!(got, Err(SealedError::Altered | SealedError::CutShort(_))),
            "{what}: {:?}",
            got.map(|f| f.len())
        );
    }
    // Cut anywhere: seen before a chunk is read.
    for len in (0..header + 40)
        .chain([header + SEALED_CHUNK, object.len() - 17])
        .chain(object.len() - 5..object.len())
    {
        let made = &object[..len];
        let first = &made[..len.min(FIRST)];
        let got = SealedFile::open([&key()], &name(), first, len as u64, 0);
        assert!(got.is_err(), "{len}");
    }
    // Each byte of the header, of each tag, and some of each chunk.
    let tags = (0..4).flat_map(|n| chunk(n).end - TAG_LEN..chunk(n).end);
    for at in (0..header + 3)
        .chain(tags)
        .chain((header..object.len()).step_by(9_973))
    {
        for bit in [1, 0x80] {
            let mut made = object.clone();
            made[at] ^= bit;
            assert!(whole(&key(), &name(), &made).is_err(), "byte {at}");
        }
    }
}

/// A chunk that was changed gives nothing, and those before it were good: the reader of a
/// long file breaks off, and never ends as if that were all.
#[test]
fn what_comes_before_a_bad_chunk_is_good_and_nothing_comes_after() {
    let mut object = sealed(3 * C);
    let header = HEADER;
    object[header + SEALED_CHUNK + 5] ^= 1;
    let file =
        SealedFile::open([&key()], &name(), &object[..FIRST], object.len() as u64, 0).unwrap();
    let span = file.span(0, 3 * C as u64).unwrap().unwrap();
    let mut opening = file.read(span);
    opening.push(Bytes::copy_from_slice(&object[header..]));
    assert_eq!(opening.next().unwrap().unwrap(), content(C));
    assert_eq!(opening.next(), Err(SealedError::Altered));
    assert!(opening.next().is_err() && opening.end().is_err());
    // Other parts of the file open.
    let last = (2 * C as u64, C as u64);
    let last = part(&key(), &name(), &object, last, C).unwrap();
    assert_eq!(last, content(3 * C)[2 * C..]);
    // The object ends in the middle of what was asked for.
    let file =
        SealedFile::open([&key()], &name(), &object[..FIRST], object.len() as u64, 0).unwrap();
    let mut opening = file.read(file_span(&object));
    opening.push(Bytes::copy_from_slice(&object[header..header + 100]));
    assert_eq!(opening.next(), Ok(None));
    assert_eq!(
        opening.end(),
        Err(SealedError::CutShort(header as u64 + 100))
    );
}

/// A store that sends more than was asked for is not believed about the rest: the end of
/// the part is an error, not an end.
#[test]
fn more_than_was_asked_for_is_an_error() {
    let object = sealed(2 * C);
    let file =
        SealedFile::open([&key()], &name(), &object[..FIRST], object.len() as u64, 0).unwrap();
    let span = file.span(0, 10).unwrap().unwrap();
    let end = span.object.end as usize;
    for more in [1, SEALED_CHUNK] {
        let file = SealedFile::open([&key()], &name(), &object[..FIRST], object.len() as u64, 0);
        let mut opening = file.unwrap().read(span.clone());
        opening.push(Bytes::copy_from_slice(&object[HEADER..end + more]));
        assert_eq!(opening.next().unwrap().unwrap(), content(10));
        assert_eq!(opening.next(), Err(SealedError::Altered));
    }
}

fn file_span(object: &[u8]) -> Span {
    let file = SealedFile::open([&key()], &name(), &object[..FIRST], object.len() as u64, 0);
    file.unwrap().span(0, 1).unwrap().unwrap()
}

/// It opens as the file it was sealed as, with that key, and as nothing else.
#[test]
fn it_opens_under_its_own_name_and_key_alone() {
    let object = sealed(C + 1);
    let file = |tenant, app, space, file| ObjectName::file(&root(tenant, app), space, file);
    for other in [
        file("acme", "blog", "_front/main/0", "a/photo.png"),
        file("other", "shop", "_front/main/0", "a/photo.png"),
        file("acme", "shop", "_front/main/1", "a/photo.png"),
        file("acme", "shop", "room/00ff/0", "a/photo.png"),
        file("acme", "shop", "_front/main/0", "a/photo.pn"),
        file("acme", "shop", "_front/main/0", "photo.png"),
        // The same text, cut elsewhere.
        file("acmes", "hop", "_front/main/0", "a/photo.png"),
    ] {
        let got = whole(&key(), &other, &object);
        assert_eq!(got, Err(SealedError::Altered), "{other:?}");
    }
    // The same place, wherever the prefix and the epoch are.
    let moved = StateRoot::new("elsewhere/else", "acme", "shop");
    let moved = ObjectName::file(&moved, "_front/main/0", "a/photo.png");
    assert!(whole(&key(), &moved, &object).is_ok());

    let open = |keys: &[DataKey]| {
        SealedFile::open(keys, &name(), &object[..FIRST], object.len() as u64, 0).map(|f| f.size())
    };
    let number = 7;
    assert_eq!(open(&[]), Err(SealedError::NoKey { number, id: ID }));
    let held = DataKeyId([2; 16]);
    let same_number = DataKey::new(7, held, &SECRET);
    let sealed = ID;
    let other = SealedError::OtherKey {
        number,
        sealed,
        held,
    };
    assert_eq!(open(&[same_number]), Err(other));
    // Another secret under the right name.
    assert_eq!(
        open(&[DataKey::new(7, ID, &[1; 32])]),
        Err(SealedError::Altered)
    );
    assert_eq!(
        open(&[DataKey::new(6, ID, &SECRET), key()]),
        Ok(C as u64 + 1)
    );
}

/// State and files are told apart, whichever is put in the other's place, and so are later
/// forms. A plain file is never taken for a sealed one, nor the other way round.
#[test]
fn other_things_are_not_files() {
    let refused = |first: &[u8]| {
        SealedFile::open([&key()], &name(), first, first.len() as u64, 0)
            .map(|f| f.size())
            .unwrap_err()
    };
    let history = ObjectName::history(&root("acme", "shop"), "counter", "alice", "wal/1.ltx");
    let state = super::super::seal(&key(), &history, b"LTX1 and more".to_vec()).unwrap();
    assert_eq!(form(&state), Err(SealedError::NotAFile));
    assert_eq!(refused(&state), SealedError::NotAFile);
    // As a name of the other kind.
    assert_eq!(
        seal_file(&key(), &history, KIND, b"x"),
        Err(SealedError::NotAFile)
    );
    let object = sealed(10);
    let opened = whole(&key(), &history, &object);
    assert_eq!(opened, Err(SealedError::NotAFile));
    assert!(super::super::seal(&key(), &name(), b"LTX1".to_vec()).is_err());
    let read = super::super::open(
        [&key()],
        &history,
        object.clone(),
        1 << 20,
        Accept::PlainToo,
    );
    assert_eq!(read, Err(SealedError::LaterForm(2)));

    let mut zero = object.clone();
    zero[7] = 0;
    assert_eq!(form(&zero), Err(SealedError::NotAFile));
    let mut later = object.clone();
    later[7] = 3;
    assert_eq!(form(&later), Err(SealedError::LaterForm(3)));

    // An app's own file may begin so.
    for (file, says) in [
        (&b"WKSEAL\0"[..], Err(SealedError::CutShort(7))),
        (
            b"WKSEAL\0\x02 and what an app wrote",
            Err(SealedError::CutShort(30)),
        ),
        (b"WKSEAL\0 of an app", Err(SealedError::LaterForm(b' '))),
        (b"WKSEAL", Ok(FileForm::Plain)),
        (b"WKSEALED", Ok(FileForm::Plain)),
        (b"LTX1", Ok(FileForm::Plain)),
        (b"", Ok(FileForm::Plain)),
    ] {
        assert_eq!(form(file), says, "{file:?}");
        assert!(SealedFile::open([&key()], &name(), file, file.len() as u64, 0).is_err());
    }
    // Long enough to look like one: it is not opened, and nothing of it is believed.
    let mut own = b"WKSEAL\0\x02".to_vec();
    own.resize(500, 0);
    assert_eq!(
        form(&own),
        Ok(FileForm::Sealed {
            header: 90,
            number: 0
        })
    );
    assert!(matches!(refused(&own), SealedError::NoKey { .. }));
    own[8..16].copy_from_slice(&7u64.to_be_bytes());
    own[16..32].copy_from_slice(&ID.0);
    assert_eq!(refused(&own), SealedError::Altered);
}

/// A type longer than any this version writes: it is the format's to say how long.
#[test]
fn a_reader_applies_no_limit_of_this_build() {
    for len in [0, 257, FIRST, usize::from(u16::MAX) - 3] {
        let kind = "é".repeat(len / 2);
        let object = seal_file(&key(), &name(), &kind, b"small").unwrap();
        let first = &object[..object.len().min(FIRST)];
        let FileForm::Sealed { header, .. } = form(first).unwrap() else {
            panic!("not sealed");
        };
        assert_eq!(header, FIXED + details(&kind).unwrap().len() + TAG_LEN);
        if header > FIRST {
            let short = SealedFile::open([&key()], &name(), first, object.len() as u64, 0);
            assert!(matches!(short, Err(SealedError::CutShort(_))));
        }
        let file =
            SealedFile::open([&key()], &name(), &object[..header], object.len() as u64, 0).unwrap();
        assert_eq!((file.kind(), file.size()), (kind.as_str(), 5));
    }
    let long = "x".repeat(65_534);
    assert!(matches!(
        seal_file(&key(), &name(), &long, b""),
        Err(SealedError::TooLong { .. })
    ));
}

/// No key and nonce are used twice: a sealing gives each chunk once, and another sealing
/// has another salt, also on a machine that draws the same bytes again.
#[test]
fn no_key_and_nonce_are_used_twice() {
    let random = [4; SALT_LEN];
    let salt = |name: &ObjectName, kind: &str, file: &[u8]| {
        let (size, key) = (file.len() as u64, key());
        let mut s = Salting::with_random(&key, name.clone(), kind, size, &random).unwrap();
        s.read(file);
        s.finish().unwrap().header()[PEEK_LEN..HEADER_LEN].to_vec()
    };
    let other = ObjectName::file(&root("acme", "shop"), "_front/main/0", "b");
    let mut salts = vec![
        salt(&name(), KIND, b"file"),
        salt(&other, KIND, b"file"),
        salt(&name(), "image/gif", b"file"),
        salt(&name(), KIND, b"fila"),
        salt(&name(), KIND, b"file\0"),
        salt(&name(), KIND, b""),
        random.to_vec(),
    ];
    assert_eq!(salts[0], salt(&name(), KIND, b"file"));
    let all = salts.len();
    salts.sort_unstable();
    salts.dedup();
    assert_eq!(salts.len(), all);
    let twice: Vec<_> = (0..2).map(|_| sealed(C)).collect();
    assert_ne!(
        twice[0][PEEK_LEN..HEADER_LEN],
        twice[1][PEEK_LEN..HEADER_LEN]
    );

    let mut nonces = std::collections::BTreeSet::new();
    nonces.insert(*details_nonce().as_ref());
    for chunk in [0, 1, 255, 256, u64::from(u32::MAX), 1 << 32, u64::MAX] {
        assert!(nonces.insert(*chunk_nonce(chunk).as_ref()));
    }
    // A chunk of another length, or one too many, is not sealed.
    let mut s = Sealer::with_salt(
        &key(),
        &name(),
        details(KIND).unwrap(),
        C as u64 + 2,
        &[1; 32],
    )
    .unwrap();
    let mut out = Vec::new();
    assert!(s.chunk(&[0; 5], &mut out).is_err());
    s.chunk(&content(C), &mut out).unwrap();
    assert!(s.chunk(&content(C), &mut out).is_err());
    assert_eq!(s.next_len(), 2);
    s.chunk(b"ab", &mut out).unwrap();
    assert_eq!((s.next_len(), out.len()), (0, C + 2 + 2 * TAG_LEN));
    assert!(s.chunk(b"", &mut out).is_err() && s.chunk(b"ab", &mut out).is_err());
    // The file is not what it was said to be.
    let key = key();
    let mut s = Salting::new(&key, name(), KIND, 5).unwrap();
    s.read(b"four");
    assert!(s.finish().is_err());
}

/// What a later version adds after the content type is passed over, whatever it is; details
/// that are cut or are no text are an error, though they were sealed so.
#[test]
fn what_a_later_version_adds_to_the_details_is_passed_over() {
    let open = |details: &[u8]| {
        let (key, salt) = (key(), [3; SALT_LEN]);
        let mut sealer = Sealer::with_salt(&key, &name(), details.to_vec(), 5, &salt).unwrap();
        let mut object = sealer.header().to_vec();
        sealer.chunk(b"small", &mut object).unwrap();
        SealedFile::open([&key], &name(), &object, object.len() as u64, 0)
            .map(|f| (f.kind().to_owned(), f.size()))
    };
    let mut known = details(KIND).unwrap();
    assert_eq!(known.len(), 64);
    let right = Ok((KIND.to_owned(), 5));
    assert_eq!(open(&known), right);
    // No padding, and more than this version writes, of any bytes.
    assert_eq!(open(&known[..2 + KIND.len()]), right);
    known.truncate(2 + KIND.len());
    known.extend_from_slice(&[0xff, 1, 2, 0, 0xc3]);
    assert_eq!(open(&known), right);
    known.resize(u16::MAX.into(), 0xaa);
    assert_eq!(open(&known), right);
    for wrong in [&b""[..], b"\0", b"\0\x05abcd", b"\0\x01\xff"] {
        assert_eq!(open(wrong), Err(SealedError::NoDetails), "{wrong:?}");
    }
    // Every content type of up to 62 bytes looks the same from outside.
    for (kind, len) in [
        ("", 64),
        ("a/b", 64),
        (&"x".repeat(62), 64),
        (&"x".repeat(63), 128),
    ] {
        assert_eq!(details(kind).unwrap().len(), len);
    }
}

/// The file changes between the two passes: a spool that somebody wrote to, or a machine
/// that was started twice from one snapshot of its memory, each going on with another file.
/// Both would have one salt, so one key and the same nonces for two contents. Neither is
/// completed.
#[test]
fn a_file_that_changed_between_the_passes_is_never_completed() {
    let key = key();
    for size in [1, C, 2 * C + 5] {
        let first = content(size);
        let mut other = first.clone();
        *other.last_mut().unwrap() ^= 1;
        let mut early = first.clone();
        early[0] ^= 1;
        for second in [other, early] {
            let random = [4; SALT_LEN];
            let begun = Salting::with_random(&key, name(), KIND, size as u64, &random);
            let mut salting = begun.unwrap();
            salting.read(&first);
            let mut sealer = salting.finish().unwrap();
            let mut object = sealer.header().to_vec();
            let made: Result<(), _> = second
                .chunks(C)
                .try_for_each(|chunk| sealer.chunk(chunk, &mut object));
            assert!(made.is_err(), "{size}: two objects with one key");
            assert!((object.len() as u64) < sealer.object_len());
        }
    }
}

/// A file of an app that was deleted, put back under the one created again: it has its name
/// and a key that opens, and a number that the app takes no more.
#[test]
fn a_file_under_a_number_that_is_not_taken_any_more_does_not_open() {
    let of = |number| DataKey::new(number, DataKeyId([number as u8; 16]), &SECRET);
    let keys = [of(1), of(2)];
    let file = |key| seal_file(key, &name(), KIND, b"small").unwrap();
    let (before, now) = (file(&keys[0]), file(&keys[1]));
    let open = |object: &[u8], oldest| {
        SealedFile::open(&keys, &name(), object, object.len() as u64, oldest).map(|f| f.size())
    };
    assert_eq!(open(&before, 1), Ok(5));
    let refused = SealedError::NoLongerTaken {
        number: 1,
        oldest: 2,
    };
    assert_eq!(open(&before, 2), Err(refused));
    assert_eq!(open(&now, 2), Ok(5));
}

#[test]
fn nothing_shows_what_was_sealed_nor_the_key() {
    let object = sealed(C + 50);
    let plain = content(C + 50);
    let has = |part: &[u8]| object.windows(part.len()).any(|w| w == part);
    assert!(!plain.chunks(16).any(|p| p.len() == 16 && has(p)));
    assert!(!has(&SECRET[..8]));
    assert!(
        !has(&KIND.as_bytes()[..5]),
        "the content type is to be read"
    );
    let file = SealedFile::open([&key()], &name(), &object[..FIRST], object.len() as u64, 0);
    let file = file.unwrap();
    let shown = format!("{file:?}");
    assert_eq!(shown, "SealedFile { size: 65586, number: 7, .. }");
}
