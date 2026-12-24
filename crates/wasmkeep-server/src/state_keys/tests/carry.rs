//! Data keys in a backup run, and brought to the app it is restored into.
use super::*;

fn needs(numbers: &[u64]) -> BTreeSet<u64> {
    numbers.iter().copied().collect()
}

/// An app under `prefix`, in a bucket of its own, whose first data keys are
/// drawn under `keys`, `count` of them, and which stands as `used`.
async fn app_of(prefix: &str, keys: &[SecretsKey], count: u64, used: Use) -> StateKeys {
    let app = StateKeys::new(Arc::new(InMemory::new()), prefix, "acme", "shop");
    let app = app.with_floor().await;
    app.first(keys).await.unwrap();
    let unused = current(0, 0, Use::Unused);
    if used != Use::Unused {
        app.advance(keys, unused, current(0, 0, used))
            .await
            .unwrap();
    }
    for from in 1..count {
        app.rotate(keys, from - 1).await.unwrap();
    }
    app
}

/// What a run of `app` carries, read back from it.
async fn run_of(app: &StateKeys, keys: &[SecretsKey]) -> StateKeys {
    let (_, carried) = app.carry(keys).await.unwrap();
    let run = StateKeys::carried(&app.prefix, "acme", "shop", &carried).await;
    run.unwrap()
}

/// A run has every object of the folder, as it is, and opens as the app did
/// under the prefix it was made in, and no other. What has not the form of a
/// copy is left out.
#[tokio::test]
async fn a_run_carries_the_keys_as_they_are() {
    let keys = two_keys();
    let app = app_of("prod", &keys, 3, Use::Sealed).await;
    put_raw(&app, "0000000000000001.0123456789abcdef", b"damaged").await;
    put_raw(&app, "0000000000000007.note", b"somebody's").await;
    let (stands, carried) = app.carry(&keys[..1]).await.unwrap();
    assert_eq!(stands, current(2, 0, Use::Sealed));
    assert_eq!(carried.len(), 1 + 3 * 3);
    for (name, body) in &carried {
        assert_eq!(body_of(&app, name).await.unwrap(), body.as_bytes());
    }
    for key in &keys {
        let key = std::slice::from_ref(key);
        let run = StateKeys::carried("/prod/", "acme", "shop", &carried).await;
        let run = run.unwrap();
        assert_eq!(run.read_current(key).await.unwrap().unwrap().0, stands);
        for number in 0..3 {
            assert!(run.open(key, number).await.unwrap() == app.open(key, number).await.unwrap());
        }
        for (prefix, name) in [("elsewhere", "shop"), ("prod", "blog")] {
            let run = StateKeys::carried(prefix, "acme", name, &carried).await;
            let read = run.unwrap().read_current(key).await.map(drop);
            assert!(matches!(read, Err(StateKeyError::Tampered(_))), "{read:?}");
        }
    }
    for name in ["../x", "0.id", "0000000000000001.", "retired", "current.id"] {
        let mut other = carried.clone();
        other.insert(name.into(), "x".into());
        let read = StateKeys::carried("prod", "acme", "shop", &other).await;
        let corrupt = StateKeyError::Corrupt(name.into());
        assert_eq!(read.map(drop), Err(corrupt));
    }
    // Nothing to carry, or nothing that says how the app stands.
    let (_, none) = new_app();
    let gone = Err(StateKeyError::CurrentGone);
    assert_eq!(none.carry(&keys).await.map(drop), gone);
    let read = StateKeys::carried("prod", "acme", "shop", &Carried::new()).await;
    assert_eq!(read.map(drop), gone);
}

/// Two targets of each run: how each stood, and stands after.
#[tokio::test]
async fn a_line_is_merged_field_by_field_and_never_goes_back() {
    let keys = two_keys();
    let source = app_of("prod", &keys, 3, Use::SealedOnly).await;
    // `source` as it was, copied with another tool: the same keys.
    let same = async |line: Current| {
        let (_, target) = new_app();
        let (_, carried) = source.carry(&keys).await.unwrap();
        for (name, body) in &carried {
            put_raw(&target, name, body.as_bytes()).await;
        }
        let key = target.read(&keys, line.number).await.unwrap();
        let line = line.sign(&key, &place()).unwrap().encode();
        put_raw(&target, CURRENT, &line).await;
        target
    };
    let run = run_of(&source, &keys).await;
    let bring = |needed, copy| Bring {
        run: &run,
        opens: &keys,
        needed,
        copy,
    };
    // Its latest number counts, whether an object restored is under it or not.
    let [both, first] = [needs(&[0, 2]), needs(&[0])];
    for (before, after) in [
        (current(0, 0, Use::Unused), current(2, 0, Use::Sealed)),
        (current(1, 1, Use::Sealed), current(2, 1, Use::Sealed)),
        (
            current(2, 2, Use::SealedOnly),
            current(2, 2, Use::SealedOnly),
        ),
    ] {
        for needed in [&both, &first] {
            let target = same(before).await;
            let plan = target.plan_adoption(&keys, bring(needed, false)).await;
            assert_eq!(target.current().await.unwrap(), Some(before));
            let done = target.adopt(&keys, bring(needed, false)).await;
            let (adoption, now, key) = done.unwrap();
            assert_eq!(plan, Ok(adoption.clone()));
            assert_eq!((adoption.before, adoption.draws), (Some(before), false));
            assert_eq!((adoption.after, now), (after, after));
            assert_eq!(adoption.run, current(2, 0, Use::SealedOnly));
            assert_eq!(key.id(), source.read(&keys, 2).await.unwrap().id());
            assert_eq!(target.current().await.unwrap(), Some(after));
        }
    }
}

/// Every request of bringing a run's keys fails in every way: whatever it said,
/// no number has two keys, `current` opens and is behind nothing it said, and
/// run again it ends the same. Into an app without keys, one with its own older
/// line, and a copy, which seals under a key of its own at every moment: a new
/// one, one that is there already, and one that was drawn since.
#[tokio::test(start_paused = true)]
async fn no_failure_leaves_a_target_half_keyed() {
    let keys = two_keys();
    for (prefix, held, ends, draws) in [
        ("prod", 0, 1, false),
        ("prod", 1, 1, false),
        // The keys of the run, and one of its own.
        ("east", 0, 2, true),
        // It has drawn one since: another key 0, and so a later one.
        ("east", 2, 2, true),
        // Or both, and stays at its own.
        ("east", 3, 1, false),
    ] {
        let source = app_of(prefix, &keys, 2, Use::SealedOnly).await;
        let run = run_of(&source, &keys).await;
        let needed = needs(&[0, 1]);
        let bring = Bring {
            run: &run,
            opens: &keys,
            needed: &needed,
            copy: prefix != "prod",
        };
        let mut theirs = Vec::new();
        for number in 0..2 {
            theirs.push((number, source.open(&keys, number).await.unwrap()));
        }
        for fault in FAULTS {
            let mut met = 0;
            for nth in 0.. {
                let when = format!("{prefix}, {held} held, {fault:?} at {nth}");
                let (bucket, app) = new_app();
                if held == 1 {
                    for name in [
                        copy_name(0, RESERVATION),
                        copy_name(0, keys[0].id()),
                        copy_name(0, keys[1].id()),
                    ] {
                        let body = body_of(&source, &name).await.unwrap();
                        put_raw(&app, &name, &body).await;
                    }
                    let line = current(0, 0, Use::Sealed);
                    let key = app.read(&keys, 0).await.unwrap();
                    let line = line.sign(&key, &place()).unwrap().encode();
                    app.mark().await.unwrap();
                    put_raw(&app, CURRENT, &line).await;
                }
                let mut given = theirs.clone();
                if held >= 2 {
                    app.first(&keys).await.unwrap();
                    let [unused, sealed] =
                        [Use::Unused, Use::Sealed].map(|used| current(0, 0, used));
                    app.advance(&keys, unused, sealed).await.unwrap();
                    if held == 3 {
                        app.rotate(&keys, 0).await.unwrap();
                    }
                    for number in 0..held - 1 {
                        given[number as usize].1 = app.open(&keys, number).await.unwrap();
                    }
                }
                let own = async |when: &str| {
                    let Some(now) = app.current().await.unwrap().filter(|_| bring.copy) else {
                        return;
                    };
                    let key = app.open(&keys, now.number).await.unwrap();
                    assert!(
                        theirs.iter().all(|(_, other)| *other != key),
                        "{when}: {now:?}"
                    );
                };
                bucket.broken.lock().unwrap().clear();
                let before = app.current().await.unwrap();
                *bucket.plan() = Plan {
                    fault: Some((nth, fault)),
                    ..Plan::default()
                };
                let said = app.adopt(&keys, bring).await.map(|(_, now, _)| now);
                let met_it = bucket.heal().await;
                let there = app.list().await.unwrap();
                let known: Vec<_> = given
                    .iter()
                    .filter(|(number, _)| there.get(number).is_some_and(|l| l.under.len() == 2))
                    .cloned()
                    .collect();
                check(&bucket, &keys, &known, &when).await;
                own(&when).await;
                let now = app.current().await.unwrap();
                assert!(
                    before.is_none_or(|before| !now.unwrap().is_behind(&before)),
                    "{when}: {now:?}"
                );
                if said.is_ok() {
                    assert_eq!(now, said.clone().ok(), "{when}");
                }
                let (_, again, _) = app
                    .adopt(&keys, bring)
                    .await
                    .unwrap_or_else(|e| panic!("{when}, again: {e}"));
                check(&bucket, &keys, &given, &format!("{when}, again")).await;
                own(&when).await;
                // A number that a command took as it died is not used.
                let more = again.number - ends;
                assert!(more == 0 || (draws && more == 1), "{when}: {again:?}");
                assert_eq!((again.oldest, again.used), (0, Use::Sealed), "{when}");
                if !met_it {
                    assert!(said.is_ok(), "{when}: {said:?}");
                    break;
                }
                met += 1;
            }
            assert!(met > 3, "{prefix}, {fault:?} was met {met} times");
        }
    }
}

/// What is refused, each before anything is written.
#[tokio::test]
async fn keys_that_cannot_be_brought_are_refused_and_change_nothing() {
    let keys = two_keys();
    let third = secrets_key("33");
    let source = app_of("prod", &keys[..1], 2, Use::Sealed).await;
    let run = run_of(&source, &keys[..1]).await;
    let refused = async |app: &StateKeys, secrets: &[SecretsKey], opens, needed: &[u64]| {
        let needed = needs(needed);
        let bring = Bring {
            run: &run,
            opens,
            needed: &needed,
            copy: false,
        };
        let listed = async || {
            let all: Vec<_> = app.store.list(None).try_collect().await.unwrap();
            all.into_iter()
                .map(|meta| (meta.location.to_string(), meta.e_tag))
                .collect::<BTreeMap<_, _>>()
        };
        let before = listed().await;
        let planned = app.plan_adoption(secrets, bring).await.map(drop);
        let done = app.adopt(secrets, bring).await.map(drop);
        assert_eq!(planned, done);
        assert_eq!(listed().await, before);
        done.unwrap_err()
    };
    let own = &keys[..1];
    let (_, none) = new_app();
    let other = |number| StateKeyError::OtherSecretsKeys {
        number,
        under: vec![keys[0].id().to_owned()],
    };
    assert_eq!(
        refused(&none, &[], own, &[0]).await,
        StateKeyError::NoSecretsKey
    );
    assert_eq!(refused(&none, own, &keys[1..], &[0]).await, other(1));
    // An object under a number that the run does not have.
    let missing = refused(&none, own, own, &[0, 5]).await;
    assert_eq!(missing, StateKeyError::Missing(5));
    // Wrapped under a secrets key more than was given.
    source.wrap_again(own, &third).await.unwrap();
    let uncovered = refused(&source, own, own, &[0]).await;
    assert!(matches!(
        uncovered,
        StateKeyError::Uncovered { number: 1, .. }
    ));
    // A secrets key that was given up there.
    source.retire_other_keys(&third, own).await.unwrap();
    let both = [keys[0].clone(), third];
    let retired = refused(&source, &both, own, &[0]).await;
    assert_eq!(retired, StateKeyError::Retired(keys[0].id().to_owned()));
}

/// The numbers under `state-keys/`.
async fn numbers(app: &StateKeys) -> Vec<u64> {
    app.list().await.unwrap().into_keys().collect()
}

/// An app and its copy that both draw keys: what the copy is given of each run,
/// the number it is left at, and what is sealed again. Its keys stay.
#[tokio::test]
async fn a_copy_takes_what_it_lacks_and_keeps_its_own() {
    let keys = two_keys();
    let live = app_of("east", &keys, 3, Use::Sealed).await;
    let (bucket, copy) = new_app();
    let bring = async |run: &StateKeys, needed: &[u64], copied| {
        let needed = needs(needed);
        let bring = Bring {
            run,
            opens: &keys,
            needed: &needed,
            copy: copied,
        };
        let (adoption, now, key) = copy.adopt(&keys, bring).await.unwrap();
        assert_eq!(copy.current().await.unwrap(), Some(now));
        assert_eq!(adoption.after, now);
        let again: Vec<_> = (0..9).filter(|n| adoption.seals_again(*n)).collect();
        (now, adoption.draws, again, key.id())
    };
    let sealed = |number, oldest| current(number, oldest, Use::Sealed);

    // Into nothing: what is needed, and one that no number of the run is.
    let first = run_of(&live, &keys).await;
    let (now, draws, again, own) = bring(&first, &[0, 1], true).await;
    assert_eq!((now, draws, again), (sealed(3, 0), true, vec![]));
    assert_eq!(numbers(&copy).await, [0, 1, 3]);

    // The live app draws 3 too, and gives up what is below it.
    live.rotate(&keys, 2).await.unwrap();
    live.advance(&keys, sealed(3, 0), sealed(3, 3))
        .await
        .unwrap();
    let second = run_of(&live, &keys).await;
    let (now, draws, again, key) = bring(&second, &[1, 3], true).await;
    assert_eq!((now, draws, again), (sealed(3, 0), false, vec![3]));
    assert!(key == own && live.read(&keys, 3).await.unwrap().id() != own);
    assert_eq!(numbers(&copy).await, [0, 1, 3]);

    // And 4, which the copy has not drawn: it is given, and is not its own.
    live.rotate(&keys, 3).await.unwrap();
    let third = run_of(&live, &keys).await;
    let (now, draws, again, key) = bring(&third, &[3, 4], true).await;
    assert_eq!((now, draws, again), (sealed(5, 0), true, vec![3]));
    assert_eq!(numbers(&copy).await, [0, 1, 3, 4, 5]);
    assert_eq!(copy.read(&keys, 3).await.unwrap().id(), own);
    let given = copy.read(&keys, 4).await.unwrap().id();
    assert_eq!(given, live.read(&keys, 4).await.unwrap().id());

    // A run of the copy itself changes nothing, nor does an older one.
    let undo = run_of(&copy, &keys).await;
    for (run, needed) in [(&undo, &[0, 3, 5][..]), (&first, &[0, 1])] {
        let (now, draws, again, again_key) = bring(run, needed, run.prefix == "east").await;
        assert_eq!((now, draws, again), (sealed(5, 0), false, vec![]));
        assert_eq!(again_key, key);
    }
    check(&bucket, &keys, &[], "a copy").await;

    // A first key that seals nothing yet is the app's own too.
    let (_, copy) = new_app();
    let own = copy.first(&keys).await.unwrap().id();
    for place in [true, false] {
        let needed = needs(&[0]);
        let bring = Bring {
            run: &first,
            opens: &keys,
            needed: &needed,
            copy: place,
        };
        let (adoption, now, key) = copy.adopt(&keys, bring).await.unwrap();
        assert_eq!((now, key.id()), (sealed(0, 0), own));
        assert!(adoption.seals_again(0) && !adoption.draws);
        assert_eq!(numbers(&copy).await, [0]);
    }
}

/// What tells that a target's keys are not the run's, one sign at a time: it
/// then goes on under a number of its own, whatever the run says of the place.
#[tokio::test]
async fn every_sign_of_another_app_is_seen() {
    let keys = two_keys();
    let source = app_of("prod", &keys, 2, Use::Sealed).await;
    let from = current(1, 0, Use::Sealed);
    let raised = current(1, 1, Use::Sealed);
    source.advance(&keys, from, raised).await.unwrap();
    let run = run_of(&source, &keys).await;
    let theirs = [0, 1].map(|number| source.read(&keys, number));
    let theirs = futures_util::future::join_all(theirs).await;
    let bring = async |app: &StateKeys, needed: &[u64], copy| {
        let needed = needs(needed);
        let bring = Bring {
            run: &run,
            opens: &keys,
            needed: &needed,
            copy,
        };
        let (adoption, now, key) = app.adopt(&keys, bring).await.unwrap();
        let own = |key: &DataKey| theirs.iter().flatten().all(|their| their.id() != key.id());
        assert!(own(&key), "{now:?}");
        let again: Vec<_> = (0..2).filter(|n| adoption.seals_again(*n)).collect();
        (now, adoption.draws, again)
    };

    // Another key 0, by its reservation or by the key alone. The run's oldest
    // number is not the target's, nor is the later key that is brought.
    for reserved in [true, false] {
        let (_, app) = new_app();
        app.first(&keys).await.unwrap();
        if !reserved {
            let id = app.path(&copy_name(0, RESERVATION));
            app.store.delete(&id).await.unwrap();
        }
        let done = bring(&app, &[0, 1], false).await;
        assert_eq!(done, (current(2, 0, Use::Sealed), true, vec![0]));
    }
    // A number that a command which died had taken, and never wrapped.
    let (_, app) = new_app();
    put_raw(&app, CURRENT, NONE).await;
    let id = format!("{}\n", DataKeyId::new([7; 16]));
    put_raw(&app, &copy_name(1, RESERVATION), id.as_bytes()).await;
    let done = bring(&app, &[1], false).await;
    assert_eq!(done, (current(2, 1, Use::Sealed), true, vec![0, 1]));

    // The keys of the app and its line, that another tool copied: the copy goes
    // on under the app's key until it is given one of its own.
    let (_, app) = new_app();
    let (_, carried) = source.carry(&keys).await.unwrap();
    for (name, body) in &carried {
        put_raw(&app, name, body.as_bytes()).await;
    }
    let done = bring(&app, &[1], true).await;
    assert_eq!(done, (current(2, 1, Use::Sealed), true, vec![0]));
}

/// A number that the target takes no more does not come back with an old run:
/// its objects are sealed again.
#[tokio::test]
async fn a_retired_number_is_not_brought_back() {
    let keys = two_keys();
    let source = app_of("prod", &keys, 3, Use::Sealed).await;
    let (_, mut carried) = source.carry(&keys).await.unwrap();
    let run = run_of(&source, &keys).await;
    carried.retain(|name, _| name.starts_with("0000000000000002."));
    let (_, app) = new_app();
    for (name, body) in &carried {
        put_raw(&app, name, body.as_bytes()).await;
    }
    let key = app.read(&keys, 2).await.unwrap();
    let line = current(2, 2, Use::Sealed);
    let line = line.sign(&key, &place()).unwrap().encode();
    put_raw(&app, CURRENT, &line).await;
    let needed = needs(&[0, 2]);
    let bring = Bring {
        run: &run,
        opens: &keys,
        needed: &needed,
        copy: false,
    };
    let (adoption, now, _) = app.adopt(&keys, bring).await.unwrap();
    assert_eq!(now, current(2, 2, Use::Sealed));
    assert!(adoption.seals_again(0) && !adoption.seals_again(2));
    assert_eq!(numbers(&app).await, [2]);
}

/// A number whose copies are damaged in the target cannot be told to be the
/// run's: nothing is written over, and what is restored does not need it.
#[tokio::test]
async fn a_damaged_number_is_left_as_it_is() {
    let keys = two_keys();
    let source = app_of("prod", &keys[..1], 1, Use::Sealed).await;
    let run = run_of(&source, &keys[..1]).await;
    for reserved in [true, false] {
        let (_, app) = new_app();
        app.first(&keys[..1]).await.unwrap();
        app.rotate(&keys[..1], 0).await.unwrap();
        let copy = copy_name(0, keys[0].id());
        put_raw(&app, &copy, b"damaged").await;
        if !reserved {
            let id = app.path(&copy_name(0, RESERVATION));
            app.store.delete(&id).await.unwrap();
        }
        let needed = needs(&[0]);
        let bring = Bring {
            run: &run,
            opens: &keys[..1],
            needed: &needed,
            copy: false,
        };
        let (adoption, now, _) = app.adopt(&keys[..1], bring).await.unwrap();
        assert_eq!((now.number, adoption.draws), (1, false));
        assert!(adoption.seals_again(0));
        assert_eq!(body_of(&app, &copy).await.unwrap(), b"damaged");
    }
}

/// A number that opens with one secrets key and whose copy under the other is
/// damaged: a node may hold that one alone, and no copy is written over. The app
/// goes on under a new number, which both open.
#[tokio::test]
async fn a_number_with_one_damaged_copy_is_not_relied_on() {
    let keys = two_keys();
    let source = app_of("prod", &keys, 1, Use::Sealed).await;
    let run = run_of(&source, &keys).await;
    let copy = copy_name(0, keys[1].id());
    put_raw(&source, &copy, b"damaged").await;
    let needed = needs(&[0]);
    let bring = Bring {
        run: &run,
        opens: &keys,
        needed: &needed,
        copy: false,
    };
    let (adoption, now, _) = source.adopt(&keys, bring).await.unwrap();
    assert_eq!((now, adoption.draws), (current(1, 0, Use::Sealed), true));
    assert!(adoption.seals_again(0));
    assert!(source.read_current(&keys[1..]).await.is_ok());
    assert_eq!(body_of(&source, &copy).await.unwrap(), b"damaged");
}

/// A number of the run that cannot be told, not needed by any object, is no
/// reason to refuse: the copy draws one of its own, as if it were the run's.
#[tokio::test]
async fn a_copy_that_cannot_tell_its_number_from_the_runs_draws_one() {
    let keys = two_keys();
    let live = app_of("east", &keys, 3, Use::Sealed).await;
    let (_, mut carried) = live.carry(&keys).await.unwrap();
    // Of number 1, only a copy under a secrets key that is not given.
    let [reservation, first] = [RESERVATION, keys[0].id()].map(|suffix| copy_name(1, suffix));
    carried.retain(|name, _| *name != reservation && *name != first);
    let run = StateKeys::carried("east", "acme", "shop", &carried).await;
    let run = run.unwrap();
    let (_, copy) = new_app();
    let own = &keys[..1];
    copy.first(own).await.unwrap();
    copy.rotate(own, 0).await.unwrap();
    let needed = needs(&[0]);
    let bring = Bring {
        run: &run,
        opens: own,
        needed: &needed,
        copy: true,
    };
    let (adoption, now, _) = copy.adopt(own, bring).await.unwrap();
    assert_eq!((now.number, adoption.draws), (3, true));
}

/// A secrets key given up while its copies are written: `current` does not
/// move, and what was written is removed as the error says.
#[tokio::test]
async fn a_secrets_key_given_up_meanwhile_is_not_relied_on() {
    let keys = two_keys();
    let source = app_of("prod", &keys[..1], 1, Use::Sealed).await;
    let run = run_of(&source, &keys[..1]).await;
    let (bucket, app) = new_app();
    let id = keys[0].id().to_owned();
    let mark = (format!("{FOLDER}-retired/{id}"), b"retired\n".to_vec());
    *bucket.follows.lock().unwrap() = Some((copy_name(0, &id), vec![mark]));
    let needed = needs(&[0]);
    let bring = Bring {
        run: &run,
        opens: &keys[..1],
        needed: &needed,
        copy: false,
    };
    let refused = app.adopt(&keys[..1], bring).await.map(drop);
    assert_eq!(refused, Err(StateKeyError::RetiredMeanwhile(id.clone())));
    assert_eq!(app.current().await, Ok(None));
    // The change of secrets key, its two steps once more.
    app.wrap_again(&keys[..1], &keys[1]).await.unwrap();
    let done = app.retire_other_keys(&keys[1], &keys[..1]).await.unwrap();
    assert!(done.kept.is_whole(), "{done:?}");
    for listed in app.list().await.unwrap().into_values() {
        assert!(!listed.under.contains(&id));
    }
    // And the restore, with the key that is kept.
    let (_, now, _) = app.adopt(&keys[1..], bring).await.unwrap();
    assert_eq!(now, current(0, 0, Use::Sealed));
}

/// A key that no object to restore needs, and that does not open, is left out,
/// and its number stays free of any.
#[tokio::test]
async fn a_key_that_nothing_needs_may_be_lost() {
    let keys = two_keys();
    let source = app_of("prod", &keys, 3, Use::Sealed).await;
    let (_, mut carried) = source.carry(&keys).await.unwrap();
    carried.retain(|name, _| !name.starts_with("0000000000000001.") || name.ends_with(".id"));
    let run = StateKeys::carried("prod", "acme", "shop", &carried).await;
    let run = run.unwrap();
    let (_, app) = new_app();
    // One that an object to restore is sealed under may not.
    let both = needs(&[0, 1]);
    let lost = Bring {
        run: &run,
        opens: &keys,
        needed: &both,
        copy: false,
    };
    let refused = app.adopt(&keys, lost).await.map(drop);
    assert_eq!(refused, Err(StateKeyError::Unwrapped(1)));
    assert!(!app.any().await.unwrap());
    let needed = needs(&[0]);
    let bring = Bring {
        run: &run,
        opens: &keys,
        needed: &needed,
        copy: false,
    };
    let (_, now, _) = app.adopt(&keys, bring).await.unwrap();
    assert_eq!(now, current(2, 0, Use::Sealed));
    assert_eq!(numbers(&app).await, [0, 2]);
}

/// A run from before a secrets key was given up opens with the one that was
/// kept, by the keys that the app still has: only where they are the same.
#[tokio::test]
async fn a_run_opens_by_the_keys_the_app_still_has() {
    let [old, new] = two_keys();
    let (own, kept) = (std::slice::from_ref(&old), std::slice::from_ref(&new));
    let source = app_of("prod", own, 2, Use::Sealed).await;
    let run = run_of(&source, own).await;
    source.wrap_again(own, &new).await.unwrap();
    source.retire_other_keys(&new, own).await.unwrap();
    let before = source.list().await.unwrap();
    assert!(run.read_current(kept).await.is_err());

    // Not from another app, that has the numbers too.
    let another = app_of("prod", kept, 2, Use::Sealed).await;
    run.borrow_from(&another, kept).await.unwrap();
    assert!(run.read_current(kept).await.is_err());

    run.borrow_from(&source, kept).await.unwrap();
    let (stands, key) = run.read_current(kept).await.unwrap().unwrap();
    assert_eq!(stands, current(1, 0, Use::Sealed));
    assert_eq!(key.id(), source.read(kept, 1).await.unwrap().id());
    assert!(run.read(kept, 0).await.is_ok());
    assert_eq!(source.list().await.unwrap(), before);

    // A bucket that does not answer is not one without the keys.
    let bucket = Arc::new(Bucket::default());
    bucket.plan().down = true;
    let silent = run.borrow_from(&app_in(bucket), &[secrets_key("44")]).await;
    assert!(
        matches!(silent, Err(StateKeyError::Bucket(_))),
        "{silent:?}"
    );
}

#[test]
fn a_data_key_id_is_read_as_it_is_written() {
    let id = DataKeyId::new([0xab; 16]);
    let text = id.to_string();
    assert_eq!(DataKeyId::parse(&text), Some(id));
    for not in [
        "",
        "ab",
        &text[1..],
        &text.to_uppercase(),
        &format!("{text}0"),
    ] {
        assert_eq!(DataKeyId::parse(not), None, "{not}");
    }
}
