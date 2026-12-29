use super::*;

fn ms(text: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .timestamp_millis()
}

#[test]
fn five_fields_and_real_dates() {
    for bad in [
        "",
        "0 0 * *",
        "0 0 0 * * *",
        "60 * * * *",
        "0 24 * * *",
        "0 0 0 * *",
        "0 0 31 FEB *",
        "0 0 31 APR,JUN *",
        "0 0 30-31 2 *",
        "0 0 29 JAX *",
        "0 0 * JAN SOM",
        "0 0 * * 8",
        "0 0 * 13 *",
        "*/0 * * * *",
        "1-0 * * * *",
        "0, * * * *",
        "-1 * * * *",
        "0 0 * * FRI-MON",
        "0 0 * * MON/abc",
    ] {
        assert!(Cron::parse(bad).is_err(), "{bad}");
    }
    let leap = Cron::parse("0 0 29 FEB *").unwrap();
    let zone = Zone::utc();
    let a = ms("2096-02-29T00:00:00Z");
    let b = ms("2104-02-29T00:00:00Z");
    assert_eq!(leap.next(&zone, a), Some(b));
    assert_eq!(leap.next(&zone, a - 1), Some(a));
    assert_eq!(leap.latest(&zone, a, b - 1), None);
    assert_eq!(leap.latest(&zone, a, b), Some(b));
    assert_eq!(leap.latest(&zone, b, b), None);
    assert_eq!(
        leap.latest(&zone, a, ms("8000-03-01T00:00:00Z")),
        Some(ms("8000-02-29T00:00:00Z"))
    );
    assert_eq!(leap.next(&zone, i64::MAX), None);
}

#[test]
fn day_fields_use_either_and_sunday_has_two_numbers() {
    let utc = Zone::utc();
    for (cron, expected) in [
        ("0 0 1 * MON", "2024-02-01T00:00:00Z"),
        ("0 0 31 FEB mon", "2024-02-05T00:00:00Z"),
        ("0 0 * * FRI-SUN", "2024-02-02T00:00:00Z"),
        ("0 0 * * 7", "2024-02-04T00:00:00Z"),
        ("0 0 * * 0", "2024-02-04T00:00:00Z"),
        ("5,10-40/10 1-4 * fEb-Mar Mon-Fri/2", "2024-02-02T01:05:00Z"),
        ("*/15 3/2 * * *", "2024-01-31T03:00:00Z"),
    ] {
        let first = Cron::parse(cron)
            .unwrap()
            .next(&utc, ms("2024-01-31T00:00:00Z"));
        assert_eq!(first, Some(ms(expected)), "{cron}");
    }
}

// A minimal v2+ file. Only the second table has transitions.
pub(super) fn tzif(version: u8, changes: &[(i64, u8)], rule: &str) -> Vec<u8> {
    let mut file = Vec::new();
    for entries in [&[][..], changes] {
        file.extend_from_slice(b"TZif");
        file.push(version);
        file.extend_from_slice(&[0; 15]);
        for n in [0, 0, 0, entries.len() as u32, 2, 8] {
            file.extend(n.to_be_bytes());
        }
        for (at, _) in entries {
            file.extend(at.to_be_bytes());
        }
        file.extend(entries.iter().map(|&(_, index)| index));
        file.extend(0i32.to_be_bytes());
        file.extend([0, 0]);
        file.extend(3600i32.to_be_bytes());
        file.extend([1, 4]);
        file.extend(b"STD\0DST\0");
    }
    file.extend(format!("\n{rule}\n").bytes());
    file
}

#[test]
fn rejects_truncation_bad_counts_indices_dates_and_tails() {
    let valid = tzif(b'4', &[(100, 1), (5000, 0)], "STD0");
    assert!(Zone::from_tzif(&valid).is_ok());
    for end in 0..valid.len() {
        assert!(Zone::from_tzif(&valid[..end]).is_err(), "{end}");
    }
    for i in [20, 24, 28, 32, 36, 40, 84, 88, 92, 96, 100, 104] {
        let mut bad = valid.clone();
        bad[i..i + 4].fill(255);
        assert!(Zone::from_tzif(&bad).is_err(), "{i}");
    }
    for file in [
        tzif(0, &[], "STD0"),
        tzif(b'5', &[], "STD0"),
        tzif(b'2', &[(0, 2)], "STD0"),
        tzif(b'3', &[(2, 1), (2, 0)], "STD0"),
        tzif(b'2', &[(0, 1)], "STD0"),
        tzif(b'2', &[], ""),
        tzif(b'2', &[], "STD0DST,M3.2.0/-1,M11.1.0"),
        tzif(b'4', &[], "STD0DST,M3.2.0/168,M11.1.0"),
        tzif(b'3', &[], "STD0DST,M13.5.0,M11.1.0"),
        tzif(b'3', &[], "STD0DST,J0,J300"),
        tzif(b'3', &[], "STD0bad"),
        vec![0; Zone::MAX_BYTES + 1],
    ] {
        assert!(Zone::from_tzif(&file).is_err());
    }
}

#[test]
fn table_gap_and_repeat_in_both_directions() {
    let spring = ms("2040-03-25T02:00:00Z");
    let fall = ms("2040-10-28T02:00:00Z");
    let zone =
        Zone::from_tzif(&tzif(b'2', &[(spring / 1000, 1), (fall / 1000, 0)], "STD0")).unwrap();
    let cron = Cron::parse("30 2 * * *").unwrap();
    assert_eq!(
        cron.next(&zone, spring - 1),
        Some(ms("2040-03-26T01:30:00Z"))
    );
    assert_eq!(cron.next(&zone, fall - 3600000), Some(fall - 1800000));
    assert_eq!(
        cron.next(&zone, fall - 1800000),
        Some(ms("2040-10-29T02:30:00Z"))
    );
    assert_eq!(
        cron.latest(&zone, spring, fall + 1800000),
        Some(fall - 1800000)
    );
    let all = Cron::parse("* * * * *").unwrap();
    assert_eq!(all.latest(&zone, spring, fall + 1000), Some(fall));
    assert_eq!(all.next(&zone, fall + 1000), Some(fall + 60_000));
}

#[test]
fn only_a_bare_hour_counts_both_occurrences() {
    let spring = ms("2040-03-25T02:00:00Z");
    let fall = ms("2040-10-28T02:00:00Z");
    let zone =
        Zone::from_tzif(&tzif(b'2', &[(spring / 1000, 1), (fall / 1000, 0)], "STD0")).unwrap();
    let hour = 3_600_000;
    let hourly = Cron::parse("0 * * * *").unwrap();
    for change in [spring, fall] {
        assert_eq!(hourly.next(&zone, change - hour), Some(change));
        assert_eq!(hourly.latest(&zone, change - hour, change), Some(change));
        assert_eq!(hourly.latest(&zone, change, change + hour - 1), None);
        assert_eq!(hourly.next(&zone, change), Some(change + hour));
    }
    let sunday = Cron::parse("*/5 * * * SUN").unwrap();
    assert_eq!(sunday.count(&zone, fall - hour, fall + hour), 24);
    assert_eq!(
        Cron::parse("0 2 * * *")
            .unwrap()
            .count(&zone, spring - hour, spring + hour),
        0
    );
    for t in (fall - hour..=fall + hour).step_by(300_000) {
        assert_eq!(sunday.next(&zone, t - 300_000), Some(t));
        assert_eq!(sunday.latest(&zone, t - 300_000, t), Some(t));
    }
    let monday = Cron::parse("0 * * * MON").unwrap();
    assert_eq!(monday.latest(&zone, fall - hour, fall), None);
    assert_eq!(monday.next(&zone, fall), Some(ms("2040-10-29T00:00:00Z")));

    for h in ["2", "1,2,3", "0-23", "*/1"] {
        let cron = Cron::parse(&format!("0 {h} * * *")).unwrap();
        assert_eq!(
            cron.latest(&zone, fall - hour - 1, fall),
            Some(fall - hour),
            "{h}"
        );
        assert_eq!(cron.count(&zone, fall - hour, fall + hour), 1, "{h}");
        assert!(cron.next(&zone, fall - hour).unwrap() > fall, "{h}");
    }
}

#[test]
fn footer_dates_signs_and_short_folds() {
    for (rule, at, offset) in [
        ("STD0DST,J60,J300", "2400-02-29T12:00:00Z", 0),
        ("STD0DST,59,300", "2400-02-29T12:00:00Z", 3600),
        ("STD0DST,J1/-1,J300/26", "2399-12-31T23:00:00Z", 3600),
        ("STD0DST,J1/-1,J300/26", "2400-10-28T00:59:59Z", 3600),
        ("XXX3EDT4,0/0,J365/23", "2400-01-01T03:00:00Z", -14400),
        ("<+0545>-5:45", "2400-01-01T00:00:00Z", 20700),
        ("STD-1DST0,M10.5.0,M3.5.0", "2400-01-01T00:00:00Z", 0),
    ] {
        let zone = Zone::from_tzif(&tzif(b'3', &[], rule)).unwrap();
        assert_eq!(zone.offset_seconds(ms(at)), Some(offset), "{rule} {at}");
    }
    let zone = Zone::from_tzif(&tzif(b'3', &[], "<+1030>-10:30<+11>-11,M10.1.0,M4.1.0")).unwrap();
    let cron = Cron::parse("45 1 * * *").unwrap();
    assert_eq!(
        cron.next(&zone, ms("2024-04-06T12:00:00Z")),
        Some(ms("2024-04-06T14:45:00Z"))
    );
    assert_eq!(
        cron.next(&zone, ms("2024-04-06T14:45:00Z")),
        Some(ms("2024-04-07T15:15:00Z"))
    );
    let first = ms("2024-04-06T14:45:00Z");
    let second = ms("2024-04-06T15:15:00Z");
    let both = Cron::parse("45 * 7 * *").unwrap();
    assert_eq!(both.next(&zone, first), Some(second));
    assert_eq!(both.latest(&zone, first, second), Some(second));
    assert_eq!(cron.latest(&zone, first, second), None);
}
