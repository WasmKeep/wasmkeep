//! Wire limits shared by the guest and ledgerload.
pub(crate) const MAX_IDS: usize = 10;
pub(crate) const MAX_BYTES: usize = 1024;

pub(crate) fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':'))
}

/// Reject the whole list before starting a transaction.
pub(crate) fn parse_ids(list: &str) -> Option<Vec<&str>> {
    if list.len() > MAX_BYTES {
        return None;
    }
    let mut ids = Vec::new();
    for id in list.split(',') {
        if ids.len() == MAX_IDS || !valid_id(id) || ids.contains(&id) {
            return None;
        }
        ids.push(id);
    }
    Some(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_before_applying_anything() {
        assert_eq!(parse_ids("a,B-_.:0"), Some(vec!["a", "B-_.:0"]));
        for bad in [
            "",
            ",a",
            "a,",
            "a,a",
            "a,b c",
            "a,b&ids=c",
            "a,b%20",
            "0,1,2,3,4,5,6,7,8,9,10",
            &"a".repeat(129),
        ] {
            assert_eq!(parse_ids(bad), None);
        }
        let full = (0..8)
            .map(|i| format!("{i:0127}"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(parse_ids(&format!("{full}a")).is_some());
        assert!(parse_ids(&format!("{full}a,b")).is_none());
    }
}
