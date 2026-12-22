#![allow(clippy::unwrap_used, clippy::panic)] // test code

use super::*;

/// An attempt's entry in the moves under way goes with its task, a
/// panic included (issue #848): before, the key stayed listed, and no
/// later pass started that move again.
#[tokio::test]
async fn an_attempt_whose_task_panics_leaves_no_entry() {
    let active: Active = Arc::default();
    let entry = ActiveEntry::insert(&active, "k".into(), 1);
    let task = tokio::spawn(async move {
        let _entry = entry;
        panic!("a move task panics");
    });
    assert!(task.await.unwrap_err().is_panic());
    assert!(active.lock().unwrap().is_empty());
}

/// An entry a later attempt replaced is that attempt's: the earlier
/// one leaves it.
#[test]
fn an_entry_replaced_by_a_later_attempt_stays() {
    let active: Active = Arc::default();
    let first = ActiveEntry::insert(&active, "k".into(), 1);
    let second = ActiveEntry::insert(&active, "k".into(), 2);
    drop(first);
    assert_eq!(active.lock().unwrap().get("k"), Some(&2));
    drop(second);
    assert!(active.lock().unwrap().is_empty());
}
