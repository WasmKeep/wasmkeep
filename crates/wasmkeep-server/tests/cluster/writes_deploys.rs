//! A class's mode of writes and the deploy's import check (ADR 0034,
//! sections 1 and 15). A strict class, said or not, is written exactly as
//! before; a batched class is written in format 5. A component that imports `storage.flush` (or `storage.delete-self-durable`)
//! is refused while a live node of the app lacks it.

use object_store::ObjectStoreExt as _;
use wasmkeep_server::apps::{Changes, DeployError, Writes};

use super::*;

/// The version's manifest as the bucket holds it.
async fn manifest_text(store: &Arc<dyn ObjectStore>, app: &str, version: &str) -> String {
    let key = format!("apps/default/{app}/{version}/manifest");
    let got = store.get(&key.as_str().into()).await.unwrap();
    String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()
}

fn classes(wasm: &[u8]) -> Option<Vec<(String, Vec<u8>)>> {
    Some(vec![("c".to_owned(), wasm.to_vec())])
}

/// C7: `writes = "strict"`, said or not, writes the manifest of 0.4.2:
/// the same format and bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_strict_class_keeps_the_manifest_bytes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rt = deploy_runtime();
    let plain = AppRef::new(Arc::clone(&store), "", "default", "plain");
    let said = AppRef::new(Arc::clone(&store), "", "default", "said");
    let a = plain
        .deploy_changes(
            &rt,
            Changes {
                classes: classes(counter_wasm()),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    let b = said
        .deploy_changes(
            &rt,
            Changes {
                classes: classes(counter_wasm()),
                writes: vec![("c".into(), Writes::Strict)],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    let text = manifest_text(&store, "said", &b.current.version).await;
    assert_eq!(
        text,
        manifest_text(&store, "plain", &a.current.version).await
    );
    let digest = {
        use sha2::{Digest, Sha256};
        Sha256::digest(counter_wasm())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    assert_eq!(text, format!("wasmkeep-manifest 1\nclass c {digest}\n"));
    // Said again on the next deploy: nothing changes.
    let again = said
        .deploy_changes(
            &rt,
            Changes {
                writes: vec![("c".into(), Writes::Strict)],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(again.unchanged);
}

/// A deploy that names a batched class writes the version in format 5 (ADR
/// 0034, section 15); a mode for a class the version does not have is a
/// mistake.
#[tokio::test(flavor = "multi_thread")]
async fn a_batched_class_is_deployed_in_format_5() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rt = deploy_runtime();
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let done = app
        .deploy_changes(
            &rt,
            Changes {
                classes: classes(counter_wasm()),
                writes: vec![("c".into(), Writes::Batched)],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    let text = manifest_text(&store, "shop", &done.current.version).await;
    assert!(text.starts_with("wasmkeep-manifest 5\n"), "{text}");
    assert!(text.contains("writes c batched\n"), "{text}");
    // A mode for a class the version does not have is a mistake.
    let e = app
        .deploy_changes(
            &rt,
            Changes {
                classes: classes(counter_wasm()),
                writes: vec![("other".into(), Writes::Strict)],
                ..Changes::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(e, DeployError::Invalid(..)), "{e}");
}

/// The plan's diff line for a class's mode of writes (ADR 0034, section
/// 15): a kept class switched either way says so; an added batched class
/// says its mode.
#[tokio::test(flavor = "multi_thread")]
async fn a_mode_change_is_a_line_of_the_plan() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rt = deploy_runtime();
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let deploy = async |writes: Vec<(String, Writes)>, wasm: Option<&[u8]>| {
        app.deploy_changes(
            &rt,
            Changes {
                classes: wasm.and_then(classes),
                writes,
                ..Changes::default()
            },
        )
        .await
    };
    let first = deploy(vec![], Some(counter_wasm())).await.unwrap();
    assert!(first.diff.writes.is_empty(), "{:?}", first.diff.writes);
    let batched = deploy(vec![("c".into(), Writes::Batched)], None)
        .await
        .unwrap();
    assert_eq!(batched.diff.writes, vec!["c: strict -> batched".to_owned()]);
    assert!(
        batched
            .diff
            .lines()
            .contains(&"writes c: strict -> batched".to_owned()),
        "{:?}",
        batched.diff.lines()
    );
    let strict = deploy(vec![("c".into(), Writes::Strict)], None)
        .await
        .unwrap();
    assert_eq!(strict.diff.writes, vec!["c: batched -> strict".to_owned()]);
}
