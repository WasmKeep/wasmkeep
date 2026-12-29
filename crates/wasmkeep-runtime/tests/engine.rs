//! Engine and component cache, exercised with a real (tiny) component.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use wasmkeep_runtime::{ComponentCache, Runtime, RuntimeConfig};
use wasmtime::component::{Component, Linker};

const ANSWER_WAT: &str = include_str!("fixtures/answer.wat");

fn answer_wasm() -> Vec<u8> {
    wat::parse_str(ANSWER_WAT).unwrap()
}

fn small_runtime() -> Runtime {
    Runtime::new(&RuntimeConfig {
        max_instances: 8,
        ..RuntimeConfig::default()
    })
    .unwrap()
}

fn call_run(runtime: &Runtime, component: &Component) -> i32 {
    let linker = Linker::<()>::new(runtime.engine());
    let pre = runtime.instantiate_pre(&linker, component).unwrap();
    let mut store = runtime.new_store(());
    let instance = pre.instantiate(&mut store).unwrap();
    let run = instance
        .get_typed_func::<(), (i32,)>(&mut store, "run")
        .unwrap();
    run.call(&mut store, ()).unwrap().0
}

#[test]
fn compiles_and_runs_a_component() {
    let runtime = small_runtime();
    let component = runtime.compile(&answer_wasm()).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
}

#[test]
fn rejects_bytes_that_are_not_a_component() {
    let runtime = small_runtime();
    let err = runtime.compile(b"not wasm").unwrap_err();
    assert!(
        matches!(err, wasmkeep_runtime::Error::Compile(_)),
        "{err:?}"
    );
}

#[test]
fn cache_miss_writes_artifact_and_hit_loads_it() {
    use std::time::{Duration, SystemTime};
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let wasm = answer_wasm();

    let path = cache.path_for(&wasm);
    assert!(!path.exists());

    let first = cache.get_or_compile(&wasm).unwrap();
    assert!(path.exists());
    let artifact = std::fs::read(&path).unwrap();
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(old)
        .unwrap();
    assert_eq!(call_run(&runtime, &first), 42);

    let second = cache.get_or_compile(&wasm).unwrap();
    assert!(std::fs::metadata(&path).unwrap().modified().unwrap() > old);
    assert_eq!(std::fs::read(&path).unwrap(), artifact);
    assert_eq!(call_run(&runtime, &second), 42);

    // Exactly one artifact, no leftover temp files.
    let entries: Vec<_> = std::fs::read_dir(cache.dir()).unwrap().collect();
    assert_eq!(entries.len(), 1);
}

#[test]
fn cache_survives_a_new_runtime_with_the_same_config() {
    let dir = tempfile::tempdir().unwrap();
    let wasm = answer_wasm();

    let path = {
        let cache = ComponentCache::new(small_runtime(), dir.path()).unwrap();
        cache.get_or_compile(&wasm).unwrap();
        cache.path_for(&wasm)
    };

    // A restarted node computes the same key and loads the existing file.
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
    assert_eq!(cache.path_for(&wasm), path);
    let component = cache.get_or_compile(&wasm).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
}

#[test]
fn corrupt_cache_entry_is_recompiled() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
    let wasm = answer_wasm();

    std::fs::write(cache.path_for(&wasm), b"garbage").unwrap();
    let component = cache.get_or_compile(&wasm).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
}

#[test]
fn a_cache_write_failure_does_not_fail_the_compile() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
    let wasm = answer_wasm();

    // A non-empty directory where the artifact goes: storing it fails.
    let path = cache.path_for(&wasm);
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("in-the-way"), b"x").unwrap();
    let component = cache.get_or_compile(&wasm).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
    assert!(path.is_dir());
}

#[test]
fn different_components_get_different_keys() {
    let dir = tempfile::tempdir().unwrap();
    let cache = ComponentCache::new(small_runtime(), dir.path()).unwrap();
    let a = answer_wasm();
    let b = wat::parse_str(ANSWER_WAT.replace("i32.const 42", "i32.const 7")).unwrap();
    assert_ne!(cache.key(&a), cache.key(&b));
}

#[test]
fn pool_limit_caps_live_instances() {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = runtime.compile(&answer_wasm()).unwrap();
    let linker = Linker::<()>::new(runtime.engine());
    let pre = runtime.instantiate_pre(&linker, &component).unwrap();

    let mut stores: Vec<_> = (0..2).map(|_| runtime.new_store(())).collect();
    for store in &mut stores {
        pre.instantiate(&mut *store).unwrap();
    }
    let mut third = runtime.new_store(());
    assert!(pre.instantiate(&mut third).is_err());

    // Dropping a store frees its slot.
    stores.pop();
    pre.instantiate(&mut third).unwrap();
}

#[test]
fn fuel_instrumentation_has_a_distinct_component_cache_key() {
    let dir = tempfile::tempdir().unwrap();
    let wasm = answer_wasm();
    let mut keys = Vec::new();
    for measure_fuel in [false, true] {
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 2,
            measure_fuel,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
        keys.push(cache.key(&wasm));
        let component = cache.get_or_compile(&wasm).unwrap();
        assert_eq!(call_run(&runtime, &component), 42);
    }
    assert_ne!(keys[0], keys[1]);
}

/// A cached artefact is native code: one that others could have written
/// (group- or world-writable) is not loaded; the component is compiled
/// again and the entry replaced.
#[cfg(unix)]
#[test]
fn a_group_writable_cache_file_is_not_loaded() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let answer = answer_wasm();
    let other = wat::parse_str(ANSWER_WAT.replace("i32.const 42", "i32.const 7")).unwrap();
    // A valid artefact, of another component, where `answer`'s would be.
    let planted = cache.get_or_compile(&other).unwrap();
    assert_eq!(call_run(&runtime, &planted), 7);
    let path = cache.path_for(&answer);
    std::fs::rename(cache.path_for(&other), &path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o664)).unwrap();

    let component = cache.get_or_compile(&answer).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "replaced, the owner's alone: {mode:o}");
    let again = cache.get_or_compile(&answer).unwrap();
    assert_eq!(call_run(&runtime, &again), 42);
}

/// In a directory others can write to, nothing is loaded from the cache
/// or written to it.
#[cfg(unix)]
#[test]
fn a_group_writable_cache_directory_is_not_used() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let answer = answer_wasm();
    let other = wat::parse_str(ANSWER_WAT.replace("i32.const 42", "i32.const 7")).unwrap();
    cache.get_or_compile(&other).unwrap();
    let path = cache.path_for(&answer);
    std::fs::rename(cache.path_for(&other), &path).unwrap();
    std::fs::set_permissions(cache.dir(), std::fs::Permissions::from_mode(0o770)).unwrap();

    let component = cache.get_or_compile(&answer).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
    let fresh = wat::parse_str(ANSWER_WAT.replace("i32.const 42", "i32.const 9")).unwrap();
    let compiled = cache.get_or_compile(&fresh).unwrap();
    assert_eq!(call_run(&runtime, &compiled), 9);
    assert!(!cache.path_for(&fresh).exists(), "nothing written there");
}

/// The directory is made the owner's alone, at an absolute path.
#[cfg(unix)]
#[test]
fn the_cache_directory_is_created_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let cache = ComponentCache::new(small_runtime(), dir.path().join("a/cache")).unwrap();
    assert!(cache.dir().is_absolute());
    let mode = std::fs::metadata(cache.dir()).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700, "{mode:o}");
    // Opened through a symlink, the cache names the real directory.
    std::os::unix::fs::symlink(dir.path().join("a/cache"), dir.path().join("link")).unwrap();
    let linked = ComponentCache::new(small_runtime(), dir.path().join("link")).unwrap();
    assert_eq!(linked.dir(), cache.dir().canonicalize().unwrap());
}

/// An entry that is a symlink is not followed, even to a private file:
/// the component is compiled again and the link replaced by a file.
#[cfg(unix)]
#[test]
fn a_symlinked_cache_entry_is_not_followed() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let answer = answer_wasm();
    let other = wat::parse_str(ANSWER_WAT.replace("i32.const 42", "i32.const 7")).unwrap();
    cache.get_or_compile(&other).unwrap();
    let elsewhere = dir.path().join("elsewhere.cwasm");
    std::fs::rename(cache.path_for(&other), &elsewhere).unwrap();
    let path = cache.path_for(&answer);
    std::os::unix::fs::symlink(&elsewhere, &path).unwrap();

    let component = cache.get_or_compile(&answer).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
    assert!(std::fs::symlink_metadata(&path).unwrap().is_file());
}

/// An artefact an older version wrote readable by others (0644) is still
/// this user's: it is loaded, and made the owner's alone.
#[cfg(unix)]
#[test]
fn an_older_readable_artefact_is_loaded_and_made_private() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let answer = answer_wasm();
    cache.get_or_compile(&answer).unwrap();
    let path = cache.path_for(&answer);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let inode = std::fs::metadata(&path).unwrap().ino();
    let artifact = std::fs::read(&path).unwrap();

    let component = cache.get_or_compile(&answer).unwrap();
    assert_eq!(call_run(&runtime, &component), 42);
    let meta = std::fs::metadata(&path).unwrap();
    assert_eq!(meta.ino(), inode, "loaded, not replaced by a new compile");
    assert_eq!(std::fs::read(&path).unwrap(), artifact);
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
}

#[test]
fn invalid_runtime_settings_fail_before_building_a_pool() {
    use std::time::Duration;
    use wasmkeep_runtime::Error;
    let cases = [
        (
            RuntimeConfig {
                epoch_tick: Duration::ZERO,
                ..RuntimeConfig::default()
            },
            "epoch_tick must be non-zero",
        ),
        (
            RuntimeConfig {
                epoch_tick: Duration::MAX,
                ..RuntimeConfig::default()
            },
            "epoch_tick is too large",
        ),
        (
            RuntimeConfig {
                max_instances: 0,
                ..RuntimeConfig::default()
            },
            "max_instances must be non-zero",
        ),
        (
            RuntimeConfig {
                core_instances_per_instance: 0,
                ..RuntimeConfig::default()
            },
            "core_instances_per_instance must be non-zero",
        ),
        (
            RuntimeConfig {
                max_memory_bytes: 0,
                ..RuntimeConfig::default()
            },
            "max_memory_bytes must be non-zero",
        ),
        (
            RuntimeConfig {
                max_hostcall_bytes: 0,
                ..RuntimeConfig::default()
            },
            "max_hostcall_bytes must be non-zero",
        ),
        (
            RuntimeConfig {
                max_instances: u32::MAX,
                core_instances_per_instance: 2,
                ..RuntimeConfig::default()
            },
            "total core instances exceeds u32::MAX",
        ),
    ];
    for (config, expected) in cases {
        assert!(
            matches!(Runtime::new(&config), Err(Error::InvalidConfig(message)) if message == expected)
        );
    }
}

#[test]
fn opening_the_cache_prunes_oversized_artifacts_and_stale_temps() {
    use std::time::{Duration, SystemTime};
    let dir = tempfile::tempdir().unwrap();
    let huge = dir.path().join(format!("{:064x}.cwasm", 1));
    std::fs::File::create(&huge)
        .unwrap()
        .set_len(1024 * 1024 * 1024 + 1)
        .unwrap();
    let stale = dir.path().join(".tmp-0000000000000001");
    std::fs::File::create(&stale)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60))
        .unwrap();
    let cache = ComponentCache::new(small_runtime(), dir.path()).unwrap();
    assert!(!huge.exists());
    assert!(!stale.exists());
    assert!(cache.get_or_compile(&answer_wasm()).is_ok());
}

#[test]
fn cache_misses_prune_without_invalidating_loaded_components() {
    use std::time::{Duration, SystemTime};
    let dir = tempfile::tempdir().unwrap();
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
    let wasm = answer_wasm();
    // A hit in the current version must outlive the one that wrote it.
    cache.for_version().get_or_compile(&wasm).unwrap();
    let loaded = cache.get_or_compile(&wasm).unwrap();
    let path = cache.path_for(&wasm);
    // The loaded component alone fills the cache. Serve the second
    // component without storing it, even though it is newer.
    let file = std::fs::File::options().write(true).open(&path).unwrap();
    file.set_len(1024 * 1024 * 1024).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(10))
        .unwrap();
    drop(file);
    let other = wat::parse_str(ANSWER_WAT.replace("i32.const 42", "i32.const 7")).unwrap();
    let second = cache.clone().get_or_compile(&other).unwrap();
    assert!(path.exists());
    assert!(!cache.path_for(&other).exists());
    assert_eq!(call_run(&runtime, &second), 7);
    assert_eq!(call_run(&runtime, &loaded), 42);
    // Once this version retires, pruning may evict its file. Even a
    // component still held by a finishing request remains executable.
    drop(cache);
    let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
    cache.get_or_compile(&other).unwrap();
    assert!(!path.exists());
    assert_eq!(call_run(&runtime, &loaded), 42);
    assert_eq!(
        call_run(&runtime, &cache.get_or_compile(&wasm).unwrap()),
        42
    );
}

/// A compile takes many times the memory of the component, in pieces that glibc keeps
/// for itself: 559 MB for one of 19 MB, for as long as the node ran.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn a_compile_gives_its_memory_back(deploy: bool) {
    let resident = || -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|l| l.starts_with("RssAnon:")).unwrap();
        line.split_whitespace().nth(1).unwrap().parse().unwrap()
    };
    // Thousands of functions of some size, so that the compiler works on many at once.
    let body = "local.get 0 i32.const 7 i32.mul i32.const 3 i32.add local.set 0 ".repeat(60);
    let functions = format!("(func (param i32) (result i32) {body} local.get 0)").repeat(6000);
    let wasm = wat::parse_str(format!("(component (core module {functions}))")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    // One process for each way: what one leaves would be there for the other. A start
    // goes by the cache, a deploy without it.
    let runtime = small_runtime();
    let cache = ComponentCache::new(runtime.clone(), dir.path()).unwrap();
    let before = resident();
    let component = if deploy {
        runtime.compile(&wasm).unwrap()
    } else {
        cache.get_or_compile(&wasm).unwrap()
    };
    let kept = resident().saturating_sub(before);
    drop(component);
    let artifact = runtime.precompile(&wasm).unwrap().len() as u64 / 1024;
    assert!(
        kept < 2 * artifact + 20 * 1024,
        "{kept} KB kept after a compile whose result has {artifact} KB"
    );
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[test]
fn a_start_gives_the_memory_of_its_compile_back() {
    a_compile_gives_its_memory_back(false);
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[test]
fn a_deploy_gives_the_memory_of_its_compile_back() {
    a_compile_gives_its_memory_back(true);
}
