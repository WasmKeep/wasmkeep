//! `wasmkeep build`, part (a): wrap and check.
//!
//! Turns a WASI 0.1 **reactor** core module that already implements the
//! actor bindings (C, Zig, D, ... with wasi-libc) into a WASI 0.2
//! component, with the preview1 adapter this binary embeds, then runs the
//! checks a deploy runs on a class before it writes anything. Nothing is
//! fetched and no adapter can be named: the adapter is the one the binary
//! carries, and its bytes are compared with the pinned SHA-256 before every
//! use. The output is deterministic (the same module and the same
//! `wasmkeep` give the same bytes) and carries a `wasmkeep-build` custom
//! section naming the versions that made it.
//!
//! Every refusal has a name (see [`BuildError::name`]), so a script can
//! match it. Per-language drivers are part (b), not here.

use std::path::{Path, PathBuf};

use clap::Args;
use sha2::{Digest as _, Sha256};
use wasmkeep_runtime::{Runtime, RuntimeConfig};

/// The guest-side adapter this release embeds: the Wasmtime version it was
/// built with. It is never newer than the WASI 0.2.x the node provides, so
/// a component built here runs on this release and on later ones.
const ADAPTER_VERSION: &str = "50.0.1";
/// SHA-256 of the embedded reactor adapter's bytes. Moving the adapter
/// moves this, `ADAPTER_VERSION`, the crate pin in Cargo.toml and the
/// pins of `scripts/componentize-core.sh` together (a test holds them to
/// each other).
const ADAPTER_SHA256: &str = "6d52112df28f0caee9018f911f279f94f848230b2f0ed02138290363e925671f";
/// The `wit-component` version that encodes the component (pinned in
/// Cargo.toml; a test holds the two together).
const WIT_COMPONENT_VERSION: &str = "0.261.0";
/// The custom section the output carries.
pub(crate) const STAMP_SECTION: &str = "wasmkeep-build";

#[derive(Debug, Args)]
pub(crate) struct BuildArgs {
    /// The core module: WASI 0.1, a reactor (no `_start`), built with the
    /// actor bindings.
    module: PathBuf,
    /// Where to write the component. Written only if every check passes.
    #[arg(short, long, value_name = "PATH")]
    out: PathBuf,
}

/// Why a build refused. [`name`](Self::name) is stable.
#[derive(Debug)]
pub(crate) enum BuildError {
    /// The input could not be read.
    Unreadable(String),
    /// The output could not be written.
    Unwritable(String),
    /// The input is not a WebAssembly binary.
    NotWasm(String),
    /// The input is already a component.
    AlreadyComponent,
    /// The input exports `_start`: a command module, not a reactor.
    CommandModule,
    /// The input carries no `component-type` section: it was not built
    /// with the actor bindings.
    MissingBindings,
    /// The adapter's bytes are not the pinned ones.
    AdapterDigest { expected: String, found: String },
    /// The module imports from a module the adapter does not provide.
    UnresolvedImports(Vec<String>),
    /// The encoder refused the module.
    Wrap(String),
    /// The component fails the check a deploy runs.
    DeployCheck(String),
}

impl BuildError {
    /// The refusal's name, stable across releases.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Unreadable(_) => "unreadable-input",
            Self::Unwritable(_) => "unwritable-output",
            Self::NotWasm(_) => "not-wasm",
            Self::AlreadyComponent => "already-a-component",
            Self::CommandModule => "command-module",
            Self::MissingBindings => "missing-bindings",
            Self::AdapterDigest { .. } => "adapter-digest-mismatch",
            Self::UnresolvedImports(_) => "unresolved-imports",
            Self::Wrap(_) => "wrap-failed",
            Self::DeployCheck(_) => "deploy-check-failed",
        }
    }
}

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "wasmkeep build: {}: ", self.name())?;
        match self {
            Self::Unreadable(m) | Self::Unwritable(m) | Self::Wrap(m) | Self::DeployCheck(m) => {
                f.write_str(m)
            }
            Self::NotWasm(m) => write!(f, "not a WebAssembly binary ({m})"),
            Self::AlreadyComponent => f.write_str(
                "the input is already a component; give the core module the toolchain built",
            ),
            Self::CommandModule => f.write_str(
                "the module exports `_start`, so it is a command, not a reactor; \
                 build it as a reactor (clang: -mexec-model=reactor). No other adapter \
                 flavour is used",
            ),
            Self::MissingBindings => f.write_str(
                "the module has no `component-type` section: it was not built with the \
                 actor bindings (generate them from the WasmKeep WIT with a bindings \
                 generator and link them in). A build never creates behaviour",
            ),
            Self::AdapterDigest { expected, found } => write!(
                f,
                "the embedded adapter's SHA-256 is {found}, not the pinned {expected}"
            ),
            Self::UnresolvedImports(imports) => write!(
                f,
                "the module imports what the adapter does not provide: {}. Only \
                 `wasi_snapshot_preview1` is adapted; the rest must be the bindings' own",
                imports.join(", ")
            ),
        }
    }
}

impl std::error::Error for BuildError {}

pub(crate) fn run(args: &BuildArgs) -> anyhow::Result<()> {
    let module = std::fs::read(&args.module)
        .map_err(|e| BuildError::Unreadable(format!("{}: {e}", args.module.display())))?;
    let component = build(&module)?;
    write_output(&args.out, &args.module, &component)?;
    println!(
        "wrote {} ({} bytes); adapter wasi_snapshot_preview1.reactor {ADAPTER_VERSION}, \
         sha256 {ADAPTER_SHA256}",
        args.out.display(),
        component.len()
    );
    Ok(())
}

fn write_output(out: &Path, module: &Path, component: &[u8]) -> Result<(), BuildError> {
    let same = std::fs::canonicalize(out)
        .ok()
        .zip(std::fs::canonicalize(module).ok())
        .is_some_and(|(a, b)| a == b);
    if same {
        return Err(BuildError::Unwritable(
            "the output is the input: it would be overwritten".into(),
        ));
    }
    // Written beside the output and renamed over it: the input is never
    // truncated through a link, and a failed write leaves no partial file.
    let unwritable =
        |e: &dyn std::fmt::Display| BuildError::Unwritable(format!("{}: {e}", out.display()));
    let dir = out
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut file = tempfile::NamedTempFile::new_in(dir).map_err(|e| unwritable(&e))?;
    std::io::Write::write_all(&mut file, component).map_err(|e| unwritable(&e))?;
    file.persist(out).map_err(|e| unwritable(&e.error))?;
    Ok(())
}

/// The whole build: inspect, wrap with the pinned adapter, stamp, check.
pub(crate) fn build(module: &[u8]) -> Result<Vec<u8>, BuildError> {
    let adapter = pinned_adapter()?;
    build_with(module, adapter)
}

/// The adapter this binary embeds, after its digest is checked. The only
/// source of adapter bytes in a build.
fn pinned_adapter() -> Result<&'static [u8], BuildError> {
    verified(
        wasi_preview1_component_adapter_provider::WASI_SNAPSHOT_PREVIEW1_REACTOR_ADAPTER,
        ADAPTER_SHA256,
    )
}

/// `bytes`, if their SHA-256 is `pinned`.
fn verified<'a>(bytes: &'a [u8], pinned: &str) -> Result<&'a [u8], BuildError> {
    let found = hex(&Sha256::digest(bytes));
    if found == pinned {
        Ok(bytes)
    } else {
        Err(BuildError::AdapterDigest {
            expected: pinned.to_owned(),
            found,
        })
    }
}

/// Private to the module: `adapter` is always a [`verified`] one.
fn build_with(module: &[u8], adapter: &[u8]) -> Result<Vec<u8>, BuildError> {
    inspect(module)?;
    let encoded = wrap(module, adapter)?;
    let component = stamp(encoded);
    deploy_check(&component)?;
    Ok(component)
}

/// What a reactor module must be, read before anything is encoded.
fn inspect(module: &[u8]) -> Result<(), BuildError> {
    use wasmparser::{Encoding, Parser, Payload};
    let mut bindings = false;
    let mut foreign = std::collections::BTreeSet::new();
    for payload in Parser::new(0).parse_all(module) {
        match payload.map_err(|e| BuildError::NotWasm(e.to_string()))? {
            Payload::Version {
                encoding: Encoding::Component,
                ..
            } => {
                return Err(BuildError::AlreadyComponent);
            }
            Payload::StartSection { .. } => return Err(BuildError::CommandModule),
            Payload::ExportSection(reader) => {
                for export in reader {
                    let export = export.map_err(|e| BuildError::NotWasm(e.to_string()))?;
                    if export.name == "_start" {
                        return Err(BuildError::CommandModule);
                    }
                }
            }
            Payload::ImportSection(reader) => {
                for import in reader.into_imports() {
                    let import = import.map_err(|e| BuildError::NotWasm(e.to_string()))?;
                    // The bindings' own imports are `cm32p2|...` or the
                    // interface names a `wit-bindgen` module uses; the
                    // metadata decides them. Only `env` and other
                    // toolchain leftovers are named here.
                    if import.module == "env" {
                        foreign.insert(format!("{}::{}", import.module, import.name));
                    }
                }
            }
            Payload::CustomSection(section) if section.name().starts_with("component-type") => {
                bindings = true;
            }
            _ => {}
        }
    }
    if !foreign.is_empty() {
        return Err(BuildError::UnresolvedImports(foreign.into_iter().collect()));
    }
    if !bindings {
        return Err(BuildError::MissingBindings);
    }
    Ok(())
}

fn wrap(module: &[u8], adapter: &[u8]) -> Result<Vec<u8>, BuildError> {
    let wrap = |e: anyhow::Error| BuildError::Wrap(format!("{e:#}"));
    wit_component::ComponentEncoder::default()
        .validate(true)
        .module(module)
        .map_err(wrap)?
        .adapter(
            wasi_preview1_component_adapter_provider::WASI_SNAPSHOT_PREVIEW1_ADAPTER_NAME,
            adapter,
        )
        .map_err(wrap)?
        .encode()
        .map_err(wrap)
}

/// The text of the stamp: one `key=value` per line, in a fixed order.
fn stamp_text() -> String {
    format!(
        "wasmkeep={}\nadapter=wasi_snapshot_preview1.reactor {ADAPTER_VERSION}\n\
         adapter-sha256={ADAPTER_SHA256}\nwit-component={WIT_COMPONENT_VERSION}\n",
        wasmkeep_server::VERSION
    )
}

/// `component` with the stamp appended as a custom section (valid at the
/// top level of a component, after every other section).
fn stamp(mut component: Vec<u8>) -> Vec<u8> {
    let text = stamp_text();
    let mut body = Vec::new();
    leb128(&mut body, STAMP_SECTION.len() as u64);
    body.extend_from_slice(STAMP_SECTION.as_bytes());
    body.extend_from_slice(text.as_bytes());
    component.push(0);
    leb128(&mut component, body.len() as u64);
    component.extend_from_slice(&body);
    component
}

fn leb128(out: &mut Vec<u8>, mut n: u64) {
    loop {
        let byte = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// The check `wasmkeep deploy` runs on a class before it writes anything
/// (`apps::DeployChanges`): an import this build does not link, the
/// compile, and the link check of the actor world. What needs a bucket or
/// live nodes (the connectors the nodes announce) is judged at deploy.
fn deploy_check(component: &[u8]) -> Result<(), BuildError> {
    let check = |m: String| BuildError::DeployCheck(m);
    if let Some(why) = wasmkeep_server::apps::unlinked("the component", component) {
        return Err(check(why));
    }
    // Both worlds are read, as a deploy reads them: the live nodes decide.
    let runtime = Runtime::new(&RuntimeConfig {
        experimental_wasi_0_3: true,
        ..RuntimeConfig::default()
    })
    .map_err(|e| check(format!("{e:#}")))?;
    let compiled = runtime
        .compile(component)
        .map_err(|e| check(format!("{e:#}")))?;
    wasmkeep_server::ActorService::validate(&runtime, &[("build".to_owned(), compiled)])
        .map_err(|(_, e)| check(e))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const CORE: &[u8] = include_bytes!("../tests/fixtures/build/reactor.core.wasm");
    /// `scripts/componentize-core.sh` of the 0.16 release (adapter 50.0.1)
    /// on `CORE`.
    const OLD: &[u8] = include_bytes!("../tests/fixtures/build/reactor.adapter-50.0.1.wasm");

    fn name(r: Result<Vec<u8>, BuildError>) -> &'static str {
        r.unwrap_err().name()
    }

    #[test]
    fn the_embedded_adapter_is_the_pinned_one() {
        let adapter = pinned_adapter().unwrap();
        assert_eq!(hex(&Sha256::digest(adapter)), ADAPTER_SHA256);
    }

    #[test]
    fn any_other_adapter_is_refused() {
        let other =
            wasi_preview1_component_adapter_provider::WASI_SNAPSHOT_PREVIEW1_COMMAND_ADAPTER;
        let e = verified(other, ADAPTER_SHA256).unwrap_err();
        assert_eq!(e.name(), "adapter-digest-mismatch");
        // One flipped bit of the right adapter.
        let mut bytes = pinned_adapter().unwrap().to_vec();
        bytes[100] ^= 1;
        assert_eq!(
            verified(&bytes, ADAPTER_SHA256).unwrap_err().name(),
            "adapter-digest-mismatch"
        );
        assert!(verified(&[], ADAPTER_SHA256).is_err());
    }

    #[test]
    fn the_pins_agree_with_the_script_and_cargo_toml() {
        let script = include_str!("../../../scripts/componentize-core.sh");
        assert!(script.contains(&format!("ADAPTER_VERSION={ADAPTER_VERSION} ")));
        assert!(script.contains(&format!("ADAPTER_WASM_SHA256={ADAPTER_SHA256} ")));
        let cargo = include_str!("../Cargo.toml");
        assert!(cargo.contains(&format!(
            "wasi-preview1-component-adapter-provider = \"={ADAPTER_VERSION}\""
        )));
        assert!(cargo.contains(&format!(
            "wit-component = {{ version = \"={WIT_COMPONENT_VERSION}\""
        )));
    }

    #[test]
    fn a_reactor_is_wrapped_and_passes_the_deploy_check() {
        let component = build(CORE).unwrap();
        assert!(wasmparser::Parser::new(0).parse_all(&component).any(
            |p| matches!(p, Ok(wasmparser::Payload::Version { encoding, .. })
                if encoding == wasmparser::Encoding::Component)
        ));
        // The adapter is inside: no preview1 import is left.
        let imports = wasmkeep_runtime::component_imports(&component).unwrap();
        assert!(
            imports
                .iter()
                .all(|i| !i.contains("wasi_snapshot_preview1"))
        );
    }

    #[test]
    fn the_output_is_deterministic() {
        assert_eq!(build(CORE).unwrap(), build(CORE).unwrap());
    }

    #[test]
    fn the_versions_are_stamped_in_a_custom_section() {
        let component = build(CORE).unwrap();
        let mut found = None;
        let mut count = 0;
        for payload in wasmparser::Parser::new(0).parse_all(&component) {
            if let wasmparser::Payload::CustomSection(s) = payload.unwrap()
                && s.name() == STAMP_SECTION
            {
                count += 1;
                found = Some(String::from_utf8(s.data().to_vec()).unwrap());
            }
        }
        let text = found.unwrap();
        assert_eq!(text, stamp_text());
        assert_eq!(count, 1, "exactly one stamp section");
        assert!(text.contains(&format!("wasmkeep={}", wasmkeep_server::VERSION)));
        assert!(text.contains(&format!("adapter-sha256={ADAPTER_SHA256}")));
    }

    #[test]
    fn a_component_built_with_the_previous_releases_adapter_passes_the_same_check() {
        deploy_check(OLD).unwrap();
        // The same imports as a build today: the adapter changed nothing a
        // node must provide.
        let set = |c: &[u8]| {
            wasmkeep_runtime::component_imports(c)
                .unwrap()
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(set(OLD), set(&build(CORE).unwrap()));
    }

    #[test]
    fn a_command_module_is_refused_not_wrapped() {
        let wat = r#"(module (func (export "_start")))"#;
        assert_eq!(name(build(&wat::parse_str(wat).unwrap())), "command-module");
    }

    #[test]
    fn a_component_is_refused() {
        assert_eq!(name(build(OLD)), "already-a-component");
    }

    #[test]
    fn bytes_that_are_not_wasm_are_refused() {
        assert_eq!(name(build(b"not wasm at all")), "not-wasm");
    }

    #[test]
    fn a_module_without_bindings_is_refused() {
        let wat = r#"(module (memory (export "memory") 1))"#;
        assert_eq!(
            name(build(&wat::parse_str(wat).unwrap())),
            "missing-bindings"
        );
    }

    #[test]
    fn an_import_the_adapter_does_not_provide_is_named() {
        let wat = r#"(module (import "env" "mystery" (func)) (memory (export "memory") 1))"#;
        let e = build(&wat::parse_str(wat).unwrap()).unwrap_err();
        assert_eq!(e.name(), "unresolved-imports");
        assert!(e.to_string().contains("env::mystery"));
    }

    #[test]
    fn a_component_the_deploy_check_rejects_is_never_returned() {
        // A reactor whose bindings are for another world: the encoder
        // accepts it, the actor link check does not (or the encoder
        // refuses first): either way, no component comes back.
        let wat = r#"(module (memory (export "memory") 1)
            (@custom "component-type" "\00asm\0d\00\01\00"))"#;
        let r = build(&wat::parse_str(wat).unwrap());
        assert!(matches!(
            r.unwrap_err().name(),
            "wrap-failed" | "deploy-check-failed"
        ));
    }

    #[test]
    fn the_leb128_of_a_stamp_length_round_trips() {
        for n in [0u64, 1, 127, 128, 300, 16_384, 1 << 21] {
            let mut out = Vec::new();
            leb128(&mut out, n);
            let mut value = 0u64;
            for (i, b) in out.iter().enumerate() {
                value |= u64::from(b & 0x7f) << (7 * i);
            }
            assert_eq!(value, n);
            assert_eq!(out.last().unwrap() & 0x80, 0);
        }
    }

    #[test]
    fn a_module_with_a_start_function_is_refused() {
        let wat = r#"(module (func $f) (start $f))"#;
        assert_eq!(name(build(&wat::parse_str(wat).unwrap())), "command-module");
    }

    #[test]
    fn a_hard_link_to_the_input_is_never_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("core.wasm");
        let link = dir.path().join("out.wasm");
        std::fs::write(&input, CORE).unwrap();
        std::fs::hard_link(&input, &link).unwrap();
        write_output(&link, &input, b"component").ok();
        assert_eq!(std::fs::read(&input).unwrap(), CORE);
    }

    #[test]
    fn the_input_is_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("core.wasm");
        std::fs::write(&path, CORE).unwrap();
        let e = write_output(&path, &path, b"x").unwrap_err();
        assert_eq!(e.name(), "unwritable-output");
        assert_eq!(std::fs::read(&path).unwrap(), CORE);
    }
}
