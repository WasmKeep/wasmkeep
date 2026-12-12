//! Which world a component targets (ADR 0048): WASI 0.3, experimental and
//! linked only on a node that opts in, or WASI 0.2.
//!
//! A component targets WASI 0.3 when it imports or exports any
//! `wasi:*@0.3.*` interface. The choice is made from the component alone,
//! read from its own top-level import and export names before it is
//! compiled: an engine without the component model's asynchronous support
//! cannot compile such a component, and its error would name neither the
//! import nor the setting that turns the support on.

/// The flag that turns the experimental world on, as `serve` takes it.
pub const WASI_0_3_FLAG: &str = "--experimental-wasi-0-3";

/// Whether `name`, an import or export name, is a WASI 0.3 interface:
/// `wasi:<package>/<interface>@0.3.<patch>` (with any pre-release).
#[must_use]
pub fn is_wasi_0_3(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("wasi:") else {
        return false;
    };
    rest.split_once('@')
        .is_some_and(|(_, version)| version.starts_with("0.3."))
}

/// The first `wasi:*@0.3.*` name among the component's own (top-level)
/// imports and exports, if any; `None` for a WASI 0.2 component, and for
/// bytes that do not parse (compiling them then reports what is wrong).
#[must_use]
pub fn wasi_0_3_name(wasm: &[u8]) -> Option<String> {
    let (imports, exports) = top_level(wasm)?;
    imports
        .into_iter()
        .chain(exports)
        .find_map(|(full, implements)| {
            if is_wasi_0_3(&full) {
                return Some(full);
            }
            // A named import of `wasi:http/client@0.3.0`, for one.
            let implements = implements.filter(|i| is_wasi_0_3(i))?;
            Some(format!("{full} ({implements})"))
        })
}

/// The component's own (top-level) import names, in full, each followed
/// by the interface it implements when it names one; `None` if the bytes
/// do not parse as a component. Read without compiling: what a deploy
/// checks of a component it publishes or brings back without linking it.
#[must_use]
pub fn component_imports(wasm: &[u8]) -> Option<Vec<String>> {
    let (imports, _) = top_level(wasm)?;
    Some(
        imports
            .into_iter()
            .flat_map(|(full, implements)| std::iter::once(full).chain(implements))
            .collect(),
    )
}

/// What first uses the component model's asynchronous ABI in `wasm`, at
/// any depth (a nested component's canonical functions included): a
/// function lifted or lowered with the `async` option, or a built-in only
/// that ABI has (`task.return`, streams, futures, waitable sets,
/// subtasks or backpressure). `None` if nothing does,
/// and for bytes that do not parse (compiling them then reports what is
/// wrong).
#[must_use]
pub fn async_abi(wasm: &[u8]) -> Option<&'static str> {
    use wasmparser::{CanonicalFunction as F, CanonicalOption, Parser, Payload};
    let asynchronous = |options: &[CanonicalOption]| {
        options
            .iter()
            .any(|o| matches!(o, CanonicalOption::Async | CanonicalOption::Callback(_)))
    };
    for payload in Parser::new(0).parse_all(wasm) {
        let Payload::ComponentCanonicalSection(reader) = payload.ok()? else {
            continue;
        };
        for function in reader {
            let what = match function.ok()? {
                F::Lift { options, .. } if asynchronous(&options[..]) => {
                    "a function lifted with the `async` option"
                }
                F::Lower { options, .. } if asynchronous(&options[..]) => {
                    "a function lowered with the `async` option"
                }
                F::BackpressureInc
                | F::BackpressureDec
                | F::TaskReturn { .. }
                | F::TaskCancel
                | F::ThreadYield
                | F::SubtaskDrop
                | F::SubtaskCancel { .. }
                | F::StreamNew { .. }
                | F::StreamRead { .. }
                | F::StreamWrite { .. }
                | F::StreamForward { .. }
                | F::StreamCancelRead { .. }
                | F::StreamCancelWrite { .. }
                | F::StreamDropReadable { .. }
                | F::StreamDropWritable { .. }
                | F::FutureNew { .. }
                | F::FutureRead { .. }
                | F::FutureWrite { .. }
                | F::FutureForward { .. }
                | F::FutureCancelRead { .. }
                | F::FutureCancelWrite { .. }
                | F::FutureDropReadable { .. }
                | F::FutureDropWritable { .. }
                | F::WaitableSetNew
                | F::WaitableSetWait { .. }
                | F::WaitableSetPoll { .. }
                | F::WaitableSetDrop
                | F::WaitableJoin => "a built-in of the asynchronous ABI",
                _ => continue,
            };
            return Some(what);
        }
    }
    None
}

/// One name: in full, and the interface it implements, if any.
type Named = (String, Option<String>);

/// The outermost component's imports and exports.
fn top_level(wasm: &[u8]) -> Option<(Vec<Named>, Vec<Named>)> {
    use wasmparser::{ComponentExternName, Parser, Payload};
    fn named(name: &ComponentExternName<'_>) -> Named {
        (
            name.full_name().into_owned(),
            name.full_implements().map(std::borrow::Cow::into_owned),
        )
    }
    let (mut imports, mut exports) = (Vec::new(), Vec::new());
    // Nested modules and components have names of their own: only the
    // outermost component's count, so track the depth.
    let mut depth = 0usize;
    let mut component = false;
    for payload in Parser::new(0).parse_all(wasm) {
        match payload.ok()? {
            Payload::Version { encoding, .. } => {
                if depth == 0 {
                    component = encoding == wasmparser::Encoding::Component;
                }
                depth += 1;
            }
            Payload::End(_) => depth = depth.saturating_sub(1),
            Payload::ComponentImportSection(reader) if depth == 1 => {
                for import in reader {
                    imports.push(named(&import.ok()?.name));
                }
            }
            Payload::ComponentExportSection(reader) if depth == 1 => {
                for export in reader {
                    exports.push(named(&export.ok()?.name));
                }
            }
            _ => {}
        }
    }
    component.then_some((imports, exports))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_wasi_names_at_0_3_count() {
        assert!(is_wasi_0_3("wasi:http/handler@0.3.0"));
        assert!(is_wasi_0_3("wasi:cli/stdout@0.3.0-rc-2026-01-06"));
        assert!(!is_wasi_0_3("wasi:http/incoming-handler@0.2.12"));
        assert!(!is_wasi_0_3("wasi:http/handler"));
        assert!(!is_wasi_0_3("wasmkeep:actor/storage@0.3.0"));
        assert!(!is_wasi_0_3("on-init"));
        assert!(!is_wasi_0_3("wasi:io/streams@0.30.0"));
    }

    /// A component that lifts one function with the `async` option (and
    /// a callback), nested in an outer one whose own imports are `outer`.
    fn nesting_an_async_lift(outer: &str) -> Vec<u8> {
        wat::parse_str(format!(
            r#"(component
                {outer}
                (component $inner
                    (core module $m
                        (func (export "f") (result i32) i32.const 0)
                        (func (export "cb") (param i32 i32 i32) (result i32) i32.const 0))
                    (core instance $i (instantiate $m))
                    (type $t (func async))
                    (func (export "f") (type $t)
                        (canon lift (core func $i "f") async (callback (core func $i "cb")))))
                (instance $x (instantiate $inner))
            )"#
        ))
        .unwrap()
    }

    fn runtime(wasi_0_3: bool) -> crate::Runtime {
        crate::Runtime::new(&crate::RuntimeConfig {
            max_instances: 1,
            experimental_wasi_0_3: wasi_0_3,
            ..crate::RuntimeConfig::default()
        })
        .unwrap()
    }

    /// #545: a component whose own names are all WASI 0.2 but which uses
    /// the asynchronous ABI (here, a nested component lifted with `async`)
    /// would run on the 0.2 path of a node that opted in: it is refused
    /// when compiled, naming what uses it. With a 0.3 name it is a 0.3
    /// component, and compiles; without the opt-in, Wasmtime's validator
    /// refuses the async option itself.
    #[test]
    fn the_asynchronous_abi_without_a_0_3_name_is_refused_on_an_opted_in_engine() {
        let on = runtime(true);
        let p2 = nesting_an_async_lift(r#"(import "wasi:cli/stdout@0.2.12" (instance))"#);
        assert_eq!(wasi_0_3_name(&p2), None);
        for e in [
            on.compile(&p2).map(|_| ()).unwrap_err(),
            on.precompile(&p2).map(|_| ()).unwrap_err(),
        ] {
            let e = e.to_string();
            assert!(
                e.contains("asynchronous ABI")
                    && e.contains("a function lifted with the `async` option")
                    && e.contains("WASI 0.2"),
                "{e}"
            );
        }
        let p3 = nesting_an_async_lift(r#"(import "wasi:cli/stdout@0.3.0" (instance))"#);
        on.compile(&p3).unwrap();
        assert!(runtime(false).compile(&p2).is_err());
        // Nothing asynchronous: compiles as before.
        on.compile(
            &wat::parse_str(r#"(component (import "wasi:cli/stdout@0.2.12" (instance)))"#).unwrap(),
        )
        .unwrap();
    }

    /// #546: an opted-in engine turns on the asynchronous ABI's callback
    /// form only. A function lifted `async` without a callback (stackful)
    /// would keep a fiber stack of its own for each suspended task; it is
    /// refused when compiled, which is why a 0.3 actor holds one stack.
    #[test]
    fn a_stackful_async_lift_is_refused_on_an_opted_in_engine() {
        let stackful = wat::parse_str(
            r#"(component
                (import "wasi:cli/stdout@0.3.0" (instance))
                (core module $m (func (export "f")))
                (core instance $i (instantiate $m))
                (type $t (func async))
                (func (export "f") (type $t) (canon lift (core func $i "f") async)))"#,
        )
        .unwrap();
        let runtime = runtime(true);
        assert!(runtime.compile(&stackful).is_err());
        let e = wasmtime::component::Component::new(runtime.engine(), &stackful)
            .map(|_| ())
            .unwrap_err();
        assert!(format!("{e:#}").contains("stackful"), "{e:#}");
    }

    #[test]
    fn a_component_is_read_at_its_top_level_only() {
        let p2 = wat::parse_str(
            r#"(component
                (import "wasi:cli/stdout@0.2.12" (instance))
                (component (import "wasi:cli/stdout@0.3.0" (instance)))
            )"#,
        )
        .unwrap();
        assert_eq!(wasi_0_3_name(&p2), None);
        let p3 = wat::parse_str(
            r#"(component
                (import "wasi:cli/stdout@0.2.12" (instance))
                (import "wasi:clocks/monotonic-clock@0.3.0" (instance))
            )"#,
        )
        .unwrap();
        assert_eq!(
            wasi_0_3_name(&p3).as_deref(),
            Some("wasi:clocks/monotonic-clock@0.3.0")
        );
        let exported = wat::parse_str(
            r#"(component
                (instance $i)
                (export "wasi:http/handler@0.3.0" (instance $i))
            )"#,
        )
        .unwrap();
        assert_eq!(
            wasi_0_3_name(&exported).as_deref(),
            Some("wasi:http/handler@0.3.0")
        );
        assert_eq!(wasi_0_3_name(b"not wasm"), None);
        assert_eq!(component_imports(b"not wasm"), None);
        assert_eq!(
            component_imports(&wat::parse_str("(module)").unwrap()),
            None
        );
        assert_eq!(
            component_imports(&p3).unwrap(),
            [
                "wasi:cli/stdout@0.2.12",
                "wasi:clocks/monotonic-clock@0.3.0"
            ]
        );
    }
}
