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
