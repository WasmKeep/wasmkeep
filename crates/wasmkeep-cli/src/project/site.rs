//! The optional site rules. Absence lets an older floor keep its index.
use super::{DeValue, Source, Table, get, known_keys, string, table};
use std::collections::BTreeMap;
use wasmkeep_server::assets::Site;

pub(super) fn parse(src: &Source<'_>, assets: &Table<'_>) -> Result<Option<Site>, String> {
    let mut site = Site::default();
    let mut explicit = false;
    if let Some((_, value)) = get(assets, "html-extension") {
        let DeValue::Boolean(on) = value.get_ref() else {
            return src.err(value.span(), "[assets] html-extension must be a boolean");
        };
        site.html_extension = *on;
        explicit = true;
    }
    for key in ["headers", "redirects"] {
        let Some((_, value)) = get(assets, key) else {
            continue;
        };
        explicit = true;
        let what = format!("[[assets.{key}]]");
        let DeValue::Array(entries) = value.get_ref() else {
            return src.err(value.span(), format!("use {what}"));
        };
        for entry in entries {
            let DeValue::Table(fields) = entry.get_ref() else {
                return src.err(entry.span(), format!("expected a table in {what}"));
            };
            let error = |msg: String| format!("{}: {what} {msg}", src.at(entry.span()));
            let required = |key: &str| {
                string(src, fields, key, &what)?.ok_or_else(|| error(format!("requires {key}")))
            };
            if key == "headers" {
                known_keys(src, fields, &what, &["path", "set"])?;
                let path = required("path")?;
                let set = table(src, fields, "set")?
                    .filter(|t| !t.is_empty())
                    .ok_or_else(|| error("requires a nonempty set".into()))?;
                let mut ordered = BTreeMap::new();
                for (name, value) in set {
                    let name = name.get_ref().as_ref();
                    let DeValue::String(text) = value.get_ref() else {
                        return src.err(value.span(), format!("{what} {name} must be a string"));
                    };
                    if ordered
                        .insert(name.to_ascii_lowercase(), (name, text))
                        .is_some()
                    {
                        return Err(error(format!("duplicate header {name}")));
                    }
                }
                for (name, text) in ordered.into_values() {
                    site.header(&path, name, text).map_err(error)?;
                }
            } else {
                known_keys(src, fields, &what, &["from", "to", "status"])?;
                let status = match get(fields, "status").map(|(_, v)| v.get_ref()) {
                    None => 308,
                    Some(DeValue::Integer(n)) => {
                        u16::from_str_radix(&n.as_str().replace('_', ""), n.radix())
                            .map_err(|_| error("invalid status".into()))?
                    }
                    _ => return Err(error("status must be an integer".into())),
                };
                site.redirect(&required("from")?, &required("to")?, status)
                    .map_err(error)?;
            }
        }
    }
    Ok(explicit.then_some(site))
}
