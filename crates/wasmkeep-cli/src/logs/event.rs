//! Encode fields at the tracing boundary. Never look for labels in a message.
use std::{collections::HashMap, fmt, sync::OnceLock, time::SystemTime};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, format::Writer};
use tracing_subscriber::registry::LookupSpan;

static NODES: OnceLock<(Option<String>, HashMap<String, String>)> = OnceLock::new();

pub(crate) fn set_nodes(file: &crate::node_file::NodeFile) {
    let ids = file
        .apps
        .iter()
        .filter_map(|a| Some((format!("{}/{}", a.tenant, a.name), a.node_id.clone()?)))
        .collect();
    let _ = NODES.set((file.process.id.clone(), ids));
}

#[derive(Clone, Copy, Debug, Default, clap::ValueEnum)]
pub(crate) enum Format {
    #[default]
    Text,
    Json,
}

#[derive(Clone)]
pub(crate) struct Json(pub Option<String>);

#[derive(Default)]
struct Fields(Map<String, Value>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().into(), value.into());
    }
}

// The guest sink already quotes its line and unusual actor addresses as
// JSON strings. Decode only that outer string, never the guest's contents.
fn unquote(s: &str) -> String {
    serde_json::from_str::<String>(s).unwrap_or_else(|_| s.to_owned())
}

impl Json {
    fn line(&self, target: &str, level: &str, mut fields: Map<String, Value>) -> String {
        let guest = target == "wasmkeep::guest";
        let app = fields.remove("app").filter(|_| {
            matches!(target, "wasmkeep" | "wasmkeep_server")
                || target.starts_with("wasmkeep_server::")
                || target.starts_with("wasmkeep::")
        });
        let node = NODES
            .get()
            .and_then(|(id, apps)| {
                app.as_ref()
                    .and_then(Value::as_str)
                    .and_then(|a| apps.get(a))
                    .or(id.as_ref())
            })
            .or(self.0.as_ref())
            .map_or("standalone", String::as_str);
        let mut class = fields.remove("class");
        let mut actor = fields.remove("actor");
        if let Some(address) = actor.as_ref().and_then(Value::as_str).map(unquote)
            && let Some((kind, name)) = address.split_once('/')
        {
            class = Some(kind.into());
            actor = Some(name.into());
        }
        let message = fields
            .remove("message")
            .unwrap_or_else(|| Value::String(String::new()));
        let text = if guest {
            fields
                .remove("line")
                .as_ref()
                .and_then(Value::as_str)
                .map(|s| Value::String(unquote(s)))
                .unwrap_or(message)
        } else {
            message
        };
        let trace = fields
            .remove("trace_id")
            .or_else(|| wasmkeep_server::traces::log_id().map(|id| id.to_string().into()));
        let now = DateTime::<Utc>::from(SystemTime::now());
        let mut row = json!({
            "v": 1,
            "time": now.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            "level": level.to_ascii_lowercase(),
            "app": app,
            "class": class,
            "actor": actor,
            "node": node,
            "trace_id": trace,
            "stream": guest.then(|| fields.remove("stream")),
            "dropped": guest.then(|| fields.remove("dropped")),
            "target": target,
            "text": text,
        });
        if !fields.is_empty() {
            row["fields"] = Value::Object(fields);
        }
        let line = encode(&row);
        // Stay below the default journal stream line limit. A split could
        // otherwise turn part of a long diagnostic into a separate entry.
        if line.len() > 32 * 1024 {
            row["fields"] = Value::Null;
            row["text"] = json!("oversized event omitted");
            if encode(&row).len() > 32 * 1024 {
                row["actor"] = Value::Null;
                row["class"] = Value::Null;
                row["app"] = Value::Null;
            }
            encode(&row)
        } else {
            line
        }
    }
}

impl<S, N> FormatEvent<S, N> for Json
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let metadata = event.metadata();
        let line = self.line(metadata.target(), metadata.level().as_str(), fields.0);
        writeln!(writer, "{line}")
    }
}

/// The writer cannot send its own warnings through tracing. A refusal to
/// start or a panic must be visible even with RUST_LOG=off.
#[derive(Clone)]
pub(crate) enum Output {
    Text,
    Json(Json),
}

impl Output {
    pub(crate) fn gap(&self, dropped: u64) -> String {
        let text = format!("{dropped} log lines dropped");
        match self {
            Self::Text => {
                let now = DateTime::<Utc>::from(SystemTime::now());
                let time = now.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
                format!("{time}  WARN wasmkeep::log: {text}\n")
            }
            Self::Json(json) => {
                let mut fields = Map::new();
                fields.insert("message".into(), text.into());
                fields.insert("dropped".into(), dropped.into());
                format!("{}\n", json.line("wasmkeep::log", "warn", fields))
            }
        }
    }

    /// As `main` would report it, or on one line of JSON.
    pub(crate) fn error(&self, error: &anyhow::Error) -> String {
        self.line(match self {
            Self::Text => format!("Error: {error:?}"),
            Self::Json(_) => format!("{error:#}"),
        })
    }

    pub(crate) fn line(&self, text: String) -> String {
        match self {
            Self::Text => format!("{text}\n"),
            Self::Json(json) => {
                let mut fields = Map::new();
                fields.insert("message".into(), text.into());
                format!("{}\n", json.line("wasmkeep", "error", fields))
            }
        }
    }
}

/// JSON already quotes ASCII controls below space. Also escape DEL,
/// C1, directional marks, format characters and line separators.
pub(super) fn encode(value: &Value) -> String {
    let line = value.to_string();
    if line.bytes().all(|b| b < 0x7f) {
        return line;
    }
    let mut safe = String::with_capacity(line.len());
    for c in line.chars() {
        if c < '\x7f' {
            safe.push(c)
        } else {
            wasmkeep_server::push_escaped(&mut safe, c)
        }
    }
    safe
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn a_gap_is_one_warning_for_the_node_in_either_format() {
        let text = Output::Text.gap(42);
        assert_eq!(text.lines().count(), 1);
        assert!(text.ends_with(" WARN wasmkeep::log: 42 log lines dropped\n"));

        let line = Output::Json(Json(Some("node-a".into()))).gap(42);
        assert_eq!(line.lines().count(), 1);
        let row: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(row["v"], 1);
        assert_eq!(row["node"], "node-a");
        assert_eq!(row["level"], "warn");
        assert_eq!(row["fields"]["dropped"], 42);
        assert!(row["app"].is_null() && row["stream"].is_null());
    }

    #[test]
    fn drop_counts_and_trace_ids_come_from_event_fields() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(file.reopen().unwrap())
            .event_format(Json(Some("a".into())))
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(target:"wasmkeep::guest", app="acme/shop",actor="orders/42",
                dropped=17_u64,"guest output dropped");
            tracing::warn!(target:"wasmkeep_server::actor", app="acme/shop",
                trace_id="0123456789abcdef0123456789abcdef","trace_id=fake\ndropped=88");
        });
        let output = std::fs::read_to_string(file.path()).unwrap();
        let rows: Vec<Value> = output
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["dropped"], 17);
        assert_eq!(rows[0]["node"], "a");
        assert_eq!(rows[1]["trace_id"], "0123456789abcdef0123456789abcdef");
        assert!(rows[1]["dropped"].is_null());
    }
}
