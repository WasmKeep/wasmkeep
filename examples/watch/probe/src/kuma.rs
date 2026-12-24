//! Turns Uptime Kuma's table of monitors into Watch's list.
//!
//! The input is the table as JSON, one object per row:
//! `sqlite3 -json kuma.db 'SELECT * FROM monitor' > monitors.json`.

use std::collections::HashMap;

use serde_json::Value;
use watch_checks::{Check, JsonRule, Kind, List, MAX_TIMEOUT_S, TOUCHY_EVERY_S, Tls};

/// The list, and what did not come over as it was: ids and reasons, never a
/// name or an address.
pub fn import(table: &[u8]) -> Result<(List, Vec<String>), String> {
    let rows: Vec<Value> = serde_json::from_slice(table).map_err(|e| e.to_string())?;
    let by_id: HashMap<i64, &Value> = rows.iter().map(|r| (int(r, "id"), r)).collect();
    let mut checks = Vec::new();
    let mut notes = Vec::new();
    let mut servers: HashMap<(String, u16), i64> = HashMap::new();
    for row in &rows {
        let id = int(row, "id");
        if int(row, "active") == 0 {
            notes.push(format!("{id}: left out, it is paused"));
            continue;
        }
        let kind = text(row, "type");
        if kind == "group" {
            continue; // comes with the checks in it
        }
        match convert(row, kind, &mut notes) {
            Ok(mut check) => {
                if check.is_touchy() && check.every_s.is_some_and(|s| s < TOUCHY_EVERY_S) {
                    check.every_s = Some(TOUCHY_EVERY_S);
                    notes.push(format!("{id}: is made every 5 minutes: a mail or SSH port"));
                }
                if let Some(server) = check.touchy_server() {
                    if let Some(first) = servers.get(&server) {
                        notes.push(format!("{id}: left out, {first} asks the same port"));
                        continue;
                    }
                    servers.insert(server, id);
                }
                check.group = group(row, &by_id);
                checks.push(check);
            }
            Err(why) => notes.push(format!("{id}: left out, {why}")),
        }
    }
    checks.sort_by(|a, b| a.group.cmp(&b.group));
    let list = List { checks };
    list.validate()?;
    Ok((list, notes))
}

/// A number, whatever the export made of it.
fn int(row: &Value, field: &str) -> i64 {
    match &row[field] {
        Value::Number(n) => n.as_i64().or(n.as_f64().map(|f| f as i64)).unwrap_or(0),
        Value::String(s) => s.parse().unwrap_or(0),
        Value::Bool(b) => i64::from(*b),
        _ => 0,
    }
}

fn text<'a>(row: &'a Value, field: &str) -> &'a str {
    row[field].as_str().unwrap_or_default()
}

/// The names of the groups a monitor is in, the outer one first.
fn group(row: &Value, by_id: &HashMap<i64, &Value>) -> String {
    let mut names = Vec::new();
    let mut at = int(row, "parent");
    while let Some(parent) = by_id.get(&at) {
        if names.len() == 8 {
            break; // a circle
        }
        names.push(text(parent, "name").trim());
        at = int(parent, "parent");
    }
    names.reverse();
    names.join(" / ")
}

fn convert(row: &Value, kind: &str, notes: &mut Vec<String>) -> Result<Check, String> {
    let id = int(row, "id");
    let mut note = |what: &str| notes.push(format!("{id}: {what}"));
    let host = || Some(text(row, "hostname").trim().to_owned());
    let port = || u16::try_from(int(row, "port")).ok();
    let mut check = Check {
        id: format!("kuma-{id}"),
        name: text(row, "name").trim().to_owned(),
        group: String::new(),
        kind: Kind::Http,
        every_s: None,
        timeout_s: None,
        retries: u32::try_from(int(row, "maxretries")).unwrap_or(0),
        invert: int(row, "upside_down") == 1,
        note: None,
        url: None,
        method: None,
        accept: None,
        redirects: None,
        contains: None,
        json: None,
        host: None,
        port: None,
        tls: None,
        cert_days: None,
        ask: None,
        record: None,
        servers: None,
    };
    // Whole minutes here; Kuma has any number of seconds.
    let every = u64::try_from(int(row, "interval")).unwrap_or(60).max(1);
    check.every_s = Some(every.div_ceil(60) * 60);
    if every % 60 != 0 {
        note("is made in whole minutes");
    }
    let timeout = u64::try_from(int(row, "timeout")).unwrap_or(0);
    if timeout > MAX_TIMEOUT_S {
        note("waits 30 s at most, less than before");
    }
    if timeout > 0 {
        check.timeout_s = Some(timeout.min(MAX_TIMEOUT_S));
    }
    match kind {
        "http" | "keyword" | "json-query" => {
            check.url = Some(text(row, "url").trim().to_owned());
            match text(row, "method") {
                "" | "GET" => {}
                "HEAD" => check.method = Some("HEAD".into()),
                other => return Err(format!("it sends {other}")),
            }
            for (field, what) in [
                ("body", "a body"),
                ("headers", "headers of its own"),
                ("basic_auth_user", "a log-in"),
                ("proxy_id", "a proxy"),
            ] {
                if !row[field].is_null() && row[field] != "" && row[field] != "{}" {
                    return Err(format!("it sends {what}"));
                }
            }
            if int(row, "ignore_tls") == 1 {
                return Err("it ignores a bad certificate".into());
            }
            let accept: Vec<String> =
                serde_json::from_str(text(row, "accepted_statuscodes_json")).unwrap_or_default();
            if !accept.is_empty() && accept != ["200-299"] {
                check.accept = Some(accept);
            }
            check.redirects = u32::try_from(int(row, "maxredirects"))
                .ok()
                .map(|r| r.min(10));
            if kind == "keyword" {
                if int(row, "invert_keyword") == 1 {
                    return Err("its keyword must be absent".into());
                }
                check.contains = Some(text(row, "keyword").to_owned());
            }
            if kind == "json-query" {
                check.json = json_rule(row);
                if check.json.is_none() {
                    note(
                        "looks at the status only: its JSON path is missing here, or not a plain one",
                    );
                }
            }
        }
        "ping" => {
            check.kind = Kind::Ping;
            check.host = host();
        }
        "port" => {
            check.kind = Kind::Tcp;
            check.host = host();
            check.port = port();
        }
        "smtp" => {
            check.kind = Kind::Smtp;
            check.host = host();
            check.port = port();
            check.tls = Some(match text(row, "smtp_security") {
                "secure" => Tls::Implicit,
                "starttls" => Tls::Starttls,
                _ => Tls::None,
            });
        }
        "dns" => {
            check.kind = Kind::Dns;
            check.ask = host();
            check.record = Some(text(row, "dns_resolve_type").to_owned());
            let servers = text(row, "dns_resolve_server");
            let first = servers.split(',').next().unwrap_or_default().trim();
            if servers.contains(',') {
                note("asks the first of its name servers only");
            }
            check.servers = Some(vec![first.to_owned()]);
        }
        other => return Err(format!("Watch has no kind {other:?}")),
    }
    Ok(check)
}

/// `$.a.b` or `a.b` as a JSON pointer. Anything more is not taken.
fn json_rule(row: &Value) -> Option<JsonRule> {
    let path = text(row, "json_path");
    let path = path.strip_prefix("$.").unwrap_or(path);
    let plain = !path.is_empty()
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b));
    let operator = text(row, "json_path_operator");
    if !plain || !matches!(operator, "" | "==") {
        return None;
    }
    let wanted = text(row, "expected_value");
    let equals = match wanted {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        "" => return None,
        w => w.parse::<i64>().map_or_else(|_| w.into(), Value::from),
    };
    Some(JsonRule {
        at: format!("/{}", path.replace('.', "/")),
        equals,
    })
}

#[cfg(test)]
mod tests {
    use super::import;
    use watch_checks::Kind;

    #[test]
    fn a_table_becomes_a_list_with_groups_and_says_what_is_left_out() {
        let table = r#"[
          {"id":1,"name":"Sites","type":"group","active":1,"parent":null},
          {"id":2,"name":"Shops","type":"group","active":1,"parent":1},
          {"id":3,"name":"shop","type":"http","active":1,"parent":2,"url":"https://shop.example.com",
           "interval":60,"timeout":48,"maxretries":2,"maxredirects":10,"method":"GET",
           "accepted_statuscodes_json":"[\"200-299\"]","upside_down":0},
          {"id":4,"name":"old","type":"http","active":1,"parent":2,"url":"http://example.com",
           "interval":45,"timeout":10,"maxretries":0,"maxredirects":0,"method":"GET",
           "accepted_statuscodes_json":"[\"300-399\"]"},
          {"id":5,"name":"home","type":"ping","active":1,"hostname":"home.example.com","interval":60,"upside_down":1},
          {"id":6,"name":"ns","type":"dns","active":1,"hostname":"example.com","interval":60,
           "dns_resolve_type":"A","dns_resolve_server":"192.0.2.53","port":53},
          {"id":7,"name":"health","type":"json-query","active":1,"url":"https://example.com/health","interval":60,
           "json_path":"$.status","expected_value":"pass"},
          {"id":8,"name":"paused","type":"http","active":0,"url":"https://example.com"},
          {"id":9,"name":"game","type":"steam","active":1},
          {"id":10,"name":"post","type":"http","active":1,"url":"https://example.com","method":"POST"},
          {"id":11,"name":"mail","type":"smtp","active":1,"hostname":"mail.example.com","port":465,"interval":60,"smtp_security":"secure"},
          {"id":12,"name":"mail port","type":"port","active":1,"hostname":"mail.example.com","port":465,"interval":60},
          {"id":13,"name":"imap port","type":"port","active":1,"hostname":"mail.example.com","port":993,"interval":60},
          {"id":14,"name":"app port","type":"port","active":1,"hostname":"app.example.com","port":8443,"interval":60}
        ]"#;
        let (list, notes) = import(table.as_bytes()).unwrap();
        let find = |id: &str| list.checks.iter().find(|c| c.id == id).unwrap();
        assert_eq!(list.checks.len(), 8);
        let shop = find("kuma-3");
        assert_eq!(shop.group, "Sites / Shops");
        assert_eq!((shop.timeout_s, shop.redirects), (Some(30), Some(10)));
        let old = find("kuma-4");
        assert_eq!((old.every_s, old.redirects), (Some(60), Some(0)));
        assert!(old.accepts(301) && !old.accepts(200));
        assert!(find("kuma-5").invert);
        assert_eq!(find("kuma-6").kind, Kind::Dns);
        let rule = find("kuma-7").json.clone().unwrap();
        assert_eq!((rule.at.as_str(), rule.equals), ("/status", "pass".into()));
        assert_eq!(notes.iter().filter(|n| n.contains("left out")).count(), 4);
        // Mail and SSH ports: every 5 minutes, and one check each.
        assert_eq!(find("kuma-11").every_s, Some(300));
        assert_eq!(find("kuma-13").every_s, Some(300));
        assert_eq!(find("kuma-14").every_s, Some(60));
        assert!(notes.contains(&"12: left out, 11 asks the same port".to_owned()));
        assert!(!notes.join(" ").contains("example.com"), "{notes:?}");
    }
}
