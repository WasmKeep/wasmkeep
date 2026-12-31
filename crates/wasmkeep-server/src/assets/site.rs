//! Rules compiled once, when a project or an index is read.
use super::{Index, decode, encode, valid_prefix};
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Header {
    prefix: String,
    name: HeaderName,
    value: HeaderValue,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Redirect {
    status: u16,
    base: String,
    query: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Site {
    pub html_extension: bool,
    headers: Vec<Header>,
    redirects: BTreeMap<String, Redirect>,
}

impl Default for Site {
    fn default() -> Self {
        Self::new(true)
    }
}

impl Site {
    pub fn new(html_extension: bool) -> Self {
        Self {
            html_extension,
            headers: Vec::new(),
            redirects: BTreeMap::new(),
        }
    }
}

fn caching(name: &str) -> bool {
    name.ends_with("cache-control") || matches!(name, "expires" | "surrogate-control" | "pragma")
}

fn reserved(name: &str) -> bool {
    name.starts_with("x-wasmkeep-")
        || matches!(
            name,
            "content-length"
                | "content-type"
                | "content-encoding"
                | "content-range"
                | "accept-ranges"
                | "etag"
                | "vary"
                | "date"
                | "transfer-encoding"
                | "connection"
                | "keep-alive"
                | "proxy-connection"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "upgrade"
                | "location"
                | "set-cookie"
                | "x-content-type-options"
                | "retry-after"
                | "host"
        )
}

impl Site {
    /// What [`Index::changes_from`] tells of the redirects and the headers.
    pub(super) fn changes_from(&self, old: &Self) -> Vec<String> {
        let headers = |site: &Self| {
            let mut out: BTreeMap<_, Vec<_>> = BTreeMap::new();
            for h in &site.headers {
                let key = (h.prefix.clone(), h.name.as_str().to_owned());
                out.entry(key).or_default().push(h.value.clone());
            }
            out
        };
        let redirects = super::counts(&old.redirects, &self.redirects);
        let told = super::counts(&headers(old), &headers(self))
            .or_else(|| (old.headers != self.headers).then(|| "in another order".into()));
        let redirects = redirects.map(|n| format!("redirects: {n}"));
        let headers = told.map(|n| format!("headers: {n}"));
        redirects.into_iter().chain(headers).collect()
    }

    pub fn header(&mut self, path: &str, name: &str, value: &str) -> Result<(), String> {
        // An escape would be compared as it stands with a decoded path, and
        // the header be missing without a word.
        if path.contains('%') {
            return Err(format!(
                "assets header prefix {path:?} has a `%`: write the folder's own name, without escapes"
            ));
        }
        let prefix = path
            .strip_prefix('/')
            .filter(|p| p.is_empty() || valid_prefix(p))
            .ok_or_else(|| format!("invalid assets header prefix {path:?}"))?;
        let invalid = || format!("invalid assets header {name:?}");
        let bytes = self
            .headers
            .iter()
            .map(|h| h.name.as_str().len() + h.value.len())
            .sum::<usize>();
        if self.headers.len() >= 64
            || name.len() > 128
            || value.len() > 4096
            || bytes + name.len() + value.len() > 16384
        {
            return Err(format!("assets header {name:?} exceeds the header limits"));
        }
        let key = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        if reserved(key.as_str()) {
            return Err(format!("the server owns assets header {name:?}"));
        }
        if value.chars().any(char::is_control) {
            return Err(invalid());
        }
        let value = HeaderValue::from_bytes(value.as_bytes()).map_err(|_| invalid())?;
        self.headers.push(Header {
            prefix: prefix.into(),
            name: key,
            value,
        });
        Ok(())
    }

    /// Sets the headers of `path`. A `stand_in`, the page sent for a missing
    /// file, keeps the server's caching: a cache told to hold it would hide
    /// the file once it is there.
    pub(super) fn apply(&self, path: &str, stand_in: bool, headers: &mut HeaderMap) {
        for h in &self.headers {
            if path.starts_with(&h.prefix) && !(stand_in && caching(h.name.as_str())) {
                headers.insert(h.name.clone(), h.value.clone());
            }
        }
    }

    pub fn redirect(&mut self, from: &str, to: &str, status: u16) -> Result<(), String> {
        if !matches!(status, 301 | 302 | 307 | 308) {
            return Err(format!("invalid assets redirect status {status}"));
        }
        if self.redirects.len() >= 1024 {
            return Err("more than 1024 assets redirects".into());
        }
        let invalid = || format!("invalid assets redirect from {from:?}");
        let prefix = from.ends_with("/*");
        let source = from.strip_suffix('*').unwrap_or(from);
        if from.contains(['?', '#']) || (!prefix && from.ends_with('*')) {
            return Err(invalid());
        }
        let path = super::request_path(source)
            .filter(|p| !p.contains('*'))
            .ok_or_else(invalid)?;
        let key = format!("/{path}{}", if prefix { "*" } else { "" });
        if self.redirects.contains_key(&key) {
            return Err(format!("duplicate assets redirect from {from:?}"));
        }
        let target = Redirect::new(to, prefix, status)
            .ok_or_else(|| format!("invalid assets redirect target {to:?}"))?;
        let here = format!("/{}", encode(&path));
        if target.base == here || (prefix && target.base.starts_with(&here)) {
            return Err(format!("assets redirect {from:?} leads to itself"));
        }
        self.redirects.insert(key, target);
        Ok(())
    }

    pub(super) fn location(&self, path: &str, query: Option<&str>) -> Option<(u16, String)> {
        if self.redirects.is_empty() {
            return None;
        }
        let path = format!("/{path}");
        let (rule, rest) =
            if let Some(rule) = self.redirects.get(&path).filter(|_| !path.ends_with("/*")) {
                (rule, "")
            } else {
                path.rmatch_indices('/').find_map(|(i, _)| {
                    let (base, rest) = path.split_at(i + 1);
                    self.redirects.get(&format!("{base}*")).map(|r| (r, rest))
                })?
            };
        let mut location = rule.base.clone();
        location.push_str(&encode(rest));
        if let Some(q) = rule.query.as_deref().or(query) {
            location.push('?');
            location.push_str(q);
        }
        Some((rule.status, location))
    }

    pub(super) fn check_files(&self, index: &Index) -> Result<(), String> {
        for from in self.redirects.keys() {
            let name = &from[1..];
            let hidden = if let Some(prefix) = name.strip_suffix('*') {
                index
                    .files
                    .range(prefix.to_owned()..)
                    .next()
                    .is_some_and(|(n, _)| n.starts_with(prefix))
            } else {
                let directory = if name.is_empty() || name.ends_with('/') {
                    format!("{name}index.html")
                } else {
                    format!("{name}/index.html")
                };
                index.files.contains_key(name)
                    || index.files.contains_key(&directory)
                    || (self.html_extension
                        && !name.is_empty()
                        && !name.ends_with('/')
                        && index.files.contains_key(&format!("{name}.html")))
            };
            if hidden {
                return Err(format!("assets redirect {from:?} hides a file"));
            }
        }
        Ok(())
    }

    pub(super) fn write(&self, out: &mut String) {
        out.push_str(&format!("html-extension {}\n", self.html_extension));
        for h in &self.headers {
            let value = String::from_utf8_lossy(h.value.as_bytes());
            out.push_str(&format!(
                "header /{} {} {}\n",
                encode(&h.prefix),
                encode(h.name.as_str()),
                encode(&value)
            ));
        }
        for (from, rule) in &self.redirects {
            let mut to = rule.base.clone();
            let mut source = encode(from.trim_end_matches('*'));
            if from.ends_with('*') {
                source.push('*');
                to.push('*');
            }
            if let Some(q) = &rule.query {
                to.push('?');
                to.push_str(q);
            }
            out.push_str(&format!(
                "redirect {} {} {}\n",
                encode(&source),
                encode(&to),
                rule.status
            ));
        }
    }
}

impl Redirect {
    fn new(to: &str, prefix: bool, status: u16) -> Option<Self> {
        if to.len() > 4096 || to.contains(['#', '\\']) || to.chars().any(char::is_control) {
            return None;
        }
        let (target, query) = to
            .split_once('?')
            .map_or((to, None), |(t, q)| (t, Some(q.to_owned())));
        if let Some(q) = &query
            && (!q.is_ascii() || q.contains(' ') || decode(q)?.chars().any(char::is_control))
        {
            return None;
        }
        let (origin, path) = origin_and_path(target)?;
        if path.ends_with("/*") != prefix {
            return None;
        }
        let path = if prefix {
            path.strip_suffix('*')?
        } else {
            path
        };
        let path = super::checked_path(path)?;
        if path.contains('*') {
            return None;
        }
        let base = format!("{origin}/{}", encode(&path));
        // The canonical URL must fit when the next reader parses it.
        if base.len() + usize::from(prefix) + query.as_ref().map_or(0, |q| q.len() + 1) > 4096 {
            return None;
        }
        Some(Self {
            status,
            base,
            query,
        })
    }
}

fn origin_and_path(target: &str) -> Option<(String, &str)> {
    if target.starts_with('/') {
        Some((String::new(), target))
    } else {
        let (scheme, rest) = target.split_once("://")?;
        let end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..end];
        if authority.is_empty()
            || authority.contains(['@', '%'])
            || authority.chars().any(char::is_whitespace)
        {
            return None;
        }
        let url = reqwest::Url::parse(&format!("{scheme}://{authority}/")).ok()?;
        let host = url.host_str()?;
        let loopback = host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
            return None;
        }
        Some((
            url.origin().ascii_serialization(),
            rest.get(end..).filter(|s| !s.is_empty()).unwrap_or("/"),
        ))
    }
}
