//! Scanning a static assets directory before any bucket mutation.
use anyhow::{Context, ensure};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::Path;
use wasmkeep_server::assets::{
    Bundle, Content, File, Index, MAX_FILE, MAX_FILES, MAX_TOTAL, digest, valid_name,
};

#[derive(Debug)]
pub(crate) struct Scan {
    pub bundle: Bundle,
    pub skipped: Vec<String>,
    pub warnings: Vec<String>,
}

impl Scan {
    pub(crate) fn log(&self) {
        self.list(&mut |line| tracing::info!("{line}"));
        for warning in &self.warnings {
            tracing::warn!("{warning}");
        }
    }

    pub(crate) fn print_to(&self, say: &mut dyn FnMut(&str)) {
        self.list(say);
        for warning in &self.warnings {
            eprintln!("warning: {warning}");
        }
    }

    fn list(&self, say: &mut dyn FnMut(&str)) {
        for (name, file) in &self.bundle.index.files {
            say(&format!(
                "  asset {name}: {} bytes, {}",
                file.identity.size, file.content_type
            ));
        }
        for name in &self.skipped {
            say(&format!("  skipped asset {name}"));
        }
    }
}

fn skipped(name: &str) -> bool {
    !name.starts_with(".well-known/")
        && name != ".well-known"
        && name.split('/').any(|p| p.starts_with('.'))
}

#[derive(Default)]
struct Walk {
    confined: bool,
    files: BTreeMap<String, Vec<u8>>,
    skipped: Vec<String>,
    warnings: Vec<String>,
    errors: Vec<String>,
    total: u64,
    /// Files never published under any name, by identity (device and
    /// inode): the `[dev] connections` file of URLs (ADR 0032, section 3).
    /// Judged on each file the walk opens, so a hard link at any depth is
    /// caught.
    forbidden: Vec<(u64, u64)>,
}
impl Walk {
    fn take(&mut self, name: String, file: std::fs::File) -> anyhow::Result<()> {
        let meta = file.metadata()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            ensure!(
                !self.forbidden.contains(&(meta.dev(), meta.ino())),
                "{name}: this is a [dev] file (env or connections), which holds secrets; \
                 it is never published"
            );
        }
        let size = meta.len();
        ensure!(size <= MAX_FILE, "{name}: file exceeds 25 MiB");
        ensure!(self.files.len() < MAX_FILES, "more than 20,000 asset files");
        ensure!(self.total + size <= MAX_TOTAL, "assets exceed 512 MiB");
        let mut bytes = Vec::new();
        file.take(MAX_FILE + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 <= MAX_FILE,
            "{name}: file exceeds 25 MiB"
        );
        self.total += bytes.len() as u64;
        ensure!(self.total <= MAX_TOTAL, "assets exceed 512 MiB");
        if !unicode_normalization::is_nfc(&name) {
            self.warnings.push(format!(
                "{name:?} is not Unicode NFC; asset names match as bytes"
            ));
        }
        self.files.insert(name, bytes);
        Ok(())
    }
}

// Every child is opened relative to an already-open directory, with
// NOFOLLOW. Replacing a directory or leaf with a symlink during the walk
// cannot turn the scan into a read outside DIR. Only DIR is resolved once.
#[cfg(unix)]
fn walk(dir: &std::fs::File, prefix: &str, out: &mut Walk) -> anyhow::Result<()> {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, openat, statat};
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let raw = entry.file_name();
        if raw.to_bytes() == b"." || raw.to_bytes() == b".." {
            continue;
        }
        let Ok(part) = raw.to_str() else {
            out.errors.push(format!("{prefix}{raw:?}: invalid UTF-8"));
            continue;
        };
        let name = format!("{prefix}{part}");
        let result = (|| -> anyhow::Result<()> {
            ensure!(
                valid_name(&name),
                "{name:?}: invalid or reserved asset name"
            );
            let stat = statat(dir, raw, AtFlags::SYMLINK_NOFOLLOW)?;
            let kind = FileType::from_raw_mode(stat.st_mode);
            ensure!(
                matches!(kind, FileType::RegularFile | FileType::Directory),
                "{name:?}: symlink or non-regular file"
            );
            if skipped(&name) {
                if !skipped(prefix) {
                    out.skipped.push(name.clone());
                }
                // A confined deploy checks even the parts of the tree
                // that it will not publish. Do not read their contents.
                if !out.confined || kind != FileType::Directory {
                    return Ok(());
                }
            }
            let mut flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
            if kind == FileType::Directory {
                flags |= OFlags::DIRECTORY;
            }
            let file = std::fs::File::from(openat(dir, raw, flags, Mode::empty())?);
            if kind == FileType::Directory {
                walk(&file, &format!("{name}/"), out)?;
            } else {
                ensure!(file.metadata()?.is_file(), "{name}: non-regular file");
                out.take(name.clone(), file)?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            out.errors.push(format!("{name:?}: {error}"));
        }
    }
    Ok(())
}

pub(crate) fn scan(dir: &Path, rules: Index) -> anyhow::Result<Scan> {
    scan_inner(dir, rules, false, &[])
}

/// [`scan`], refusing any file that is one of `never` under any name (a
/// hard link included): the files a project keeps out of every deploy.
pub(crate) fn scan_excluding(dir: &Path, rules: Index, never: &[&Path]) -> anyhow::Result<Scan> {
    scan_inner(dir, rules, false, never)
}

#[cfg(test)]
pub(crate) fn scan_dev(dir: &Path, rules: Index) -> anyhow::Result<Scan> {
    scan_inner(dir, rules, true, &[])
}

/// The files a scan refuses, each held open while it runs (its inode
/// cannot be reused), with the identity (device, inode) it had when the
/// scan started. [`Protected::unchanged`] tells a replacement during the
/// scan, which refuses it.
#[cfg(unix)]
struct Protected<'a> {
    files: Vec<(&'a Path, Option<Held>)>,
}

/// A protected file held open, with its identity (device, inode).
#[cfg(unix)]
type Held = (std::fs::File, (u64, u64));

#[cfg(unix)]
impl<'a> Protected<'a> {
    /// A path that does not exist protects nothing (until one appears, which
    /// [`Self::unchanged`] refuses); any other failure to read it refuses
    /// the scan rather than drop the protection.
    fn open(paths: &[&'a Path]) -> anyhow::Result<Self> {
        let mut files = Vec::new();
        for p in paths {
            files.push((*p, identity(p)?));
        }
        Ok(Self { files })
    }
    fn ids(&self) -> Vec<(u64, u64)> {
        self.files
            .iter()
            .filter_map(|(_, f)| f.as_ref().map(|(_, id)| *id))
            .collect()
    }
    /// Whether each path still names the file it named when the scan
    /// started (or is still missing).
    fn unchanged(&self) -> anyhow::Result<()> {
        for (p, before) in &self.files {
            let now = identity(p)?.map(|(_, id)| id);
            ensure!(
                now == before.as_ref().map(|(_, id)| *id),
                "{}: a [dev] env or connections file changed during the asset scan; run it again",
                p.display()
            );
        }
        Ok(())
    }
}

/// `path`'s file, open, with its identity; `None` if nothing is there.
#[cfg(unix)]
fn identity(path: &Path) -> anyhow::Result<Option<Held>> {
    use rustix::fs::{Mode, OFlags, open};
    use std::os::unix::fs::MetadataExt as _;
    let file = match open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(e) if e == rustix::io::Errno::NOENT => return Ok(None),
        Err(e) => anyhow::bail!(
            "{}: cannot read it to keep it out of the assets: {e}",
            path.display()
        ),
    };
    let meta = file.metadata().with_context(|| {
        format!(
            "{}: cannot read it to keep it out of the assets",
            path.display()
        )
    })?;
    let id = (meta.dev(), meta.ino());
    Ok(Some((file, id)))
}

// The walk opens every entry relative to its directory's descriptor with
// NOFOLLOW, and judges the file it read; that needs Unix (Linux, macOS).
// Elsewhere an asset scan is refused, as `wasmkeep dev` refuses it.
#[cfg(unix)]
fn scan_inner(dir: &Path, mut rules: Index, dev: bool, never: &[&Path]) -> anyhow::Result<Scan> {
    rules.validate_rules().map_err(anyhow::Error::msg)?;
    rules.files.clear();
    let root = dir
        .canonicalize()
        .with_context(|| format!("assets directory {}", dir.display()))?;
    ensure!(root.is_dir(), "assets DIR must be a directory");
    let protected = Protected::open(never)?;
    let mut found = Walk {
        forbidden: protected.ids(),
        ..Walk::default()
    };
    walk(&std::fs::File::open(&root)?, "", &mut found)?;
    protected.unchanged()?;
    finish_scan(found, rules, dev)
}

#[cfg(not(unix))]
fn scan_inner(_dir: &Path, _rules: Index, _dev: bool, _never: &[&Path]) -> anyhow::Result<Scan> {
    anyhow::bail!(
        "safe asset scanning requires Unix (Linux or macOS): it opens each file relative \
         to its directory without following links, and checks the file it read"
    )
}

/// Scans the open assets directory for `wasmkeep dev`, leaving out (with a
/// warning) any file whose identity (device, inode) is one of `never`.
pub(crate) fn scan_dev_at_excluding(
    root: &std::fs::File,
    rules: Index,
    never: &[(u64, u64)],
) -> anyhow::Result<Scan> {
    scan_at_excluding(root, rules, never, true)
}

pub(crate) fn scan_at_excluding(
    root: &std::fs::File,
    rules: Index,
    never: &[(u64, u64)],
    dev: bool,
) -> anyhow::Result<Scan> {
    rules.validate_rules().map_err(anyhow::Error::msg)?;
    let mut found = Walk {
        confined: !dev,
        forbidden: never.to_vec(),
        ..Walk::default()
    };
    #[cfg(unix)]
    walk(root, "", &mut found)?;
    #[cfg(not(unix))]
    anyhow::bail!("safe dev asset scanning requires Unix");
    finish_scan(found, rules, dev)
}

fn finish_scan(mut found: Walk, mut rules: Index, dev: bool) -> anyhow::Result<Scan> {
    rules.files.clear();
    ensure!(
        dev || found.errors.is_empty(),
        "assets refused:\n{}",
        found.errors.join("\n")
    );
    found.warnings.append(&mut found.errors);
    let mut contents = BTreeMap::new();
    for (name, bytes) in &found.files {
        if [".br", ".gz"].iter().any(|ext| {
            name.strip_suffix(ext)
                .is_some_and(|base| found.files.contains_key(base))
        }) {
            continue;
        }
        let mut add = |bytes: Vec<u8>| {
            let hash = digest(&bytes);
            let size = bytes.len() as u64;
            contents.insert(hash.clone(), bytes);
            Content { digest: hash, size }
        };
        let (mime, compress) = content_type(name);
        let mut file = File {
            content_type: mime.into(),
            identity: add(bytes.clone()),
            br: None,
            gzip: None,
        };
        for (ext, is_br) in [("br", true), ("gz", false)].into_iter().filter(|_| !dev) {
            let variant = match found.files.get(&format!("{name}.{ext}")) {
                Some(compressed) => {
                    let reader: Box<dyn Read> = if is_br {
                        Box::new(brotli::Decompressor::new(compressed.as_slice(), 4096))
                    } else {
                        Box::new(flate2::read::MultiGzDecoder::new(compressed.as_slice()))
                    };
                    let mut decoded = Vec::new();
                    reader
                        .take(bytes.len() as u64 + 1)
                        .read_to_end(&mut decoded)
                        .with_context(|| format!("{name}.{ext}: invalid compressed variant"))?;
                    ensure!(
                        &decoded == bytes,
                        "{name}.{ext}: variant does not decompress to {name}"
                    );
                    Some(compressed.clone())
                }
                None if compress => {
                    let compressed = if is_br {
                        let mut out = Vec::new();
                        {
                            let mut writer = brotli::CompressorWriter::new(&mut out, 4096, 5, 22);
                            writer.write_all(bytes)?;
                        }
                        out
                    } else {
                        let mut writer = flate2::GzBuilder::new()
                            .mtime(0)
                            .write(Vec::new(), flate2::Compression::default());
                        writer.write_all(bytes)?;
                        writer.finish()?
                    };
                    (compressed.len() * 10 <= bytes.len() * 9).then_some(compressed)
                }
                None => None,
            };
            if is_br {
                file.br = variant.map(&mut add);
            } else {
                file.gzip = variant.map(&mut add);
            }
        }
        rules.files.insert(name.clone(), file);
    }
    if dev {
        rules.site.get_or_insert_default();
        rules.validate_rules().map_err(anyhow::Error::msg)?;
    }
    // A missing root index during a build must not end the dev session.
    if !dev {
        rules.validate().map_err(anyhow::Error::msg)?;
    } else if rules.bytes().len() > wasmkeep_server::assets::MAX_INDEX {
        found
            .warnings
            .push("assets index exceeds 8 MiB; no files served".into());
        rules.files.clear();
        contents.clear();
    }
    found.skipped.sort();
    found.warnings.sort();
    Ok(Scan {
        bundle: Bundle {
            index: rules,
            contents,
        },
        skipped: found.skipped,
        warnings: found.warnings,
    })
}

// Fixed deploy-time table; persisted types never depend on a later CLI.
fn content_type(name: &str) -> (&'static str, bool) {
    match name
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "html" | "htm" => ("text/html;charset=utf-8", true),
        "css" => ("text/css;charset=utf-8", true),
        "js" | "mjs" => ("text/javascript;charset=utf-8", true),
        "json" | "map" => ("application/json;charset=utf-8", true),
        "svg" => ("image/svg+xml;charset=utf-8", true),
        "xml" => ("application/xml;charset=utf-8", true),
        "txt" => ("text/plain;charset=utf-8", true),
        "wasm" => ("application/wasm", true),
        "png" => ("image/png", false),
        "jpg" | "jpeg" => ("image/jpeg", false),
        "gif" => ("image/gif", false),
        "webp" => ("image/webp", false),
        "avif" => ("image/avif", false),
        "ico" => ("image/x-icon", false),
        "woff" => ("font/woff", false),
        "woff2" => ("font/woff2", false),
        "pdf" => ("application/pdf", false),
        "zip" => ("application/zip", false),
        _ => ("application/octet-stream", false),
    }
}
#[cfg(test)]
#[path = "assets_tests.rs"]
mod tests;
