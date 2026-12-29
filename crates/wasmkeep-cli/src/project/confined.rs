//! A deploy reads relative to the directory it opened the project in.
//! Keep that handle even if the directory is renamed during the deploy.

use super::*;
use anyhow::ensure;
use std::fs::File;
use std::io::Read as _;
use std::path::Component;

pub(crate) struct Root {
    dir: File,
    // Hold the files so their inode numbers cannot be reused during the scan.
    protected: Vec<Option<File>>,
}

#[cfg(unix)]
fn child(dir: &File, name: &std::ffi::OsStr) -> std::io::Result<File> {
    use rustix::fs::{Mode, OFlags, openat};
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    Ok(openat(dir, name, flags, Mode::empty())?.into())
}

#[cfg(not(unix))]
fn child(_: &File, _: &std::ffi::OsStr) -> std::io::Result<File> {
    Err(std::io::Error::other("--confined requires Unix"))
}

fn open(dir: &File, path: &Path) -> anyhow::Result<File> {
    ensure!(
        path.components()
            .all(|c| matches!(c, Component::CurDir | Component::Normal(_))),
        "--confined requires a relative path without ..: {}",
        path.display()
    );
    let mut file = dir.try_clone()?;
    for part in path.components() {
        if let Component::Normal(name) = part {
            file = child(&file, name)
                .with_context(|| format!("opening {} without following links", path.display()))?;
        }
    }
    Ok(file)
}

impl Root {
    pub(crate) fn load(path: Option<&Path>, app_only: bool) -> anyhow::Result<(Project, Self)> {
        let path = path.unwrap_or(Path::new(FILE_NAME));
        let (start, relative) = match path.strip_prefix("/") {
            Ok(rest) => ("/", rest),
            Err(_) => (".", path),
        };
        let mut dir = File::open(start)?;
        let mut shown = path.to_owned();
        let mut file = if let Some(name) = relative.file_name() {
            dir = open(&dir, relative.parent().unwrap_or(Path::new(".")))?;
            child(&dir, name)
                .with_context(|| format!("opening {} without following links", path.display()))?
        } else {
            open(&dir, relative)?
        };
        if file.metadata()?.is_dir() {
            dir = file;
            shown.push(FILE_NAME);
            file = open(&dir, Path::new(FILE_NAME))?;
        }
        ensure!(
            file.metadata()?.is_file(),
            "{}: not a regular file",
            shown.display()
        );
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        // Keep paths relative to the descriptor. Joining them to an absolute
        // project path would lose the distinction between relative and absolute.
        let mut project = parse_with(&text, Path::new(FILE_NAME), app_only)
            .map_err(anyhow::Error::msg)
            .with_context(|| format!("reading {}", shown.display()))?;
        project.path = shown;
        let mut root = Self {
            dir,
            protected: Vec::new(),
        };
        for path in never_published(&project) {
            root.protected.push(root.optional(path)?);
        }
        // Sources and dev data need not be in the artifact.
        for path in items(&project)
            .into_iter()
            .flat_map(|(_, item)| &item.watch)
            .chain(project.assets.iter().flat_map(|a| &a.watch))
            .chain(&project.dev.data_dir)
        {
            root.optional(path)?;
        }
        Ok((project, root))
    }

    fn optional(&self, path: &Path) -> anyhow::Result<Option<File>> {
        match open(&self.dir, path) {
            Ok(file) => Ok(Some(file)),
            Err(e)
                if e.downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn ids(&self) -> anyhow::Result<Vec<(u64, u64)>> {
        self.protected.iter().flatten().map(identity).collect()
    }

    // As in an ordinary asset scan, refuse a change to the identities
    // excluded from publication, including a file that just appeared.
    pub(crate) fn check_protected(&self, project: &Project) -> anyhow::Result<()> {
        for (path, held) in never_published(project).into_iter().zip(&self.protected) {
            let before = held.as_ref().map(identity).transpose()?;
            let after = self.optional(path)?.as_ref().map(identity).transpose()?;
            ensure!(
                before == after,
                "{}: [dev] file changed during deploy",
                path.display()
            );
        }
        Ok(())
    }

    pub(super) fn file(&self, path: &Path) -> anyhow::Result<File> {
        let file = open(&self.dir, path)?;
        ensure!(
            file.metadata()?.is_file(),
            "{}: not a regular file",
            path.display()
        );
        ensure!(
            !self.ids()?.contains(&identity(&file)?),
            "{}: cannot publish a [dev] file",
            path.display()
        );
        Ok(file)
    }

    pub(crate) fn scan(&self, assets: &Assets) -> anyhow::Result<crate::assets::Scan> {
        let dir = open(&self.dir, &assets.dir)?;
        ensure!(dir.metadata()?.is_dir(), "assets DIR must be a directory");
        crate::assets::scan_at_excluding(&dir, assets.rules.clone(), &self.ids()?, false)
    }
}

#[cfg(unix)]
fn identity(file: &File) -> anyhow::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = file.metadata()?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn identity(_: &File) -> anyhow::Result<(u64, u64)> {
    anyhow::bail!("--confined requires Unix")
}
