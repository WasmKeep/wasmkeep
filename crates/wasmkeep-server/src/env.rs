//! Configuration and secrets for actor classes: the `env` interface.
//!
//! The operator gives each class values in files on the node (`wasmkeep
//! serve --env CLASS=FILE`), read once at start. They sit over the deployed
//! configuration and the app's secrets from the bucket (ADR 0013, ADR 0016),
//! by name; they never come from the component, and are the same for every
//! actor of the class. Errors name the file and line, never a value: these
//! files hold secrets.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

/// One class's values.
pub type Vars = BTreeMap<String, String>;

/// Largest file accepted, in bytes.
pub const MAX_FILE: u64 = 1024 * 1024;
/// Longest name.
pub const MAX_NAME: usize = 128;

/// Every class's values. Classes without any get an empty set. Its `Debug`
/// shows how many values each class has, never a name or value.
#[derive(Clone, Default)]
pub struct ActorEnv {
    classes: HashMap<String, Arc<Vars>>,
    empty: Arc<Vars>,
}

impl std::fmt::Debug for ActorEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.summary()).finish()
    }
}

impl ActorEnv {
    /// Adds `vars` to `class`; a name set twice keeps the later value.
    pub fn extend(&mut self, class: &str, vars: Vars) {
        let entry = self.classes.entry(class.to_owned()).or_default();
        Arc::make_mut(entry).extend(vars);
    }

    /// The values of `class`.
    #[must_use]
    pub fn for_class(&self, class: &str) -> Arc<Vars> {
        self.classes
            .get(class)
            .map_or_else(|| Arc::clone(&self.empty), Arc::clone)
    }

    /// Classes with values, and how many each has (for the start-up log;
    /// names and values stay out of it).
    #[must_use]
    pub fn summary(&self) -> Vec<(String, usize)> {
        let mut out: Vec<_> = self
            .classes
            .iter()
            .map(|(c, v)| (c.clone(), v.len()))
            .collect();
        out.sort();
        out
    }
}

/// Reads an env file of configuration and secrets (`--env`,
/// `--front-env`). On Unix it is refused, as the secrets key is, if other
/// users can open it, if its group can write it, or if its group can read
/// it while it is the server's user's own file; see `open_to`.
/// So `0600` or `0400` the server's user's, or `0640` or `0440` another
/// user's (root's) with the server's group (the service then cannot rewrite
/// its own secrets). Symlinks are followed (the target's mode counts, as for a
/// mounted secret), a fifo or other non-file is refused before it is
/// opened, and the file is checked and read through one handle, so the
/// path cannot be swapped in between.
///
/// # Errors
/// The file cannot be read, is too large, is open to others, or has a
/// malformed line.
pub fn read_file(path: &Path) -> Result<Vars, String> {
    read(path, Check::Private).map(|(vars, _)| vars)
}

/// Reads `wasmkeep dev`'s local values (`[dev] env`, `.env.local`) as
/// [`read_file`] does, except on a filesystem that keeps no file modes
/// (`chmod` has no effect there): the file is read, with the warning
/// returned.
///
/// # Errors
/// As [`read_file`].
pub fn read_local_file(path: &Path) -> Result<(Vars, Option<String>), String> {
    read(path, Check::Local)
}

/// Reads a file of plain deployed configuration (`wasmkeep deploy
/// --config`, a project's `config`): the same format as [`read_file`], but
/// its mode is not checked, since it is stored in the clear by design.
///
/// # Errors
/// The file cannot be read, is too large, or has a malformed line.
pub fn read_config_file(path: &Path) -> Result<Vars, String> {
    read(path, Check::None).map(|(vars, _)| vars)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    None,
    Private,
    Local,
}

/// Who can open a file that should be private, with `mode` and owned by
/// `owner`, given to a server running as `euid`; `None` when it is private.
/// Its group may read it if it is another user's (root's, as a mounted
/// secret is): the server then cannot change it.
#[cfg_attr(not(unix), allow(dead_code))]
fn open_to(mode: u32, owner: u32, euid: u32) -> Option<String> {
    let shown = mode & 0o777;
    if mode & 0o007 != 0 {
        return Some(format!("other users can open it (mode {shown:o})"));
    }
    if mode & 0o020 != 0 {
        return Some(format!("its group can write it (mode {shown:o})"));
    }
    if mode & 0o040 != 0 && owner == euid && owner != 0 {
        return Some(format!(
            "its group can read it (mode {shown:o}) and it is the server's own file"
        ));
    }
    None
}

/// Checks who can open a file of connection URLs, which can hold passwords
/// (`--connection`, or `[dev] connections` when `dev`): the rule of
/// [`read_file`]. The warning to log, if any, for `dev`: that the file is
/// open but its filesystem keeps no file modes. Neither it nor an error
/// holds any of the file's content. What is not a regular file (a pipe) has
/// no mode to judge.
///
/// # Errors
/// The file is not private: who can open it, and how to fix it.
pub fn check_connection_file(
    file: &std::fs::File,
    path: &Path,
    dev: bool,
) -> Result<Option<String>, String> {
    let Some((who, fix)) = open_file(file, path, dev)? else {
        return Ok(None);
    };
    let shown = path.display();
    #[cfg(unix)]
    if dev {
        let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
        if !modes_kept(dir.unwrap_or(Path::new("."))) {
            return Ok(Some(format!(
                "{shown}: {who}; its filesystem keeps no file modes"
            )));
        }
    }
    Err(format!("{shown}: {who}; it can hold a password: {fix}"))
}

/// Refuses a private key's file (`--tls-key`) that is not private, by the same rule.
///
/// # Errors
/// The file is not private: who can open it, and how to fix it.
pub(crate) fn check_key_file(file: &std::fs::File, path: &Path) -> Result<(), String> {
    let shown = path.display();
    if let Some((who, fix)) = open_file(file, path, false)? {
        return Err(format!("{shown}: {who}; it holds a private key: {fix}"));
    }
    // A mounted key is root's. Another user's, that a group reads, is that user's to change.
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let meta = file.metadata().map_err(|e| format!("{shown}: {e}"))?;
        let (owner, euid) = (meta.uid(), rustix::process::geteuid().as_raw());
        if keyed_by_another(meta.permissions().mode(), owner, euid) {
            return Err(format!(
                "{shown}: it is another user's ({owner}), and its group can read it; it holds a \
                 private key: chown root {shown}"
            ));
        }
    }
    Ok(())
}

/// Whether a key's file is one that a user who is neither root nor the server gives out.
#[cfg_attr(not(unix), allow(dead_code))]
fn keyed_by_another(mode: u32, owner: u32, euid: u32) -> bool {
    owner != 0 && owner != euid && mode & 0o040 != 0
}

/// Refuses a folder of a private key in which others than its owner may put a file: one that
/// is root's or the server's, and that no other user, nor another group than the server's,
/// can write in.
///
/// # Errors
/// Who can, and how to fix it.
pub(crate) fn check_key_folder(folder: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let shown = folder.display();
        let meta = std::fs::metadata(folder).map_err(|e| format!("{shown}: {e}"))?;
        let euid = rustix::process::geteuid().as_raw();
        let egid = rustix::process::getegid().as_raw();
        let mode = meta.permissions().mode();
        if let Some(who) = folder_open_to(mode, (meta.uid(), meta.gid()), (euid, egid)) {
            return Err(format!(
                "{shown}: {who} (mode {:o}), so the private key in it can be exchanged: \
                 chmod go-w {shown}, and make it root's or the server's",
                mode & 0o1777
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = folder;
    Ok(())
}

/// Who can put a file in the place of one in a folder of `mode` and `owner` (user and
/// group), other than root and the server `is`.
#[cfg_attr(not(unix), allow(dead_code))]
fn folder_open_to(mode: u32, owner: (u32, u32), is: (u32, u32)) -> Option<&'static str> {
    // In such a folder (`/tmp`) each may change only his own files.
    let sticky = mode & 0o1000 != 0;
    if owner.0 != 0 && owner.0 != is.0 {
        Some("the folder is another user's")
    } else if !sticky && mode & 0o002 != 0 {
        Some("other users can write in the folder")
    } else if !sticky && mode & 0o020 != 0 && owner.1 != is.1 && owner.1 != 0 {
        Some("another group can write in the folder")
    } else {
        None
    }
}

/// A warning if a file of bucket credentials (`--to-env`, `--from-env`) is
/// not private, by the same rule; it is read all the same.
///
/// # Errors
/// The file's owner and mode cannot be read.
pub fn check_credentials_file(file: &std::fs::File, path: &Path) -> Result<Option<String>, String> {
    Ok(open_file(file, path, false)?.map(|(who, fix)| {
        format!(
            "{}: {who}; it can hold the bucket's credentials: {fix}",
            path.display()
        )
    }))
}

/// A warning if a file of an app's secrets (`secrets set --file`, `secrets
/// reset --from`) is not private, by the same rule; it is read all the same.
///
/// # Errors
/// The file's owner and mode cannot be read.
pub fn check_secrets_file(file: &std::fs::File, path: &Path) -> Result<Option<String>, String> {
    // Read by a command, not mounted for a server: as for `dev`.
    Ok(open_file(file, path, true)?
        .map(|(who, fix)| format!("{}: {who}; it holds secrets: {fix}", path.display())))
}

/// What makes the file of secrets at `path` private, for a server running
/// as `euid` and `egid`. A mounted secret is another user's (root's) and
/// cannot be changed from inside the container, so for a server (not
/// `dev`) the settings that mount it right are given too.
#[cfg(unix)]
fn private_fix(path: &Path, owner: u32, euid: u32, egid: u32, dev: bool) -> String {
    let shown = path.display();
    // `chmod 600` on another user's file would take it from the server.
    let (chmod, mounted) = if owner == euid {
        (
            format!("chmod 600 {shown}"),
            // A server running as root, in a container that does.
            (owner == 0).then(|| {
                "`defaultMode: 0400` in Kubernetes, or `mode: 0400` in Docker Swarm".to_owned()
            }),
        )
    } else {
        (
            format!("chmod 640 {shown}, with the server's group ({egid}) as its group"),
            Some(format!(
                "`defaultMode: 0440` and `fsGroup: {egid}` in Kubernetes, or `mode: 0440` and \
                 `gid: \"{egid}\"` in Docker Swarm"
            )),
        )
    };
    match mounted {
        Some(settings) if !dev => {
            format!("{chmod}; if it is a secret mounted in a container, set {settings}")
        }
        _ => chmod,
    }
}

/// Who can open `file`, which should be private, and how to fix it; `None`
/// when it is, or is not a regular file.
#[cfg(unix)]
fn open_file(
    file: &std::fs::File,
    path: &Path,
    dev: bool,
) -> Result<Option<(String, String)>, String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let meta = file
        .metadata()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if !meta.is_file() {
        return Ok(None);
    }
    let euid = rustix::process::geteuid().as_raw();
    let egid = rustix::process::getegid().as_raw();
    let owner = meta.uid();
    Ok(open_to(meta.permissions().mode(), owner, euid)
        .map(|who| (who, private_fix(path, owner, euid, egid, dev))))
}

#[cfg(not(unix))]
fn open_file(_: &std::fs::File, _: &Path, _: bool) -> Result<Option<(String, String)>, String> {
    Ok(None)
}

/// `refused` for local values: a warning instead when the filesystem keeps
/// no modes (`modes_kept` false).
#[cfg_attr(not(unix), allow(dead_code))]
fn local_verdict(refused: Result<(), String>, modes_kept: bool) -> Result<Option<String>, String> {
    match refused {
        Ok(()) => Ok(None),
        Err(why) if !modes_kept => Ok(Some(format!(
            "{why}; read anyway, since its filesystem keeps no file modes"
        ))),
        Err(why) => Err(why),
    }
}

/// Whether the filesystem holding `dir` keeps the modes files are created
/// with: a probe file made `0600` there, checked, then removed.
#[cfg(unix)]
fn modes_kept(dir: &Path) -> bool {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let probe = dir.join(format!(".wasmkeep-mode-probe-{}", std::process::id()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true).mode(0o600);
    let Ok(file) = options.open(&probe) else {
        // Cannot tell: keep the rule.
        return true;
    };
    let kept = file
        .metadata()
        .map(|m| m.permissions().mode() & 0o777 == 0o600)
        .unwrap_or(true);
    drop(file);
    let _ = std::fs::remove_file(&probe);
    kept
}

/// Read plain configuration from the handle already opened by a confined deploy.
///
/// # Errors
/// As for [`read_config_file`].
pub fn read_config_handle(file: std::fs::File, path: &Path) -> Result<Vars, String> {
    read_handle(file, path, Check::None).map(|(vars, _)| vars)
}

fn read(path: &Path, check: Check) -> Result<(Vars, Option<String>), String> {
    let shown = path.display();
    // Before opening: opening a fifo would block.
    let meta = std::fs::metadata(path).map_err(|e| format!("{shown}: {e}"))?;
    if !meta.is_file() {
        return Err(format!("{shown}: not a file"));
    }
    let file = std::fs::File::open(path).map_err(|e| format!("{shown}: {e}"))?;
    read_handle(file, path, check)
}

fn read_handle(
    file: std::fs::File,
    path: &Path,
    check: Check,
) -> Result<(Vars, Option<String>), String> {
    use std::io::Read as _;
    let shown = path.display();
    let meta = file.metadata().map_err(|e| format!("{shown}: {e}"))?;
    if !meta.is_file() {
        return Err(format!("{shown}: not a file"));
    }
    if meta.len() > MAX_FILE {
        return Err(format!("{shown}: larger than {MAX_FILE} bytes"));
    }
    let mut warning = None;
    if check != Check::None {
        let dev = check == Check::Local;
        let verdict = match open_file(&file, path, dev)? {
            None => Ok(()),
            Some((who, fix)) => Err(format!("{shown}: {who}; it may hold secrets: {fix}")),
        };
        #[cfg(unix)]
        if dev && verdict.is_err() {
            let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
            warning = local_verdict(verdict, modes_kept(dir.unwrap_or(Path::new("."))))?;
        } else {
            verdict?;
        }
        #[cfg(not(unix))]
        verdict?;
    }
    let mut text = String::new();
    file.take(MAX_FILE + 1)
        .read_to_string(&mut text)
        .map_err(|e| format!("{shown}: {e}"))?;
    if text.len() as u64 > MAX_FILE {
        return Err(format!("{shown}: larger than {MAX_FILE} bytes"));
    }
    let vars = parse(&text).map_err(|e| format!("{shown}:{e}"))?;
    refuse_host_names(&vars).map_err(|e| format!("{shown}: {e}"))?;
    Ok((vars, warning))
}

/// Parses `NAME=value` lines, as systemd's `EnvironmentFile=` and most
/// dotenv tools read them:
///
/// - blank lines and lines starting with `#` are skipped;
/// - an `export ` prefix is allowed;
/// - the name is `[A-Za-z_][A-Za-z0-9_]*`;
/// - the value runs to the end of the line, without surrounding spaces; one
///   pair of matching quotes around it (`"..."` or `'...'`) is removed, and
///   nothing inside is interpreted (no escapes, no `$VAR`);
/// - a name set twice keeps the later value.
///
/// # Errors
/// `"<line>: <problem>"` for the first malformed line. The message never
/// contains any part of the line, the name included: a misplaced `=` can
/// make a secret the name.
pub fn parse(text: &str) -> Result<Vars, String> {
    let mut vars = Vars::new();
    for (i, line) in text.lines().enumerate() {
        let n = i + 1;
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((name, value)) = line.split_once('=') else {
            return Err(format!("{n}: expected NAME=value"));
        };
        let name = name.trim();
        if !valid_name(name) {
            return Err(format!(
                "{n}: the name must be letters, digits and _, not starting with a digit, \
                 at most {MAX_NAME} characters"
            ));
        }
        let value = value.trim();
        let value = ['"', '\'']
            .iter()
            .find_map(|q| {
                value
                    .strip_prefix(*q)
                    .and_then(|v| v.strip_suffix(*q))
                    .filter(|_| value.len() >= 2)
            })
            .unwrap_or(value);
        if value.chars().any(|c| c.is_control() && c != '\t') {
            return Err(format!("{n}: control characters in the value"));
        }
        vars.insert(name.to_owned(), value.to_owned());
    }
    Ok(vars)
}

/// The names the host answers itself in `env.get` (ADR 0058, section 1.1):
/// all that start with this. Nothing given to an app may have one; one an
/// app has from before is never read.
pub const HOST_PREFIX: &str = "WASMKEEP_HOST_";

/// The running actor's incarnation.
pub const HOST_INCARNATION: &str = "WASMKEEP_HOST_INCARNATION";

/// Refuses values given to an app under a name of the host's
/// ([`HOST_PREFIX`]). Not part of [`parse`], which also reads back what was
/// stored before the prefix was reserved.
///
/// # Errors
/// What is wrong, without the name (a misplaced `=` can make a secret one).
pub fn refuse_host_names(vars: &Vars) -> Result<(), String> {
    if vars.keys().any(|n| n.starts_with(HOST_PREFIX)) {
        return Err(format!(
            "a name starts with {HOST_PREFIX}: those are the host's own, set by nobody"
        ));
    }
    Ok(())
}

/// Whether `name` may name a value: letters, digits and `_`, not
/// starting with a digit, at most [`MAX_NAME`] bytes.
pub fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= MAX_NAME
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_parse_as_systemd_and_dotenv_read_them() {
        let vars = parse(
            "# a comment\n\
             \n\
             PLAIN=value\n\
             export EXPORTED = spaced value \n\
             DOUBLE=\"quoted # not a comment\"\n\
             SINGLE='single'\n\
             EMPTY=\n\
             EQUALS=a=b=c\n\
             LONE=\"\n\
             PLAIN=later wins\n",
        )
        .unwrap();
        let get = |k: &str| vars.get(k).map(String::as_str);
        assert_eq!(get("PLAIN"), Some("later wins"));
        assert_eq!(get("EXPORTED"), Some("spaced value"));
        assert_eq!(get("DOUBLE"), Some("quoted # not a comment"));
        assert_eq!(get("SINGLE"), Some("single"));
        assert_eq!(get("EMPTY"), Some(""));
        assert_eq!(get("EQUALS"), Some("a=b=c"));
        assert_eq!(get("LONE"), Some("\""), "a lone quote is kept");
        assert_eq!(vars.len(), 7);
    }

    #[test]
    fn malformed_lines_are_refused_without_showing_the_value() {
        for (text, line) in [
            ("OK=1\nno equals sign here\n", "2:"),
            ("1ABC=secret-value\n", "1:"),
            ("A-B=secret-value\n", "1:"),
            ("=secret-value\n", "1:"),
            ("A=secret\u{7}value\n", "1:"),
            // A token that ends in its own padding.
            ("secretToken=\u{7}\n", "1:"),
        ] {
            let e = parse(text).unwrap_err();
            assert!(e.starts_with(line), "{e}");
            assert!(!e.contains("secret"), "the value leaked: {e}");
        }
        assert!(parse(&format!("{}=1", "A".repeat(MAX_NAME + 1))).is_err());
        assert!(parse(&format!("{}=1", "A".repeat(MAX_NAME))).is_ok());
    }

    /// The host's names are refused in what is given now, and still read
    /// where they were stored before (the host's own answer wins there).
    #[test]
    fn the_hosts_names_are_not_given_to_anyone() {
        let vars = parse("A=1\nWASMKEEP_HOST_INCARNATION=x.1\n").unwrap();
        let e = refuse_host_names(&vars).unwrap_err();
        assert!(e.contains(HOST_PREFIX) && !e.contains("INCARNATION"), "{e}");
        assert!(refuse_host_names(&parse("WASMKEEP_SHARD_HOLD=m\nHOST_X=1").unwrap()).is_ok());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("values");
        std::fs::write(&path, "WASMKEEP_HOST_ANY=1\n").unwrap();
        let e = read_config_file(&path).unwrap_err();
        assert!(e.contains(HOST_PREFIX), "{e}");
    }

    #[test]
    fn classes_see_only_their_own_values() {
        let mut env = ActorEnv::default();
        env.extend("hub", parse("TOKEN=a\nURL=u").unwrap());
        env.extend("hub", parse("TOKEN=b").unwrap());
        assert_eq!(env.for_class("hub").get("TOKEN").unwrap(), "b");
        assert_eq!(env.for_class("hub").get("URL").unwrap(), "u");
        assert!(env.for_class("monitor").is_empty());
        assert_eq!(env.summary(), vec![("hub".to_owned(), 2)]);
        let shown = format!("{env:?}");
        assert!(
            !shown.contains("TOKEN") && !shown.contains("URL"),
            "{shown}"
        );
    }

    /// Who may open a file of secrets: never other users, never its group
    /// for writing, its group for reading only when the file is root's (or
    /// another user's: a mounted secret with a group) rather than the
    /// server's own.
    #[test]
    fn the_mode_rule() {
        const ROOT: u32 = 0;
        const ME: u32 = 1000;
        const OTHER: u32 = 2000;
        for (mode, owner, euid) in [
            (0o600, ME, ME),
            (0o400, ME, ME),
            (0o640, ROOT, ME),
            (0o440, ROOT, ME),
            (0o640, OTHER, ME),
            (0o440, OTHER, ME),
            (0o640, ROOT, ROOT),
            (0o600, ROOT, ROOT),
        ] {
            assert!(
                open_to(mode, owner, euid).is_none(),
                "{mode:o} {owner} {euid}"
            );
        }
        for (mode, owner, euid) in [
            (0o640, ME, ME),
            (0o440, ME, ME),
            (0o604, ME, ME),
            (0o644, ROOT, ME),
            (0o601, ROOT, ME),
            (0o660, ROOT, ME),
            (0o620, ME, ME),
            (0o620, ROOT, ME),
            (0o666, OTHER, ME),
        ] {
            assert!(
                open_to(mode, owner, euid).is_some(),
                "{mode:o} {owner} {euid}"
            );
        }
    }

    /// A connection file others can open is refused, by its name, its mode
    /// and the fix; a file of bucket credentials is warned about. Neither
    /// text holds any of the content.
    #[cfg(unix)]
    #[test]
    fn connection_files_others_can_open_are_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("main.url");
        std::fs::write(&path, "postgres://zquser:zqpass@zqhost/zqdb\n").unwrap();
        let file = std::fs::File::open(&path).unwrap();
        let mut open = vec![0o644, 0o604, 0o620];
        if rustix::process::geteuid().as_raw() != 0 {
            open.push(0o640);
        }
        for dev in [false, true] {
            for mode in [0o600, 0o400] {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
                assert_eq!(check_connection_file(&file, &path, dev), Ok(None));
                assert_eq!(check_credentials_file(&file, &path), Ok(None));
            }
            for &mode in &open {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
                let refusal = check_connection_file(&file, &path, dev).unwrap_err();
                let warning = check_credentials_file(&file, &path).unwrap().unwrap();
                for text in [&refusal, &warning] {
                    assert!(
                        text.contains(&format!("chmod 600 {}", path.display()))
                            && text.contains(&format!("{mode:o}")),
                        "{text}"
                    );
                    // Not the path: the name of a temporary folder can have "zq" in it.
                    let said = text.replace(&path.display().to_string(), "");
                    assert!(!said.contains("zq") && !said.contains("postgres"), "{text}");
                }
            }
        }
    }

    /// The fix fits who owns the file: a mounted secret is root's, and only
    /// the settings that mount it can change its mode. What they give is
    /// accepted.
    #[cfg(unix)]
    #[test]
    fn the_fix_for_a_mounted_secret_is_how_it_is_mounted() {
        const SERVER: u32 = 65532;
        let path = Path::new("/run/secrets/main.url");
        // Kubernetes' and Swarm's defaults, then what the fix gives.
        assert!(open_to(0o644, 0, SERVER).is_some());
        assert!(open_to(0o444, 0, SERVER).is_some());
        assert!(open_to(0o440, 0, SERVER).is_none());
        let fix = private_fix(path, 0, SERVER, 65533, false);
        for part in [
            "chmod 640 /run/secrets/main.url, with the server's group (65533)",
            "`defaultMode: 0440` and `fsGroup: 65533` in Kubernetes",
            "`mode: 0440` and `gid: \"65533\"` in Docker Swarm",
        ] {
            assert!(fix.contains(part), "{fix}");
        }
        // A server that is root in its container.
        assert!(open_to(0o444, 0, 0).is_some());
        assert!(open_to(0o400, 0, 0).is_none());
        let fix = private_fix(path, 0, 0, 0, false);
        assert!(
            fix.contains("chmod 600 /run") && fix.contains("`defaultMode: 0400`"),
            "{fix}"
        );
        // The server's own file, and a workstation's: a chmod.
        for (owner, dev, chmod) in [
            (SERVER, false, "600"),
            (SERVER, true, "600"),
            (0, true, "640"),
        ] {
            let fix = private_fix(path, owner, SERVER, SERVER, dev);
            assert!(
                fix.contains(&format!("chmod {chmod}")) && !fix.contains("Kubernetes"),
                "{fix}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn files_others_can_open_are_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.env");
        std::fs::write(&path, "TOKEN=secret-value\n").unwrap();
        for mode in [0o600, 0o400] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let vars = read_file(&path).unwrap();
            assert_eq!(vars.get("TOKEN").unwrap(), "secret-value");
        }
        let mut refused = vec![0o604, 0o644, 0o620];
        // This test's files are its own user's: group read is refused
        // unless that user is root.
        if rustix::process::geteuid().as_raw() != 0 {
            refused.push(0o640);
        }
        for mode in refused {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let e = read_file(&path).unwrap_err();
            let fix = format!("chmod 600 {}", path.display());
            assert!(e.contains(&fix), "{mode:o}: {e}");
            assert!(!e.contains("secret-value"), "{e}");
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&path, "BAD LINE\n").unwrap();
        let e = read_file(&path).unwrap_err();
        assert!(e.ends_with(":1: expected NAME=value"), "{e}");
    }

    /// A fifo (or any other non-file) is refused before it is opened, so
    /// the start does not block on it.
    #[cfg(unix)]
    #[test]
    fn a_fifo_is_refused_without_blocking() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.env");
        // mkfifo(1), not rustix: rustix has no mknodat or mkfifoat on macOS.
        let made = std::process::Command::new("mkfifo")
            .args(["-m", "600"])
            .arg(&path)
            .status()
            .unwrap();
        assert!(made.success(), "mkfifo: {made}");
        let (done, result) = std::sync::mpsc::channel();
        let read = path.clone();
        std::thread::spawn(move || {
            let _ = done.send(read_file(&read));
        });
        let e = result
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("reading a fifo blocked")
            .unwrap_err();
        assert!(e.ends_with("not a file"), "{e}");
    }

    /// `wasmkeep dev`'s local values on a filesystem that keeps no modes
    /// (a mounted Windows drive, say) are read with a warning.
    #[test]
    fn local_values_where_modes_are_not_kept_warn() {
        let refused = Err("its group can read it".to_owned());
        assert!(local_verdict(refused.clone(), true).is_err());
        let warning = local_verdict(refused, false).unwrap().unwrap();
        assert!(warning.contains("keeps no file modes"), "{warning}");
        assert_eq!(local_verdict(Ok(()), true).unwrap(), None);
    }

    /// Deployed configuration is plain by design (it goes to the bucket in
    /// the clear): its files are not checked.
    #[cfg(unix)]
    /// Whose a private key and its folder may be, for a server of user 7 and group 8.
    #[test]
    fn a_key_and_its_folder_are_roots_or_the_servers() {
        for (mode, owner, other) in [
            (0o600, 7, false),
            (0o640, 0, false),
            (0o640, 9, true),
            (0o600, 9, false), // which cannot be read
        ] {
            assert_eq!(keyed_by_another(mode, owner, 7), other, "{mode:o} {owner}");
        }
        for (mode, owner, fine) in [
            (0o750, (0, 8), true),
            (0o755, (0, 0), true),
            (0o700, (7, 8), true),
            (0o775, (7, 8), true),
            (0o770, (0, 0), true),
            (0o1777, (0, 0), true),
            (0o777, (0, 0), false),
            (0o775, (0, 5), false),
            (0o755, (9, 9), false),
            (0o1777, (9, 9), false),
        ] {
            let open = folder_open_to(mode, owner, (7, 8));
            assert_eq!(open.is_none(), fine, "{mode:o} {owner:?}: {open:?}");
        }
    }

    #[test]
    fn config_files_may_be_shared() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.conf");
        std::fs::write(&path, "MODEL=small\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            read_config_file(&path).unwrap().get("MODEL").unwrap(),
            "small"
        );
    }
}
