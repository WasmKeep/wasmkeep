//! What a build needs of this machine: which tools, how old they may be, and what to type
//! when one is not there. One table for every language ([`TOOLS`]), and three steps of a
//! project that are easily left out ([`steps`]).
//!
//! It is asked after a build failed, never before one: a project that builds in its own way
//! is not held up. It runs a tool only to ask its version, and downloads nothing.

use std::ffi::OsString;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// A version, as far as it is compared.
type Version = (u32, u32, u32);

struct Tool {
    /// What people call it.
    name: &'static str,
    program: &'static str,
    /// A build that has one of these words uses it.
    used_by: &'static [&'static str],
    /// How to ask its version, and the oldest one that does, if that matters.
    least: Option<(&'static [&'static str], Version)>,
    /// What to type when it is not there or too old.
    get: Get,
}

enum Get {
    /// The same everywhere.
    Type(&'static str),
    /// A package of the system: its name for apt, dnf, pacman and apk, and what macOS has.
    Package([&'static str; 4], &'static str),
}

const RUSTUP: &str = "curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh";
const NODE: &str =
    "nvm install 22   # or see https://nodejs.org/en/download: a distribution's own is often older";
const PYTHON: Get = Get::Package(
    ["python3", "python3", "python", "python3"],
    "brew install python",
);

const TOOLS: &[Tool] = &[
    Tool {
        name: "Rust",
        program: "cargo",
        used_by: &["cargo"],
        least: Some((&["--version"], (1, 97, 0))),
        get: Get::Type(RUSTUP),
    },
    Tool {
        // Build scripts and macros are programs of this machine, whatever the target.
        name: "The C linker `cc`, which Rust needs,",
        program: "cc",
        used_by: &["cargo"],
        least: None,
        get: Get::Package(
            ["build-essential", "gcc", "base-devel", "build-base"],
            "xcode-select --install",
        ),
    },
    Tool {
        name: "Node.js",
        program: "node",
        used_by: &["npm", "npx", "node", "wasmkeep-ts"],
        least: Some((&["--version"], (22, 0, 0))),
        get: Get::Type(NODE),
    },
    Tool {
        name: "npm",
        program: "npm",
        used_by: &["npm"],
        least: None,
        get: Get::Package(["npm", "npm", "npm", "npm"], NODE),
    },
    Tool {
        name: "Python",
        program: "python3",
        used_by: &["python", "python3", "componentize-py"],
        least: Some((&["--version"], (3, 10, 0))),
        get: PYTHON,
    },
    Tool {
        // From 1.21 on Go fetches the version that go.mod asks for by itself.
        name: "Go",
        program: "go",
        used_by: &["go", "tinygo", "componentize-go"],
        least: Some((&["version"], (1, 21, 0))),
        get: Get::Type("see https://go.dev/dl/: 1.27.1 or later"),
    },
    Tool {
        name: "TinyGo",
        program: "tinygo",
        used_by: &["tinygo"],
        least: Some((&["version"], (0, 45, 0))),
        get: Get::Type("see https://tinygo.org/getting-started/install/"),
    },
    Tool {
        name: "componentize-go",
        program: "componentize-go",
        used_by: &["componentize-go"],
        least: None,
        get: Get::Type("go install github.com/bytecodealliance/componentize-go@v0.5.4"),
    },
    Tool {
        name: "Zig",
        program: "zig",
        used_by: &["zig"],
        least: Some((&["version"], (0, 17, 0))),
        get: Get::Type("see https://ziglang.org/download/, or pip install ziglang==0.17.1"),
    },
    Tool {
        name: "wasm-tools",
        program: "wasm-tools",
        used_by: &["wasm-tools"],
        least: None,
        get: Get::Type("cargo install wasm-tools --locked"),
    },
];

/// Where programs are looked for.
pub(crate) struct Machine {
    path: OsString,
}

impl Machine {
    pub(crate) fn this() -> Self {
        Self {
            path: std::env::var_os("PATH").unwrap_or_default(),
        }
    }

    fn find(&self, program: &str) -> Option<PathBuf> {
        std::env::split_paths(&self.path)
            .map(|dir| dir.join(program))
            .find(|file| runs(file))
    }

    /// What it prints; `None` if it is not there or fails.
    fn ask(&self, dir: &Path, program: &Path, args: &[&str]) -> Option<String> {
        let said = Command::new(program)
            .args(args)
            .current_dir(dir)
            .env("PATH", &self.path)
            // Asked for a version, neither goes to fetch another one of itself.
            .env("GOTOOLCHAIN", "local")
            .env("RUSTUP_AUTO_INSTALL", "0")
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .ok()?;
        let text = String::from_utf8_lossy(&said.stdout).into_owned();
        said.status.success().then_some(text)
    }

    /// The command that installs a package here.
    fn package(&self, names: [&str; 4], macos: &str) -> String {
        if cfg!(target_os = "macos") {
            return macos.to_owned();
        }
        let managers = [
            ("apt-get", "sudo apt install"),
            ("dnf", "sudo dnf install"),
            ("pacman", "sudo pacman -S"),
            ("apk", "sudo apk add"),
        ];
        let here = managers.iter().zip(names);
        here.filter(|((program, _), _)| self.find(program).is_some())
            .map(|((_, install), name)| format!("{install} {name}"))
            .next()
            .unwrap_or_else(|| format!("install {} with your system's packages", names[0]))
    }

    fn lacks(&self, dir: &Path, tool: &Tool) -> Option<Lack> {
        let typed = || match tool.get {
            Get::Type(text) => text.to_owned(),
            Get::Package(names, macos) => self.package(names, macos),
        };
        let Some(program) = self.find(tool.program) else {
            let what = match tool.least {
                Some((_, least)) => format!("{} is not installed ({})", tool.name, least_of(least)),
                None => format!("{} is not installed", tool.name),
            };
            return Some(Lack {
                what,
                typed: typed(),
            });
        };
        let (ask, least) = tool.least?;
        // One that does not say is not blamed.
        let found = version_in(&self.ask(dir, &program, ask)?)?;
        if found >= least {
            return None;
        }
        let (major, minor, patch) = found;
        let typed = if tool.program == "cargo" && self.find("rustup").is_some() {
            "rustup update".to_owned()
        } else {
            typed()
        };
        Some(Lack {
            what: format!(
                "{} is too old: {major}.{minor}.{patch} is here, and this needs {}",
                tool.name,
                least_of(least)
            ),
            typed,
        })
    }
}

fn least_of((major, minor, _): Version) -> String {
    match (major, minor) {
        (22, 0) => "22 or later".to_owned(),
        _ => format!("{major}.{minor} or later"),
    }
}

#[cfg(unix)]
fn runs(file: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::metadata(file).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn runs(file: &Path) -> bool {
    file.is_file()
}

/// The first `1.2` or `1.2.3` in a text: `go version go1.27.1 linux/amd64`, `v22.4.0`.
fn version_in(text: &str) -> Option<Version> {
    text.split(|c: char| !(c.is_ascii_digit() || c == '.'))
        .find_map(|word| {
            let mut parts = word.split('.').map(str::parse::<u32>);
            let (major, minor) = (parts.next()?.ok()?, parts.next()?.ok()?);
            Some((major, minor, parts.next().and_then(Result::ok).unwrap_or(0)))
        })
}

struct Lack {
    what: String,
    typed: String,
}

/// The words of a build: of its command, and of the shell scripts it runs.
fn words(dir: &Path, command: &str) -> Vec<String> {
    let of = |text: &str| -> Vec<String> {
        let code = text.lines().filter(|line| !line.trim().starts_with('#'));
        let code = code.collect::<Vec<_>>().join("\n");
        code.split(|c: char| !(c.is_ascii_alphanumeric() || "_-./".contains(c)))
            .filter(|word| !word.is_empty())
            .map(str::to_owned)
            .collect()
    };
    let mut all = of(command);
    let scripts = all.iter().filter(|word| {
        Path::new(word)
            .extension()
            .is_some_and(|extension| extension == "sh")
    });
    let scripts: Vec<String> = scripts
        .filter_map(|script| std::fs::read_to_string(dir.join(script)).ok())
        .collect();
    all.extend(scripts.iter().flat_map(|text| of(text)));
    all
}

/// The directory that a command begins in: `cd counter && ...`.
fn starts_in(dir: &Path, command: &str) -> PathBuf {
    let into = command
        .trim_start()
        .strip_prefix("cd ")
        .and_then(|rest| rest.split_once("&&"));
    into.map_or_else(|| dir.to_owned(), |(into, _)| dir.join(into.trim()))
}

/// Steps of a project that were never taken: `npm install`, the Python environment, the
/// WebAssembly target.
fn steps(machine: &Machine, dir: &Path, words: &[String]) -> Vec<Lack> {
    let uses = |word: &str| words.iter().any(|w| w == word);
    let mut lacks = Vec::new();
    if uses("cargo")
        && let Some(rustc) = machine.find("rustc")
    {
        let ask = ["--print", "target-libdir", "--target", "wasm32-wasip2"];
        let there = machine.ask(dir, &rustc, &ask);
        if there.is_some_and(|libs| !Path::new(libs.trim()).is_dir()) {
            lacks.push(Lack {
                what: "Rust has no wasm32-wasip2 target here".to_owned(),
                typed: "rustup target add wasm32-wasip2".to_owned(),
            });
        }
    }
    if let Ok(package) = std::fs::read_to_string(dir.join("package.json"))
        && ["npm", "npx", "node", "wasmkeep-ts"].into_iter().any(uses)
    {
        // Node looks in every directory above, too.
        let modules = |path: &str| dir.ancestors().any(|up| up.join(path).exists());
        let wants_ours = package.contains("wasmkeep-ts") || uses("wasmkeep-ts");
        let ours = modules("node_modules/.bin/wasmkeep-ts");
        if !modules("node_modules") && package.contains("ependencies\"") || wants_ours && !ours {
            lacks.push(Lack {
                what: format!(
                    "the packages of {} are not installed",
                    std::path::absolute(dir)
                        .unwrap_or_else(|_| dir.to_owned())
                        .components()
                        .as_path()
                        .display()
                ),
                typed: "npm install".to_owned(),
            });
        }
    }
    let environment = words.iter().find(|w| w.ends_with("/bin/python"));
    if let Some(python) = environment {
        const INSTALL: &str = ".venv/bin/pip install -r requirements.txt";
        let program = dir.join(python);
        let venv = python.trim_end_matches("/bin/python");
        if !runs(&program) {
            // Debian and Ubuntu keep a part of `venv` in a package of its own.
            let whole = machine.find("python3").is_none_or(|python3| {
                let ask = ["-c", "import venv, ensurepip"];
                machine.ask(dir, &python3, &ask).is_some()
            });
            if !whole {
                lacks.push(Lack {
                    what: "Python cannot make an environment here: its `venv` is not whole"
                        .to_owned(),
                    typed: machine.package(
                        ["python3-venv", "python3", "python", "python3"],
                        "brew install python",
                    ),
                });
            }
            lacks.push(Lack {
                what: format!("the Python environment {venv} was never made"),
                typed: format!(
                    "python3 -m venv {venv} && {}",
                    INSTALL.replace(".venv", venv)
                ),
            });
        } else if words.iter().any(|w| w == "wasmkeep")
            && machine
                .ask(dir, &program, &["-c", "import wasmkeep"])
                .is_none()
        {
            lacks.push(Lack {
                what: format!("the Python environment {venv} has no wasmkeep package"),
                typed: INSTALL.replace(".venv", venv),
            });
        }
    }
    lacks
}

/// A paragraph for each, or nothing.
fn told(lacks: &[Lack]) -> String {
    lacks.iter().fold(String::new(), |mut all, lack| {
        let _ = write!(all, "\n\n{}. Type:\n  {}", lack.what, lack.typed);
        all
    })
}

/// What a build that failed lacks here, to follow its error; empty if nothing is known.
pub(crate) fn after_failure(machine: &Machine, dir: &Path, command: &str) -> String {
    let dir = starts_in(dir, command);
    let words = words(&dir, command);
    // An environment has its own Python, and is asked for as a step.
    let used = |tool: &&Tool| {
        let named = |w: &String| tool.used_by.contains(&w.as_str());
        words.iter().any(named)
            || tool.program == "python3" && words.iter().any(|w| w.ends_with("/bin/python"))
    };
    let mut lacks: Vec<Lack> = TOOLS
        .iter()
        .filter(used)
        .filter_map(|tool| machine.lacks(&dir, tool))
        .collect();
    lacks.extend(steps(machine, &dir, &words));
    told(&lacks)
}

/// The tools that a new project's build will ask for and this machine does not have. Its
/// steps are not there yet, and `wasmkeep new` lists them itself.
pub(crate) fn before_the_first(machine: &Machine, dir: &Path, command: &str) -> String {
    let words = words(dir, command);
    let used = |tool: &&Tool| {
        words.iter().any(|w| {
            tool.used_by.contains(&w.as_str())
                || tool.program == "python3" && w.ends_with("/bin/python")
        })
    };
    let lacks: Vec<Lack> = TOOLS
        .iter()
        .filter(used)
        .filter_map(|tool| machine.lacks(dir, tool))
        .collect();
    told(&lacks)
}

#[cfg(all(test, unix))]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    /// A machine with these programs, each a script, and a project's directory.
    struct Case {
        dir: tempfile::TempDir,
        machine: Machine,
    }

    impl Case {
        fn with(programs: &[(&str, &str)]) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let case = Self {
                machine: Machine {
                    path: dir.path().join("bin").into(),
                },
                dir,
            };
            for (name, script) in programs {
                case.program(&format!("bin/{name}"), script);
            }
            std::fs::create_dir_all(case.project()).unwrap();
            case
        }

        fn project(&self) -> PathBuf {
            self.dir.path().join("p")
        }

        fn program(&self, path: &str, script: &str) {
            let file = self.dir.path().join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, format!("#!/bin/sh\n{script}\n")).unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        fn file(&self, path: &str, text: &str) {
            let file = self.project().join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, text).unwrap();
        }

        /// What is said of this build, without the blank line before it.
        fn said(&self, command: &str) -> String {
            let said = after_failure(&self.machine, &self.project(), command);
            said.trim_start().to_owned()
        }
    }

    const CARGO: &str = "cargo build --release --target wasm32-wasip2";
    /// A package's name differs on macOS.
    const LINUX: bool = !cfg!(target_os = "macos");

    /// Every line of the table: the tool is not there, and where it has a version, it is too
    /// old, and new enough. A line without a case fails.
    #[test]
    fn each_tool_says_what_it_lacks_and_what_to_type() {
        // The tool, a build that uses it, what its version says when old and when new.
        let cases: &[(&str, &str, &str, &str)] = &[
            (
                "cargo",
                CARGO,
                "cargo 1.84.0 (66221abde 2024-11-19)",
                "cargo 1.97.0 (x 2026-08-01)",
            ),
            ("cc", CARGO, "", ""),
            ("node", "npm run build:counter", "v18.19.0", "v22.0.0"),
            ("npm", "npm run build:counter", "", ""),
            (
                "python3",
                ".venv/bin/python -m wasmkeep build counter",
                "Python 3.9.2",
                "Python 3.10.0",
            ),
            (
                "go",
                "sh build.sh",
                "go version go1.19.8 linux/amd64",
                "go version go1.21.0 linux/amd64",
            ),
            (
                "tinygo",
                "sh build.sh",
                "tinygo version 0.39.0 linux/amd64 (using go version go1.25.0)",
                "tinygo version 0.45.0 linux/amd64 (using go version go1.27.1)",
            ),
            ("componentize-go", "componentize-go build -o a.wasm", "", ""),
            ("zig", "sh zig.sh", "0.13.0", "0.17.1"),
            ("wasm-tools", "sh zig.sh", "", ""),
        ];
        let covered: Vec<_> = cases.iter().map(|case| case.0).collect();
        let table: Vec<_> = TOOLS.iter().map(|tool| tool.program).collect();
        assert_eq!(covered, table);
        for (tool, (program, command, old, new)) in TOOLS.iter().zip(cases) {
            let said = |version: Option<&str>| {
                // All the others are there, and new.
                let others = cases.iter().filter(|case| case.0 != *program);
                let others = others.map(|case| (case.0, format!("echo '{}'", case.3)));
                let mut programs: Vec<_> = others.collect();
                programs.push(("apt-get", String::new()));
                programs.extend(version.map(|v| (*program, format!("echo '{v}'"))));
                let programs: Vec<_> = programs.iter().map(|(n, s)| (*n, s.as_str())).collect();
                let case = Case::with(&programs);
                case.file("build.sh", "# zig cc\ntinygo build -target=wasip2 .\n");
                case.file("zig.sh", "zig build-exe x\nwasm-tools component new x\n");
                case.file(".venv/bin/python", "");
                case.program("p/.venv/bin/python", "exit 0");
                case.said(command)
            };
            let missing = said(None);
            let typed = match tool.get {
                Get::Type(text) => text.to_owned(),
                Get::Package(names, _) if LINUX => format!("sudo apt install {}", names[0]),
                Get::Package(_, macos) => macos.to_owned(),
            };
            assert!(
                missing.starts_with(&format!("{} is not installed", tool.name)),
                "{missing}"
            );
            assert!(
                missing.ends_with(&format!(". Type:\n  {typed}")),
                "{missing}"
            );
            assert_eq!(
                missing.matches("Type:").count(),
                1,
                "nothing else: {missing}"
            );
            if let Some((_, least)) = tool.least {
                let too_old = said(Some(old));
                let (major, minor, patch) = version_in(old).unwrap();
                let want = format!(
                    "{} is too old: {major}.{minor}.{patch} is here, and this needs {}",
                    tool.name,
                    least_of(least)
                );
                assert_eq!(too_old, format!("{want}. Type:\n  {typed}"));
                assert_eq!(said(Some("no version")), "", "{program} is not blamed");
            }
            assert_eq!(said(Some(new)), "", "{program}");
        }
    }

    #[test]
    fn a_rust_of_rustups_is_updated_by_rustup() {
        let case = Case::with(&[("cargo", "echo cargo 1.90.0"), ("cc", ""), ("rustup", "")]);
        assert!(case.said(CARGO).ends_with("Type:\n  rustup update"));
    }

    #[test]
    fn a_target_that_was_never_added() {
        let case = Case::with(&[
            ("cargo", "echo cargo 1.99.0"),
            ("cc", ""),
            ("rustc", "[ \"$4\" = wasm32-wasip2 ] && echo /nowhere/lib"),
        ]);
        let want =
            "Rust has no wasm32-wasip2 target here. Type:\n  rustup target add wasm32-wasip2";
        assert_eq!(case.said(CARGO), want);
        case.program("bin/rustc", &format!("echo {}", case.dir.path().display()));
        assert_eq!(case.said(CARGO), "");
    }

    #[test]
    fn npm_install_that_was_never_run() {
        let case = Case::with(&[("node", "echo v22.1.0"), ("npm", "")]);
        case.file(
            "package.json",
            r#"{"scripts":{"b":"wasmkeep-ts build"},"dependencies":{}}"#,
        );
        let want = format!(
            "the packages of {} are not installed. Type:\n  npm install",
            case.project().display()
        );
        assert_eq!(case.said("npm run b"), want);
        // Run before the SDK was among them.
        case.file("node_modules/other/package.json", "{}");
        assert_eq!(case.said("npm run b"), want);
        case.file("node_modules/.bin/wasmkeep-ts", "");
        assert_eq!(case.said("npm run b"), "");
        // In a directory of its own, whose packages are above it, as in a workspace.
        case.file("web/package.json", r#"{"devDependencies":{"vite":"8"}}"#);
        assert_eq!(case.said("cd web && npm run build"), "");
        std::fs::remove_dir_all(case.project().join("node_modules")).unwrap();
        assert!(
            case.said("cd web && npm run build")
                .contains("/p/web are not installed")
        );
    }

    #[test]
    fn a_python_environment_that_was_never_made() {
        let build = ".venv/bin/python -m wasmkeep build counter -o counter.wasm";
        let case = Case::with(&[("python3", "echo Python 3.12.3"), ("apt-get", "")]);
        let make = "the Python environment .venv was never made. Type:\n  \
                    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt";
        assert_eq!(case.said(build), make);
        // Debian's, without python3-venv.
        let half = "[ \"$1\" = -c ] && exit 1; echo Python 3.12.3";
        case.program("bin/python3", half);
        let venv = if LINUX {
            "sudo apt install python3-venv"
        } else {
            "brew install python"
        };
        let want = format!(
            "Python cannot make an environment here: its `venv` is not whole. Type:\n  {venv}\n\n{make}"
        );
        assert_eq!(case.said(build), want);
        // Made, and nothing installed in it.
        case.program("p/.venv/bin/python", "exit 1");
        let want = "the Python environment .venv has no wasmkeep package. Type:\n  \
                    .venv/bin/pip install -r requirements.txt";
        assert_eq!(case.said(build), want);
        case.program("p/.venv/bin/python", "exit 0");
        assert_eq!(case.said(build), "");
    }

    #[test]
    fn a_package_has_its_name_in_each_system() {
        for (manager, typed) in [
            ("apt-get", "sudo apt install build-essential"),
            ("dnf", "sudo dnf install gcc"),
            ("pacman", "sudo pacman -S base-devel"),
            ("apk", "sudo apk add build-base"),
            (
                "other",
                "install build-essential with your system's packages",
            ),
        ] {
            let case = Case::with(&[("cargo", "echo cargo 1.99.0"), (manager, "")]);
            let typed = if LINUX {
                typed
            } else {
                "xcode-select --install"
            };
            assert!(
                case.said(CARGO).ends_with(&format!("\n  {typed}")),
                "{manager}"
            );
        }
    }

    #[test]
    fn a_build_of_its_own_is_left_alone() {
        assert_eq!(Case::with(&[]).said("make component"), "");
    }
}
