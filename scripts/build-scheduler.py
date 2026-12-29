#!/usr/bin/env python3
"""Refresh/check the embedded scheduler; never called by Cargo or at runtime."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parent.parent
GUEST = Path("crates/wasmkeep-server/components/scheduler")
TARGET = "wasm32-wasip2"
WASM_TOOLS_VERSION = "1.264.0"
# Cargo hashes the absolute path of a path dependency outside its workspace into
# every symbol, and the linker orders functions and strings by those symbols. So
# each build has its sources at one place, wherever the checkout is.
SOURCES = Path("/tmp/wasmkeep-scheduler-sources")
PROFILE = {
    "opt-level": "z", "debug": "0", "strip": "debuginfo", "lto": "fat",
    "codegen-units": "1", "panic": "abort", "incremental": "false",
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def inputs(root):
    files = [Path(p) for p in (
        "Cargo.toml", "rust-toolchain.toml", "scripts/build-scheduler.py",
        "crates/wasmkeep-sdk/Cargo.toml", str(GUEST / "Cargo.toml"),
        str(GUEST / "Cargo.lock"),
    )]
    for folder in (GUEST / "src", Path("crates/wasmkeep-sdk/src"),
                   Path("crates/wasmkeep-sdk/wit"), Path("crates/wasmkeep-wit/wit")):
        files.extend(p.relative_to(root) for p in (root / folder).rglob("*") if p.is_file())
    return {str(p): digest((root / p).read_bytes()) for p in sorted(files)}


def encoded(value):
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def verify(root):
    metadata = json.loads((root / GUEST / "artifact.json").read_bytes())
    if metadata["inputs"] != inputs(root):
        raise ValueError("scheduler inputs changed; run scripts/build-scheduler.py refresh")
    wasm = (root / GUEST / "wasmkeep_scheduler.wasm").read_bytes()
    if metadata["artifact"] != {"sha256": digest(wasm), "bytes": len(wasm)}:
        raise ValueError("scheduler artifact differs from its provenance; refresh it")
    return metadata


@contextlib.contextmanager
def at_one_place(root):
    """The inputs of this checkout, alone, at `SOURCES`. One build at a time."""
    SOURCES.mkdir(mode=0o700)  # refuses what is there, a link too
    try:
        for name in inputs(root):
            copy = SOURCES / name
            copy.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / name, copy)
        yield SOURCES
    finally:
        shutil.rmtree(SOURCES)


def build(root, target_dir, wasm_tools):
    try:
        with at_one_place(root) as sources:
            return build_at(sources, target_dir, wasm_tools)
    except FileExistsError as error:
        raise ValueError(f"{SOURCES} is there: another build runs, or one was cut off. "
                         "Remove it if none runs") from error


def build_at(root, target_dir, wasm_tools):
    tool_version = subprocess.check_output([wasm_tools, "--version"], text=True).split()
    if tool_version[:2] != ["wasm-tools", WASM_TOOLS_VERSION]:
        raise ValueError(f"scheduler packaging requires wasm-tools {WASM_TOOLS_VERSION}")
    toolchain = tomllib.loads((root / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("CARGO_PROFILE_") or key.endswith("RUSTFLAGS") or key in (
            "RUSTC", "RUSTDOC", "RUSTC_WORKSPACE_WRAPPER", "CARGO_BUILD_TARGET",
            "CARGO_BUILD_RUSTC", "CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER",
        ):
            del env[key]
    cargo_home = Path(env.get("CARGO_HOME", Path.home() / ".cargo")).resolve()
    env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join([
        f"--remap-path-prefix={root}=/wasmkeep",
        f"--remap-path-prefix={cargo_home}=/cargo",
        f"--remap-path-prefix={target_dir}=/target",
    ])
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env["CARGO_INCREMENTAL"] = "0"
    for name, value in PROFILE.items():
        env["CARGO_PROFILE_RELEASE_" + name.upper().replace("-", "_")] = value
    command = ["rustup", "run", toolchain, "cargo", "build", "--locked", "--release",
               "--target", TARGET, "--manifest-path", str(GUEST / "Cargo.toml"), "-j", "4"]
    subprocess.run(command, cwd=root, env=env, check=True)
    raw = target_dir / TARGET / "release/wasmkeep_scheduler.wasm"
    wasm = target_dir / "scheduler.wasm"
    subprocess.run([wasm_tools, "strip", "--all", str(raw), "-o", str(wasm)], check=True)
    subprocess.run([wasm_tools, "validate", str(wasm)], check=True)
    subprocess.run([wasm_tools, "component", "targets", "--world", "actor",
                    str(root / "crates/wasmkeep-wit/wit"), str(wasm)], check=True)
    data = wasm.read_bytes()
    rustc = subprocess.check_output(["rustup", "run", toolchain, "rustc", "--version"], text=True).strip()
    return data, {
        "format": 1, "target": TARGET, "rustc": rustc,
        "profile": PROFILE,
        "wasm_tools": WASM_TOOLS_VERSION, "transform": ["strip", "--all"],
        "path_remapping": {"checkout": "/wasmkeep", "cargo_home": "/cargo", "target": "/target"},
        "inputs": inputs(root), "artifact": {"sha256": digest(data), "bytes": len(data)},
    }


def collect_build_facts(root, wasm_tools):
    """Only selected tool/path facts, never the caller's environment."""
    toolchain = tomllib.loads((root / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    home = str(Path.home())

    def selected_output(command):
        return subprocess.check_output(command, text=True).strip().replace(home, "$HOME")

    cargo_home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    dependencies = json.loads(subprocess.check_output([
        "rustup", "run", toolchain, "cargo", "metadata", "--locked", "--offline",
        "--format-version", "1", "--filter-platform", TARGET,
        "--manifest-path", str(root / GUEST / "Cargo.toml"),
    ], text=True))
    registry_roots = sorted({str(Path(package["manifest_path"]).parent.parent).replace(home, "$HOME")
                             for package in dependencies["packages"]
                             if package.get("source") == "registry+https://github.com/rust-lang/crates.io-index"})
    return {
        "rustc": selected_output(["rustup", "run", toolchain, "rustc", "--version", "--verbose"]),
        "cargo": selected_output(["rustup", "run", toolchain, "cargo", "--version", "--verbose"]),
        "wasm_tools": selected_output([wasm_tools, "--version"]),
        "host": {"system": platform.system(), "machine": platform.machine()},
        "target": TARGET,
        "profile": PROFILE,
        "source_root": str(root).replace(home, "$HOME"),
        "cargo_home": str(cargo_home).replace(home, "$HOME"),
        "cargo_home_resolved": str(cargo_home.resolve()).replace(home, "$HOME"),
        "registry_source_roots": registry_roots,
    }


def check_rebuild(root, data, metadata, diagnostics=None, facts=None, wasm_tools="wasm-tools"):
    expected_data = (root / GUEST / "wasmkeep_scheduler.wasm").read_bytes()
    expected_metadata = (root / GUEST / "artifact.json").read_bytes()
    rebuilt_metadata = encoded(metadata)
    same_bytes = expected_data == data
    same_metadata = expected_metadata == rebuilt_metadata
    if same_bytes and same_metadata:
        return
    expected = json.loads(expected_metadata)
    changed = sorted(key for key in expected.keys() | metadata.keys()
                     if expected.get(key) != metadata.get(key))
    comparison = {
        "bytes_identical": same_bytes,
        "metadata_identical": same_metadata,
        "metadata_keys_differ": changed,
        "expected": {"sha256": digest(expected_data), "bytes": len(expected_data)},
        "rebuilt": {"sha256": digest(data), "bytes": len(data)},
    }
    detail = "component bytes identical" if same_bytes else (
        f"component bytes differ (expected {digest(expected_data)}, rebuilt {digest(data)})")
    detail += "; metadata identical" if same_metadata else (
        "; metadata differs: " + (", ".join(changed) or "serialization"))
    if diagnostics is not None:
        diagnostics.mkdir(parents=True, exist_ok=True)
        for name, contents in (
            ("expected.wasm", expected_data), ("rebuilt.wasm", data),
            ("expected.json", expected_metadata), ("rebuilt.json", rebuilt_metadata),
            ("comparison.json", encoded(comparison)),
        ):
            (diagnostics / name).write_bytes(contents)
        # Keep the differing outputs even if querying a diagnostic tool fails.
        if facts is None:
            try:
                facts = collect_build_facts(root, wasm_tools)
            except (OSError, subprocess.CalledProcessError, ValueError) as error:
                facts = {"collection_error": str(error).replace(str(Path.home()), "$HOME")}
        (diagnostics / "build-facts.json").write_bytes(encoded(facts))
        detail += f"; comparison saved in {diagnostics}"
    raise ValueError("scheduler rebuild differs: " + detail)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["refresh", "check", "inputs"])
    parser.add_argument("--source-root", type=Path, default=ROOT,
                        help="another checkout for a reproducibility comparison")
    parser.add_argument("--wasm-tools", default=os.environ.get("WASM_TOOLS", "wasm-tools"),
                        help=f"path to wasm-tools {WASM_TOOLS_VERSION}")
    parser.add_argument("--diagnostics-dir", type=Path,
                        help="on a check mismatch, retain expected/rebuilt bytes, provenance and selected build facts")
    args = parser.parse_args()
    root = args.source_root.resolve()
    if args.mode == "inputs":
        verify(root)
        print("scheduler artifact and source inputs match")
        return
    if args.mode == "check":
        verify(root)
    # An independent target avoids the native Cargo lock and never trusts stale
    # guest outputs. The caller may put TMPDIR on the project's build disk.
    with tempfile.TemporaryDirectory(prefix="wasmkeep-scheduler-") as scratch:
        data, metadata = build(root, Path(scratch), args.wasm_tools)
    artifact = root / GUEST / "wasmkeep_scheduler.wasm"
    provenance = root / GUEST / "artifact.json"
    if args.mode == "refresh":
        artifact.write_bytes(data)
        provenance.write_bytes(encoded(metadata))
        print(f"refreshed {artifact}: {len(data)} bytes, sha256 {digest(data)}")
    else:
        check_rebuild(root, data, metadata, args.diagnostics_dir, wasm_tools=args.wasm_tools)
        print(f"scheduler rebuild is identical: sha256 {digest(data)}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error)) from error
