#!/usr/bin/env python3
"""Opt-in TypeScript interoperability smoke; not a replacement for check.sh or CI."""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parent.parent
SDK = Path("sdks/typescript")
LOCK = SDK / "package-lock.json"
CASES = (
    ("wasmkeep-server", "languages", "typescript"),
    ("wasmkeep-server", "languages", "typescript_starlingmonkey"),
    ("wasmkeep-cli", "todo_front", "the_typescript_front_does_the_same"),
    ("wasmkeep-cli", "todo_front", "the_typescript_front_on_starlingmonkey_does_the_same"),
    ("wasmkeep-cli", "new_project", "a_typescript_actor_builds_and_dev_serves_it"),
    ("wasmkeep-cli", "new_project", "a_typescript_actor_with_a_front_builds_and_dev_serves_it"),
)
COMPONENTS = (
    ("actor", "quickjs", "examples/ts-counter", "counter.wasm"),
    ("actor", "starlingmonkey", "examples/ts-counter", "counter-starlingmonkey.wasm"),
    ("front", "quickjs", "examples/ts-todo-front", "front.wasm"),
    ("front", "starlingmonkey", "examples/ts-todo-front", "front-starlingmonkey.wasm"),
)
FILTER = " | ".join(
    f"(package(={package}) & binary(={binary}) & test(={test}))"
    for package, binary, test in CASES
)
SELECTION = [
    "--locked", "--profile", "default", "-p", "wasmkeep-server", "-p", "wasmkeep-cli",
    "--test", "languages", "--test", "todo_front", "--test", "new_project", "-E", FILTER,
]


class Failure(Exception):
    pass


class Interrupted(Failure):
    def __init__(self, signum):
        self.signum = signum
        super().__init__(f"interrupted by {signal.Signals(signum).name}")


def stop_command(process):
    """Bounded cleanup of this command's session, including surviving descendants."""
    cleanup = {"process_group": process.pid, "sent_term": False,
               "sent_second_term": False, "sent_kill": False}

    def send(signum):
        try:
            os.killpg(process.pid, signum)
            return True
        except ProcessLookupError:
            return False

    cleanup["sent_term"] = send(signal.SIGTERM)
    started = time.monotonic()
    deadline = started + 2
    while time.monotonic() < deadline:
        process.poll()  # Reap the leader even when a descendant still owns the group.
        if not send(0):
            break
        # The SDK CLI owns a detached compiler group. A second signal asks
        # its existing handler to kill that group before this leader is killed.
        if not cleanup["sent_second_term"] and time.monotonic() - started >= 1:
            cleanup["sent_second_term"] = send(signal.SIGTERM)
        time.sleep(0.05)
    else:
        cleanup["sent_kill"] = send(signal.SIGKILL)
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        cleanup["leader_did_not_exit_after_kill"] = True
    return cleanup


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def positive(value, name):
    if not re.fullmatch(r"[1-9][0-9]*", value):
        raise Failure(f"{name} must be a positive integer")
    return value


def selected_cases(inventory):
    """Check package, binary, test, filter status and ignored state, not just a count."""
    selected = []
    suites = inventory["rust-suites"]
    if not isinstance(suites, dict):
        raise Failure("nextest rust-suites is not an object")
    for suite in suites.values():
        for name, case in suite.get("testcases", {}).items():
            status = case["filter-match"]["status"]
            if status == "mismatch":
                continue
            if status != "matches":
                raise Failure(f"unknown nextest filter status: {status}")
            if suite["status"] != "listed" or case["ignored"] is not False:
                raise Failure(f"selected test is not runnable: {name}")
            selected.append((suite["package-name"], suite["binary-name"], name))
    if sorted(selected) != sorted(CASES):
        raise Failure(f"nextest selection differs from the six required cases: {selected}")
    return selected


class Lane:
    def __init__(self, output):
        self.output = output
        self.lock_digest = None
        self.interrupted_signal = None
        self.env = dict(os.environ)
        # Nested guest builds expect separate default targets, not one shared target.
        self.env.pop("CARGO_TARGET_DIR", None)
        self.result = {
            "status": "running", "started": now(), "repository": str(ROOT),
            "scope": "six-case interoperability smoke, not compiler coverage or gate equivalence",
            "does_not_replace": ["check.sh", "CI platform coverage", "dependency-delta review"],
            "commands": [], "artifacts": [], "expected_cases": CASES,
        }
        self.save()

    def save(self):
        write_json(self.output / "result.json", self.result)

    def interrupt(self, signum, _frame):
        # Do not raise between spawning and recording a child's pid. The wait
        # loop observes this flag; later signals cannot interrupt its cleanup.
        if self.interrupted_signal is None:
            self.interrupted_signal = signum

    def check_interrupted(self):
        if self.interrupted_signal is not None:
            raise Interrupted(self.interrupted_signal)

    def run(self, label, args, cwd=ROOT):
        self.check_interrupted()
        index = len(self.result["commands"]) + 1
        stdout = f"{index:02d}-{label}.stdout.log"
        stderr = f"{index:02d}-{label}.stderr.log"
        command = {"label": label, "argv": [str(a) for a in args], "cwd": str(cwd),
                   "started": now(), "stdout": stdout, "stderr": stderr}
        self.result["commands"].append(command)
        self.save()
        print(f"-- {label}", flush=True)
        process = None
        try:
            with (self.output / stdout).open("wb") as out, (self.output / stderr).open("wb") as err:
                process = subprocess.Popen(command["argv"], cwd=cwd, env=self.env,
                                           stdout=out, stderr=err, start_new_session=True)
                while True:
                    self.check_interrupted()
                    try:
                        process.wait(timeout=0.1)
                        break
                    except subprocess.TimeoutExpired:
                        pass
                self.check_interrupted()
            command["exit_code"] = process.returncode
        except Interrupted as error:
            command["interrupted_by"] = signal.Signals(error.signum).name
            if process is not None:
                command["cleanup"] = stop_command(process)
                command["exit_code"] = process.poll()
            raise
        except OSError as error:
            command["error"] = str(error)
            raise Failure(f"{label}: {error}") from error
        finally:
            command["finished"] = now()
            self.save()
        if process.returncode:
            raise Failure(f"{label} exited {process.returncode}; see {stderr} and {stdout}")
        if self.lock_digest is not None:
            lock = ROOT / LOCK
            if not lock.is_file() or sha256(lock) != self.lock_digest:
                if lock.is_file():
                    shutil.copy2(lock, self.output / "lockfile-drift.json")
                raise Failure(f"{label}: the exact SDK lockfile changed during validation")
        return (self.output / stdout).read_bytes()

    def sources(self, phase):
        names = self.run(f"source-files-{phase}",
                         ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"])
        rows = {}
        for name in sorted(set(os.fsdecode(names).split("\0")) - {""}):
            self.check_interrupted()
            path = ROOT / name
            if path.is_symlink():
                rows[name] = {"symlink": os.readlink(path)}
            elif path.is_file():
                rows[name] = {"sha256": sha256(path), "mode": stat.S_IMODE(path.stat().st_mode)}
            elif not path.exists():
                rows[name] = {"missing": True}
            else:
                raise Failure(f"unsupported source input: {name}")
        write_json(self.output / f"sources-{phase}.json", rows)
        return rows

    def component(self, world, engine, directory, filename):
        relative = Path(directory) / filename
        path = ROOT / relative
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise Failure(f"component output must be a regular file: {relative}")
        if path.exists():
            previous = self.output / "previous-artifacts" / relative
            previous.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), previous)
        # An absent destination proves this invocation produced the output; timestamps
        # or a successful command alone cannot establish freshness.
        self.run(f"build-{world}-{engine}", [
            "node", ROOT / SDK / "bin/wasmkeep-ts.mjs", "build", "src/index.ts",
            "--world", world, "--engine", engine, "-o", filename,
        ], ROOT / directory)
        if path.is_symlink() or not path.is_file() or path.stat().st_size <= 8:
            raise Failure(f"fresh nonempty component was not produced: {relative}")
        with path.open("rb") as stream:
            if stream.read(8) != b"\0asm\x0d\0\x01\0":
                raise Failure(f"output is not a WebAssembly component: {relative}")
        self.run(f"validate-{world}-{engine}", ["wasm-tools", "validate", path])
        self.run(f"wit-{world}-{engine}", ["wasm-tools", "component", "wit", path])
        self.result["artifacts"].append({
            "path": str(relative), "world": world, "engine": engine,
            "sha256": sha256(path), "bytes": path.stat().st_size,
            "fresh_output": True, "validated": True,
        })
        self.save()

    def execute(self):
        if not hasattr(os, "killpg"):
            raise Failure("this lane requires Unix process groups and Unix host tests")
        threads = positive(self.env.get("WASMKEEP_TEST_THREADS", "4"), "WASMKEEP_TEST_THREADS")
        jobs = positive(self.env.get("CARGO_BUILD_JOBS", "4"), "CARGO_BUILD_JOBS")
        self.env.update(WASMKEEP_TEST_THREADS=threads, CARGO_BUILD_JOBS=jobs,
                        WASMKEEP_REQUIRE_LANGS="1")
        self.result["environment"] = {
            "WASMKEEP_TEST_THREADS": threads, "CARGO_BUILD_JOBS": jobs,
            "WASMKEEP_REQUIRE_LANGS": "1", "CARGO_TARGET_DIR": None,
            "RUSTC_WRAPPER": self.env.get("RUSTC_WRAPPER"),
        }
        self.result["tools"] = {name: shutil.which(name, path=self.env.get("PATH"))
                                for name in ("git", "node", "npm", "bash", "cargo", "rustc", "wasm-tools")}
        self.result["head"] = self.run("head", ["git", "rev-parse", "HEAD"]).decode().strip()
        self.run("source-status", ["git", "status", "--porcelain=v1", "-z"])
        self.run("source-diff", ["git", "diff", "--binary", "HEAD"])
        before = self.sources("before")
        self.lock_digest = sha256(ROOT / LOCK)
        shutil.copy2(ROOT / LOCK, self.output / "lockfile-input.json")
        self.result["lockfile"] = {"path": str(LOCK), "sha256": self.lock_digest}
        self.save()
        for tool, args in (("node", ["--version"]), ("npm", ["--version"]),
                           ("rustc", ["--version"]), ("cargo", ["--version"]),
                           ("nextest", ["nextest", "--version"]),
                           ("wasm-tools", ["--version"])):
            self.run(f"version-{tool}", ["cargo" if tool == "nextest" else tool, *args])
        self.run("sdk-npm-ci", ["npm", "ci", "--no-audit", "--no-fund"], ROOT / SDK)
        self.run("sdk-installed-tree", ["npm", "ls", "--all", "--json"], ROOT / SDK)
        for script in ("build", "check", "test"):
            self.run(f"sdk-{script}", ["npm", "run", script], ROOT / SDK)
        self.run("sdk-audit", ["npm", "audit", "--json"], ROOT / SDK)
        # pack-test installs a tarball with consumer resolution. It complements,
        # but does not prove, the exact npm-ci dependency graph used above/below.
        self.run("pack-consumer", ["bash", ROOT / SDK / "scripts/pack-test.sh",
                                   self.output / "pack-consumer"])
        for spec in COMPONENTS:
            self.component(*spec)
        inventory = self.run("host-inventory", ["cargo", "nextest", "list", *SELECTION,
                                                "--message-format", "json"])
        try:
            self.result["selected_cases"] = selected_cases(json.loads(inventory))
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise Failure(f"unusable nextest inventory: {error}") from error
        self.save()
        self.run("host-tests", ["cargo", "nextest", "run", *SELECTION,
                                "--test-threads", threads, "--retries", "0"])
        if self.sources("after") != before:
            raise Failure("source inputs changed during validation; compare sources-before/after.json")
        for artifact in self.result["artifacts"]:
            if sha256(ROOT / artifact["path"]) != artifact["sha256"]:
                raise Failure(f"component changed during host tests: {artifact['path']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path,
                        help="new evidence directory outside the checkout (never removed on failure)")
    args = parser.parse_args()
    output = args.output.resolve()
    if output == ROOT or ROOT in output.parents:
        parser.error("--output must be outside the checkout (the pack consumer must be external)")
    try:
        output.mkdir(parents=True, exist_ok=False)
    except OSError as error:
        parser.error(f"cannot create new output directory: {error}")
    lane = Lane(output)
    code = 0
    handlers = {sig: signal.signal(sig, lane.interrupt) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        lane.execute()
        lane.check_interrupted()
        lane.result["status"] = "passed"
    except Interrupted as error:
        lane.result.update(status="interrupted", error=str(error),
                           signal=signal.Signals(error.signum).name)
        print(f"typescript-validation: {error}", file=sys.stderr)
        code = 128 + error.signum
    except (Failure, OSError, KeyboardInterrupt) as error:
        lane.result.update(status="failed", error=str(error) or "interrupted")
        print(f"typescript-validation: {lane.result['error']}", file=sys.stderr)
        code = 1
    finally:
        lane.result["finished"] = now()
        lane.save()
        for sig, handler in handlers.items():
            signal.signal(sig, handler)
        print(f"Evidence: {output}", flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
