"""Run the opt-in lane with command stubs: no npm, Cargo or component builds."""

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest


SCRIPT = Path(__file__).with_name("typescript-validation.py")
EXPECTED = [
    ["wasmkeep-server", "languages", "typescript"],
    ["wasmkeep-server", "languages", "typescript_starlingmonkey"],
    ["wasmkeep-cli", "todo_front", "the_typescript_front_does_the_same"],
    ["wasmkeep-cli", "todo_front", "the_typescript_front_on_starlingmonkey_does_the_same"],
    ["wasmkeep-cli", "new_project", "a_typescript_actor_builds_and_dev_serves_it"],
    ["wasmkeep-cli", "new_project", "a_typescript_actor_with_a_front_builds_and_dev_serves_it"],
]
OUTPUTS = [
    "examples/ts-counter/counter.wasm",
    "examples/ts-counter/counter-starlingmonkey.wasm",
    "examples/ts-todo-front/front.wasm",
    "examples/ts-todo-front/front-starlingmonkey.wasm",
]
STUB = r'''#!PYTHON
import json, os, pathlib, signal, subprocess, sys, time
tool = pathlib.Path(sys.argv[0]).name
args = sys.argv[1:]
root = pathlib.Path(os.environ['STUB_ROOT'])
with open(os.environ['STUB_CALLS'], 'a') as log:
    log.write(json.dumps({'tool': tool, 'args': args, 'cwd': os.getcwd(),
                         'require_langs': os.environ.get('WASMKEEP_REQUIRE_LANGS'),
                         'target': os.environ.get('CARGO_TARGET_DIR'),
                         'threads': os.environ.get('WASMKEEP_TEST_THREADS'),
                         'jobs': os.environ.get('CARGO_BUILD_JOBS')}) + '\n')
if os.environ.get('FAIL_MATCH') and os.environ['FAIL_MATCH'] in tool + ' ' + ' '.join(args):
    print('injected command failure', file=sys.stderr)
    sys.exit(19)
if os.environ.get('LONG_MATCH') and os.environ['LONG_MATCH'] in tool + ' ' + ' '.join(args):
    detached = bool(os.environ.get('DETACHED_CHILD'))
    child = subprocess.Popen([sys.executable, '-c',
        'import os, pathlib, signal, time; '
        'signal.signal(signal.SIGTERM, signal.SIG_IGN); '
        'signal.signal(signal.SIGINT, signal.SIG_IGN); '
        'pathlib.Path(os.environ["LONG_READY"]).write_text("ready"); '
        'time.sleep(60)'], start_new_session=detached)
    if detached:
        terms = 0
        def forward_term(signum, frame):
            global terms
            terms += 1
            os.killpg(child.pid, signal.SIGTERM if terms == 1 else signal.SIGKILL)
            if terms > 1:
                child.wait(timeout=1)
                sys.exit(143)
        signal.signal(signal.SIGTERM, forward_term)
    pathlib.Path(os.environ['LONG_STATE']).write_text(json.dumps({'leader': os.getpid(), 'child': child.pid}))
    print('long command with child started', flush=True)
    # The leader exits on TERM; the child deliberately survives until group KILL.
    time.sleep(60)
if tool == 'git':
    if args[0] == 'rev-parse':
        print('1' * 40)
    elif args[0] == 'ls-files':
        sys.stdout.write('\0'.join(json.loads(os.environ['SOURCE_NAMES'])) + '\0')
elif tool == 'npm' and args == ['ci', '--no-audit', '--no-fund']:
    pathlib.Path('node_modules').mkdir(exist_ok=True)
    if os.environ.get('DRIFT_AT') == 'ci':
        pathlib.Path('package-lock.json').write_text('{"changed":true}\n')
elif tool == 'npm' and args == ['run', 'build'] and os.environ.get('DRIFT_AT') == 'build':
    pathlib.Path('package-lock.json').write_text('{"changed":true}\n')
elif tool == 'node' and 'build' in args:
    output = pathlib.Path(args[args.index('-o') + 1])
    if os.environ.get('MISSING_OUTPUT') == output.name:
        sys.exit(0)
    if os.environ.get('EMPTY_OUTPUT') == output.name:
        output.write_bytes(b'')
    elif os.environ.get('MODULE_OUTPUT') == output.name:
        output.write_bytes(b'\0asm\x01\0\0\0module')
    else:
        output.write_bytes(b'\0asm\x0d\0\x01\0' + output.name.encode())
elif tool == 'cargo' and args[:2] == ['nextest', 'list']:
    variant = os.environ.get('INVENTORY', '')
    cases = json.loads(os.environ['EXPECTED_CASES'])
    if variant == 'missing': cases.pop()
    if variant == 'empty': cases = []
    if variant == 'extra': cases.append(['wasmkeep-cli', 'todo_front', 'unexpected_case'])
    if variant == 'wrong-package': cases[0][0] = 'wrong-package'
    if variant == 'malformed':
        print('not json'); sys.exit(0)
    if variant == 'invalid-schema':
        print(json.dumps({'rust-suites': {'broken-suite': []}})); sys.exit(0)
    suites = {}
    for package, binary, name in cases:
        suite = suites.setdefault(package + '::' + binary, {'package-name': package,
            'binary-name': binary, 'status': 'listed', 'testcases': {}})
        suite['testcases'][name] = {'ignored': variant == 'ignored',
                                  'filter-match': {'status': 'matches'}}
    print(json.dumps({'rust-suites': suites}))
elif tool == 'cargo' and args[:2] == ['nextest', 'run']:
    if os.environ.get('MUTATE_SOURCE'):
        (root / 'examples/ts-counter/src/index.ts').write_text('// changed during execution\n')
    if os.environ.get('MUTATE_ARTIFACT'):
        (root / 'examples/ts-counter/counter.wasm').write_bytes(b'changed during execution')
else:
    print(tool + ' stub version/result')
'''


class ValidationLane(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.repo = self.base / "checkout"
        self.repo.mkdir()
        (self.repo / "scripts").mkdir()
        shutil.copy2(SCRIPT, self.repo / "scripts/typescript-validation.py")
        inputs = {
            "Cargo.toml": "[workspace]\n",
            "sdks/typescript/package-lock.json": '{"lockfileVersion":3}\n',
            "sdks/typescript/package.json": '{"name":"@wasmkeep/sdk"}\n',
            "sdks/typescript/bin/wasmkeep-ts.mjs": "// stubbed compiler entry\n",
            "sdks/typescript/scripts/pack-test.sh": "# stubbed external consumer\n",
            "examples/ts-counter/src/index.ts": "// actor\n",
            "examples/ts-todo-front/src/index.ts": "// front\n",
        }
        for name, content in inputs.items():
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        self.bin = self.base / "bin"
        self.bin.mkdir()
        for name in ("git", "npm", "node", "cargo", "rustc", "wasm-tools", "bash"):
            path = self.bin / name
            path.write_text(STUB.replace("#!PYTHON", "#!" + sys.executable, 1))
            path.chmod(0o755)
        self.output = self.base / "evidence"
        self.calls_file = self.base / "calls.jsonl"
        self.env = dict(os.environ)
        for name in ("WASMKEEP_TEST_THREADS", "CARGO_BUILD_JOBS", "FAIL_MATCH", "DRIFT_AT",
                     "MISSING_OUTPUT", "EMPTY_OUTPUT", "MODULE_OUTPUT", "INVENTORY",
                     "MUTATE_SOURCE", "MUTATE_ARTIFACT", "LONG_MATCH", "LONG_STATE", "LONG_READY",
                     "DETACHED_CHILD"):
            self.env.pop(name, None)
        self.env.update(
            PATH=str(self.bin) + os.pathsep + os.environ["PATH"],
            STUB_ROOT=str(self.repo), STUB_CALLS=str(self.calls_file),
            SOURCE_NAMES=json.dumps(list(inputs)), EXPECTED_CASES=json.dumps(EXPECTED),
            CARGO_TARGET_DIR="/must-not-be-used", WASMKEEP_REQUIRE_LANGS="0",
        )

    def run_lane(self, **env):
        return subprocess.run(
            [sys.executable, self.repo / "scripts/typescript-validation.py",
             "--output", self.output], env={**self.env, **env},
            cwd=self.repo, capture_output=True, text=True,
        )

    def calls(self):
        return [json.loads(line) for line in self.calls_file.read_text().splitlines()]

    def result(self):
        return json.loads((self.output / "result.json").read_text())

    def test_exact_lock_four_components_and_six_real_host_cases(self):
        # An existing installation is not accepted as a substitute for npm ci.
        (self.repo / "sdks/typescript/node_modules").mkdir()
        run = self.run_lane()
        self.assertEqual(run.returncode, 0, run.stderr)
        result = self.result()
        self.assertEqual(result["status"], "passed")
        self.assertEqual(sorted(result["selected_cases"]), sorted(EXPECTED))
        self.assertEqual({a["path"] for a in result["artifacts"]}, set(OUTPUTS))
        self.assertEqual({(a["world"], a["engine"]) for a in result["artifacts"]},
                         {(w, e) for w in ("actor", "front") for e in ("quickjs", "starlingmonkey")})
        calls = self.calls()
        npm = [c["args"] for c in calls if c["tool"] == "npm"]
        self.assertEqual(npm, [["--version"], ["ci", "--no-audit", "--no-fund"],
                              ["ls", "--all", "--json"], ["run", "build"],
                              ["run", "check"], ["run", "test"], ["audit", "--json"]])
        builds = [c for c in calls if c["tool"] == "node" and "build" in c["args"]]
        self.assertEqual(len(builds), 4)
        for build in builds:
            self.assertEqual(build["args"][0], str(self.repo / "sdks/typescript/bin/wasmkeep-ts.mjs"))
        self.assertEqual(len([c for c in calls if c["tool"] == "bash"]), 1)
        self.assertEqual(len([c for c in calls if c["tool"] == "wasm-tools"
                              and c["args"][0] == "validate"]), 4)
        host = [c for c in calls if c["tool"] == "cargo" and c["args"][:1] == ["nextest"]
                and c["args"][1] in ("list", "run")]
        self.assertEqual([c["args"][1] for c in host], ["list", "run"])
        filters = [c["args"][c["args"].index("-E") + 1] for c in host]
        self.assertEqual(filters[0], filters[1])
        for package, binary, test in EXPECTED:
            self.assertIn(f"(package(={package}) & binary(={binary}) & test(={test}))", filters[0])
        self.assertEqual(filters[0].count("test(="), 6)
        self.assertIn("--test-threads", host[-1]["args"])
        for call in calls:
            self.assertEqual(call["require_langs"], "1")
            self.assertIsNone(call["target"])
            self.assertEqual(call["threads"], "4")
            self.assertEqual(call["jobs"], "4")
        self.assertTrue((self.output / "lockfile-input.json").is_file())
        self.assertTrue((self.output / "sources-before.json").is_file())

    def test_stale_output_is_archived_and_no_output_is_a_failure(self):
        stale = self.repo / OUTPUTS[0]
        stale.write_bytes(b"old component")
        run = self.run_lane(MISSING_OUTPUT=stale.name)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("fresh nonempty component", self.result()["error"])
        self.assertFalse(stale.exists())
        self.assertEqual((self.output / "previous-artifacts" / OUTPUTS[0]).read_bytes(), b"old component")
        self.assertFalse(any(c["args"][:2] == ["nextest", "run"] for c in self.calls()))

    def test_existing_symlink_output_is_rejected_without_touching_target(self):
        target = self.base / "user-file"
        target.write_bytes(b"keep")
        (self.repo / OUTPUTS[0]).symlink_to(target)
        run = self.run_lane()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("regular file", self.result()["error"])
        self.assertEqual(target.read_bytes(), b"keep")
        self.assertTrue((self.repo / OUTPUTS[0]).is_symlink())

    def test_existing_directory_output_is_rejected(self):
        (self.repo / OUTPUTS[0]).mkdir()
        self.assertNotEqual(self.run_lane().returncode, 0)
        self.assertIn("regular file", self.result()["error"])

    def test_missing_empty_or_core_module_output_fails(self):
        for variable in ("MISSING_OUTPUT", "EMPTY_OUTPUT", "MODULE_OUTPUT"):
            with self.subTest(variable=variable):
                self.output = self.base / variable
                run = self.run_lane(**{variable: "counter.wasm"})
                self.assertNotEqual(run.returncode, 0)
                self.assertEqual(self.result()["status"], "failed")

    def test_every_engine_world_output_is_required(self):
        for index, output in enumerate(OUTPUTS):
            with self.subTest(output=output):
                self.output = self.base / f"missing-component-{index}"
                run = self.run_lane(MISSING_OUTPUT=Path(output).name)
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("fresh nonempty component", self.result()["error"])

    def test_lockfile_drift_stops_before_components_or_host(self):
        lock = self.repo / "sdks/typescript/package-lock.json"
        original = lock.read_bytes()
        for phase in ("ci", "build"):
            with self.subTest(phase=phase):
                self.output = self.base / phase
                lock.write_bytes(original)
                run = self.run_lane(DRIFT_AT=phase)
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("exact SDK lockfile changed", self.result()["error"])
                self.assertEqual((self.output / "lockfile-input.json").read_bytes(), original)
                self.assertTrue((self.output / "lockfile-drift.json").is_file())
                self.assertFalse(any(c["label"] == "host-tests" for c in self.result()["commands"]))

    def test_missing_extra_ignored_wrong_or_empty_inventory_fails_closed(self):
        for variant in ("missing", "extra", "ignored", "wrong-package", "empty", "malformed",
                        "invalid-schema"):
            with self.subTest(variant=variant):
                self.output = self.base / variant
                run = self.run_lane(INVENTORY=variant)
                self.assertNotEqual(run.returncode, 0)
                self.assertEqual(self.result()["status"], "failed")
                self.assertFalse(any(c["label"] == "host-tests" for c in self.result()["commands"]))

    def test_install_build_pack_validation_inventory_and_host_failures_are_preserved(self):
        for index, match in enumerate(("npm ci", "npm run build", "npm run check", "npm run test",
                                       "npm audit", "bash ", "wasmkeep-ts.mjs build",
                                       "wasm-tools validate", "wasm-tools component wit",
                                       "cargo nextest list", "cargo nextest run")):
            with self.subTest(match=match):
                self.output = self.base / f"failure-{index}"
                run = self.run_lane(FAIL_MATCH=match)
                self.assertNotEqual(run.returncode, 0)
                result = self.result()
                self.assertEqual(result["status"], "failed")
                last = result["commands"][-1]
                self.assertEqual(last["exit_code"], 19)
                self.assertIn("injected command failure", (self.output / last["stderr"]).read_text())

    def test_positive_thread_cap_is_preserved(self):
        self.assertEqual(self.run_lane(WASMKEEP_TEST_THREADS="2", CARGO_BUILD_JOBS="3").returncode, 0)
        host = next(c for c in self.calls() if c["args"][:2] == ["nextest", "run"])
        self.assertEqual(host["args"][host["args"].index("--test-threads") + 1], "2")
        self.assertEqual(host["jobs"], "3")

    def test_source_or_artifact_changes_during_host_execution_fail(self):
        for variable, expected in (("MUTATE_SOURCE", "source inputs changed"),
                                   ("MUTATE_ARTIFACT", "component changed")):
            with self.subTest(variable=variable):
                self.output = self.base / variable
                self.assertNotEqual(self.run_lane(**{variable: "1"}).returncode, 0)
                self.assertIn(expected, self.result()["error"])
                self.assertTrue((self.output / "sources-after.json").is_file())

    def test_invalid_thread_caps_fail_before_commands(self):
        for value in ("", "0", "01", "-1", "1.5", "two"):
            with self.subTest(value=value):
                self.output = self.base / f"bad-threads-{value}"
                self.assertNotEqual(self.run_lane(WASMKEEP_TEST_THREADS=value).returncode, 0)
                self.assertIn("positive integer", self.result()["error"])
                self.assertEqual(self.result()["commands"], [])

    def test_requires_a_new_external_output_directory(self):
        self.output.mkdir()
        sentinel = self.output / "keep"
        sentinel.write_text("keep")
        self.assertNotEqual(self.run_lane().returncode, 0)
        self.assertEqual(sentinel.read_text(), "keep")
        self.output = self.repo / "evidence"
        self.assertNotEqual(self.run_lane().returncode, 0)
        self.assertFalse(self.output.exists())

    @unittest.skipUnless(sys.platform.startswith("linux"), "uses /proc to distinguish exited zombies")
    def test_cancellation_stops_owned_descendants_and_preserves_unrelated_process(self):
        def running(pid):
            try:
                state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
                return state not in ("Z", "X")
            except FileNotFoundError:
                return False

        for signum, detached in ((signal.SIGINT, False), (signal.SIGTERM, False),
                                 (signal.SIGTERM, True)):
            with self.subTest(signal=signum, detached=detached):
                suffix = f"{signum}-{detached}"
                self.output = self.base / f"cancel-{suffix}"
                state_file = self.base / f"processes-{suffix}.json"
                ready_file = self.base / f"child-ready-{suffix}"
                sentinel = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"],
                                            start_new_session=True)
                runner = subprocess.Popen(
                    [sys.executable, self.repo / "scripts/typescript-validation.py",
                     "--output", self.output], cwd=self.repo, start_new_session=True,
                    env={**self.env, "LONG_MATCH": "npm ci", "LONG_STATE": str(state_file),
                         "LONG_READY": str(ready_file), "DETACHED_CHILD": "1" if detached else ""},
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                owned = None
                try:
                    deadline = time.monotonic() + 5
                    while not (state_file.exists() and ready_file.exists()):
                        self.assertIsNone(runner.poll(), "runner stopped before long-command fixture")
                        self.assertLess(time.monotonic(), deadline, "long-command fixture did not start")
                        time.sleep(0.02)
                    owned = json.loads(state_file.read_text())
                    self.assertTrue(running(owned["child"]))
                    started = time.monotonic()
                    runner.send_signal(signum)  # Parent-only cancellation, not terminal group delivery.
                    stdout, stderr = runner.communicate(timeout=8)
                    self.assertEqual(runner.returncode, 128 + signum, (stdout, stderr))
                    self.assertLess(time.monotonic() - started, 8)
                    result = self.result()
                    self.assertEqual(result["status"], "interrupted")
                    self.assertEqual(result["signal"], signal.Signals(signum).name)
                    self.assertIn("finished", result)
                    last = result["commands"][-1]
                    self.assertEqual(last["label"], "sdk-npm-ci")
                    self.assertEqual(last["cleanup"]["process_group"], owned["leader"])
                    self.assertTrue(last["cleanup"]["sent_second_term"])
                    if not detached:
                        self.assertTrue(last["cleanup"]["sent_kill"])
                    self.assertIn("long command with child started", (self.output / last["stdout"]).read_text())
                    deadline = time.monotonic() + 1
                    while running(owned["leader"]) or running(owned["child"]):
                        self.assertLess(time.monotonic(), deadline, "owned process survived cleanup")
                        time.sleep(0.02)
                    self.assertIsNone(sentinel.poll(), "unrelated sentinel was stopped")
                finally:
                    if owned is not None:
                        for group in [owned["leader"]] + ([owned["child"]] if detached else []):
                            try:
                                os.killpg(group, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                    if runner.poll() is None:
                        runner.kill()
                    runner.communicate(timeout=2)
                    sentinel.terminate()
                    sentinel.wait(timeout=2)


if __name__ == "__main__":
    unittest.main()
