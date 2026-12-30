"""Check the two CI selections without building the workspace."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/next-release-suites.sh"


class Selection(unittest.TestCase):
    def run_script(self, version, *args):
        with tempfile.TemporaryDirectory() as tmp:
            cargo = Path(tmp) / "cargo"
            cargo.write_text('#!/bin/bash\nprintf "%s\\n" "$WASMKEEP_TEST_VERSION" "$@"\n')
            cargo.chmod(0o755)
            env = dict(PATH=tmp + os.pathsep + os.environ["PATH"],
                       NEXT_RELEASE_VERSION=version, WASMKEEP_TEST_THREADS="3")
            p = subprocess.run([SCRIPT, *args], env=env, text=True, capture_output=True)
            if p.returncode:
                raise ValueError(p.stderr)
            version, *command = p.stdout.splitlines()[1:]
            self.assertEqual(command[:3], ["nextest", "run", "--locked"])
            self.assertIn("wasmkeep-cluster/test-version", command)
            self.assertEqual(command[command.index("--test-threads") + 1], "3")
            return version, command

    def expected(self, step):
        text = (ROOT / "Cargo.toml").read_text().split("[workspace.package]")[1]
        major, minor = re.search(r'version = "(\d+)\.(\d+)\.', text).groups()
        return f"{major}.{int(minor) + step}.0"

    def test_next_stays_scoped(self):
        version, args = self.run_script("", "--profile", "pr", "--partition", "hash:2/6")
        self.assertEqual(version, self.expected(1))
        self.assertNotIn("--workspace", args)
        self.assertEqual(args[3:9], ["-p", "wasmkeep-cluster", "-p", "wasmkeep-server",
                                    "-p", "wasmkeep-cli"])
        self.assertEqual(args[11:17], ["--lib", "--bins", "--test", "cluster",
                                       "--test", "cluster_over_tls"])
        self.assertEqual(args[-4:], ["--profile", "pr", "--partition", "hash:2/6"])

    def test_after_next_has_no_target_filter(self):
        version, args = self.run_script("after-next", "--no-fail-fast", "--partition", "hash:1/10")
        self.assertEqual(version, self.expected(2))
        self.assertEqual(args[3:], ["--workspace", "--features", "wasmkeep-cluster/test-version",
                                    "--test-threads", "3", "--no-fail-fast", "--partition", "hash:1/10"])

    def test_explicit_selection_and_invalid_version(self):
        version, args = self.run_script("2.1.0", "--test=cluster")
        self.assertEqual(version, "2.1.0")
        self.assertNotIn("--lib", args)
        self.assertEqual(args[-1], "--test=cluster")
        with self.assertRaisesRegex(ValueError, "not X.Y.Z"):
            self.run_script("after")

    def test_nightly_reports_skipped_tests(self):
        text = (ROOT / ".github/workflows/nightly.yml").read_text()
        job = text.split("\n  after-next:\n")[1].split("\n  #")[0]
        self.assertLess(job.index("scripts/skips-here.sh"), job.index("scripts/next-release-suites.sh"))
        summary = job.split("run: |")[-1].replace("${{ matrix.shard }}", "3")
        with tempfile.TemporaryDirectory() as tmp:
            skips, report = Path(tmp) / "skips", Path(tmp) / "report"
            skips.write_text("1\tredis_cluster\tslots\tmissing\tcluster\n" * 2 + "2\tredis\tget\tthere\turl\n")
            subprocess.run(["bash", "-euo", "pipefail", "-c", summary], check=True, cwd=tmp,
                           env=dict(os.environ, WASMKEEP_SKIPS=str(skips), GITHUB_STEP_SUMMARY=str(report)))
            self.assertEqual(report.read_text().splitlines(), ["### Skipped tests in shard 3 (1)", "- redis_cluster slots"])

    def test_nightly_covers_every_partition_and_builds_all_guests(self):
        text = (ROOT / ".github/workflows/nightly.yml").read_text()
        job = text.split("\n  after-next:\n")[1].split("\n  #")[0]
        total = int(re.search(r'--partition hash:\$\{\{ matrix.shard \}\}/(\d+)', job)[1])
        shards = json.loads(re.search(r'shard: (\[.*\])', job)[1])
        self.assertEqual(shards, list(range(1, total + 1)))
        self.assertIn("NEXT_RELEASE_VERSION: after-next", job)
        self.assertIn("WASMKEEP_TEST_POSTGRES_URL", job)
        self.assertIn("WASMKEEP_TEST_REDIS_URL", job)
        self.assertIn("--no-fail-fast", job)
        self.assertIn("fail-fast: false", job)
        self.assertIn('build-test-guests.sh "$RUNNER_TEMP/test-guests"\n', job)
        self.assertIn("timeout-minutes: 60", job)
        self.assertNotIn("--profile pr", job)


if __name__ == "__main__":
    unittest.main()
