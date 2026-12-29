#!/usr/bin/env python3
"""Focused packaging regressions; no compiler or network needed."""
import copy
import importlib.util
import json
import os
import re
import subprocess
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent


def module(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


builder = module("build-scheduler")
sbom = module("scheduler-sbom")


class Packaging(unittest.TestCase):
    def test_changed_guest_source_or_bytes_cannot_pass_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata = json.loads((ROOT / builder.GUEST / "artifact.json").read_bytes())
            for name in metadata["inputs"]:
                out = root / name
                out.parent.mkdir(parents=True, exist_ok=True)
                out.write_bytes((ROOT / name).read_bytes())
            for name in ("artifact.json", "wasmkeep_scheduler.wasm"):
                (root / builder.GUEST / name).write_bytes((ROOT / builder.GUEST / name).read_bytes())
            builder.verify(root)
            source = root / builder.GUEST / "src/lib.rs"
            source.write_bytes(source.read_bytes() + b"\n// changed\n")
            with self.assertRaisesRegex(ValueError, "inputs changed"):
                builder.verify(root)
            source.write_bytes((ROOT / builder.GUEST / "src/lib.rs").read_bytes())
            artifact = root / builder.GUEST / "wasmkeep_scheduler.wasm"
            artifact.write_bytes(artifact.read_bytes() + b"changed")
            with self.assertRaisesRegex(ValueError, "differs from its provenance"):
                builder.verify(root)

    def test_rebuild_reports_bytes_separately_and_retains_requested_evidence(self):
        expected = b"expected component"
        actual = b"rebuilt component"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            guest = root / builder.GUEST
            guest.mkdir(parents=True)
            (guest / "wasmkeep_scheduler.wasm").write_bytes(expected)
            metadata = {"artifact": {"bytes": len(expected), "sha256": builder.digest(expected)}}
            (guest / "artifact.json").write_bytes(builder.encoded(metadata))
            rebuilt = {"artifact": {"bytes": len(actual), "sha256": builder.digest(actual)}}
            diagnostics = root / "diagnostics"
            facts = {"rustc": "pinned compiler", "target": builder.TARGET}
            with self.assertRaisesRegex(ValueError, "component bytes differ.*metadata differs"):
                builder.check_rebuild(root, actual, rebuilt, diagnostics, facts)
            self.assertEqual((diagnostics / "expected.wasm").read_bytes(), expected)
            self.assertEqual((diagnostics / "rebuilt.wasm").read_bytes(), actual)
            self.assertEqual(json.loads((diagnostics / "expected.json").read_bytes()), metadata)
            self.assertEqual(json.loads((diagnostics / "rebuilt.json").read_bytes()), rebuilt)
            report = json.loads((diagnostics / "comparison.json").read_bytes())
            self.assertFalse(report["bytes_identical"])
            self.assertEqual(report["metadata_keys_differ"], ["artifact"])
            self.assertEqual(json.loads((diagnostics / "build-facts.json").read_bytes()), facts)

    def test_metadata_only_mismatch_is_explicit_and_diagnostics_are_opt_in(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            guest = root / builder.GUEST
            guest.mkdir(parents=True)
            (guest / "wasmkeep_scheduler.wasm").write_bytes(b"same component")
            (guest / "artifact.json").write_bytes(builder.encoded({"rustc": "expected"}))
            with self.assertRaisesRegex(ValueError, "component bytes identical; metadata differs: rustc"):
                builder.check_rebuild(root, b"same component", {"rustc": "different"})
            self.assertEqual(sorted(p.name for p in root.iterdir()), ["crates"])
            with patch.object(builder, "collect_build_facts", side_effect=AssertionError("not needed")):
                builder.check_rebuild(root, b"same component", {"rustc": "expected"}, root / "unused")
            self.assertFalse((root / "unused").exists())

    def test_build_facts_select_public_dependency_paths_and_never_dump_environment(self):
        def output(command, **kwargs):
            if "metadata" in command:
                self.assertIn("--offline", command)
                return json.dumps({"packages": [
                    {"source": "registry+https://github.com/rust-lang/crates.io-index",
                     "manifest_path": str(Path.home() / ".cargo/registry/src/cache-id/pkg-1/Cargo.toml")},
                    {"source": None, "manifest_path": "/private/local/Cargo.toml"},
                ]})
            return "selected tool version\n"

        with patch.dict(os.environ, {"UNRELATED_SECRET": "must-not-appear"}), \
                patch.object(builder.subprocess, "check_output", side_effect=output):
            facts = builder.collect_build_facts(ROOT, "wasm-tools")
        self.assertEqual(facts["registry_source_roots"], ["$HOME/.cargo/registry/src/cache-id"])
        self.assertNotIn("must-not-appear", json.dumps(facts))
        self.assertNotIn("/private/local", json.dumps(facts))
        self.assertNotIn(str(Path.home()), json.dumps(facts))

    def test_release_refresh_hook_stops_on_failure_and_skips_older_branches(self):
        release = (ROOT / "scripts/release.sh").read_text()
        hook = re.search(r'    if \[ -e scripts/build-scheduler.py \]; then\n.*?    fi',
                         release, re.DOTALL).group()
        self.assertLess(release.index('check-locks "$old"'), release.index(hook))
        self.assertLess(release.index(hook), release.index('    git add -A'))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir()
            builder_path = root / "scripts/build-scheduler.py"
            builder_path.touch()
            # Execute the actual release hook with an inert command stand-in.
            # No Git, registry, compiler or remote command is available here.
            body = """set -eu
python3() { printf '%s\\n' "$*" >> calls; [ "${FAIL_REFRESH:-0}:$3" != '1:refresh' ]; }
die() { exit 17; }
""" + hook + "\nprintf reached > after\n"
            result = subprocess.run(["bash", "-c", body], cwd=root, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((root / "calls").read_text().splitlines(), [
                "-I scripts/build-scheduler.py refresh", "-I scripts/build-scheduler.py inputs"])
            (root / "calls").unlink()
            (root / "after").unlink()
            result = subprocess.run(["bash", "-c", body], cwd=root, capture_output=True,
                                    env=dict(os.environ, FAIL_REFRESH="1"))
            self.assertEqual(result.returncode, 17)
            self.assertFalse((root / "after").exists())
            self.assertEqual((root / "calls").read_text().splitlines(), [
                "-I scripts/build-scheduler.py refresh"])
            (root / "calls").unlink()
            builder_path.unlink()
            result = subprocess.run(["bash", "-c", body], cwd=root, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse((root / "calls").exists())
            self.assertTrue((root / "after").exists())

    def test_guest_graph_is_distinct_and_connected_to_the_binary(self):
        native = {"metadata": {"component": {"bom-ref": "host"}},
                  "components": [{"bom-ref": "sdk", "name": "wasmkeep-sdk"}],
                  "dependencies": [{"ref": "host", "dependsOn": ["sdk"]}]}
        guest = {"metadata": {"component": {"bom-ref": "guest", "name": "scheduler"}},
                 "components": [{"bom-ref": "sdk", "name": "wasmkeep-sdk",
                                 "purl": "pkg:cargo/wasmkeep-sdk@1?download_url=file:///private/path"}],
                 "dependencies": [{"ref": "guest", "dependsOn": ["sdk"]},
                                  {"ref": "sdk", "dependsOn": []}]}
        saved = copy.deepcopy(native)
        result = sbom.merge(native, guest, {"artifact": {"sha256": "a" * 64}})
        self.assertEqual(native, saved)
        self.assertEqual(result["dependencies"][0]["dependsOn"], ["sdk", "urn:wasmkeep:scheduler:0"])
        self.assertEqual(result["dependencies"][1]["dependsOn"], ["urn:wasmkeep:scheduler:1"])
        self.assertEqual(result["components"][1]["hashes"][0]["content"], "a" * 64)
        self.assertNotIn("file:", json.dumps(result))
        self.assertEqual(len({c["bom-ref"] for c in result["components"]}), 3)
        guest["dependencies"][0]["dependsOn"] = ["missing"]
        with self.assertRaises(KeyError):
            sbom.merge(native, guest, {"artifact": {"sha256": "a" * 64}})


if __name__ == "__main__":
    unittest.main()
