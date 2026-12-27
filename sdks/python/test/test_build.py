"""`python -m wasmkeep` under plain CPython, without the bindings
componentize-py generates (no host_stub here: each case is a new process)."""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def _python(*args):
    # From the SDK's directory, so `wasmkeep` is this one; no bytecode written.
    return subprocess.run(
        [sys.executable, "-B", "-s", *args], cwd=_ROOT, capture_output=True, text=True, check=False
    )


class Outside(unittest.TestCase):
    def test_the_command_starts_without_the_bindings(self):
        done = _python("-m", "wasmkeep", "--version")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertRegex(done.stdout, r"^wasmkeep \d+\.\d+\.\d+ \(wasmkeep:actor@\d+\.\d+\.\d+\)\n$")

    def test_build_needs_a_module(self):
        done = _python("-m", "wasmkeep", "build")
        self.assertEqual(done.returncode, 2)
        self.assertIn("APP", done.stderr)

    def test_a_file_name_is_not_a_module(self):
        done = _python("-m", "wasmkeep", "build", "app.py")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("APP is a module name, not a file", done.stderr)
        self.assertNotIn("Traceback", done.stderr)

    def test_a_missing_module_names_where_it_looked(self):
        done = _python("-m", "wasmkeep", "build", "no_such_app", "-p", "test")
        self.assertNotEqual(done.returncode, 0)
        # The current directory is searched as well as the one named.
        self.assertRegex(done.stderr, r"no module no_such_app in \S+, \S+test\n")
        self.assertNotIn("Traceback", done.stderr)

    def test_a_host_function_says_where_it_runs(self):
        done = _python("-c", "import wasmkeep; wasmkeep.storage.exec('SELECT 1')")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("RuntimeError: wasmkeep: the host's functions exist only inside a component", done.stderr)

    def test_exports_say_where_they_run(self):
        done = _python("-c", "import wasmkeep; wasmkeep.Actor.exports()")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("only inside a component", done.stderr)


_COUNTER = os.path.join(_ROOT, "..", "..", "examples", "py-counter")


def _componentize_py_available():
    import importlib.util

    return importlib.util.find_spec("componentize_py") is not None or shutil.which("componentize-py") is not None


@unittest.skipUnless(
    _componentize_py_available() and shutil.which("wasm-tools"), "needs componentize-py and wasm-tools"
)
class Built(unittest.TestCase):
    def _imports_of(self, uses):
        """What an app imports whose module `kept` runs this statement late."""
        with tempfile.TemporaryDirectory() as app:
            with open(os.path.join(app, "main_app.py"), "w") as f:
                f.write("import kept\nfrom wasmkeep import Actor\n\nWitWorld, IncomingHandler = Actor.exports()\n")
            with open(os.path.join(app, "kept.py"), "w") as f:
                f.write(f"def late():\n    {uses}\n")
            found = self._imports("main_app", app)
        ours = ("import wasmkeep:actor/webhook", "import wasmkeep:actor/blobs", "import wasmkeep:connect/")
        return sorted(i.split("/")[1].split("@")[0] for i in found if i.startswith(ours))

    def test_a_front_imports_nothing_of_an_actors_own(self):
        with tempfile.TemporaryDirectory() as app:
            with open(os.path.join(app, "main_app.py"), "w") as f:
                f.write("from wasmkeep import Front\n\nIncomingHandler = Front.exports()\n")
            found = self._imports("main_app", app, "--world", "front")
        ours = sorted(i.split("/")[1].split("@")[0] for i in found if i.startswith("import wasmkeep:"))
        self.assertEqual(ours, ["actors", "calls", "env"])

    def _imports(self, app, directory, *more):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "out.wasm")
            done = _python("-m", "wasmkeep", "build", app, "-p", directory, "-o", out, *more)
            self.assertEqual(done.returncode, 0, done.stderr)
            wit = subprocess.run(
                ["wasm-tools", "component", "wit", out], capture_output=True, text=True, check=True
            ).stdout
        imports = [line.strip() for line in wit.splitlines() if line.strip().startswith("import ")]
        self.assertEqual("import wasmkeep:actor/storage@0.2.0;" in imports, not more)
        return imports

    def test_a_component_imports_the_files_and_connectors_it_uses_and_no_more(self):
        # So one that uses none links on a node of any release (ADR 0030).
        self.assertEqual(self._imports_of("pass"), [])
        self.assertEqual(self._imports_of("from wasmkeep import webhook"), ["webhook"])
        self.assertEqual(self._imports_of("from wasmkeep import blobs"), ["blobs"])
        self.assertEqual(self._imports_of("import wasmkeep.pg"), ["postgres", "types"])
        self.assertEqual(self._imports_of("from wasmkeep import mysql"), ["mysql", "types"])
        self.assertEqual(self._imports_of("from wasmkeep import redis"), ["redis", "types"])
        self.assertEqual(self._imports_of("from wasmkeep import nats"), ["nats", "types"])
        self.assertEqual(self._imports_of("from wasmkeep import s3"), ["s3", "types"])
        self.assertEqual(
            self._imports_of("from wasmkeep import pg_transactions"), ["postgres", "postgres-transactions", "types"]
        )


if __name__ == "__main__":
    unittest.main()
