#!/usr/bin/env python3
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import own_port  # noqa: E402

LISTENS = """
import sys, time
print("INFO wasmkeep: listening on http://127.0.0.1:40123", flush=True)
time.sleep(0.3)
print("INFO wasmkeep: metrics on http://127.0.0.1:40124/metrics", flush=True)
time.sleep(60)
"""
TAKEN = "import sys; sys.exit('Error: binding 127.0.0.1:1\\n  Address already in use (os error 98)')"
ENDS = "import sys; sys.exit('Error: no such bucket')"
SILENT = "import time; time.sleep(60)"


class OwnPort(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.log = Path(directory.name) / "node.log"
        self.started = 0

    def spawn(self, *programs):
        """Starts the programs one after the other, one at each call."""
        def one():
            program = programs[min(self.started, len(programs) - 1)]
            self.started += 1
            with self.log.open("wb") as log:
                child = subprocess.Popen([sys.executable, "-I", "-c", program], stdout=log, stderr=log)
            self.addCleanup(child.wait)
            self.addCleanup(child.kill)
            return child
        return one

    def test_the_addresses_are_the_ones_the_node_logged(self):
        colored = "\x1b[32m INFO\x1b[0m wasmkeep: listening on http://127.0.0.1:9\x1b[0m\n"
        self.assertEqual(own_port.logged(colored), ("127.0.0.1:9", None))
        self.assertEqual(own_port.logged("ports 127.0.0.1:9 (public) bound; listening once"), (None, None))
        _, public, metrics = own_port.start(self.spawn(LISTENS), self.log, 20)
        self.assertEqual((public, metrics), ("127.0.0.1:40123", "127.0.0.1:40124"))

    def test_a_taken_port_gives_another_start(self):
        _, public, _ = own_port.start(self.spawn(TAKEN, TAKEN, LISTENS), self.log, 20)
        self.assertEqual((self.started, public), (3, "127.0.0.1:40123"))

    def test_a_port_that_is_always_taken_ends_it(self):
        with self.assertRaises(own_port.Taken):
            own_port.start(self.spawn(TAKEN), self.log, 20)
        self.assertEqual(self.started, own_port.TRIES)

    def test_another_end_is_an_error_at_once(self):
        with self.assertRaisesRegex(RuntimeError, "no such bucket"):
            own_port.start(self.spawn(ENDS), self.log, 20)
        self.assertEqual(self.started, 1)

    def test_a_node_that_never_listens_is_an_error(self):
        with self.assertRaisesRegex(RuntimeError, "did not listen"):
            own_port.start(self.spawn(SILENT), self.log, 0.3)


if __name__ == "__main__":
    unittest.main()
