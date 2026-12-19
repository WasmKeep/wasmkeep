"""Check the helpers in scripts/tutorials/lib.sh under the runner's shell options."""
from pathlib import Path
import os
import subprocess
import tempfile
import unittest

LIB = Path(__file__).resolve().parent / 'tutorials' / 'lib.sh'


def shell(body):
    """Run BODY after lib.sh, with the options scripts/test-tutorials.sh sets."""
    with tempfile.TemporaryDirectory() as tmp:
        page = Path(tmp) / 'page.md'
        page.write_text('# page\n')
        env = dict(os.environ, TUTORIAL=str(page), TMPDIR=tmp)
        return subprocess.run(
            ['bash', '-c', 'set -euo pipefail; source "$1"; ' + body, 'bash', str(LIB)],
            env=env, capture_output=True, text=True, timeout=60)


# Output far larger than a pipe buffer whose first line is the match: a
# reader that stops at the first match (grep -q) closes the pipe while the
# writer still has most of it to write.
BIG = 'OUT="wasmkeep_ready 1"$\'\\n\'"$(seq 1 200000)"; '


class Expect(unittest.TestCase):
    def test_a_match_on_the_first_line_of_a_long_output_passes(self):
        for _ in range(5):
            result = shell(BIG + 'expect "^wasmkeep_ready 1$"')
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('ok: ^wasmkeep_ready 1$', result.stdout)
            self.assertNotIn('Broken pipe', result.stderr)

    def test_a_missing_line_fails(self):
        result = shell(BIG + 'expect "^wasmkeep_ready 0$"')
        self.assertEqual(result.returncode, 1)
        self.assertIn("expected a line matching '^wasmkeep_ready 0$'", result.stderr)

    def test_expect_not_fails_on_a_match_on_the_first_line_of_a_long_output(self):
        for _ in range(5):
            result = shell(BIG + 'expect_not "^wasmkeep_ready 1$"')
            self.assertEqual(result.returncode, 1, result.stdout)
            self.assertIn("expected no line matching '^wasmkeep_ready 1$'", result.stderr)
            self.assertNotIn('Broken pipe', result.stderr)

    def test_expect_not_passes_without_a_match(self):
        result = shell(BIG + 'expect_not "^wasmkeep_ready 0$"')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ok: no ^wasmkeep_ready 0$', result.stdout)


if __name__ == '__main__':
    unittest.main()
