"""Tests for scripts/check-toolchain.py: the toolchain image pins what CI installs."""
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
FILES = ('deploy/toolchain/Dockerfile', 'deploy/Dockerfile', '.github/workflows/ci.yml',
         '.github/workflows/release.yml', 'scripts/requirements/languages.txt')


class Toolchain(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = pathlib.Path(self.tmp.name)
        for f in FILES:
            (self.root / f).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / f, self.root / f)

    def run_check(self):
        return subprocess.run([sys.executable, '-I', str(ROOT / 'scripts/check-toolchain.py'), str(self.root)],
                              capture_output=True, text=True)

    def edit(self, file, old, new):
        path = self.root / file
        text = path.read_text()
        self.assertIn(old, text)
        path.write_text(text.replace(old, new))

    def pin(self, arg):
        """The current value of an ARG in the toolchain image, so the tests follow its pins."""
        text = (self.root / 'deploy/toolchain/Dockerfile').read_text()
        return re.search(rf'^ARG {arg}=(\S+)$', text, re.M).group(1)

    def test_the_repository_passes(self):
        result = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_pin_moved_in_ci_only_fails(self):
        self.edit('scripts/requirements/languages.txt', 'componentize-py==', 'componentize-py==9')
        result = self.run_check()
        self.assertEqual(result.returncode, 1)
        self.assertIn('COMPONENTIZE_PY_VERSION', result.stderr)

    def test_a_pin_moved_in_ci_only_fails_in_the_release_too(self):
        # The image and the release follow ci.yml: moving both of those
        # without the release is caught.
        v, moved = self.pin('TINYGO_VERSION'), '0.0.1'
        self.edit('.github/workflows/ci.yml', f'tinygo{v}', f'tinygo{moved}')
        self.edit('.github/workflows/ci.yml', f'download/v{v}/', f'download/v{moved}/')
        self.edit('deploy/toolchain/Dockerfile', f'ARG TINYGO_VERSION={v}', f'ARG TINYGO_VERSION={moved}')
        result = self.run_check()
        self.assertEqual(result.returncode, 1)
        self.assertIn(f'TINYGO_VERSION is {moved} in deploy/toolchain/Dockerfile, {v} in release.yml', result.stderr)

    def test_a_pin_missing_from_the_release_fails(self):
        self.edit('.github/workflows/release.yml', 'requirements/languages.txt', 'requirements/other.txt')
        result = self.run_check()
        self.assertEqual(result.returncode, 1)
        self.assertIn('COMPONENTIZE_PY_VERSION', result.stderr)
        self.assertIn('missing in release.yml', result.stderr)

    def test_a_pin_missing_from_the_image_fails(self):
        self.edit('deploy/toolchain/Dockerfile', 'ARG TINYGO_VERSION=', 'ARG TINYGO_RELEASE=')
        result = self.run_check()
        self.assertEqual(result.returncode, 1)
        self.assertIn('no ARG TINYGO_VERSION', result.stderr)

    def test_another_node_major_or_base_image_fails(self):
        major = self.pin('NODE_VERSION').split('.')[0]
        self.edit('deploy/toolchain/Dockerfile', f'ARG NODE_VERSION={major}.', f'ARG NODE_VERSION={int(major) + 1}.')
        self.edit('deploy/Dockerfile', 'ARG RUST_IMAGE=docker.io/library/rust:', 'ARG RUST_IMAGE=docker.io/library/rust:0')
        stderr = self.run_check().stderr
        self.assertIn('NODE_VERSION', stderr)
        self.assertIn('RUST_IMAGE', stderr)


if __name__ == '__main__':
    unittest.main()
