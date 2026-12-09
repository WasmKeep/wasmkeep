"""Tests for scripts/npm-dist-tag.py: the npm tag a release is published under."""
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent / 'npm-dist-tag.py'


def tag(version, *published):
    """Runs the script as publish.yml does; None for no packument (a 404)."""
    with tempfile.TemporaryDirectory() as tmp:
        args = [sys.executable, '-I', str(SCRIPT), version]
        if published != (None,):
            doc = pathlib.Path(tmp) / 'packument.json'
            doc.write_text(json.dumps({'versions': {v: {} for v in published}}))
            args.append(str(doc))
        out = subprocess.run(args, capture_output=True, text=True)
    if out.returncode != 0:
        raise AssertionError(out.stderr)
    return out.stdout.strip()


class DistTag(unittest.TestCase):
    def test_next_patch_of_the_current_line_is_latest(self):
        self.assertEqual(tag('0.13.1', '0.12.0', '0.12.1', '0.13.0'), 'latest')

    def test_older_line_patch_keeps_latest_where_it_is(self):
        self.assertEqual(tag('0.12.2', '0.12.1', '0.13.0'), 'release-0.12')
        self.assertEqual(tag('0.9.9', '0.13.0'), 'release-0.9')

    def test_pre_release_is_next(self):
        self.assertEqual(tag('0.14.0-rc.1', '0.13.0'), 'next')
        self.assertEqual(tag('0.14.0-rc.1', None), 'next')

    def test_a_pre_release_on_npm_does_not_hold_latest_back(self):
        self.assertEqual(tag('0.13.1', '0.13.0', '0.14.0-rc.1'), 'latest')

    def test_first_publish_is_latest(self):
        self.assertEqual(tag('0.2.0', None), 'latest')
        self.assertEqual(tag('0.2.0'), 'latest')
        self.assertEqual(tag('0.2.0', '0.2.0-rc.1'), 'latest')

    def test_versions_compare_as_numbers(self):
        self.assertEqual(tag('0.10.0', '0.9.0'), 'latest')
        self.assertEqual(tag('0.9.1', '0.10.0'), 'release-0.9')

    def test_the_same_version_is_latest(self):
        # A run on a tag whose version npm has publishes nothing, but the
        # choice stays the same.
        self.assertEqual(tag('0.13.0', '0.13.0'), 'latest')

    def test_not_a_version_is_refused(self):
        with self.assertRaises(AssertionError):
            tag('0.13', '0.13.0')


if __name__ == '__main__':
    unittest.main()
