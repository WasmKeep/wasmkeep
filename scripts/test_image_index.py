"""Tests for scripts/image-index.sh --same: when a release's existing image
index is the one this run would make, so its signing can be resumed."""
import json
import pathlib
import shutil
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent / 'image-index.sh'
A = 'a' * 64
B = 'b' * 64
C = 'c' * 64


@unittest.skipUnless(shutil.which('jq') and shutil.which('bash'), 'needs bash and jq')
class Same(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = pathlib.Path(self.tmp.name)
        self.digests = self.root / 'digests'
        self.digests.mkdir()

    def same(self, index, built):
        for d in built:
            (self.digests / d).touch()
        (self.root / 'index.json').write_text(json.dumps(index))
        return subprocess.run(['bash', str(SCRIPT), '--same', str(self.root / 'index.json'),
                               str(self.digests)], capture_output=True).returncode == 0

    def index(self, *digests):
        return {'mediaType': 'application/vnd.oci.image.index.v1+json',
                'manifests': [{'digest': f'sha256:{d}', 'platform': {}} for d in digests]}

    def test_the_same_digests_in_any_order(self):
        self.assertTrue(self.same(self.index(B, A), [A, B]))

    def test_another_image_is_refused(self):
        self.assertFalse(self.same(self.index(A, C), [A, B]))

    def test_one_platform_missing_or_extra_is_refused(self):
        self.assertFalse(self.same(self.index(A), [A, B]))
        self.assertFalse(self.same(self.index(A, B, C), [A, B]))

    def test_a_single_manifest_is_not_an_index(self):
        self.assertFalse(self.same({'mediaType': 'application/vnd.oci.image.manifest.v1+json',
                                    'layers': []}, [A, B]))

    def test_no_digests_built_matches_nothing(self):
        self.assertFalse(self.same(self.index(), []))


if __name__ == '__main__':
    unittest.main()
