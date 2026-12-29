"""Tests for scripts/image-index.sh: a release's image index, created, or
resumed at its signature when the existing one holds this run's images, with
docker and cosign replaced by stand-ins."""
import json
import os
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


# Stand-ins for docker and cosign: the registry is a directory holding the
# tag's index (index.json) and, once signed, a file "signed"; each call is
# logged in calls.
DOCKER = r"""#!/usr/bin/env bash
set -euo pipefail
echo "docker $*" >> "$REGISTRY/calls"
[ "$1 $2" = "buildx imagetools" ] || exit 2
case "$3" in
  inspect)
    case "${5:-}" in
      --raw)
        if [ -f "$REGISTRY/error" ]; then cat "$REGISTRY/error" >&2; exit 1; fi
        if [ ! -f "$REGISTRY/index.json" ]; then echo "ERROR: $4: not found" >&2; exit 1; fi
        cat "$REGISTRY/index.json" ;;
      --format)
        if [ -f "$REGISTRY/swap" ]; then mv "$REGISTRY/swap" "$REGISTRY/index.json"; fi
        printf '{"digest":"sha256:%064d"}\n' 0 ;;
      *) ;;
    esac ;;
  create)
    shift 5
    printf '%s\n' "$@" | sed 's/^[^@]*@//' | jq -R . | jq -s '{manifests: map({digest: .})}' > "$REGISTRY/index.json"
    rm -f "$REGISTRY/signed" ;;
esac
"""
COSIGN = r"""#!/usr/bin/env bash
echo "cosign $1" >> "$REGISTRY/calls"
case "$1" in
  verify) [ -f "$REGISTRY/signed" ] ;;
  sign)
    # Fail while a count of refusals is left, as Rekor does under load.
    if [ -f "$REGISTRY/refuse" ]; then
      n=$(cat "$REGISTRY/refuse")
      if [ "$n" -gt 0 ]; then echo $((n - 1)) > "$REGISTRY/refuse"; exit 1; fi
    fi
    touch "$REGISTRY/signed" ;;
esac
"""


@unittest.skipUnless(shutil.which('jq') and shutil.which('bash'), 'needs bash and jq')
class Index(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = pathlib.Path(self.tmp.name)
        self.registry = root / 'registry'
        self.registry.mkdir()
        bin_ = root / 'bin'
        bin_.mkdir()
        for name, text in (('docker', DOCKER), ('cosign', COSIGN)):
            (bin_ / name).write_text(text)
            (bin_ / name).chmod(0o755)
        self.digests = root / 'digests'
        self.digests.mkdir()
        for d in (A, B):
            (self.digests / d).touch()
        self.env = {'PATH': f"{bin_}:{os.environ['PATH']}", 'REGISTRY': str(self.registry),
                    'SIGN_RETRY_SECONDS': '0', 'TMPDIR': str(root)}

    def run_script(self, tag='1.2.3'):
        out = subprocess.run(['bash', str(SCRIPT), 'ghcr.io/x/y', tag, str(self.digests), 'id'],
                             capture_output=True, text=True, env=self.env)
        log = self.registry / 'calls'
        calls = log.read_text() if log.exists() else ''
        log.unlink(missing_ok=True)
        return out.returncode, calls

    def existing(self, *digests, signed=False):
        (self.registry / 'index.json').write_text(json.dumps(
            {'manifests': [{'digest': f'sha256:{d}'} for d in digests]}))
        if signed:
            (self.registry / 'signed').touch()

    def test_an_uncertain_inspection_never_creates_a_version(self):
        for message in ['timeout', 'unauthorized', 'ERROR: token: not found',
                        'ERROR: ghcr.io/x/y:1.2.3: not found\nconnection reset', '']:
            with self.subTest(message=message):
                self.existing(A, C)
                (self.registry / 'error').write_text(message)
                code, calls = self.run_script()
                self.assertNotEqual(code, 0)
                self.assertNotIn('create', calls)
                self.assertNotIn('cosign', calls)

    def test_resolved_index_must_still_match_before_signing(self):
        for resume in [False, True]:
            with self.subTest(resume=resume):
                self.existing(A, C)
                (self.registry / 'index.json').rename(self.registry / 'swap')
                if resume:
                    self.existing(A, B)
                code, calls = self.run_script()
                self.assertNotEqual(code, 0)
                self.assertNotIn('cosign', calls)
                self.assertIn('inspect ghcr.io/x/y@sha256:' + '0' * 64 + ' --raw', calls)

    def test_a_new_tag_is_created_and_signed(self):
        code, calls = self.run_script()
        self.assertEqual(code, 0)
        self.assertIn('imagetools create -t ghcr.io/x/y:1.2.3', calls)
        self.assertIn('cosign sign', calls)
        self.assertTrue((self.registry / 'signed').exists())

    def test_a_refused_signature_is_tried_again(self):
        (self.registry / 'refuse').write_text('2')
        code, calls = self.run_script()
        self.assertEqual(code, 0)
        self.assertEqual(calls.count('cosign sign'), 3)
        self.assertTrue((self.registry / 'signed').exists())

    def test_signing_gives_up_after_six_refusals(self):
        (self.registry / 'refuse').write_text('6')
        code, calls = self.run_script()
        self.assertEqual(code, 1)
        self.assertEqual(calls.count('cosign sign'), 6)

    def test_a_tag_of_these_images_left_unsigned_is_signed(self):
        self.existing(B, A)
        code, calls = self.run_script()
        self.assertEqual(code, 0)
        self.assertNotIn('create', calls)
        self.assertIn('cosign sign', calls)

    def test_a_tag_of_these_images_already_signed_is_not_signed_again(self):
        self.existing(A, B, signed=True)
        code, calls = self.run_script()
        self.assertEqual(code, 0)
        self.assertNotIn('create', calls)
        self.assertNotIn('cosign sign', calls)
        self.assertIn('cosign verify', calls)

    def test_a_tag_of_other_images_is_refused(self):
        self.existing(A, C)
        code, calls = self.run_script()
        self.assertEqual(code, 1)
        self.assertNotIn('create', calls)
        self.assertNotIn('cosign', calls)

    def test_dev_is_written_again(self):
        self.existing(A, C, signed=True)
        code, calls = self.run_script('dev')
        self.assertEqual(code, 0)
        self.assertIn('imagetools create -t ghcr.io/x/y:dev', calls)
        self.assertIn('cosign sign', calls)

    def test_one_platform_digest_is_refused(self):
        (self.digests / B).unlink()
        code, calls = self.run_script()
        self.assertEqual(code, 1)
        self.assertNotIn('create', calls)


if __name__ == '__main__':
    unittest.main()
