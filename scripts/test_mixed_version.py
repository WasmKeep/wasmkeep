"""Exercise isolated helpers only, never start the mixed-version run."""
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).with_name('mixed-version.sh').read_text()


class MixedVersion(unittest.TestCase):
    def helper(self, name, commands):
        body = re.search(r'(?ms)^' + name + r'\(\) \{.*?^}', SCRIPT)
        self.assertIsNotNone(body, name)
        with tempfile.TemporaryDirectory() as tmp:
            return subprocess.run(['bash', '-eu', '-c', body[0] + '\n' + commands],
                                  cwd=tmp, text=True, capture_output=True)

    def test_rolling_ledgers_by_old_version(self):
        for old, only, expected in [
            ('0.25', 'gated', ['NOTE']),
            ('0.30', '', ['held', 'NOTE']),
            ('0.30', 'gated', ['NOTE']),
            ('0.31', '', ['held', 'gated']),
            ('0.31', 'gated', ['gated']),
            ('0.32', 'peer-held', ['held']),
            ('0.100', '', ['held', 'gated']),
        ]:
            with self.subTest(old=old, only=only):
                result = self.helper('ledger_phases', re.search(r'(?m)^minor_ge\(\).*', SCRIPT)[0] + f"""
ledger_phase() {{ echo "$1"; }}
note() {{ echo NOTE; }}
old_minor={old} only='{only}' ledger_phases
""")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.splitlines(), expected)

    def test_gated_alone_is_no_pass_of_the_whole_check(self):
        result = self.helper('only_ends', """
log() { echo "$*"; }
OLD_VERSION=v0.31.0 new_label=0.32.0 only=gated fails=0 only_ends
echo "ran the next phase"
""")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('gated alone', result.stdout)
        self.assertIn('no pass of the check', result.stdout)
        self.assertNotIn('ran the next phase', result.stdout)

    def test_through_is_strictly_between_the_two_releases(self):
        for through, expected in [('0.26.0', 2), ('0.27.0', 2), ('0.28.0', 0), ('0.29.0', 2), ('0.30.0', 2)]:
            result = self.helper('check_through', f'check_through 0.27.0 {through} 0.29.0+test.abc')
            self.assertEqual(result.returncode, expected, through)

    def test_missing_cosign(self):
        result = self.helper('require_cosign', 'PATH=/missing require_cosign')
        self.assertEqual(result.returncode, 1)
        self.assertIn('cosign 3 is required:', result.stderr)

    def test_source_directory(self):
        code = SCRIPT[SCRIPT.index('create_old_src()'):SCRIPT.index('guest() {', SCRIPT.index('create_old_src()'))]
        code = '''
set -euo pipefail
old_src=cache/src OLD_VERSION=v1
git() {
  if [ "$1" = archive ]; then
    tar cf - rust-toolchain.toml
  else
    test ! -e "$old_src"
    test -f ready
    echo 'members = []'
  fi
}
''' + code
        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp) / 'cache'
            src = cache / 'src'
            (Path(tmp) / 'rust-toolchain.toml').touch()

            def run():
                return subprocess.run(['bash', '-c', code], cwd=tmp, text=True, capture_output=True)

            self.assertNotEqual(run().returncode, 0)
            self.assertEqual(list(cache.iterdir()), [])
            (Path(tmp) / 'ready').touch()
            result = run()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue((src / 'rust-toolchain.toml').exists())
            self.assertIn('wasmkeep-sdk', (src / 'Cargo.toml').read_text())
            self.assertEqual(run().returncode, 0)
            (src / '.complete').unlink()
            self.assertEqual(run().returncode, 2)
            self.assertTrue((src / 'Cargo.toml').exists())

    def test_targets(self):
        for build in SCRIPT.replace('\\\n', ' ').split('cargo build ')[1:]:
            self.assertIn('--target-dir', build.splitlines()[0])

    def test_cached_executable_is_ignored(self):
        for version, expected in [('1.2.3', 0), ('1.2.4', 2)]:
            result = self.helper('fetch_release', '''
cache=cache run=run
asset=wasmkeep-1.2.3-x86_64-unknown-linux-gnu
mkdir -p run cache/v1.2.3/$asset "$asset"
touch cache/v1.2.3/SHA256SUMS{,.sigstore.json}
cp /bin/false cache/v1.2.3/$asset/wasmkeep
echo '#!/bin/sh' > "$asset/wasmkeep"
echo 'echo wasmkeep VERSION' >> "$asset/wasmkeep"
chmod +x "$asset/wasmkeep"
tar czf cache/v1.2.3/$asset.tar.gz "$asset"
pin=$(sha256sum cache/v1.2.3/$asset.tar.gz | cut -d' ' -f1)
bash() { test "$1" = scripts/verify-sums.sh; }
fetch_release v1.2.3 "$pin"
"$RELEASE_BIN" --version
'''.replace('VERSION', version))
            self.assertEqual(result.returncode, expected, result.stderr)


if __name__ == '__main__':
    unittest.main()
