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

    def test_source_directory(self):
        result = self.helper('create_old_src', '''
old_src=cache/src
create_old_src
touch "$old_src/keep"
if create_old_src; then exit 1; fi
test -f "$old_src/keep"
''')
        self.assertEqual(result.returncode, 0, result.stderr)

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

    def test_periodic_reads_before_delete(self):
        current = 'GET /mixed-version/apps/mv/gone/current HTTP/1.1" 200 -\n'
        marker = 'GET /mixed-version/apps/mv/gone/changed HTTP/1.1" 404 -\n'
        for log, code, ok in [(current * 2, '404', True), (current, '404', False),
                              (marker + current + marker, '404', False), (marker + current * 2, '404', False),
                              (current * 2, '500', False), (current * 2, '000', False)]:
            result = self.helper('marker_ready', f'''
run=. SIDE_APP=mv/gone
printf '%s' '{log}' > moto.log
s3() {{ echo {code}; }}
marker_ready 1
''')
            self.assertEqual(result.returncode == 0, ok, result.stderr)

    def test_deletion_exit(self):
        reason = 'the app was deleted (wasmkeep app delete): this node no longer serves it'
        for status, message, ok in [(1, reason, True), (139, reason, False), (1, 'panic', False)]:
            result = self.helper('deleted_exit', f'''
run=.
echo "{message}" > d.log
deleted_exit {status} 1
''')
            self.assertEqual(result.returncode == 0, ok, result.stderr)


if __name__ == '__main__':
    unittest.main()
