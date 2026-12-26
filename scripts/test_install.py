"""scripts/install.sh, the part that needs no root: scripts/test-install.sh, and shellcheck
where it is installed. The rest is the job "install.sh" of .github/workflows/ci.yml."""
from pathlib import Path
import shutil
import subprocess
import unittest

HERE = Path(__file__).resolve().parent


class Install(unittest.TestCase):
    @unittest.skipUnless(Path('/proc/version').exists(), 'the script is for Linux')
    def test_the_binary_alone(self):
        ran = subprocess.run(['sh', HERE / 'test-install.sh'], capture_output=True, text=True)
        self.assertEqual(ran.returncode, 0, ran.stdout + ran.stderr)
        self.assertIn('a script that was cut does nothing', ran.stdout)

    @unittest.skipUnless(shutil.which('shellcheck'), 'shellcheck is not installed')
    def test_shellcheck(self):
        ran = subprocess.run(['shellcheck', HERE / 'install.sh', HERE / 'test-install.sh'],
                             capture_output=True, text=True)
        self.assertEqual(ran.returncode, 0, ran.stdout)


if __name__ == '__main__':
    unittest.main()
