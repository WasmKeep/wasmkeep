"""Packaged WIT has one source; strict checks never repair a broken copy."""
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / 'scripts/sync-wit.py'
SOURCE = Path('crates/wasmkeep-wit/wit')
COPIES = {
    'rust': Path('crates/wasmkeep-sdk/wit'),
    'typescript': Path('sdks/typescript/wit'),
    'go': Path('sdks/go/wit'),
    'python': Path('sdks/python/wasmkeep/wit'),
}


def snapshot(root):
    entries = {}
    for path in sorted(root.rglob('*')):
        stat = path.lstat()
        content = (path.readlink().as_posix() if path.is_symlink()
                   else path.read_bytes() if path.is_file() else None)
        entries[path.relative_to(root).as_posix()] = (stat.st_mode, stat.st_mtime_ns, content)
    return entries


class WitCopies(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'scripts').mkdir()
        shutil.copy2(SCRIPT, self.root / 'scripts/sync-wit.py')
        source = self.root / SOURCE
        (source / 'deps').mkdir(parents=True)
        (source / 'actor.wit').write_text('package example:actor;\nworld actor {}\n')
        (source / 'deps/http.wit').write_text('package example:http;\n')
        for path in COPIES.values():
            shutil.copytree(source, self.root / path)
        # An independent shipped copy is the fixture oracle for the Go overlay.
        shutil.copy2(ROOT / 'sdks/go/wit/tinygo.wit', self.root / 'sdks/go/wit/tinygo.wit')

    def run_script(self, *args, script=None):
        return subprocess.run(
            [sys.executable, '-I', str(script or self.root / 'scripts/sync-wit.py'), *args],
            cwd=self.tmp.name, capture_output=True, text=True,
        )

    def check_fails_without_writing(self, expected):
        before = snapshot(self.root)
        result = self.run_script('--check')
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(str(expected), result.stderr)
        self.assertEqual(snapshot(self.root), before)

    def test_repository_copies_match_without_writing(self):
        # This real-repository smoke check is discovered by CI's script-tests
        # job, even when the expensive language-generation job is not selected.
        before = {str(path): snapshot(ROOT / path) for path in (SOURCE, *COPIES.values())}
        result = self.run_script('--check', script=SCRIPT)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual({str(path): snapshot(ROOT / path) for path in (SOURCE, *COPIES.values())}, before)

    def test_clean_fixture_passes_from_another_working_directory(self):
        result = self.run_script('--check')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_changed_file_in_each_copy_fails_without_writing(self):
        for sdk, copy in COPIES.items():
            with self.subTest(sdk=sdk):
                path = self.root / copy / 'deps/http.wit'
                original = path.read_bytes()
                path.write_bytes(original + b'// deliberate drift\n')
                self.check_fails_without_writing(copy / 'deps/http.wit')
                path.write_bytes(original)

    def test_missing_file_in_each_copy_fails_without_writing(self):
        for sdk, copy in COPIES.items():
            with self.subTest(sdk=sdk):
                path = self.root / copy / 'actor.wit'
                original = path.read_bytes()
                path.unlink()
                self.check_fails_without_writing(copy / 'actor.wit')
                path.write_bytes(original)

    def test_missing_destination_fails_without_writing(self):
        for sdk, copy in COPIES.items():
            with self.subTest(sdk=sdk):
                path = self.root / copy
                saved = self.root / 'saved'
                path.rename(saved)
                self.check_fails_without_writing(copy)
                saved.rename(path)

    def test_extra_file_is_not_hidden_by_the_go_overlay_name(self):
        for sdk, copy in COPIES.items():
            with self.subTest(sdk=sdk):
                path = self.root / copy / 'deps/tinygo.wit'
                path.write_text('unexpected\n')
                self.check_fails_without_writing(copy / 'deps/tinygo.wit')
                path.unlink()

    def test_extra_empty_directory_and_wrong_file_type_are_drift(self):
        path = self.root / COPIES['rust'] / 'extra'
        path.mkdir()
        self.check_fails_without_writing(COPIES['rust'] / 'extra')
        path.rmdir()
        path = self.root / COPIES['rust'] / 'actor.wit'
        path.unlink()
        path.mkdir()
        self.check_fails_without_writing(COPIES['rust'] / 'actor.wit')

    def test_go_overlay_is_checked_and_restored_exactly(self):
        path = self.root / COPIES['go'] / 'tinygo.wit'
        original = path.read_bytes()
        path.write_bytes(original + b'// drift\n')
        self.check_fails_without_writing(COPIES['go'] / 'tinygo.wit')
        path.unlink()
        self.check_fails_without_writing(COPIES['go'] / 'tinygo.wit')
        result = self.run_script('--sdk', 'go')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(path.read_bytes(), original)

    def test_sync_repairs_all_drift_and_is_idempotent(self):
        for copy in COPIES.values():
            (self.root / copy / 'actor.wit').unlink()
            (self.root / copy / 'extra.wit').write_text('extra\n')
        source_before = snapshot(self.root / SOURCE)
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(snapshot(self.root / SOURCE), source_before)
        self.assertEqual(self.run_script('--check').returncode, 0)
        before = snapshot(self.root)
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(snapshot(self.root), before)

    def test_scoped_sync_leaves_other_copies_unchanged(self):
        for copy in COPIES.values():
            (self.root / copy / 'actor.wit').write_text('drift\n')
        before = {sdk: snapshot(self.root / copy) for sdk, copy in COPIES.items() if sdk != 'python'}
        result = self.run_script('--sdk', 'python')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.run_script('--check', '--sdk', 'python').returncode, 0)
        self.assertEqual({sdk: snapshot(self.root / COPIES[sdk]) for sdk in before}, before)
        self.assertEqual(self.run_script('--check').returncode, 1)

    def test_missing_source_prevents_sync_without_writing(self):
        shutil.rmtree(self.root / SOURCE)
        before = snapshot(self.root)
        result = self.run_script()
        self.assertEqual(result.returncode, 1)
        self.assertIn(str(SOURCE), result.stderr)
        self.assertEqual(snapshot(self.root), before)

    def test_conflicting_source_overlay_prevents_any_sync(self):
        (self.root / SOURCE / 'tinygo.wit').write_text('conflict\n')
        (self.root / COPIES['rust'] / 'actor.wit').write_text('drift\n')
        before = snapshot(self.root)
        result = self.run_script()
        self.assertEqual(result.returncode, 1)
        self.assertIn('conflicts with the Go overlay', result.stderr)
        self.assertEqual(snapshot(self.root), before)

    def test_symbolic_link_is_drift_and_sync_does_not_touch_its_target(self):
        path = self.root / COPIES['rust'] / 'actor.wit'
        path.unlink()
        outside = self.root / 'outside.wit'
        outside.write_text('do not modify\n')
        path.symlink_to(outside)
        self.check_fails_without_writing(COPIES['rust'] / 'actor.wit')
        result = self.run_script('--sdk', 'rust')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(path.is_symlink())
        self.assertEqual(outside.read_text(), 'do not modify\n')


if __name__ == '__main__':
    unittest.main()
