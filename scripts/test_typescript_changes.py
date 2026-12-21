"""Exercise change classification with real Git indexes and temporary repositories."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name('typescript-changes.py').resolve()
LOCK = 'sdks/typescript/package-lock.json'


class TypeScriptChanges(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1')
        for name in ('GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE'):
            self.env.pop(name, None)
        self.git('init', '-q')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test@example.invalid')
        self.lock = {'name': 'fixture', 'version': '1.0.0', 'lockfileVersion': 3,
                     'packages': {'': {'name': 'fixture'}, 'node_modules/minimatch': {'version': '1.0.0'}}}
        self.write_lock()
        (self.root/'source.rs').write_text('before\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'baseline')
        self.base = self.git('rev-parse', 'HEAD').strip()

    def git(self, *args):
        return subprocess.check_output(['git', *args], cwd=self.root, env=self.env, text=True)

    def write_lock(self):
        path = self.root/LOCK
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.lock))

    def change_lock(self, package='node_modules/minimatch'):
        self.lock['packages'][package] = {'version': '2.0.0'}
        self.write_lock()

    def classify(self, *args, code=0):
        result = subprocess.run([sys.executable, '-I', str(SCRIPT), '--base', self.base, *args],
                                cwd=self.root, env=self.env, text=True, capture_output=True)
        self.assertEqual(result.returncode, code, result.stderr)
        if code:
            return result
        report = json.loads(result.stdout)
        self.assertEqual(report['route'], 'broad')
        self.assertFalse(report['reduced_route_established'])
        return report

    def test_clean_tree_is_not_eligible(self):
        self.assertEqual(self.classify()['classification'], 'no_changes')

    def test_unstaged_lock_delta_is_unclassified(self):
        self.change_lock()
        report = self.classify()
        self.assertEqual(report['classification'], 'lockfile_only')
        self.assertEqual(report['dependency_changes'][0]['package'], 'node_modules/minimatch')
        self.assertEqual(report['dependency_changes'][0]['coverage'], 'unclassified')

    def test_staged_and_unstaged_cannot_cancel(self):
        self.change_lock('node_modules/esbuild')
        self.git('add', LOCK)
        self.git('checkout', self.base, '--', LOCK)
        # A staged source change restored only in the worktree still counts.
        (self.root/'source.rs').write_text('staged\n')
        self.git('add', 'source.rs')
        (self.root/'source.rs').write_text('before\n')
        self.assertEqual(self.classify()['classification'], 'mixed_changes')

    def test_staged_lock_then_worktree_reversal_keeps_both_deltas(self):
        self.change_lock('node_modules/esbuild')
        self.git('add', LOCK)
        (self.root/LOCK).write_text(self.git('show', self.base+':'+LOCK))
        report = self.classify()
        self.assertEqual({d['layer'] for d in report['dependency_changes']}, {'index', 'worktree'})
        self.assertTrue(all(d['coverage']=='compiler_or_engine' for d in report['dependency_changes']))

    def test_untracked_file_forces_mixed(self):
        self.change_lock()
        (self.root/'new file\nwith newline').write_text('new')
        self.assertEqual(self.classify()['classification'], 'mixed_changes')

    def test_ignored_generated_output_does_not_count(self):
        self.git('config', 'core.excludesfile', str(self.root/'.git/ignored'))
        (self.root/'.git/ignored').write_text('output.wasm\n')
        (self.root/'output.wasm').write_text('generated')
        self.change_lock()
        self.assertEqual(self.classify()['classification'], 'lockfile_only')

    def test_committed_range(self):
        self.change_lock('node_modules/@bytecodealliance/jco')
        self.git('add', LOCK)
        self.git('commit', '-qm', 'compiler')
        report = self.classify('--head', 'HEAD')
        self.assertEqual(report['classification'], 'lockfile_only')
        self.assertEqual(report['dependency_changes'][0]['coverage'], 'compiler_or_engine')

    def test_explicit_head_ignores_later_worktree_changes(self):
        self.change_lock()
        self.git('add', LOCK)
        self.git('commit', '-qm', 'lock')
        (self.root/'source.rs').write_text('later')
        self.assertEqual(self.classify('--head', 'HEAD')['classification'], 'lockfile_only')
        self.assertEqual(self.classify()['classification'], 'mixed_changes')

    def test_committed_source_revert_is_conservative(self):
        (self.root/'source.rs').write_text('changed')
        self.git('add', '.')
        self.git('commit', '-qm', 'source')
        self.git('checkout', self.base, '--', 'source.rs')
        self.change_lock()
        self.git('add', '.')
        self.git('commit', '-qm', 'restore source and change lock')
        self.assertEqual(self.classify('--head', 'HEAD')['classification'], 'mixed_changes')

    def test_dependency_integrity_only_change_is_reported(self):
        self.lock['packages']['node_modules/minimatch']['integrity'] = 'sha512-fixture'
        self.write_lock()
        self.assertEqual(self.classify()['dependency_changes'][0]['fields'], ['integrity'])

    def test_metadata_only_change(self):
        self.lock['version'] = '1.0.1'
        self.write_lock()
        report = self.classify()
        self.assertEqual(report['classification'], 'lockfile_only')
        self.assertEqual(report['dependency_changes'], [])
        self.assertTrue(report['metadata_changes'])

    def test_malformed_duplicate_or_unknown_lock_is_conservative(self):
        for content in ('not json', '{"packages":{},"packages":{}}',
                        json.dumps(dict(self.lock, lockfileVersion=4)),
                        json.dumps(dict(self.lock, packages=[]))):
            with self.subTest(content=content):
                (self.root/LOCK).write_text(content)
                self.assertEqual(self.classify()['classification'], 'unsupported_lockfile')

    def test_deleted_lockfile_is_conservative(self):
        (self.root/LOCK).unlink()
        self.assertEqual(self.classify()['classification'], 'unsupported_lockfile')

    def test_symlink_lockfile_is_not_read(self):
        (self.root/LOCK).unlink()
        (self.root/LOCK).symlink_to('/does/not/exist')
        self.assertEqual(self.classify()['classification'], 'unsupported_lockfile')

    def test_invalid_base_fails_explicitly(self):
        self.classify('--base', 'missing-ref', code=2)


if __name__ == '__main__':
    unittest.main()
