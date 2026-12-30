"""Tests for scripts/ci-changes.sh (run by scripts/check.sh), on disposable repositories."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parent / 'ci-changes.sh'
BASE = {
    'README.md': 'readme\n',
    'docs/overview.md': 'overview\n' * 20,
    'docs/reference/api.md': 'api\n',
    'bench/results/2026-01-01-abc.csv': 'a,b\n',
    'crates/wasmkeep-server/src/lib.rs': 'pub fn f() {}\n' * 20,
    '.github/workflows/ci.yml': 'name: CI\n',
    '.github/workflows/release.yml': 'name: release\n',
    '.github/workflows/publish.yml': 'name: publish\n',
    '.github/workflows/codeql.yml': 'name: CodeQL\n',
    '.github/codeql/codeql-config.yml': 'paths-ignore: []\n',
    'deploy/compose/README.md': 'compose\n',
    'deploy/systemd/units/README.md': 'units\n',
    'sdks/go/README.md': 'go\n',
    'examples/jobs/app/README.md': 'jobs\n',
}


class Fixture(unittest.TestCase):
    """A disposable repository with BASE committed on main, and the script's answers in it."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        # No configuration but the fixture's own: no signing, no hooks.
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1')
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test@example.invalid')
        for path, content in BASE.items():
            self.write(path, content)
        self.commit('base')

    def git(self, *args):
        return subprocess.run(('git',) + args, cwd=self.root, env=self.env, check=True,
                              text=True, capture_output=True).stdout

    def write(self, path, content='changed\n'):
        path = self.root / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def commit(self, message):
        self.git('add', '-A')
        self.git('commit', '-q', '--allow-empty', '-m', message)

    def answers(self, *args, cwd=None):
        """The first two answers, (code, advisories), of the three lines
        printed; the third is in self.sdks."""
        # A pull request into main, unless the case names another base.
        if args == ('pull_request',):
            args += ('main',)
        result = subprocess.run([str(SCRIPT), *args], cwd=cwd or self.root, env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = result.stdout.split('\n')
        self.assertEqual(len(lines), 4, result.stdout)
        self.assertEqual(lines[3], '')
        self.assertIn(lines[2], ('sdks=run', 'sdks=skip'))
        self.sdks = lines[2] == 'sdks=run'
        self.assertIn(lines[0], ('code=true', 'code=false'))
        self.assertIn(lines[1], ('advisories=run', 'advisories=skip'))
        return lines[0] == 'code=true', lines[1] == 'advisories=run'

    def answer(self, *args, cwd=None):
        return self.answers(*args, cwd=cwd)[0]

    def merged(self, change=None, event='pull_request'):
        """Both answers for a pull request making `change`, checked out as CI
        checks it out: merged into main, two commits deep."""
        self.git('switch', '-q', '-c', 'change', 'main')
        if change:
            change()
        self.commit('change')
        self.git('switch', '-q', '--detach', 'main')
        self.git('merge', '-q', '--no-ff', '-m', 'merge', 'change')
        self.git('branch', '-q', '-D', 'change')
        return self.answers(event)

    def code(self, change=None, event='pull_request'):
        return self.merged(change, event)[0]

    def advisories(self, change=None, event='pull_request'):
        return self.merged(change, event)[1]

    def writes(self, *paths):
        return lambda: [self.write(path) for path in paths]


class Changes(Fixture):
    def test_docs_only(self):
        self.assertFalse(self.code(self.writes(
            'README.md', 'ROADMAP.md', 'CHANGELOG.md', 'CONTRIBUTING.md', 'CLAUDE.md',
            'docs/changelog/0.16.0.md', 'docs/changelog/unreleased.md', 'docs/overview.md', 'docs/adr/0001-plain-cargo.md', 'docs/book.toml',
            'deploy/compose/README.md', 'deploy/systemd/units/README.md',
            'sdks/go/README.md', 'examples/jobs/app/README.md')))

    def test_a_new_readme_beside_code_is_code(self):
        # A new example or a generated directory: a build globs over the
        # first and regenerates the second, so a README alone can break it.
        for path in ('examples/ts-new/README.md', 'sdks/go/internal/gen/README.md',
                     'sdks/typescript/wit/README.md', 'deploy/new/README.md'):
            with self.subTest(path=path):
                self.assertTrue(self.code(self.writes(path)))

    def test_a_pull_request_into_another_branch_runs_everything(self):
        # Its base may hold code main never tested; retargeting it to main
        # starts no new run.
        self.git('switch', '-q', '-c', 'change', 'main')
        self.write('docs/overview.md')
        self.commit('change')
        self.git('switch', '-q', '--detach', 'main')
        self.git('merge', '-q', '--no-ff', '-m', 'merge', 'change')
        self.assertFalse(self.answer('pull_request', 'main'))
        self.assertTrue(self.answer('pull_request', 'feature-x'))
        self.assertTrue(self.answer('pull_request', ''))

    def test_results_only(self):
        self.assertFalse(self.code(self.writes(
            'bench/results/2026-02-02-def.csv', 'bench/results/soak/run.json')))

    def test_the_pages_of_the_kill_test(self):
        self.assertFalse(self.code(self.writes('bench/kill/PLAN.md', 'bench/kill/README.md')))
        self.assertTrue(self.code(self.writes('bench/kill/README.md', 'bench/kill/pause.py')))

    def test_a_doc_and_a_rust_file(self):
        self.assertTrue(self.code(self.writes('docs/overview.md', 'crates/wasmkeep-server/src/lib.rs')))

    def test_the_workflow_alone(self):
        self.assertTrue(self.code(self.writes('.github/workflows/ci.yml')))

    def test_the_release_workflows_alone(self):
        self.assertFalse(self.code(self.writes('.github/workflows/release.yml', '.github/workflows/publish.yml')))

    def test_a_release_workflow_and_the_ci_workflow(self):
        self.assertTrue(self.code(self.writes('.github/workflows/publish.yml', '.github/workflows/ci.yml')))

    def test_the_codeql_workflow_and_its_configuration_alone(self):
        self.assertFalse(self.code(self.writes(
            '.github/workflows/codeql.yml', '.github/codeql/codeql-config.yml',
            '.github/codeql/another.yml')))

    def test_the_codeql_workflow_and_the_ci_workflow(self):
        self.assertTrue(self.code(self.writes('.github/workflows/codeql.yml', '.github/workflows/ci.yml')))

    def test_the_codeql_configuration_and_a_rust_file(self):
        self.assertTrue(self.code(self.writes(
            '.github/codeql/codeql-config.yml', 'crates/wasmkeep-server/src/lib.rs')))

    def test_another_workflow_is_code(self):
        self.assertTrue(self.code(self.writes('.github/workflows/nightly.yml')))
        self.assertTrue(self.code(self.writes('.github/workflows/sub/publish.yml')))

    def test_this_script_alone(self):
        self.assertTrue(self.code(self.writes('scripts/ci-changes.sh')))

    def test_the_generated_api_reference(self):
        self.assertTrue(self.code(self.writes('docs/reference/api.md')))

    def test_files_that_only_look_like_documentation(self):
        for path in ('docs/diagram.svg', 'docs/theme/book.toml', 'deploy/grafana/wasmkeep.json',
                     'deploy/README.md', 'bench/run.sh', 'bench/compare/README.md',
                     'bench/results.md', 'CLA.md', 'LICENSE', 'sdks/README.md',
                     'crates/wasmkeep-server/README.md', 'readme.md', 'x/README.md',
                     'xdocs/a.md', 'x/docs/a.md', 'docs/a.md.rs'):
            with self.subTest(path=path):
                self.assertTrue(self.code(self.writes(path)))

    def test_an_unknown_top_level_file(self):
        self.assertTrue(self.code(self.writes('NEW.md')))
        self.assertTrue(self.code(self.writes('Makefile')))

    def test_code_renamed_into_the_docs(self):
        self.assertTrue(self.code(
            lambda: self.git('mv', 'crates/wasmkeep-server/src/lib.rs', 'docs/lib.md')))

    def test_a_doc_renamed_out_of_the_docs(self):
        self.assertTrue(self.code(lambda: self.git('mv', 'docs/overview.md', 'crates/overview.md')))

    def test_a_doc_renamed_to_a_doc(self):
        self.assertFalse(self.code(lambda: self.git('mv', 'docs/overview.md', 'docs/reference/start.md')))

    def test_a_deleted_doc(self):
        self.assertFalse(self.code(lambda: self.git('rm', '-q', 'docs/overview.md')))

    def test_a_deleted_rust_file(self):
        self.assertTrue(self.code(lambda: self.git('rm', '-q', 'crates/wasmkeep-server/src/lib.rs')))

    def test_a_doc_with_spaces(self):
        self.assertFalse(self.code(self.writes('docs/getting started.md', 'bench/results/run 1/a b.csv')))

    def test_code_with_spaces(self):
        self.assertTrue(self.code(self.writes('docs/overview.md', 'crates/a b/src/my lib.rs')))

    def test_a_path_git_quotes(self):
        # Quoted, so it matches nothing: code, whatever the directory and
        # whatever the checkout's own core.quotePath.
        self.assertTrue(self.code(self.writes('docs/résumé.md')))
        self.git('config', 'core.quotePath', 'false')
        self.assertTrue(self.code(self.writes('docs/café.md')))

    def test_an_empty_diff(self):
        self.assertTrue(self.code())

    def test_a_push(self):
        self.assertTrue(self.code(self.writes('docs/overview.md'), event='push'))

    def test_any_other_event(self):
        # merge_group without its base commit: see MergeQueue below.
        self.assertTrue(self.code(self.writes('docs/overview.md'), event='merge_group'))
        self.assertTrue(self.answer())
        self.assertTrue(self.answer(''))

    def test_a_checkout_that_is_not_a_merge(self):
        self.write('docs/overview.md')
        self.commit('change')
        self.assertTrue(self.answer('pull_request'))

    def test_a_shallow_checkout_without_the_base(self):
        self.code(self.writes('docs/overview.md'))
        with tempfile.TemporaryDirectory() as clone:
            self.git('clone', '-q', '--depth', '1', self.root.as_uri(), clone)
            self.assertTrue(self.answer('pull_request', cwd=clone))
            self.git('-C', clone, 'fetch', '-q', '--depth', '2')
            self.assertFalse(self.answer('pull_request', cwd=clone))

    def test_outside_a_repository(self):
        with tempfile.TemporaryDirectory() as empty:
            self.env['GIT_CEILING_DIRECTORIES'] = str(Path(empty).parent)
            self.assertEqual(self.answers('pull_request', cwd=empty), (True, True))


class MergeQueue(Fixture):
    """A merge queue entry (`merge_group`): one squashed commit per entry on
    top of main, compared with main at the entry's base commit."""

    def queued(self, *changes, base='main'):
        """Both answers for the last of `changes`, each a squashed entry on
        top of main and of the ones before it, as the queue builds them."""
        base_sha = self.git('rev-parse', 'main').strip()
        self.git('switch', '-q', '--detach', 'main')
        for change in changes:
            if change:
                change()
            self.commit('entry')
        return self.answers('merge_group', base, base_sha)

    def test_docs_only(self):
        self.assertEqual(self.queued(self.writes('docs/overview.md', 'README.md')), (False, False))

    def test_code(self):
        self.assertTrue(self.queued(self.writes('crates/wasmkeep-server/src/lib.rs'))[0])

    def test_an_entry_ahead_with_code_counts(self):
        # The docs-only entry is tested on top of the code entry ahead of it.
        self.assertTrue(self.queued(self.writes('crates/wasmkeep-server/src/lib.rs'),
                                    self.writes('docs/overview.md'))[0])

    def test_an_entry_ahead_with_a_lockfile_runs_the_advisories(self):
        self.assertTrue(self.queued(self.writes('Cargo.lock'), self.writes('docs/overview.md'))[1])

    def test_a_new_readme_beside_code_is_code(self):
        self.assertTrue(self.queued(self.writes('examples/ts-new/README.md'))[0])
        self.git('switch', '-q', 'main')
        self.assertFalse(self.queued(self.writes('examples/jobs/app/README.md'))[0])

    def test_an_empty_entry(self):
        self.assertTrue(self.queued(None)[0])

    def test_another_base_branch(self):
        self.assertTrue(self.queued(self.writes('docs/overview.md'), base='release/0.16')[0])

    def test_a_base_commit_that_is_missing_wrong_or_no_ancestor(self):
        self.queued(self.writes('docs/overview.md'))
        head = self.git('rev-parse', 'HEAD').strip()
        for base_sha in ('', 'main', 'f' * 40, head[:12]):
            with self.subTest(base_sha=base_sha):
                self.assertEqual(self.answers('merge_group', 'main', base_sha), (True, True))
        # A commit that exists but is not an ancestor of HEAD.
        self.git('switch', '-q', '-c', 'other', 'main')
        self.write('docs/other.md')
        self.commit('other')
        other = self.git('rev-parse', 'HEAD').strip()
        self.git('switch', '-q', '--detach', head)
        self.assertEqual(self.answers('merge_group', 'main', other), (True, True))
        self.assertEqual(self.answers('merge_group', 'main', head), (True, True))  # empty diff


class Sdks(Fixture):
    """The third answer: whether the SDKs' unit tests run on a pull request."""

    def runs(self, *paths, event='pull_request'):
        self.merged(self.writes(*paths), event)
        return self.sdks

    def test_an_sdk_a_vector_file_or_the_wit_runs_them(self):
        for path in ('sdks/go/kv/kv.go', 'sdks/typescript/src/index.ts', 'sdks/gaps.txt', 'sdks/new/README.md',
                     'crates/wasmkeep-sdk/src/client-error-vectors.txt',
                     'crates/wasmkeep-sdk/src/shard/wire-vectors.txt', 'crates/wasmkeep-wit/wit/actor.wit',
                     'scripts/requirements/languages.txt', '.github/workflows/ci.yml', 'scripts/ci-changes.sh'):
            with self.subTest(path=path):
                self.assertTrue(self.runs(path))
                self.assertTrue(self.runs('docs/overview.md', path))

    def test_anything_else_does_not(self):
        self.assertFalse(self.runs('crates/wasmkeep-server/src/lib.rs'))
        self.assertFalse(self.runs('crates/wasmkeep-sdk/src/kv.rs'))
        self.assertFalse(self.runs('docs/overview.md'))
        self.assertFalse(self.runs('sdks/go/README.md'))  # known to the base

    def test_a_deleted_or_moved_sdk_file_runs_them(self):
        self.write('sdks/go/a.go')
        self.commit('a')
        self.merged(lambda: self.git('mv', 'sdks/go/a.go', 'docs/a.md'))
        self.assertTrue(self.sdks)

    def test_any_doubt_runs_them(self):
        self.assertTrue(self.runs('docs/overview.md', event='push'))
        self.merged()  # an empty diff
        self.assertTrue(self.sdks)
        self.assertTrue(self.runs('sdks/go/caf\u00e9.go'))


class Advisories(Fixture):
    """The second answer: whether cargo-deny checks advisories. Skipped only
    for a pull request into main that changes no Cargo.lock or deny.toml."""

    def test_code_without_a_lockfile_skips_them(self):
        self.assertFalse(self.advisories(self.writes('crates/wasmkeep-server/src/lib.rs')))

    def test_docs_only_skips_them(self):
        self.assertFalse(self.advisories(self.writes('docs/overview.md')))

    def test_the_root_lockfile_runs_them(self):
        self.assertTrue(self.advisories(self.writes('Cargo.lock')))

    def test_any_lockfile_runs_them(self):
        for path in ('examples/counter/Cargo.lock', 'examples/jobs/app/Cargo.lock',
                     'crates/wasmkeep-server/tests/guests/test-actor/Cargo.lock'):
            with self.subTest(path=path):
                self.assertTrue(self.advisories(self.writes(path, 'docs/overview.md')))

    def test_deny_toml_runs_them(self):
        self.assertTrue(self.advisories(self.writes('deny.toml')))
        self.assertTrue(self.advisories(self.writes('examples/counter/deny.toml')))

    def test_a_deleted_or_renamed_lockfile_runs_them(self):
        self.write('examples/x/Cargo.lock', 'version = 4\n')
        self.commit('lock')
        self.assertTrue(self.advisories(lambda: self.git('rm', '-q', 'examples/x/Cargo.lock')))
        self.git('switch', '-q', 'main')
        self.write('examples/y/Cargo.lock', 'version = 4\n' * 20)
        self.commit('lock')
        self.assertTrue(self.advisories(
            lambda: self.git('mv', 'examples/y/Cargo.lock', 'examples/y/old.lock')))

    def test_a_quoted_lockfile_path_runs_them(self):
        self.assertTrue(self.advisories(self.writes('examples/café/Cargo.lock')))

    def test_every_doubt_runs_them(self):
        self.assertTrue(self.advisories(self.writes('docs/overview.md'), event='push'))
        self.assertTrue(self.advisories(self.writes('docs/overview.md'), event='schedule'))
        self.assertTrue(self.advisories(self.writes('docs/overview.md'), event='workflow_dispatch'))
        self.assertTrue(self.advisories())  # an empty diff
        self.assertTrue(self.answers()[1])
        self.assertTrue(self.answers('pull_request', 'release/0.13')[1])

    def test_a_checkout_that_is_not_a_merge_runs_them(self):
        self.write('crates/wasmkeep-server/src/lib.rs')
        self.commit('change')
        self.assertTrue(self.answers('pull_request')[1])


if __name__ == '__main__':
    unittest.main()
