"""Tests for scripts/check-versions.py: SDK manifests and release references in documentation."""
import json
import pathlib
import shutil
import subprocess
import tempfile
import unittest

SCRIPTS = pathlib.Path(__file__).resolve().parent
PACKAGE = 'sdks/typescript/package.json'
LOCK = 'sdks/typescript/package-lock.json'
EXAMPLES = ('ts-counter', 'ts-chat-room', 'ts-big-room', 'ts-page-views', 'ts-jobs', 'ts-scheduled-job', 'ts-workflows', 'ts-db', 'ts-pg', 'ts-redis', 'ts-sharded-kv', 'react-todos',
            'booking', 'contact-form', 'live-poll', 'short-links')


class TypeScriptTemplates(unittest.TestCase):
    def test_minimatch_override_matches_sdk(self):
        def minimatch(path):
            return json.loads(path.read_text())['overrides']['@bytecodealliance/jco-std']['minimatch']

        root = SCRIPTS.parent
        expected = minimatch(root / PACKAGE)
        for name in ('package.json.txt', 'package-front.json.txt'):
            with self.subTest(name=name):
                self.assertEqual(minimatch(root / 'crates/wasmkeep-cli/templates/typescript' / name), expected)


class Versions(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = pathlib.Path(self.tmp.name)
        (self.root / 'scripts').mkdir()
        shutil.copy2(SCRIPTS / 'check-versions.py', self.root / 'scripts/check-versions.py')
        (self.root / 'sdks/typescript').mkdir(parents=True)
        subprocess.run(['git', 'init', '-q'], cwd=self.root, check=True)
        self.set_version('1.2.3')

    def set_version(self, version):
        self.workspace(version)
        self.package(version)
        self.lock(version, version)
        for example in EXAMPLES:
            self.example(example, version)
        self.guest(version)
        self.python(version)
        self.header(version)
        self.zig(version)
        self.installer(version)

    def installer(self, version):
        path = self.root / 'scripts/install.sh'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'#!/bin/sh\nother=9.9.9\nversion={version}\nmain "$@"\n')

    def header(self, version):
        # Another string constant comes first: only the SDK's version counts.
        path = self.root / 'sdks/c/wasmkeep.h'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'#ifndef WASMKEEP_H\n#define OTHER "9.9.9"\n#define WASMKEEP_SDK_VERSION "{version}"\n#endif\n')

    def zig(self, version):
        path = self.root / 'sdks/zig/wasmkeep.zig'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'const std = @import("std");\npub const other = "9.9.9";\npub const version = "{version}";\n')

    def python(self, version):
        path = self.root / 'sdks/python/pyproject.toml'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'[project]\nname = "sdk"\nversion = "{version}"\n')

    def example(self, name, linked):
        # An example's lockfile records the SDK it links by path.
        path = self.root / 'examples' / name / 'package-lock.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'packages': {'../../sdks/typescript': {'version': linked}}}))

    def guest(self, linked):
        # The TypeScript test guest of fetch_langs, deeper in the tree.
        path = self.root / 'crates/wasmkeep-server/tests/guests/ts-fetch/package-lock.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'packages': {'../../../../../sdks/typescript': {'version': linked}}}))

    def workspace(self, version):
        # A dependency's version comes first: only [workspace.package] counts.
        (self.root / 'Cargo.toml').write_text(
            '[workspace.dependencies]\nother = { version = "9.9.9" }\n\n'
            f'[workspace.package]\nversion = "{version}"\nedition = "2024"\n'
        )

    def package(self, version):
        (self.root / PACKAGE).write_text(json.dumps({'name': 'sdk', 'version': version}))

    def lock(self, top, package):
        (self.root / LOCK).write_text(json.dumps({
            'name': 'sdk', 'version': top,
            'packages': {'': {'name': 'sdk', 'version': package}, 'node_modules/x': {'version': '4.5.6'}},
        }))

    def check(self):
        return subprocess.run(
            ['python3', '-I', 'scripts/check-versions.py'],
            cwd=self.root, capture_output=True, text=True,
        )

    def fails(self, *expected):
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        for text in expected:
            self.assertIn(text, result.stderr)

    def page(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def test_older_release_prose_names_page_and_line(self):
        self.set_version('0.27.0')
        cases = {
            'docs/guide.md': 'Before 0.19, this failed.',
            'deploy/guide/README.md': 'Since `0.18.0` it works.',
            'examples/app/README.md': '**From 0.22**, it works.',
            'sdks/go/README.md': 'Fixed in v0.20.',
            'README.md': 'An upgrade floor of **0.22** is required.',
            'ROADMAP.md': 'With an SDK older than 0.19 this fails.\n## Now\n**[0.27.0](notes.md)**\n## Next\n',
            'docs/a.md': '0.20.0 did not look at each map.',
            'docs/b.md': 'WasmKeep 0.25.99 supports this.',
            'docs/c.md': 'A node of 0.24 can start.',
            'docs/d.md': 'Since\n0.18.0 this works.',
            'docs/e.md': 'Use a Rust SDK of 0.19 or later.',
            'docs/f.md': 'On [0.18](page.md), this fails.',
            'docs/g.md': 'A cluster at 0.23 works.',
            'docs/h.md': 'A floor of 0.3 is required.',
        }
        for name, line in cases.items():
            self.page(name, 'A heading\n\n' + line + '\n')
        self.fails(*(f'{name}:{4 if name == "docs/d.md" else 3}: stale' for name in cases))

    def test_prose_cutoff_moves_with_the_workspace(self):
        self.page('README.md', 'From 1.1.0. Since 1.2.0. In 1.3.\n')
        self.assertEqual(self.check().returncode, 0)
        self.set_version('1.3.0')
        self.fails('README.md:1: stale', '1.1.0')

    def test_exception_covers_only_the_measurement(self):
        name = 'docs/about/compared-with-workers.md'
        self.page(name, 'WasmKeep 0.32.0 against workerd.\nSince 0.19, use this.\n')
        result = self.check()
        self.assertIn(name + ':2: stale', result.stderr)
        self.assertNotIn(name + ':1: stale', result.stderr)

    def test_release_history_and_unrelated_numbers(self):
        for name in ('CHANGELOG.md', 'docs/adr/a.md', 'docs/changelog/a.md',
                     'docs/about/benchmarks.md', 'bench/README.md',
                     'docs/reference/cli.md', 'other/README.md'):
            self.page(name, 'Before 1.0.0.\n')
        self.page('README.md', 'WASI 0.2 and 0.3. In 0.2, from 0.3.\n'
                  'Zig 0.17.1, componentize-py==0.25.1, celld v0.6.3, crate foo = "0.19".\n'
                  'celld from 0.6.3, Zig since 0.17.1. Reads in 0.18 s, from 0.5 ms.\n'
                  'Listen on 10.0.19.1. Wasmtime 50.0.5. mdbook --version 0.5.4.\n'
                  'The foo crate in 0.18.2, celld version 0.6.3. WASI 0.3 can wait.\n')
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_the_same_version_everywhere_passes(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, '')

    def test_another_package_version_fails(self):
        self.package('1.2.4')
        self.fails(f'{PACKAGE}: version is 1.2.4, the workspace version is 1.2.3')

    def test_another_lockfile_version_fails(self):
        self.lock('0.0.0', '1.2.3')
        self.fails(f'{LOCK}: version is 0.0.0')

    def test_another_lockfile_root_package_version_fails(self):
        self.lock('1.2.3', '0.0.0')
        self.fails(f'{LOCK}: packages."".version is 0.0.0')

    def test_another_python_package_version_fails(self):
        self.python('1.2.2')
        self.fails('sdks/python/pyproject.toml: project.version is 1.2.2')

    def test_another_c_header_version_fails(self):
        self.header('1.2.4')
        self.fails('sdks/c/wasmkeep.h: WASMKEEP_SDK_VERSION is 1.2.4')

    def test_a_c_header_without_the_version_fails(self):
        (self.root / 'sdks/c/wasmkeep.h').write_text('#define OTHER "1.2.3"\n')
        self.fails('sdks/c/wasmkeep.h: no version at WASMKEEP_SDK_VERSION')

    def test_another_version_of_the_installer_fails(self):
        self.installer('1.2.4')
        self.fails('scripts/install.sh: version is 1.2.4')

    def test_another_zig_version_fails(self):
        self.zig('1.2.4')
        self.fails('sdks/zig/wasmkeep.zig: version is 1.2.4')

    def test_a_registry_readme_links_at_the_release_tag(self):
        readme = self.root / 'sdks/python/README.md'
        readme.write_text('[docs](https://github.com/WasmKeep/wasmkeep/blob/v1.2.3/docs/x.md)\n')
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        readme.write_text('[docs](https://github.com/WasmKeep/wasmkeep/blob/main/docs/x.md)\n')
        self.fails('sdks/python/README.md: a link at main, the release is v1.2.3')

    def test_an_install_command_at_another_version_fails(self):
        shutil.copy2(SCRIPTS / 'release_bump.py', self.root / 'scripts/release_bump.py')
        readme, history = self.root / 'README.md', self.root / 'CHANGELOG.md'
        history.write_text('`wasmkeep-c-sdk-1.0.0.tar.gz`\n')
        readme.write_text('```bash\nv=1.2.3\nf=x\n```\nupgrading from 1.2.2\n')
        subprocess.run(['git', 'add', '-A'], cwd=self.root, check=True)
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        readme.write_text('```bash\nv=1.2.2\nf=x\n```\n')
        self.fails('README.md:2: release-pinned text names 1.2.2, the workspace version is 1.2.3')

    def test_a_signing_identity_at_another_version_fails(self):
        shutil.copy2(SCRIPTS / 'release_bump.py', self.root / 'scripts/release_bump.py')
        guide = self.root / 'guide.md'
        identity = 'https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v'
        guide.write_text(f'{identity}1.2.3\n{identity}$v\n{identity}X.Y.Z\n')
        subprocess.run(['git', 'add', '-A'], cwd=self.root, check=True)
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        guide.write_text(f'\n{identity}1.2.2\n')
        self.fails('guide.md:2: release-pinned text names 1.2.2, the workspace version is 1.2.3')

    def rust(self, file, text):
        path = self.root / 'crates' / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def test_a_node_of_a_test_with_the_packages_version_fails(self):
        self.rust('wasmkeep-server/tests/cluster/moves.rs', 'let a = 1;\nlet v = env!("CARGO_PKG_VERSION");\n')
        self.rust('wasmkeep-cli/tests/lease.rs', 'format!(\n    "live",\n    env!("CARGO_PKG_VERSION")\n)\n')
        self.fails("crates/wasmkeep-server/tests/cluster/moves.rs:2: the package's version",
                   "crates/wasmkeep-cli/tests/lease.rs:3: the package's version",
                   'wasmkeep_cluster::VERSION')
        self.assertNotIn('Every SDK manifest', self.check().stderr)

    def test_the_packages_version_passes_where_it_is_meant(self):
        self.rust('wasmkeep-cli/src/new_cmd.rs', 'const SDK: &str = env!("CARGO_PKG_VERSION");\n')
        self.rust('wasmkeep-server/tests/a.rs', '// Not CARGO_PKG_VERSION.\nlet v = wasmkeep_cluster::VERSION;\n')
        self.rust('wasmkeep-server/tests/guests/g/target/x.rs', 'env!("CARGO_PKG_VERSION")\n')
        self.rust('wasmkeep-sdk/src/lib.rs', 'env!("CARGO_PKG_VERSION_MAJOR")\n')
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_an_exception_that_is_none_any_more_fails(self):
        self.rust('wasmkeep-cli/src/new_cmd.rs', 'const SDK: &str = "";\n')
        self.fails('crates/wasmkeep-cli/src/new_cmd.rs: does not use CARGO_PKG_VERSION')

    def test_an_example_lockfile_with_another_sdk_version_fails(self):
        self.example('ts-jobs', '0.0.0')
        self.fails('examples/ts-jobs/package-lock.json: packages.../../sdks/typescript.version is 0.0.0')

    def test_the_test_guest_lockfile_with_another_sdk_version_fails(self):
        self.guest('0.0.0')
        self.fails('crates/wasmkeep-server/tests/guests/ts-fetch/package-lock.json: '
                   'packages.../../../../../sdks/typescript.version is 0.0.0')

    def test_a_workspace_bump_alone_fails_for_every_manifest(self):
        self.workspace('1.3.0')
        self.fails(PACKAGE, f'{LOCK}: version is', f'{LOCK}: packages."".version is')

    def test_a_missing_manifest_fails(self):
        (self.root / PACKAGE).unlink()
        self.fails(f'{PACKAGE}: cannot read')

    def test_a_manifest_without_a_version_fails(self):
        (self.root / PACKAGE).write_text(json.dumps({'name': 'sdk'}))
        self.fails(f'{PACKAGE}: no version at version')

    def test_a_missing_workspace_version_fails(self):
        (self.root / 'Cargo.toml').write_text('[workspace]\nmembers = []\n')
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn('no [workspace.package] version', result.stderr)

    def roadmap(self, now, planned):
        rows = ''.join(f'| **{version}** | A theme | Work |\n' for version in planned)
        (self.root / 'ROADMAP.md').write_text(
            f'# Roadmap\n\n**[0.1.0](old.md)**\n\n## Now\n\n**[{now}](a.md)** does it. Before it, **[1.1.0](b.md)**.\n\n'
            f'## Next\n\n| Release | Theme | Work |\n| --- | --- | --- |\n{rows}\n## Later\n\n| **1.1** | no plan |\n')

    def test_a_roadmap_of_this_release_or_of_the_next_passes(self):
        for now, planned in (('1.2.0', ['1.3', '1.10']), ('1.3.0', ['1.4'])):
            self.roadmap(now, planned)
            result = self.check()
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_roadmap_that_lags_behind_fails(self):
        self.roadmap('1.1.0', ['1.3'])
        self.fails('ROADMAP.md: Now begins with 1.1, this is 1.2.3')
        self.roadmap('1.2.0', ['1.2', '1.3'])
        self.fails('ROADMAP.md: Next still plans 1.2, this is 1.2.3')


if __name__ == '__main__':
    unittest.main()
