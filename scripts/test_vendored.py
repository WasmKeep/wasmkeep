"""Tests for scripts/vendored.py: the vendored libsqlite3-sys as it is, and
each way in which it can stop being what it says."""
import importlib.util
import io
import hashlib
import json
import pathlib
import shutil
import tarfile
import tempfile
import unittest
import zipfile

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('vendored', HERE / 'vendored.py')
vendored = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vendored)
NAME = vendored.NAME


class Vendored(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = pathlib.Path(tmp.name)
        shutil.copytree(vendored.ROOT / 'vendor', self.root / 'vendor')
        shutil.copy(vendored.ROOT / 'Cargo.lock', self.root)
        shutil.copytree(vendored.ROOT / '.cargo', self.root / '.cargo')
        (self.root / vendored.HOST).parent.mkdir(parents=True)
        shutil.copy(vendored.ROOT / vendored.HOST, self.root / vendored.HOST)
        self.crate = self.root / 'vendor' / NAME
        self.version = vendored.check(self.root)

    def change(self, path, old, new):
        file = self.root / path
        text = file.read_text()
        self.assertIn(old, text)
        file.write_text(text.replace(old, new))

    def refused(self, why):
        with self.assertRaises(vendored.Wrong) as caught:
            vendored.check(self.root)
        self.assertIn(why, str(caught.exception))

    def test_an_edit_of_sqlite_is_refused(self):
        with open(self.crate / 'sqlite3/sqlite3.c', 'a') as file:
            file.write('\n')
        self.refused("sqlite3.c: not upstream's")

    def test_an_edit_of_its_header_is_refused(self):
        with open(self.crate / 'sqlite3/sqlite3.h', 'a') as file:
            file.write('\n')
        self.refused("sqlite3.h: not upstream's")

    def test_a_file_more_or_less_is_refused(self):
        (self.crate / 'src/more.rs').touch()
        self.refused('more.rs: not a file of upstream')
        (self.crate / 'src/more.rs').unlink()
        (self.crate / 'LICENSE').unlink()
        self.refused('LICENSE: in UPSTREAM.sha256, and missing')

    def test_advisories_read_for_another_version_are_refused(self):
        self.change('vendor/upstream/Cargo.lock', f'"{self.version}"', '"0.24.2"')
        self.refused('the advisories are read for 0.24.2')

    def test_advisories_read_for_the_copy_itself_are_refused(self):
        self.change('vendor/upstream/Cargo.lock', f'"{self.version}"\nsource = "{vendored.REGISTRY}"',
                    f'"{self.version}"')
        self.refused('not one libsqlite3-sys of crates.io')

    def test_a_build_with_the_published_crate_is_refused(self):
        self.change('Cargo.lock', f'name = "{NAME}"\nversion = "{self.version}"',
                    f'name = "{NAME}"\nversion = "{self.version}"\nsource = "{vendored.REGISTRY}"')
        self.refused('does not use the vendored')

    def test_changes_read_against_another_sqlite_are_refused(self):
        self.change(f'vendor/{NAME}/stops.rs', 'const SOURCE_ID: &str =\n    "20',
                    'const SOURCE_ID: &str =\n    "19')
        self.refused('was read against another SQLite')

    def test_other_changes_need_another_mark(self):
        stops = f'vendor/{NAME}/stops.rs'
        mark = vendored.one(r'^const MARK: &str = "([^"]+)";', self.crate / 'stops.rs')
        # A comment is no change.
        self.change(stops, '    // Whether the running statement must stop.\n', '    // Other words.\n')
        vendored.check(self.root)
        self.change(stops, 'nLook<65536', 'nLook<65535')
        self.refused(f'others than those that got the mark "{mark}"')
        # The name alone, or the one it has, is not enough.
        with self.assertRaises(vendored.Wrong):
            vendored.give_mark(self.root, mark)
        self.change(stops, f'const MARK: &str = "{mark}"', 'const MARK: &str = "alt0"')
        self.refused('others than those')
        vendored.give_mark(self.root, 'new1')
        self.assertIn('const MARK: &str = "new1";', (self.crate / 'stops.rs').read_text())
        self.change(vendored.HOST, 'const SQLITE_MARK: &str = "', 'const SQLITE_MARK: &str = "x')
        self.refused('SQLITE_MARK is')

    def published(self, change=None):
        """A .crate file of the vendored files, whose digest the lock has."""
        path = self.root / f'{NAME}-{self.version}.crate'
        with tarfile.open(path, 'w:gz') as tar:
            files = {n: f.read_bytes() for n, f in vendored.upstream_files(self.crate).items()}
            build = (self.crate / 'build.rs').read_text()
            files['build.rs'] = vendored.upstream_build(build).encode()
            for name, data in files.items():
                data += b'\n' if name == change else b''
                info = tarfile.TarInfo(f'{NAME}-{self.version}/{name}')
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        _, checksum = vendored.upstream_release(self.root)
        self.change('vendor/upstream/Cargo.lock', checksum, vendored.digest(path.read_bytes()))
        return path

    def test_compare_reads_the_published_file(self):
        self.assertEqual(vendored.compare(self.root, self.published()), self.version)
        with self.assertRaises(vendored.Wrong) as caught:
            vendored.compare(self.root, self.published(change='sqlite3/sqlite3.c'))
        self.assertIn('sqlite3.c: differs', str(caught.exception))

    def test_compare_reads_build_rs_outside_the_marks(self):
        path = self.published()
        self.change(f'vendor/{NAME}/build.rs', '.flag("-DSQLITE_CORE")', '.flag("-DOTHER")')
        with self.assertRaises(vendored.Wrong) as caught:
            vendored.compare(self.root, path)
        self.assertIn('build.rs: differs', str(caught.exception))

    def test_a_mark_that_does_not_end_is_refused(self):
        for text in ['// WasmKeep: x\n', '// WasmKeep end\n', '// WasmKeep: x\n// WasmKeep: y\n']:
            with self.assertRaises(vendored.Wrong):
                vendored.upstream_build(text)
        text = 'a\n    // WasmKeep: x\n    b\n    //-  c\n    // WasmKeep end\nd\n'
        self.assertEqual(vendored.upstream_build(text), 'a\n  c\nd\n')

    def switch(self, value):
        self.change('.cargo/config.toml', 'WASMKEEP_UPSTREAM_SQLITE = "0"',
                    f'WASMKEEP_UPSTREAM_SQLITE = "{value}"')

    def test_another_sqlite_is_accepted_only_without_the_changes(self):
        self.change(f'vendor/{NAME}/stops.rs', '"2026-', '"2025-')
        self.refused('was read against another SQLite')
        self.switch(1)
        self.assertEqual(vendored.check(self.root), self.version)
        self.assertTrue(vendored.unchanged(self.root))

    def test_the_switch_left_on_is_refused(self):
        self.switch(1)
        self.refused('put WASMKEEP_UPSTREAM_SQLITE back')

    def test_a_binary_has_the_sqlite_that_builds_are_to_have(self):
        text = (self.crate / 'sqlite3/sqlite3.c').read_text()
        source_id = vendored.re.search(r'#define SQLITE_SOURCE_ID +"([^"]+)"', text)[1]
        file = self.root / 'binary'
        mark = vendored.one(r'^const MARK: &str = "([^"]+)";', self.crate / 'stops.rs')
        for end, switched, fits in [(mark, 0, True), (source_id[-4:], 0, False),
                                    (mark, 1, False), (source_id[-4:], 1, True)]:
            # fts5 has the id as it was, changed or not.
            file.write_bytes(f'\0{source_id[:-4]}{end}\0fts5: {source_id}\0'.encode())
            if switched and not vendored.unchanged(self.root):
                self.switch(1)
            if fits:
                vendored.built(self.root, file)
            else:
                with self.assertRaises(vendored.Wrong):
                    vendored.built(self.root, file)
        file.write_bytes(b'nothing')
        with self.assertRaises(vendored.Wrong):
            vendored.built(self.root, file)

    def test_the_switch_is_0_or_1(self):
        self.switch('yes')
        with self.assertRaises(vendored.Wrong):
            vendored.unchanged(self.root)

    def test_a_newer_amalgamation_is_taken_by_its_digest(self):
        crate = self.published()
        archive = self.root / 'sqlite-amalgamation-1.zip'
        have = vendored.sqlite_version((self.crate / 'sqlite3/sqlite3.h').read_text())
        major, minor, _ = have.split('.')
        def pack(version):
            with zipfile.ZipFile(archive, 'w') as file:
                for name in vendored.SQLITE:
                    text = (self.crate / 'sqlite3' / name).read_text()
                    text = text.replace('"2026-', '"2027-').replace(f'"{have}"', f'"{version}"')
                    file.writestr(f'sqlite-1/{name}', text)
            return hashlib.sha3_256(archive.read_bytes()).hexdigest()
        other = pack(f'{major}.{int(minor) + 1}.0')
        with self.assertRaises(vendored.Wrong) as caught:
            vendored.amalgamation(self.root, archive, other)
        self.assertIn('only a patch release', str(caught.exception))
        self.assertIsNone(vendored.newer(self.root))
        patch = f'{major}.{minor}.99'
        sha3 = pack(patch)
        with self.assertRaises(vendored.Wrong):
            vendored.amalgamation(self.root, archive, '00')
        self.assertEqual(vendored.check(self.root), self.version)
        vendored.amalgamation(self.root, archive, sha3)
        self.assertEqual(vendored.newer(self.root), [patch, sha3, archive.name])
        self.refused('was read against another SQLite than 2027-')
        self.switch(1)
        self.assertEqual(vendored.check(self.root), self.version)
        self.assertEqual(vendored.compare(self.root, crate), self.version)

    def test_compare_refuses_another_file(self):
        path = self.published()
        path.write_bytes(path.read_bytes() + b'\n')
        with self.assertRaises(vendored.Wrong) as caught:
            vendored.compare(self.root, path)
        self.assertIn('not libsqlite3-sys', str(caught.exception))

    def test_the_sbom_names_the_release_and_the_patch(self):
        ref, user = f'path+file:///somewhere/vendor/{NAME}#{self.version}', 'registry#rusqlite'
        component = {'type': 'library', 'bom-ref': ref, 'name': NAME, 'version': self.version,
                     'purl': f'pkg:cargo/{NAME}@{self.version}?download_url=file://../../vendor'}
        path = self.root / 'sbom.json'
        path.write_text(json.dumps({
            'components': [component, {'name': 'rusqlite', 'version': '1', 'bom-ref': user}],
            'dependencies': [{'ref': user, 'dependsOn': ['other', ref]}, {'ref': ref}]}))
        vendored.sbom(self.root, path)
        written = path.read_text()
        self.assertNotIn('file://', written)
        document = json.loads(written)
        ours, other = document['components']
        self.assertEqual(ours['purl'], f'pkg:cargo/{NAME}@{self.version}')
        self.assertEqual(ours['pedigree']['patches'][0]['type'], 'unofficial')
        self.assertIn('stops.rs', ours['pedigree']['patches'][0]['diff']['url'])
        self.assertEqual(ours['pedigree']['ancestors'][0]['purl'], ours['purl'])
        self.assertEqual(document['dependencies'],
                         [{'ref': user, 'dependsOn': ['other', ours['bom-ref']]},
                          {'ref': ours['bom-ref']}])
        self.assertNotIn('pedigree', other)

    def test_an_sbom_without_the_crate_is_refused(self):
        path = self.root / 'sbom.json'
        path.write_text(json.dumps({'components': [], 'dependencies': []}))
        with self.assertRaises(vendored.Wrong):
            vendored.sbom(self.root, path)


if __name__ == '__main__':
    unittest.main()
