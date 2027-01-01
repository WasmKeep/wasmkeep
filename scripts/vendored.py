#!/usr/bin/env python3
"""The vendored libsqlite3-sys (vendor/libsqlite3-sys): is it what it says?

  scripts/vendored.py check            the files taken from upstream are
                                       upstream's, and every place that names
                                       a version names the same one
  scripts/vendored.py compare [CRATE]  the same files, and build.rs but for
                                       what is marked as ours, against the
                                       .crate file itself, whose own digest is
                                       the one that crates.io gave to
                                       Cargo.lock; by default the one that
                                       `cargo fetch` keeps
  scripts/vendored.py amalgamation ZIP SHA3
                                       take sqlite3.c and its headers from the
                                       amalgamation of sqlite.org, whose page
                                       gives the SHA3-256: a fix that no
                                       release of the crate has yet
  scripts/vendored.py record           write UPSTREAM.sha256 again, after an
                                       update (then run compare)
  scripts/vendored.py mark NEW         give the changes of stops.rs another mark
                                       (four characters, as `alt4`), which the
                                       source id of SQLite ends with, once they
                                       are others than those it was given to
  scripts/vendored.py built FILE       a binary has the SQLite that every build
                                       is to have (.cargo/config.toml)
  scripts/vendored.py sbom FILE        in an SBOM of cargo-cyclonedx, name the
                                       crate for what it is: upstream's
                                       release, with our changes

`check` needs nothing but the repository. The advisories are cargo-deny's:
vendor/upstream/ is a project that depends on the crate as crates.io has it,
since a crate at a path is skipped (vendor/libsqlite3-sys/README.md).
"""
import hashlib
import json
import os
import pathlib
import re
import sys
import tarfile
import tomllib
import zipfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
NAME = 'libsqlite3-sys'
REGISTRY = 'registry+https://github.com/rust-lang/crates.io-index'
# Ours, or changed by us: README.md says how.
OURS = {'AMALGAMATION', 'README.md', 'UPSTREAM.sha256', 'build.rs', 'stops.rs'}
# What `amalgamation` replaces.
SQLITE = ['sqlite3.c', 'sqlite3.h', 'sqlite3ext.h']
CHANGES = f'vendor/{NAME}/stops.rs'
# Where the host has the mark too.
HOST = 'crates/wasmkeep-storage/src/db.rs'


class Wrong(Exception):
    pass


def digest(data):
    return hashlib.sha256(data).hexdigest()


def upstream_files(crate):
    """The vendored files that are to be upstream's, by path."""
    files = {p.relative_to(crate).as_posix(): p for p in crate.rglob('*') if p.is_file()}
    return {name: p for name, p in sorted(files.items()) if name not in OURS}


def unchanged(root):
    """Whether every build has SQLite as published (.cargo/config.toml)."""
    env = tomllib.loads((root / '.cargo/config.toml').read_text())['env']
    value = env['WASMKEEP_UPSTREAM_SQLITE']
    if value not in ('0', '1'):
        raise Wrong(f'.cargo/config.toml: WASMKEEP_UPSTREAM_SQLITE is "0" or "1", not {value!r}')
    return value == '1'


def upstream_build(text):
    """build.rs as upstream has it: without what is between our marks, but for
    its own lines, kept there as `//-`."""
    lines, ours = [], False
    for line in text.splitlines(keepends=True):
        mark = line.strip()
        if mark == '// WasmKeep end':
            if not ours:
                raise Wrong('build.rs: a mark ends that did not begin')
            ours = False
        elif mark.startswith('// WasmKeep'):
            if ours:
                raise Wrong('build.rs: a mark begins in another')
            ours = True
        elif not ours:
            lines.append(line)
        elif mark.startswith('//-'):
            lines.append(line.split('//-', 1)[1])
    if ours:
        raise Wrong('build.rs: a mark does not end')
    return ''.join(lines)


def recorded(crate):
    lines = (crate / 'UPSTREAM.sha256').read_text().splitlines()
    return {name: value for value, name in (line.split('  ', 1) for line in lines)}


def record(root):
    crate = root / 'vendor' / NAME
    text = ''.join(f'{digest(p.read_bytes())}  {n}\n' for n, p in upstream_files(crate).items())
    (crate / 'UPSTREAM.sha256').write_text(text)


def locked(path):
    """The packages named libsqlite3-sys in a Cargo.lock."""
    return [p for p in tomllib.loads(path.read_text())['package'] if p['name'] == NAME]


def upstream_release(root):
    """The release in vendor/upstream/Cargo.lock: its version and digest."""
    found = locked(root / 'vendor/upstream/Cargo.lock')
    if len(found) != 1 or found[0].get('source') != REGISTRY:
        raise Wrong(f'vendor/upstream/Cargo.lock: not one {NAME} of crates.io, which is what the '
                    'advisories are read for')
    return found[0]['version'], found[0]['checksum']


def one(pattern, path):
    found = re.findall(pattern, path.read_text(), re.M)
    if len(found) != 1:
        raise Wrong(f'{path.name}: {len(found)} matches of {pattern}')
    return found[0]


def check(root):
    """The version, once every file and every version is what it should be."""
    crate = root / 'vendor' / NAME
    want, have = recorded(crate), upstream_files(crate)
    for name in sorted(want.keys() | have.keys()):
        if name not in have:
            raise Wrong(f'vendor/{NAME}/{name}: in UPSTREAM.sha256, and missing')
        if name not in want:
            raise Wrong(f'vendor/{NAME}/{name}: not a file of upstream\'s in UPSTREAM.sha256')
        if digest(have[name].read_bytes()) != want[name]:
            raise Wrong(f'vendor/{NAME}/{name}: not upstream\'s. A change to SQLite goes in '
                        f'{CHANGES}')
    version, _ = upstream_release(root)
    vendored = tomllib.loads((crate / 'Cargo.toml').read_text())['package']['version']
    if vendored != version:
        raise Wrong(f'vendored: {NAME} {vendored}; the advisories are read for {version} '
                    '(vendor/upstream/Cargo.lock)')
    built = locked(root / 'Cargo.lock')
    if [(p['version'], p.get('source')) for p in built] != [(version, None)]:
        raise Wrong(f'Cargo.lock: the build does not use the vendored {NAME} {version} alone')
    source_id = one(r'^#define SQLITE_SOURCE_ID +"([^"]+)"', crate / 'sqlite3/sqlite3.c')
    read = one(r'^const SOURCE_ID: &str =\s+"([^"]+)";', crate / 'stops.rs')
    if read != source_id and not unchanged(root):
        raise Wrong(f'{CHANGES} was read against another SQLite than {source_id}: read it again, '
                    'or have every build without it (.cargo/config.toml)')
    if read == source_id and unchanged(root):
        raise Wrong(f'.cargo/config.toml builds SQLite as published, and {CHANGES} was read '
                    'against this one: put WASMKEEP_UPSTREAM_SQLITE back to "0"')
    check_mark(root)
    return version


def stops(text):
    """The digest of the changes in stops.rs: the texts, and what puts them in
    place, without our comments."""
    _, found, rest = text.partition('\nconst STOPS: ')
    if not found:
        raise Wrong(f'{CHANGES}: no STOPS')
    lines = [line for line in rest.splitlines() if not line.lstrip().startswith('//')]
    return digest('\n'.join(lines).encode())


def check_mark(root):
    """A binary says by its mark which changes it has: others need another."""
    path = root / CHANGES
    mark = one(r'^const MARK: &str = "([^"]+)";', path)
    given, to = one(r'^// MARK "([^"]+)" is for the changes ([0-9a-f]{64})\.$', path)
    if (mark, stops(path.read_text())) != (given, to):
        raise Wrong(f'{CHANGES}: the changes are others than those that got the mark "{given}". '
                    'Give them a new one: scripts/vendored.py mark NEW')
    host = one(r'^const SQLITE_MARK: &str = "([^"]+)";', root / HOST)
    if host != mark:
        raise Wrong(f'{HOST}: SQLITE_MARK is "{host}", and MARK of {CHANGES} "{mark}"')


def give_mark(root, new):
    path = root / CHANGES
    text, old = path.read_text(), one(r'^const MARK: &str = "([^"]+)";', path)
    if not re.fullmatch('[a-z0-9]{4}', new) or new == old:
        raise Wrong(f'{new}: not four other characters than "{old}"')
    text = text.replace(f'const MARK: &str = "{old}";', f'const MARK: &str = "{new}";')
    text = re.sub(r'^// MARK "[^"]+" is for the changes [0-9a-f]{64}\.$',
                  f'// MARK "{new}" is for the changes {stops(text)}.', text, flags=re.M)
    path.write_text(text)
    host = root / HOST
    host.write_text(re.sub(r'^const SQLITE_MARK: &str = "[^"]+";',
                           f'const SQLITE_MARK: &str = "{new}";', host.read_text(), flags=re.M))
    check_mark(root)


def fetched(root):
    """The .crate file that `cargo fetch` keeps."""
    version, _ = upstream_release(root)
    home = pathlib.Path(os.environ.get('CARGO_HOME') or pathlib.Path.home() / '.cargo')
    found = sorted(home.glob(f'registry/cache/*/{NAME}-{version}.crate'))
    if not found:
        raise Wrong(f'no {NAME}-{version}.crate: cargo fetch --manifest-path '
                    'vendor/upstream/Cargo.toml')
    return found[0]


def amalgamation(root, path, sha3):
    """SQLite's three files from the archive of sqlite.org."""
    if hashlib.sha3_256(path.read_bytes()).hexdigest() != sha3.lower():
        raise Wrong(f'{path}: not the archive with the SHA3-256 {sha3}')
    crate = root / 'vendor' / NAME
    files = {}
    with zipfile.ZipFile(path) as archive:
        for name in SQLITE:
            found = [n for n in archive.namelist() if n.split('/')[-1] == name]
            if len(found) != 1:
                raise Wrong(f'{path}: {len(found)} files named {name}')
            files[name] = archive.read(found[0])
    have = sqlite_version((crate / 'sqlite3/sqlite3.h').read_text())
    new = sqlite_version(files['sqlite3.h'].decode())
    if new.split('.')[:2] != have.split('.')[:2]:
        raise Wrong(f'{path}: SQLite {new}. The crate and its bindings are for {have}: only a '
                    'patch release of that fits')
    for name, data in files.items():
        (crate / 'sqlite3' / name).write_bytes(data)
    (crate / 'AMALGAMATION').write_text(f'{new}  {sha3.lower()}  {path.name}\n')
    record(root)


def sqlite_version(header):
    found = re.findall(r'^#define SQLITE_VERSION +"([0-9.]+)"', header, re.M)
    if len(found) != 1:
        raise Wrong('sqlite3.h: not one SQLITE_VERSION')
    return found[0]


def newer(root):
    """What AMALGAMATION says, while SQLite is newer than the crate."""
    path = root / 'vendor' / NAME / 'AMALGAMATION'
    return path.read_text().split() if path.exists() else None


def built(root, path):
    """The source id in a binary: changed or not, as every build is to be."""
    crate = root / 'vendor' / NAME
    source_id = one(r'^#define SQLITE_SOURCE_ID +"([^"]+)"', crate / 'sqlite3/sqlite3.c')
    mark = one(r'^const MARK: &str = "([^"]+)";', crate / 'stops.rs')
    data, start = path.read_bytes(), source_id[:-4].encode()
    # The id as it was is in the changed one too: fts5 has it in a text.
    if start not in data:
        raise Wrong(f'{path}: no SQLite {source_id}')
    if (start + mark.encode() in data) == unchanged(root):
        has, wants = ('with', 'without') if unchanged(root) else ('without', 'with')
        raise Wrong(f'{path}: its SQLite is {has} the changes, and every build is to be {wants}: '
                    'WASMKEEP_UPSTREAM_SQLITE in the environment of the build?')


def compare(root, path):
    """The vendored files against the published .crate file."""
    version, checksum = upstream_release(root)
    data = path.read_bytes()
    if digest(data) != checksum:
        raise Wrong(f'{path}: not {NAME} {version} as crates.io gave it to vendor/upstream/Cargo.lock')
    crate = root / 'vendor' / NAME
    with tarfile.open(path) as tar:
        published = {m.name.split('/', 1)[1]: tar.extractfile(m).read()
                     for m in tar.getmembers() if m.isfile()}
    # Taken from sqlite.org since: `amalgamation` compared them.
    ours = {f'sqlite3/{n}' for n in SQLITE} if newer(root) else set()
    for name, file in upstream_files(crate).items():
        if name not in ours and published.get(name) != file.read_bytes():
            raise Wrong(f'vendor/{NAME}/{name}: differs from the file in {path.name}')
    if upstream_build((crate / 'build.rs').read_text()).encode() != published.get('build.rs'):
        raise Wrong(f'vendor/{NAME}/build.rs: differs from the file in {path.name} outside the '
                    'marks')
    return version


def sbom(root, path):
    """The address of upstream's release, which is what a scanner looks up,
    and in the pedigree that this copy is changed, by what and how."""
    version, checksum = upstream_release(root)
    changes = (root / CHANGES).read_bytes()
    document = json.loads(path.read_text())
    found = [c for c in document['components'] if c['name'] == NAME]
    if len(found) != 1 or found[0]['version'] != version:
        raise Wrong(f'{path}: not one {NAME} {version}')
    address = f'pkg:cargo/{NAME}@{version}'
    where = f'https://github.com/WasmKeep/wasmkeep/blob/main/{CHANGES}'
    old, new = found[0]['bom-ref'], f'{address}#wasmkeep'
    found[0].update({
        'bom-ref': new,
        'purl': address,
        'pedigree': {
            'ancestors': [{'type': 'library', 'name': NAME, 'version': version, 'purl': address,
                           'hashes': [{'alg': 'SHA-256', 'content': checksum}]}],
            'patches': [{'type': 'unofficial', 'diff': {'url': where}}],
            'notes': 'Built from upstream\'s source with the changes of '
                     f'{CHANGES} (SHA-256 {digest(changes)}): SQLite looks in more places '
                     'whether to stop a statement.',
        },
    })
    if unchanged(root):
        del found[0]['pedigree']['patches']
        found[0]['pedigree']['notes'] = 'Built from upstream\'s source, without changes.'
    if newer(root):
        sqlite, sha3, archive = newer(root)
        found[0]['pedigree']['notes'] += (f' SQLite is {sqlite}, newer than in this release: '
                                          f'from {archive} of sqlite.org (SHA3-256 {sha3}).')
    for entry in document['dependencies']:
        if entry['ref'] == old:
            entry['ref'] = new
        if 'dependsOn' in entry:
            entry['dependsOn'] = [new if d == old else d for d in entry['dependsOn']]
    path.write_text(json.dumps(document, indent=2) + '\n')


def main(args):
    try:
        match args:
            case ['check']:
                print(f'vendor/{NAME}: {check(ROOT)}, upstream\'s but for {", ".join(sorted(OURS))}')
                if unchanged(ROOT):
                    print('SQLite is built as published, WITHOUT the changes of stops.rs: '
                          '.cargo/config.toml')
                if newer(ROOT):
                    print(f'SQLite is NEWER than the crate: {" ".join(newer(ROOT))}. The advisories '
                          'are read for the crate\'s; delete AMALGAMATION with its next version')
            case ['compare', *crate] if len(crate) < 2:
                path = pathlib.Path(crate[0]) if crate else fetched(ROOT)
                print(f'vendor/{NAME}: the files of {NAME} {compare(ROOT, path)}')
            case ['amalgamation', archive, sha3]:
                amalgamation(ROOT, pathlib.Path(archive), sha3)
            case ['record']:
                record(ROOT)
            case ['mark', new]:
                give_mark(ROOT, new)
            case ['built', file]:
                built(ROOT, pathlib.Path(file))
                print(f'{file}: the SQLite it is to have')
            case ['sbom', file]:
                sbom(ROOT, pathlib.Path(file))
            case _:
                print(__doc__, file=sys.stderr)
                return 2
    except Wrong as e:
        print(f'error: {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
