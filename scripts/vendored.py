#!/usr/bin/env python3
"""The vendored libsqlite3-sys (vendor/libsqlite3-sys): is it what it says?

  scripts/vendored.py check            the files taken from upstream are
                                       upstream's, and every place that names
                                       a version names the same one
  scripts/vendored.py compare CRATE    the same files against the .crate file
                                       itself, whose own digest is the one
                                       that crates.io gave to Cargo.lock
  scripts/vendored.py record           write UPSTREAM.sha256 again, after an
                                       update (then run compare)
  scripts/vendored.py sbom FILE        in an SBOM of cargo-cyclonedx, name the
                                       crate for what it is: upstream's
                                       release, with our changes

`check` needs nothing but the repository. The advisories are cargo-deny's:
vendor/upstream/ is a project that depends on the crate as crates.io has it,
since a crate at a path is skipped (vendor/libsqlite3-sys/README.md).
"""
import hashlib
import json
import pathlib
import re
import sys
import tarfile
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent
NAME = 'libsqlite3-sys'
REGISTRY = 'registry+https://github.com/rust-lang/crates.io-index'
# Ours, or changed by us: README.md says how.
OURS = {'README.md', 'UPSTREAM.sha256', 'build.rs', 'stops.rs'}
CHANGES = f'vendor/{NAME}/stops.rs'


class Wrong(Exception):
    pass


def digest(data):
    return hashlib.sha256(data).hexdigest()


def upstream_files(crate):
    """The vendored files that are to be upstream's, by path."""
    files = {p.relative_to(crate).as_posix(): p for p in crate.rglob('*') if p.is_file()}
    return {name: p for name, p in sorted(files.items()) if name not in OURS}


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
    if one(r'^const SOURCE_ID: &str =\s+"([^"]+)";', crate / 'stops.rs') != source_id:
        raise Wrong(f'{CHANGES} was read against another SQLite than {source_id}')
    return version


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
    for name, file in upstream_files(crate).items():
        if published.get(name) != file.read_bytes():
            raise Wrong(f'vendor/{NAME}/{name}: differs from the file in {path.name}')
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
            case ['compare', crate]:
                print(f'vendor/{NAME}: the files of {NAME} {compare(ROOT, pathlib.Path(crate))}')
            case ['record']:
                record(ROOT)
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
