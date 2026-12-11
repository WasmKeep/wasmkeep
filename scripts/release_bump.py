"""The version bump of a release, for scripts/release.sh (tests: test_release.py).

    python3 -I scripts/release_bump.py bump <old> <new> <date>
        Cargo.toml, the SDK manifests scripts/check-versions.py lists, the
        other copies of the TypeScript SDK's version in package-lock.json
        files, the Python SDK's __version__, the release-pinned links and
        commands in the docs (PINNED below), and the CHANGELOG heading
        `## <new> (unreleased)`, dated. The Cargo.lock files are cargo's
        (`cargo update --workspace`, run by release.sh).

    python3 -I scripts/release_bump.py check-locks <old> <new> <lockfile>...
        Each lockfile against its copy at HEAD: the only lines that may
        differ are the `version` lines of WasmKeep's own packages (a
        `wasmkeep` or `wasmkeep-*` package with no `source`), from <old> to
        <new>. Anything else (a dependency that moved, a package added or
        removed, a checksum) fails, naming the line.

    python3 -I scripts/release_bump.py check-assets <SHA256SUMS> <release.json>
        A draft release's files (the GitHub API's release object) against
        its SHA256SUMS (check_assets below).

    python3 -I scripts/release_bump.py check-versions-at <commit> <version>
        Every copy of the version the bump writes (Cargo.toml, the
        manifests check-versions.py lists, the Python SDK's __version__),
        read at <commit> with git show: each must say <version>.

Nothing here builds, runs cargo or touches the network.
"""
import ast
import datetime
import json
import pathlib
import re
import subprocess
import sys

try:
    import tomllib
except ModuleNotFoundError:
    sys.exit('release_bump.py needs Python 3.11 or later (tomllib)')

ROOT = pathlib.Path(__file__).resolve().parent.parent
VERSION = re.compile(r'^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$')

# Release-pinned text in the docs, `{v}` standing for a version: links into
# the repository at the release's tag, the Go module's install command, the
# release's downloads and image. Bumped in every tracked Markdown file but
# the history (CHANGELOG.md, the ADRs, the upgrade pages, benchmark
# results), which names old versions on purpose.
PINNED = [
    'github.com/WasmKeep/wasmkeep/blob/v{v}/',
    'github.com/WasmKeep/wasmkeep/tree/v{v}/',
    'github.com/WasmKeep/wasmkeep/releases/download/v{v}/',
    'github.com/wasmkeep/wasmkeep/sdks/go@v{v}',
    'ghcr.io/wasmkeep/wasmkeep:{v}',
    'wasmkeep-{v}-x86_64-unknown-linux-gnu',
    'wasmkeep-{v}-aarch64-unknown-linux-gnu',
    'here for `v{v}`',
]
PINNED_SKIP = re.compile(r'^(CHANGELOG\.md|docs/adr/.*|docs/deploy/upgrading-to-.*|bench/.*)$')

# Copies of the version that check-versions.py does not list.
PYTHON_VERSION = ('sdks/python/wasmkeep/__init__.py', re.compile(r'^__version__ = "([^"]*)"$', re.M))


class BumpError(Exception):
    pass


def parse_version(text):
    """(major, minor, patch) of `X.Y.Z`, or BumpError."""
    match = VERSION.match(text or '')
    if not match:
        raise BumpError(f"'{text}' is not a version X.Y.Z")
    return tuple(int(part) for part in match.groups())


def check_order(old, new):
    """The new version must be after the old one."""
    if parse_version(new) <= parse_version(old):
        raise BumpError(f'{new} is not after {old}, the current version')


def manifests(root=ROOT):
    """check-versions.py's MANIFESTS, read without running that script."""
    return manifests_in((root / 'scripts/check-versions.py').read_text())


def manifests_in(text):
    tree = ast.parse(text)
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == 'MANIFESTS' for target in node.targets):
            return ast.literal_eval(node.value)
    raise BumpError('scripts/check-versions.py has no MANIFESTS')


def set_json(text, keys, old, new):
    """`text` with the string at `keys` changed from old to new, the rest of
    the file byte for byte."""
    data = json.loads(text)
    node = data
    for key in keys[:-1]:
        node = node.get(key) if isinstance(node, dict) else None
    if not isinstance(node, dict) or node.get(keys[-1]) != old:
        raise BumpError(f'no {old} at {".".join(k or chr(34) * 2 for k in keys)}')
    node[keys[-1]] = new
    dumped = json.dumps(data, indent=2, ensure_ascii=False) + '\n'
    if json.dumps(json.loads(text), indent=2, ensure_ascii=False) + '\n' == text:
        return dumped
    # Not in npm's layout (package.json): change the one line, then check
    # that the result reads as the intended data.
    if keys != ('version',):
        raise BumpError('not in npm\'s JSON layout')
    changed, count = re.subn(r'^(  "version": )"' + re.escape(old) + '"', r'\g<1>"' + new + '"', text, flags=re.M)
    if count != 1 or json.loads(changed) != data:
        raise BumpError('cannot change the top-level version alone')
    return changed


def set_line(text, pattern, old, new, what):
    """`text` with the one line matching `pattern` (group 1 the version)
    changed from old to new."""
    matches = list(pattern.finditer(text))
    if len(matches) != 1:
        raise BumpError(f'{len(matches)} lines for {what}, expected one')
    match = matches[0]
    if match.group(1) != old:
        raise BumpError(f'{what} is {match.group(1)}, expected {old}')
    start, end = match.span(1)
    return text[:start] + new + text[end:]


def bump_manifest(text, kind, keys, old, new):
    if kind == 'json':
        return set_json(text, keys, old, new)
    name = re.escape(keys[0])
    if kind == 'toml':
        if keys != ('project', 'version'):
            raise BumpError(f'unsupported TOML path {keys}')
        section = re.search(r'^\[project\]\n(.*?)(?=^\[|\Z)', text, re.M | re.S)
        if not section:
            raise BumpError('no [project] table')
        body = set_line(section.group(1), re.compile(r'^version = "([^"]*)"$', re.M), old, new, 'project.version')
        return text[:section.start(1)] + body + text[section.end(1):]
    if kind == 'c':
        return set_line(text, re.compile(r'^[ \t]*#[ \t]*define[ \t]+' + name + r'[ \t]+"([^"\n]*)"', re.M),
                        old, new, keys[0])
    if kind == 'zig':
        return set_line(text, re.compile(r'^pub const ' + name + r'(?: *: *\[\]const u8)? *= *"([^"\n]*)";', re.M),
                        old, new, keys[0])
    raise BumpError(f'unknown format {kind}')


def bump_cargo_toml(text, old, new):
    section = re.search(r'^\[workspace\.package\]\n(.*?)(?=^\[|\Z)', text, re.M | re.S)
    if not section:
        raise BumpError('Cargo.toml has no [workspace.package]')
    body = set_line(section.group(1), re.compile(r'^version = "([^"]*)"$', re.M), old, new,
                    'workspace.package.version')
    return text[:section.start(1)] + body + text[section.end(1):]


def bump_changelog(text, new, date):
    """`## <new> (unreleased)` becomes `## <new> (<date>)`; a heading already
    dated with `date` is kept. Any other state fails."""
    heading = re.compile(r'^## ' + re.escape(new) + r'(?: \(([^)]*)\))?[ \t]*$', re.M)
    found = list(heading.finditer(text))
    if len(found) != 1:
        raise BumpError(f'CHANGELOG.md: {len(found)} sections for {new}, expected one: write the release\'s section first')
    match = found[0]
    if match.group(1) == date:
        return text
    if match.group(1) not in ('unreleased', None):
        raise BumpError(f'CHANGELOG.md: the {new} section is dated {match.group(1)}, not unreleased')
    return text[:match.start()] + f'## {new} ({date})' + text[match.end():]


def bump_pinned(text, old, new):
    for pattern in PINNED:
        text = text.replace(pattern.format(v=old), pattern.format(v=new))
    return text


def ts_sdk_entries(data):
    """The keys of a package-lock.json's `packages` that are the TypeScript
    SDK of this repository (a relative path ending in sdks/typescript)."""
    packages = data.get('packages') if isinstance(data, dict) else None
    if not isinstance(packages, dict):
        return []
    return [key for key in packages
            if key == '' and data.get('name') == '@wasmkeep/sdk'
            or re.fullmatch(r'(\.\./)+sdks/typescript', key)]


def tracked(root, *patterns):
    out = subprocess.run(['git', 'ls-files', '-z', '--', *patterns], cwd=root, check=True,
                         capture_output=True).stdout.decode()
    return [path for path in out.split('\0') if path]


def bump(root, old, new, date):
    """Writes every change; returns the files changed."""
    parse_version(old)
    check_order(old, new)
    edits = {}

    def edit(path, change):
        text = edits.get(path)
        if text is None:
            text = (root / path).read_text()
        try:
            edits[path] = change(text)
        except BumpError as error:
            raise BumpError(f'{path}: {error}') from None

    edit('Cargo.toml', lambda t: bump_cargo_toml(t, old, new))
    for path, kind, keys in manifests(root):
        edit(path, lambda t, kind=kind, keys=keys: bump_manifest(t, kind, tuple(keys), old, new))
    # Every other copy of the TypeScript SDK in a lockfile (examples, test
    # guests, the bench apps), so none is left behind.
    listed = {(path, tuple(keys)) for path, kind, keys in manifests(root) if kind == 'json'}
    for path in tracked(root, '*package-lock.json'):
        data = json.loads((root / path).read_text())
        for key in ts_sdk_entries(data):
            keys = ('packages', key, 'version')
            if (path, keys) in listed or data['packages'][key].get('version') != old:
                continue
            edit(path, lambda t, keys=keys: set_json(t, keys, old, new))
    path, pattern = PYTHON_VERSION
    edit(path, lambda t: set_line(t, pattern, old, new, '__version__'))
    edit('CHANGELOG.md', lambda t: bump_changelog(t, new, date))
    for path in tracked(root, '*.md'):
        if PINNED_SKIP.match(path):
            continue
        text = edits.get(path, (root / path).read_text())
        changed = bump_pinned(text, old, new)
        if changed != text:
            edits[path] = changed
    written = []
    for path, text in edits.items():
        if (root / path).read_text() != text:
            (root / path).write_text(text)
            written.append(path)
    return sorted(written)


def own_package(block):
    """Whether a Cargo.lock [[package]] block is WasmKeep's own: named
    wasmkeep or wasmkeep-*, with no source (a path dependency)."""
    names = re.findall(r'^name = "([^"]*)"$', block, re.M)
    return (len(names) == 1 and (names[0] == 'wasmkeep' or names[0].startswith('wasmkeep-'))
            and not re.search(r'^source = ', block, re.M))


def check_lock(before, after, old, new):
    """Errors (a list of strings) for a Cargo.lock bump from `before` to
    `after` that changes anything but WasmKeep's own package versions."""
    errors = []
    a, b = before.splitlines(), after.splitlines()
    if len(a) != len(b):
        return [f'{len(b) - len(a):+d} lines: a package or a dependency was added or removed']
    # The [[package]] block each line belongs to, in the new file.
    starts = [i for i, line in enumerate(b) if line == '[[package]]'] + [len(b)]
    block_of = {}
    for start, end in zip(starts, starts[1:]):
        block = '\n'.join(b[start:end])
        for i in range(start, end):
            block_of[i] = block
    for i, (x, y) in enumerate(zip(a, b)):
        if x == y:
            continue
        if x == f'version = "{old}"' and y == f'version = "{new}"' and own_package(block_of.get(i, '')):
            continue
        errors.append(f'line {i + 1}: {x!r} became {y!r}')
    if errors:
        return errors
    # The same, read as data: only own packages' versions moved.
    try:
        pa, pb = tomllib.loads(before).get('package', []), tomllib.loads(after).get('package', [])
    except tomllib.TOMLDecodeError as error:
        return [f'not a lockfile: {error}']
    if len(pa) != len(pb):
        return ['a package was added or removed']
    for x, y in zip(pa, pb):
        if x == y:
            continue
        if ('source' not in x and own_package(f'name = "{x.get("name")}"') and x.get('version') == old
                and y == dict(x, version=new)):
            continue
        errors.append(f'package {x.get("name")} {x.get("version")} differs in more than its version')
    return errors


def check_assets(sums_text, assets):
    """Errors for a release whose files are not what SHA256SUMS says.
    `assets` maps each attached file's name to its digest ("sha256:...", or
    empty when GitHub gives none). SHA256SUMS lists every file but itself;
    each listed file and SHA256SUMS have a `.sigstore.json` bundle; nothing
    else is attached; each listed file's digest is the one listed."""
    sums = {}
    for line in sums_text.splitlines():
        if not line.strip():
            continue
        parts = line.split(maxsplit=1)
        if len(parts) != 2 or not re.fullmatch(r'[0-9a-f]{64}', parts[0]):
            return [f'SHA256SUMS: not a checksum line: {line!r}']
        sums[parts[1].lstrip('*')] = parts[0]
    if not sums:
        return ['SHA256SUMS lists no file']
    signed = set(sums) | {'SHA256SUMS'}
    expected = signed | {name + '.sigstore.json' for name in signed}
    errors = [f'missing: {name}' for name in sorted(expected - set(assets))]
    errors += [f'not in SHA256SUMS: {name}' for name in sorted(set(assets) - expected)]
    for name, digest in sorted(sums.items()):
        if name in assets and assets[name] != f'sha256:{digest}':
            errors.append(f'{name}: digest {assets[name] or "not given"}, SHA256SUMS says sha256:{digest}')
    return errors


def check_versions(read, version):
    """The errors, if any, of the files `read(path)` returns against
    `version`: every copy of the version the bump writes must say it."""
    parse_version(version)
    errors = []

    def check(path, change):
        try:
            change(read(path))
        except BumpError as error:
            errors.append(f'{path}: {error}')

    check('Cargo.toml', lambda t: bump_cargo_toml(t, version, version))
    try:
        listed = manifests_in(read('scripts/check-versions.py'))
    except BumpError as error:
        return errors + [f'scripts/check-versions.py: {error}']
    for path, kind, keys in listed:
        check(path, lambda t, kind=kind, keys=keys: bump_manifest(t, kind, tuple(keys), version, version))
    path, pattern = PYTHON_VERSION
    check(path, lambda t: set_line(t, pattern, version, version, '__version__'))
    return errors


def rev_text(root, rev, path):
    result = subprocess.run(['git', 'show', f'{rev}:{path}'], cwd=root, capture_output=True)
    if result.returncode != 0:
        raise BumpError(f'not in {rev}')
    return result.stdout.decode()


def head_text(root, path):
    result = subprocess.run(['git', 'show', f'HEAD:{path}'], cwd=root, capture_output=True)
    if result.returncode != 0:
        raise BumpError(f'{path}: not in HEAD')
    return result.stdout.decode()


def main(argv):
    if len(argv) == 4 and argv[0] == 'bump':
        old, new, date = argv[1:]
        datetime.date.fromisoformat(date)
        for path in bump(ROOT, old, new, date):
            print(f'bumped {path}')
        return 0
    if len(argv) >= 3 and argv[0] == 'check-locks':
        old, new = argv[1:3]
        parse_version(old)
        parse_version(new)
        failed = False
        for path in argv[3:]:
            errors = check_lock(head_text(ROOT, path), (ROOT / path).read_text(), old, new)
            for error in errors:
                print(f'{path}: {error}', file=sys.stderr)
            failed = failed or bool(errors)
        if failed:
            print('A lockfile changed beyond the WasmKeep versions: a dependency drifted. '
                  'Nothing is committed; fix the lockfile on main first.', file=sys.stderr)
            return 1
        return 0
    if len(argv) == 3 and argv[0] == 'check-assets':
        release = json.loads(pathlib.Path(argv[2]).read_text())
        assets = {asset['name']: asset.get('digest') or '' for asset in release['assets']}
        errors = check_assets(pathlib.Path(argv[1]).read_text(), assets)
        if errors:
            print('\n'.join(errors), file=sys.stderr)
            return 1
        print(f'{len(assets)} files, each as SHA256SUMS says, each with its bundle')
        return 0
    if len(argv) == 3 and argv[0] == 'check-versions-at':
        rev, version = argv[1:]
        errors = check_versions(lambda path: rev_text(ROOT, rev, path), version)
        if errors:
            print('\n'.join(errors), file=sys.stderr)
            return 1
        print(f'every version at {rev} is {version}')
        return 0
    if len(argv) == 2 and argv[0] == 'parse':
        print('.'.join(map(str, parse_version(argv[1]))))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == '__main__':
    try:
        sys.exit(main(sys.argv[1:]))
    except (BumpError, ValueError) as error:
        print(f'release_bump.py: {error}', file=sys.stderr)
        sys.exit(1)
