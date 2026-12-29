"""One version: every SDK manifest carries the workspace version.

The workspace version is `[workspace.package] version` in Cargo.toml (the
server's, and every workspace crate's). Each entry of MANIFESTS names a file
and where its version is; a file that is missing, has no version there, or
has another version fails the check. Add a manifest as one line.

Formats: JSON and TOML (a path of keys), a C header (`#define NAME "x.y.z"`)
and a Zig file (`pub const name = "x.y.z";`), both by the constant's name.

Not listed: the templates of `wasmkeep new` (crates/wasmkeep-cli/templates),
which name the SDK as `{{version}}`, filled with the CLI's own version when
a project is written; a unit test in crates/wasmkeep-cli/src/new_cmd.rs
keeps them free of a version of their own.

ROADMAP.md must not lag behind the version either (`roadmap` below).
"""
import ast
import json
import pathlib
import re
import subprocess
import sys

try:
    import tomllib
except ModuleNotFoundError:
    sys.exit('check-versions.py needs Python 3.11 or later (tomllib)')

root = pathlib.Path(__file__).resolve().parent.parent

# (file, format, path to the version inside it)
MANIFESTS = [
    ('sdks/typescript/package.json', 'json', ('version',)),
    ('sdks/typescript/package-lock.json', 'json', ('version',)),
    ('sdks/typescript/package-lock.json', 'json', ('packages', '', 'version')),
    ('sdks/python/pyproject.toml', 'toml', ('project', 'version')),
    ('sdks/c/wasmkeep.h', 'c', ('WASMKEEP_SDK_VERSION',)),
    ('sdks/zig/wasmkeep.zig', 'zig', ('version',)),
    ('scripts/install.sh', 'sh', ('version',)),
    ('examples/ts-counter/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-chat-room/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-big-room/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-page-views/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-jobs/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-scheduled-job/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-workflows/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-db/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-pg/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-redis/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/ts-sharded-kv/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/react-todos/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('crates/wasmkeep-server/tests/guests/ts-fetch/package-lock.json', 'json',
     ('packages', '../../../../../sdks/typescript', 'version')),
]


# The READMEs published with a package (crates.io, npm, PyPI).
REGISTRY_READMES = [
    'crates/wasmkeep-sdk/README.md',
    'sdks/typescript/README.md',
    'sdks/python/README.md',
]


def roadmap(text, version):
    """What ROADMAP.md says that `version` has overtaken: a release under Now older than this one, or a row of Next that
    is out. Later is right, for the pull request before a release: `release.sh prepare` stops until that one is merged."""
    this = tuple(map(int, version.split('.')[:2]))
    now, _, rest = text.partition('\n## Now\n')[2].partition('\n## Next\n')
    first = re.search(r'\*\*\[(\d+)\.(\d+)\.\d+\]', now)
    if not first:
        yield 'ROADMAP.md: no release (**[X.Y.Z](...)**) under Now'
    elif tuple(map(int, first.groups())) < this:
        yield f'ROADMAP.md: Now begins with {".".join(first.groups())}, this is {version}'
    for row in re.findall(r'^\| \*\*(\d+)\.(\d+)\*\* \|', rest.split('\n## ')[0], re.M):
        if tuple(map(int, row)) <= this:
            yield f'ROADMAP.md: Next still plans {".".join(row)}, this is {version}: move it to Now'


def load(path, kind):
    if kind == 'json':
        return json.loads(path.read_text())
    if kind == 'toml':
        return tomllib.loads(path.read_text())
    if kind == 'c':
        return dict(re.findall(r'^[ \t]*#[ \t]*define[ \t]+(\w+)[ \t]+"([^"\n]*)"', path.read_text(), re.M))
    if kind == 'zig':
        return dict(re.findall(r'^pub const (\w+)(?: *: *\[\]const u8)? *= *"([^"\n]*)";', path.read_text(), re.M))
    if kind == 'sh':
        return dict(re.findall(r'^(\w+)=(\d+\.\d+\.\d+)$', path.read_text(), re.M))
    raise ValueError(f'unknown format {kind}')


def lookup(data, keys):
    for key in keys:
        if not isinstance(data, dict) or key not in data:
            return None
        data = data[key]
    return data if isinstance(data, str) else None


def name(keys):
    return '.'.join(key or '""' for key in keys)


try:
    expected = lookup(load(root / 'Cargo.toml', 'toml'), ('workspace', 'package', 'version'))
except (OSError, ValueError) as error:
    sys.exit(f'Cargo.toml: cannot read the workspace version: {error}')
if not expected:
    sys.exit('Cargo.toml: no [workspace.package] version')
errors = []
for file, kind, keys in MANIFESTS:
    try:
        found = lookup(load(root / file, kind), keys)
    except (OSError, ValueError) as error:
        errors.append(f'{file}: cannot read: {error}')
        continue
    if found is None:
        errors.append(f'{file}: no version at {name(keys)}')
    elif found != expected:
        errors.append(f'{file}: {name(keys)} is {found}, the workspace version is {expected}')
# A registry shows a package's README as that version's page, for good: its
# links into the repository name the release's tag, not a branch that moves.
for file in REGISTRY_READMES:
    path = root / file
    if not path.exists():
        continue
    for ref in re.findall(r'github\.com/WasmKeep/wasmkeep/(?:blob|tree)/([^/\s)]+)/', path.read_text()):
        if ref != f'v{expected}':
            errors.append(f'{file}: a link at {ref}, the release is v{expected}')
# The release-pinned text of the docs (an install command, a download, the
# latest release's link): release_bump.py moves it with the version, so one
# that names another version was written by hand and would stay behind.
bump = root / 'scripts/release_bump.py'
if bump.exists():
    constants = {}
    for node in ast.parse(bump.read_text()).body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            constants[node.targets[0].id] = node.value
    pinned = ast.literal_eval(constants['PINNED'])
    skip = re.compile(ast.literal_eval(constants['PINNED_SKIP'].args[0]))
    listed = subprocess.run(['git', 'ls-files', '-z', '--', '*.md'], cwd=root, check=True,
                            capture_output=True).stdout.decode()
    for file in filter(None, listed.split('\0')):
        if skip.match(file) or not (root / file).exists():
            continue
        text = (root / file).read_text()
        for pattern in pinned:
            for match in re.finditer(re.escape(pattern).replace(r'\{v\}', r'(\d+\.\d+\.\d+)'), text):
                if match.group(1) != expected:
                    line = text.count('\n', 0, match.start(1)) + 1
                    errors.append(f'{file}:{line}: release-pinned text names {match.group(1)}, '
                                  f'the workspace version is {expected}')
if (root / 'ROADMAP.md').exists():
    errors += roadmap((root / 'ROADMAP.md').read_text(), expected)
if errors:
    print('\n'.join(errors), file=sys.stderr)
    print('Every SDK manifest carries the version in Cargo.toml: change them together.', file=sys.stderr)
    sys.exit(1)
