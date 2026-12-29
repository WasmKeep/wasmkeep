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

And the Rust code of the node and the CLI says `wasmkeep_cluster::VERSION`
where it means the version of a node, never the package's own
(PACKAGE_VERSION below).
"""
import ast
import json
import os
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

# A node's version is `wasmkeep_cluster::VERSION`. CI runs the suites as the
# next release too, and a build for that says another version than the
# package's, which cargo gives as CARGO_PKG_VERSION: a node or a lease that a
# test makes up with the package's is one release behind in that run, and the
# test fails first on a release's pull request. These files mean the
# package's; each with its reason.
CRATES = ['crates/wasmkeep-cluster', 'crates/wasmkeep-server', 'crates/wasmkeep-cli']
PACKAGE_VERSION = {
    'crates/wasmkeep-cluster/build.rs': 'makes VERSION from it',
    'crates/wasmkeep-cluster/src/lib.rs': 'tests how VERSION is made',
    'crates/wasmkeep-cli/tests/version.rs': 'tests how VERSION is made',
    'crates/wasmkeep-cli/src/new_cmd.rs': 'the SDK of that release, for a new project',
    'crates/wasmkeep-cli/tests/new_project.rs': 'the SDK of that release, for a new project',
    'crates/wasmkeep-cli/src/usage.rs': 'the release alone is reported, not a commit',
    'crates/wasmkeep-server/src/connect/nats.rs': 'what a NATS server is told of its client',
}


def package_versions():
    """Where CRATES use the package's version and are not meant to, and the
    files of PACKAGE_VERSION that do not use it any more."""
    uses = {}
    for crate in CRATES:
        for folder, folders, files in os.walk(root / crate):
            folders[:] = [f for f in folders if f not in ('target', 'node_modules')]
            for path in (pathlib.Path(folder, f) for f in files if f.endswith('.rs')):
                file = path.relative_to(root).as_posix()
                uses[file] = [number for number, line in enumerate(path.read_text().splitlines(), 1)
                              if 'CARGO_PKG_VERSION' in line.split('//', 1)[0]]
    for file, lines in sorted(uses.items()):
        if file not in PACKAGE_VERSION:
            yield from (f"{file}:{line}: the package's version: a node's is wasmkeep_cluster::VERSION "
                        '(PACKAGE_VERSION in scripts/check-versions.py lists the exceptions)' for line in lines)
        elif not lines:
            yield f'{file}: does not use CARGO_PKG_VERSION: take it out of PACKAGE_VERSION'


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
misused = list(package_versions())
if misused:
    print('\n'.join(misused), file=sys.stderr)
if errors:
    print('\n'.join(errors), file=sys.stderr)
    print('Every SDK manifest carries the version in Cargo.toml: change them together.', file=sys.stderr)
if errors or misused:
    sys.exit(1)
