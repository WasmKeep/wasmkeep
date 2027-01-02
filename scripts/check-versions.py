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

ROADMAP.md must not lag behind the version. Guides describe the current
release and may refer to the preceding minor for upgrades.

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
    ('examples/booking/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/contact-form/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/live-poll/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
    ('examples/short-links/package-lock.json', 'json', ('packages', '../../sdks/typescript', 'version')),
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


# Historical pages describe a particular release. The CLI reference is generated
# from the binary's help, including the exact criteria for old backup archives.
HISTORY = ('docs/adr/', 'docs/changelog/')
PROSE_EXCEPTIONS = {
    'docs/about/benchmarks.md': 'Measurements identify the build under test.',
    'docs/about/measurements.md': 'Measurements identify the build under test.',
    'docs/reference/cli.md': 'Generated by scripts/cli-reference.sh from --help.',
}

# Only these measurements outside the benchmark pages need the build number, and the two
# pages that say which upgrade floor this release still takes (`floor::OLDEST`).
MEASURED_BUILDS = {
    'docs/operate/change-feed.md': ('measurement on 0.6.0',),
    'docs/build/hot-actors.md': ('ten writers on 0.25.0',),
    'docs/build/live-rooms.md': ('on\n[0.10.0](../about/measurements.md',),
    'docs/operate/cluster-operations.md': ('A node on 0.19.1 can still have floor 0.18',),
    'docs/operate/upgrading.md': ('The oldest supported floor is 0.19', 'an app at floor 0.19 or higher',
                                 'If a node runs 0.19.1 with floor 0.18', 'From floor 0.19 on'),
    'docs/about/compared-with-celld.md': ('WasmKeep 0.32.0 against celld',),
    'docs/about/compared-with-workers.md': ('WasmKeep 0.32.0 against workerd', 'Waking without a bucket (WasmKeep 0.31.0)'),
    'docs/build/languages.md': ('WasmKeep 0.2.0 code, build `e3856a5`',),
    'sdks/blood/README.md': ('memory, wasmkeep 0.18.3',),
    'sdks/goose/README.md': ('memory, wasmkeep 0.18.3',),
}

# Match release language, not every decimal or dependency pin. Allow Markdown
# emphasis, a linked version and a line break between the cue and the number.
RELEASE = re.compile(r"""
    \b(?P<cue>before|since|from|in|on|(?:cluster|app|node)\s+at|until|through|up\s+to|older\s+than|prior\s+to|
       (?:upgrade\s+)?floor(?:\s+(?:of|at|below|is))?|finalized\s+at|
       (?:nodes?|sdk|wasmkeep|release|(?<!-)version|cli|shards?|keeper)(?:\s+of)?)
    [`*]*\s+[`*\[]*v?
    (?P<number>\d+\.\d+(?:\.\d+)?)(?!\w|\.\d)
    |
    (?<![\w./])v?(?P<subject>\d+\.\d+(?:\.\d+)?)[`*]*\s+
    (?:did|does|was|had|has|cannot|can|refuse[sd]?|reads?|writes?|nodes?|shards?|client|sdk|cli|or\s+(?:later|earlier))\b
""", re.I | re.X)
OTHER_PRODUCT = re.compile(
    r'\b(?:celld|wasi|zig|tinygo|componentize-[\w-]+|wasmtime|moonbit|wit-bindgen|'
    r'cargo|rust|crate|tool)[`*]*\s+$', re.I)
UNIT = re.compile(r'[`*]*(?:\s*(?:%|ms\b|s\b|seconds?\b|minutes?\b|[kmgt]i?b\b))', re.I)


def stale_prose(file, text, version):
    if not (file in ('README.md', 'ROADMAP.md') or file.startswith(('docs/', 'deploy/', 'sdks/', 'examples/'))):
        return
    if file.startswith(HISTORY) or file in PROSE_EXCEPTIONS or file.endswith('/CHANGELOG.md'):
        return
    major, minor = map(int, version.split('.')[:2])
    for match in RELEASE.finditer(text):
        key = 'number' if match['number'] else 'subject'
        number = match[key]
        release = tuple(map(int, number.split('.')[:2]))
        if release >= (major, minor - 1):
            continue
        if any(start <= match.start() < start + len(phrase)
               for phrase in MEASURED_BUILDS.get(file, ())
               if (start := text.find(phrase)) >= 0):
            continue
        # Bare 0.2 and 0.3 in this book name WASI interfaces.
        cue = (match['cue'] or '').lower()
        if number in ('0.2', '0.3') and cue in ('', 'in', 'on', 'from', 'since', 'before'):
            continue
        if UNIT.match(text, match.end(key)):
            continue
        if not cue.startswith(('wasmkeep', 'sdk')) and OTHER_PRODUCT.search(text[max(0, match.start() - 64):match.start()]):
            continue
        line = text.count('\n', 0, match.start(key)) + 1
        yield f'{file}:{line}: stale WasmKeep release {number} (workspace {version})'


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
else:
    pinned = []
listed = subprocess.run(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', '*.md'],
                        cwd=root, check=True, capture_output=True).stdout.decode()
for file in filter(None, listed.split('\0')):
    path = root / file
    if not path.is_file():
        continue
    text = path.read_text()
    errors.extend(stale_prose(file, text, expected))
    if pinned and not skip.match(file):
        for pattern in pinned:
            for match in re.finditer(re.escape(pattern).replace(r'\{v\}', r'(\d+\.\d+\.\d+)'), text):
                if match.group(1) != expected:
                    line = text.count('\n', 0, match.start(1)) + 1
                    errors.append(f'{file}:{line}: release-pinned text names {match.group(1)}, '
                                  f'the workspace version is {expected}')
if (root / 'ROADMAP.md').exists():
    errors += roadmap((root / 'ROADMAP.md').read_text(), expected)
misused = list(package_versions())
if misused:
    print('\n'.join(misused), file=sys.stderr)
if errors:
    print('\n'.join(errors), file=sys.stderr)
    print('Check the release in Cargo.toml against the manifests and documentation.', file=sys.stderr)
if errors or misused:
    sys.exit(1)
