"""The version bump of a release, for scripts/release.sh (tests: test_release.py).

    python3 -I scripts/release_bump.py bump <old> <new> <date>
        Cargo.toml, the SDK manifests scripts/check-versions.py lists, the
        other copies of the TypeScript SDK's version in package-lock.json
        files, the Python SDK's __version__, the release-pinned links and
        commands in the docs (PINNED below), and the CHANGELOG heading
        `## <new> (unreleased)`, dated. When <new> starts a minor version
        (X.Y.0), the sections of the older minors leave CHANGELOG.md for
        docs/changelog/<minor>.md (archive_older below). The Cargo.lock
        files are cargo's (`cargo update --workspace`, run by release.sh).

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

    python3 -I scripts/release_bump.py release-only <commit> <version>
        Whether <commit> is a release commit and nothing else: one parent,
        and a diff from it that changes only text files, each exactly as
        the bump from the parent's version to <version> writes it (the
        CHANGELOG date read from the commit; a new file only when it is a
        docs/changelog/<minor>.md the bump creates), Cargo.lock files that
        check-locks accepts, and CHANGELOG.md; every copy of the version at
        <commit> says <version>. Prints the parent and exits 0, or says why
        not and exits 1 (scripts/ci-gate.sh then asks for the commit's own
        full suite).

Nothing here builds, runs cargo or touches the network.
"""
import ast
import datetime
import json
import pathlib
import posixpath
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
# release's downloads, image and signing identity. Bumped in every tracked Markdown file but
# the history (CHANGELOG.md, docs/changelog, the ADRs, the upgrade pages,
# benchmark results), which names old versions on purpose. check-versions.py fails
# when one of these texts names another version than Cargo.toml's.
PINNED = [
    'github.com/WasmKeep/wasmkeep/blob/v{v}/',
    'github.com/WasmKeep/wasmkeep/tree/v{v}/',
    'github.com/WasmKeep/wasmkeep/releases/download/v{v}/',
    'github.com/wasmkeep/wasmkeep/sdks/go@v{v}',
    'ghcr.io/wasmkeep/wasmkeep:{v}',
    'github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v{v}',
    'wasmkeep-{v}-x86_64-unknown-linux-gnu',
    'wasmkeep-{v}-aarch64-unknown-linux-gnu',
    'here for `v{v}`',
    'here for `{v}`',
    'github.com/WasmKeep/wasmkeep/releases/tag/v{v})',
    'published release is [{v}]',
    'wasmkeep-c-sdk-{v}.tar.gz',
    'wasmkeep-zig-sdk-{v}.tar.gz',
    '\nv={v}\n',
    '\nv={v}   # the version your nodes run',
]
PINNED_SKIP = re.compile(r'^(CHANGELOG\.md|docs/changelog/.*|docs/adr/.*|docs/deploy/upgrading-to-.*|bench/.*)$')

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


# CHANGELOG.md holds the sections of the current minor version (and of the
# next one while it is being written), then the list of the older minors,
# each in a file of its own under docs/changelog/.
SECTION = re.compile(r'^## (\d+)\.(\d+)\.(\d+)(?: \(([^)]*)\))?[ \t]*$', re.M)
# A relative link's target, as scripts/release-notes.sh reads it.
RELATIVE_LINK = re.compile(r'\]\(([^):/#\s][^):\s]*)\)')


def sections(text):
    """A changelog as (what precedes the first version, [(version, date,
    section)], what follows the last). A section goes from its heading to
    the next `## `, without the blank lines that end it."""
    found = list(SECTION.finditer(text))
    if not found:
        return text, [], ''
    starts = [match.start() for match in re.finditer(r'^## ', text, re.M)] + [len(text)]
    listed, end = [], found[0].start()
    for match in found:
        if match.start() != end:
            heading = text[end:].split('\n', 1)[0]
            raise BumpError(f'"{heading}", between two versions, is not a version\'s heading')
        end = min(start for start in starts if start > match.start())
        version = tuple(int(part) for part in match.groups()[:3])
        listed.append((version, match.group(4), text[match.start():end].rstrip('\n')))
    return text[:found[0].start()], listed, text[end:]


def to_archive_links(section):
    """A section of CHANGELOG.md with its relative links as they read from
    docs/changelog/ (scripts/release-notes.sh does the reverse)."""
    def link(match):
        path = match.group(1)
        if path.startswith('docs/changelog/'):
            path = path.removeprefix('docs/changelog/')
        elif path.startswith('docs/'):
            path = '../' + path.removeprefix('docs/')
        else:
            path = '../../' + path
        return f']({path})'
    return RELATIVE_LINK.sub(link, section)


def list_older(text, minor, folder, what):
    """`text` with `minor` added to its list of older versions (links into
    `folder`, newest first), or unchanged when it is there."""
    line = re.compile(r'^- \[(\d+)\.(\d+)\]\(' + re.escape(folder) + r'\1\.\2\.md\)\n', re.M)
    listed = [((int(match.group(1)), int(match.group(2))), match) for match in line.finditer(text)]
    if not listed:
        raise BumpError(f'{what} has no list of older versions, lines `- [X.Y]({folder}X.Y.md)`')
    if minor in [version for version, _ in listed]:
        return text
    at = next((match.start() for version, match in listed if version < minor), listed[-1][1].end())
    return text[:at] + '- [{0}.{1}]({2}{0}.{1}.md)\n'.format(*minor, folder) + text[at:]


def archive_older(read, files, edits, new, history):
    """Adds to `edits` what the first release of a minor version does to the
    changelog: the sections of older minors move from CHANGELOG.md to
    docs/changelog/X.Y.md, the lists in CHANGELOG.md and docs/SUMMARY.md get
    the new file, and the links to a moved section follow it. `history` is
    the CHANGELOG.md whose sections move."""
    current = parse_version(new)
    if current[2] != 0:
        return
    moved = {}
    for version, date, section in sections(history)[1]:
        if version[:2] >= current[:2]:
            continue
        if date in ('unreleased', None):
            name = '.'.join(map(str, version))
            raise BumpError(f'CHANGELOG.md: {name} is unreleased, and {new} would file it with the older versions: '
                            f'release {name} first, or move its text to {new}')
        moved.setdefault(version[:2], []).append((version, section))
    if not moved:
        return
    before, kept, after = sections(edits['CHANGELOG.md'])
    text = before + ''.join(section + '\n\n' for version, _, section in kept if version[:2] >= current[:2]) + after
    summary = read('docs/SUMMARY.md')
    anchors, guides = {}, {}
    for minor in sorted(moved):
        name = '{}.{}'.format(*minor)
        path = f'docs/changelog/{name}.md'
        entries = [(version, to_archive_links(section)) for version, section in moved[minor]]
        intro = (f'# Changelog of {name}\n\nThe {name} releases of WasmKeep, newest first. The\n'
                 '[changelog](../../CHANGELOG.md) has the current version and the list of the\nothers.\n\n')
        if path in files:
            intro, old, _ = sections(read(path))
            entries += [(version, section) for version, _, section in old]
        if len({version for version, _ in entries}) != len(entries):
            raise BumpError(f'{path}: a version is there and in CHANGELOG.md too: keep one of the two')
        entries.sort(key=lambda entry: entry[0], reverse=True)
        edits[path] = intro + '\n\n'.join(section for _, section in entries) + '\n'
        for _, section in moved[minor]:
            heading = section.split('\n', 1)[0].removeprefix('## ').strip()
            anchors[re.sub(r'[^0-9a-z-]', '', heading.lower().replace(' ', '-'))] = path
        guides[f'docs/deploy/upgrading-to-{name}.md'] = path
        text = list_older(text, minor, 'docs/changelog/', 'CHANGELOG.md')
        summary = list_older(summary, minor, 'changelog/', 'docs/SUMMARY.md')
    edits['CHANGELOG.md'] = text
    edits['docs/SUMMARY.md'] = summary

    # A link to a moved section, by its anchor. An upgrade guide's link to
    # the changelog as a whole means its own version's.
    for path in sorted({path for path in files if path.endswith('.md')} | set(anchors.values())):
        folder = posixpath.dirname(path)

        def follow(match):
            target, anchor = match.group(1), match.group(2) or ''
            page = posixpath.normpath(posixpath.join(folder, target)) if target else path
            to = anchors.get(anchor[1:]) if anchor else guides.get(path)
            if page != 'CHANGELOG.md' or to is None:
                return match.group(0)
            return f']({posixpath.relpath(to, folder or ".")}{anchor})'
        text = edits[path] if path in edits else read(path)
        changed = re.sub(r'\]\(([^():#\s]*)(#[^)\s]+)?\)', follow, text)
        if changed != text:
            edits[path] = changed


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


def planned(read, files, old, new, date, history=None):
    """Every file the bump from old to new changes, as {path: new text}:
    `read(path)` gives a file's text, `files` the tracked paths, `history`
    the CHANGELOG.md older sections move from (by default the one read)."""
    parse_version(old)
    check_order(old, new)
    edits = {}

    def edit(path, change):
        text = edits.get(path)
        if text is None:
            text = read(path)
        try:
            edits[path] = change(text)
        except BumpError as error:
            raise BumpError(f'{path}: {error}') from None

    edit('Cargo.toml', lambda t: bump_cargo_toml(t, old, new))
    listed = manifests_in(read('scripts/check-versions.py'))
    for path, kind, keys in listed:
        edit(path, lambda t, kind=kind, keys=keys: bump_manifest(t, kind, tuple(keys), old, new))
    # Every other copy of the TypeScript SDK in a lockfile (examples, test
    # guests, the bench apps), so none is left behind.
    listed_json = {(path, tuple(keys)) for path, kind, keys in listed if kind == 'json'}
    for path in files:
        if not path.endswith('package-lock.json'):
            continue
        data = json.loads(read(path))
        for key in ts_sdk_entries(data):
            keys = ('packages', key, 'version')
            if (path, keys) in listed_json or data['packages'][key].get('version') != old:
                continue
            edit(path, lambda t, keys=keys: set_json(t, keys, old, new))
    path, pattern = PYTHON_VERSION
    edit(path, lambda t: set_line(t, pattern, old, new, '__version__'))
    edit('CHANGELOG.md', lambda t: bump_changelog(t, new, date))
    for path in files:
        if not path.endswith('.md') or PINNED_SKIP.match(path):
            continue
        text = edits[path] if path in edits else read(path)
        changed = bump_pinned(text, old, new)
        if changed != text:
            edits[path] = changed
    archive_older(read, files, edits, new, read('CHANGELOG.md') if history is None else history)
    return {path: text for path, text in edits.items() if path not in files or read(path) != text}


def bump(root, old, new, date):
    """Writes every change; returns the files changed."""
    edits = planned(lambda path: (root / path).read_text(), tracked(root), old, new, date)
    for path, text in edits.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text)
    return sorted(edits)


def covered_transition(read_parent, old, new):
    """None when the parent's CI already ran its code as `new` could
    behave: the next patch (formats are gated on the minor version), or the
    minor version scripts/next-release-suites.sh ran the parent's cluster
    suites as (its default: the next minor, never below its floor). Else
    the reason: a major release, a skipped version, or no such script."""
    o, n = parse_version(old), parse_version(new)
    if n == (o[0], o[1], o[2] + 1):
        return None
    if n[0] != o[0] or n[1] != o[1] + 1 or n[2] != 0:
        return f'{old} to {new} is neither the next patch nor the next minor release'
    try:
        text = read_parent('scripts/next-release-suites.sh')
    except BumpError:
        return f'the parent has no scripts/next-release-suites.sh: its CI never ran as {new}'
    floor = re.findall(r'^\s*default_next=([0-9]+\.[0-9]+\.[0-9]+)\s*$', text, re.M)
    ran = n if not floor else max(n, parse_version(floor[0]))
    if len(floor) > 1 or ran != n:
        return f"the parent's CI ran its cluster suites as {'.'.join(map(str, ran))}, not as {new}"
    return None


# A commit's diff from its parent may hold these and be a release's version
# bump: what `planned` writes, Cargo.lock files that check_lock accepts, and
# CHANGELOG.md, which no build or test reads (the release text comes from
# it, and CI checks its section). The one kind of file it may add is the
# changelog of an older minor version, as `planned` writes it.
def release_only(read_parent, read_commit, parent_files, changes, version):
    """The reasons, if any, why a commit is not the version bump to
    `version` of its parent and nothing else. `changes` lists the diff as
    (status, old mode, new mode, path) tuples; `read_*` give a file's text
    at either side, `parent_files` the parent's tracked paths."""
    reasons = []
    try:
        old = re.search(r'^version = "([^"]*)"$',
                        re.search(r'^\[workspace\.package\]\n(.*?)(?=^\[|\Z)', read_parent('Cargo.toml'),
                                  re.M | re.S).group(1), re.M).group(1)
        parse_version(old)
        check_order(old, version)
    except (AttributeError, BumpError) as error:
        return [f'the parent has no version this bumps to {version}: {error}']
    reason = covered_transition(read_parent, old, version)
    if reason:
        return [reason]
    try:
        heading = re.search(r'^## ' + re.escape(version) + r' \((\d{4}-\d\d-\d\d)\)[ \t]*$',
                            read_commit('CHANGELOG.md'), re.M)
        if not heading:
            return [f'CHANGELOG.md has no dated section for {version}']
        datetime.date.fromisoformat(heading.group(1))
        # CHANGELOG.md may change freely: plan from the commit's own, but
        # for the sections that left it, which are the parent's.
        expected = planned(lambda path: read_commit(path) if path == 'CHANGELOG.md' else read_parent(path),
                           parent_files, old, version, heading.group(1), read_parent('CHANGELOG.md'))
    except (BumpError, ValueError, KeyError, TypeError) as error:
        return [f'the bump of the parent cannot be planned: {error}']
    reasons += [f'at the commit, {error}' for error in check_versions(read_commit, version)]
    if not changes:
        return reasons + ['the commit changes nothing']
    for status, old_mode, new_mode, path in changes:
        if status == 'A' and path in expected and path not in parent_files and new_mode == '100644':
            try:
                if read_commit(path) != expected[path]:
                    reasons.append(f'{path}: not what the bump from {old} writes')
            except (BumpError, UnicodeDecodeError) as error:
                reasons.append(f'{path}: not readable as text: {error}')
            continue
        if status != 'M':
            reasons.append(f'{path}: {status}, not a modified file')
            continue
        if old_mode != new_mode or new_mode not in ('100644', '100755'):
            reasons.append(f'{path}: mode {old_mode} to {new_mode}')
            continue
        try:
            after = read_commit(path)
            before = read_parent(path)
        except (BumpError, UnicodeDecodeError) as error:
            reasons.append(f'{path}: not readable as text: {error}')
            continue
        if path == 'CHANGELOG.md':
            continue
        if path == 'Cargo.lock' or path.endswith('/Cargo.lock'):
            reasons += [f'{path}: {error}' for error in check_lock(before, after, old, version)]
        elif path in expected:
            if after != expected[path]:
                reasons.append(f'{path}: not what the bump from {old} writes')
        else:
            reasons.append(f'{path}: not a file the version bump changes')
    return reasons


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
        name = parts[1].removeprefix('*')
        if name in sums:
            return [f'SHA256SUMS: duplicate file: {name}']
        sums[name] = parts[0]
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


def git_out(root, *args):
    result = subprocess.run(['git', *args], cwd=root, capture_output=True)
    if result.returncode != 0:
        raise BumpError(f'git {" ".join(args)}: {result.stderr.decode(errors="replace").strip()}')
    return result.stdout.decode()


def commit_release_only(root, commit, version):
    """release_only() for a commit of the repository at `root`: (its
    parent, the reasons it is not a release-only commit)."""
    parse_version(version)
    parents = git_out(root, 'rev-list', '--parents', '-n', '1', f'{commit}^{{commit}}', '--').split()
    if len(parents) != 2:
        return None, [f'{commit} has {len(parents) - 1} parents, not one']
    commit, parent = parents
    raw = git_out(root, 'diff-tree', '-r', '-z', '--no-renames', '--no-commit-id', parent, commit).split('\0')
    changes = []
    for meta, path in zip(raw[0::2], raw[1::2]):
        old_mode, new_mode, _, _, status = meta.lstrip(':').split(' ')
        changes.append((status, old_mode, new_mode, path))
    files = [path for path in git_out(root, 'ls-tree', '-r', '-z', '--name-only', parent).split('\0') if path]
    return parent, release_only(lambda path: rev_text(root, parent, path), lambda path: rev_text(root, commit, path),
                                files, changes, version)


def main(argv):
    if len(argv) == 3 and argv[0] == 'release-only':
        commit, version = argv[1:]
        parent, reasons = commit_release_only(ROOT, commit, version)
        if reasons:
            print(f'{commit} is not a release-only commit:', file=sys.stderr)
            print('\n'.join(f'  {reason}' for reason in reasons), file=sys.stderr)
            return 1
        print(parent)
        return 0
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
