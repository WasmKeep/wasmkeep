"""The version bump of a release, for scripts/release.sh (tests: test_release.py).

    python3 -I scripts/release_bump.py bump <old> <new> <date>
        Cargo.toml, the SDK manifests scripts/check-versions.py lists, the
        other copies of the TypeScript SDK's version in package-lock.json
        files, the Python SDK's __version__, the release-pinned links and
        commands in the docs (PINNED below), and the changelog: the points of
        CHANGELOG.md's Unreleased entry and the notes of
        docs/changelog/unreleased.md become <new>'s, at the top of its minor
        version's page (docs/changelog/X.Y.md), and the points in
        CHANGELOG.md too. A new minor version gets a page and a line in the
        menu. Refused, with nothing written, without notes, without points,
        without a new minor version's introduction, and for one that
        upgrade.rs names as the release of what is not built
        (check_promises below). The Cargo.lock files are cargo's
        (`cargo update --workspace`, run by release.sh).

    python3 -I scripts/release_bump.py try-next
        The next minor version in Cargo.toml and the SDKs' manifests of this
        checkout, and nothing else: no changelog, no docs, never committed.
        The nightly then runs what names a version that no registry has yet,
        as it is on a release commit. Prints the version.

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
        the bump from the parent's version to <version> writes it, Cargo.lock
        files that check-locks accepts, and the release's changelog, whose
        text may change (CHANGELOG.md, docs/changelog/unreleased.md and the
        minor version's page, the only file that may be new); every copy of
        the version at <commit> says <version>. Prints the parent and exits
        0, or says why
        not and exits 1 (scripts/ci-gate.sh then asks for the commit's own
        full suite).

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
# release's downloads, image and signing identity. Bumped in every tracked Markdown file but
# the history (CHANGELOG.md, docs/changelog, the ADRs, the upgrade pages,
# benchmark results), which names old versions on purpose. check-versions.py fails
# when one of these texts names another version than Cargo.toml's.
PINNED = [
    'github.com/WasmKeep/wasmkeep/blob/v{v}/',
    'github.com/WasmKeep/wasmkeep/tree/v{v}/',
    'github.com/WasmKeep/wasmkeep/releases/download/v{v}/',
    'github.com/wasmkeep/wasmkeep/sdks/go@v{v}',
    '@wasmkeep/sdk@{v} ',
    '--branch v{v} https://github.com/wasmkeep/wasmkeep',
    'ghcr.io/wasmkeep/wasmkeep:{v}',
    'github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/v{v}',
    'wasmkeep-{v}-x86_64-unknown-linux-gnu',
    'wasmkeep-{v}-aarch64-unknown-linux-gnu',
    'here for `v{v}`',
    'here for `{v}`',
    'github.com/WasmKeep/wasmkeep/releases/tag/v{v})',
    'published release is [{v}]',
    'Install WasmKeep {v} on ',
    'performance estimates for WasmKeep {v}.',
    'wasmkeep-sdk = {{ version = "{v}"',
    'wasmkeep-c-sdk-{v}.tar.gz',
    'wasmkeep-zig-sdk-{v}.tar.gz',
    '\nv={v}\n',
    '\nv={v}   # the version your nodes run',
    "version: '{v}'",
]
PINNED_SKIP = re.compile(r'^(CHANGELOG\.md|docs/changelog/.*|docs/adr/.*|docs/deploy/upgrading-(to|before)-.*|bench/.*)$')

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
    if kind == 'sh':
        return set_line(text, re.compile(r'^' + name + r'=(\d+\.\d+\.\d+)$', re.M), old, new, keys[0])
    raise BumpError(f'unknown format {kind}')


def bump_cargo_toml(text, old, new):
    section = re.search(r'^\[workspace\.package\]\n(.*?)(?=^\[|\Z)', text, re.M | re.S)
    if not section:
        raise BumpError('Cargo.toml has no [workspace.package]')
    body = set_line(section.group(1), re.compile(r'^version = "([^"]*)"$', re.M), old, new,
                    'workspace.package.version')
    return text[:section.start(1)] + body + text[section.end(1):]


# The changelog (docs/about/releasing.md, "The changelog"): docs/changelog/ has a
# page for each minor version, X.Y.md, with every patch of it, newest first,
# and unreleased.md while notes are written. CHANGELOG.md is the index: the
# points of the newest minor versions, and one row for each older one.
NOTES = 'docs/changelog/'
UNRELEASED = NOTES + 'unreleased.md'
BACK = '[All versions](../../CHANGELOG.md)'
UNRELEASED_PAGE = f'# Unreleased\n\n{BACK}\n\n### Breaking changes\n\n### Added\n\n### Changed\n\n### Fixed\n'
UNRELEASED_ENTRY = f'## Unreleased\n\n[Full notes]({UNRELEASED})\n\n'
# Between a version's points and its notes, on a line of its own:
# scripts/release-notes.sh prints what follows it.
FULL = '**Full notes**'
# How many minor versions keep their points in the index.
WITH_POINTS = 3
TABLE = '## Older versions\n\n| Version | Released | What it brought |\n| --- | --- | --- |\n'


def minor_of(version):
    return version.rpartition('.')[0]


def minor_page(version):
    return f'{NOTES}{minor_of(version)}.md'


def anchor(version, date):
    """The id of a version's heading on its page, on GitHub and on the site."""
    return f'{version.replace(".", "")}-{date}'


def from_index(text):
    """Text of CHANGELOG.md with its links made relative to a page."""
    text = re.sub(r'\]\((?!#|/|[a-z]+:)([^)]*)\)', r'](../../\1)', text)
    return text.replace('](../../docs/changelog/', '](').replace('](../../docs/', '](../')


def version_section(version, date, listed, notes):
    """A version on its minor version's page: `listed`, its points as
    CHANGELOG.md has them, then its notes. A link of the notes to one of their
    own headings goes to the version's: every version has the same headings."""
    notes = re.sub(r'\]\(#[^)]*\)', f'](#{anchor(version, date)})', notes)
    listed, notes = from_index(listed).strip('\n'), notes.strip('\n')
    return f'## {version} ({date})\n\n{listed}\n\n{FULL}\n\n{notes}\n'


def new_page(version, intro, section):
    return f'# WasmKeep {minor_of(version)}\n\n{from_index(intro)}\n\n{BACK}\n\n{section}'


def add_section(page, version, section):
    """The page of a minor version with its new patch above the others."""
    first = re.search(r'^## (\d+\.\d+)\.\d+ \(', page, re.M)
    if not page.startswith(f'# WasmKeep {minor_of(version)}\n') or not first or first[1] != minor_of(version):
        raise BumpError(f'not the page of WasmKeep {minor_of(version)}')
    if f'\n## {version} (' in page:
        raise BumpError(f'{version} is there already')
    return f'{page[:first.start()]}{section}\n{page[first.start():]}'


def unreleased_notes(text):
    """The notes in unreleased.md: without its title, its line of links and
    the headings nothing was written under."""
    head = f'# Unreleased\n\n{BACK}\n'
    if not text.startswith(head):
        raise BumpError(f'does not start with "# Unreleased" and "{BACK}"')
    pieces = re.split(r'(?m)^(?=### )', text[len(head):].strip('\n') + '\n')
    notes = ''.join(piece for piece in pieces if piece.strip() and not re.fullmatch(r'### .*\s*', piece))
    if not notes:
        raise BumpError("has no text: write the release's notes first")
    if re.search(r'^## ', notes, re.M):
        raise BumpError('has a heading "## ": that is a version on its page, so write "### "')
    return notes


def points(entry):
    """The points of an index entry, each on one line."""
    return [' '.join(point.split()) for point in re.findall(r'(?m)^- (.*(?:\n(?!- ).+)*)', entry)]


def unreleased_entry(text):
    """The Unreleased entry of CHANGELOG.md, as a match: (the version it
    names, its body)."""
    found = re.search(r'^## Unreleased(?: \(([^)\n]*)\))?\n(.*?)(?=^## )', text, re.M | re.S)
    if not found or f']({UNRELEASED})' not in found[2]:
        raise BumpError(f'no entry "## Unreleased" with a link to {UNRELEASED}')
    return found


def release_texts(text, new):
    """What the Unreleased entry says of <new>: (the introduction of a new
    minor version, or None for a patch; its points, as they are written)."""
    named, body = unreleased_entry(text).groups()
    if named not in (None, new):
        raise BumpError(f'its Unreleased entry is for {named}, not {new}')
    body = body.replace(f'[Full notes]({UNRELEASED})', '').strip('\n')
    intro, dash, listed = ('\n' + body).partition('\n- ')
    intro, listed = ' '.join(intro.split()), dash.lstrip('\n') + listed
    if not 1 <= len(points(listed)) <= 4:
        raise BumpError(f'{len(points(listed))} points under "## Unreleased": write two to four short ones, '
                        'lines "- ...", on what a user gains and what breaks (one is enough for a small patch)')
    known = re.search(rf'^## {re.escape(minor_of(new))}$', text, re.M)
    if known and intro:
        raise BumpError(f'text above the points under "## Unreleased", and {new} is a patch: only a new minor '
                        'version has an introduction')
    if not known and not intro:
        raise BumpError(f'no introduction of {minor_of(new)}: write one or two sentences on what it brings, '
                        'above the points under "## Unreleased"')
    return intro or None, listed


def table_row(minor, body):
    """The row of an older minor version, from its section of the index: its
    introduction, and the dates of its versions."""
    dates = re.findall(r'^### \d+\.\d+\.\d+ \(([^)\n]*)\)$', body, re.M)
    if not dates:
        raise BumpError(f'"## {minor}" has no version, a line "### X.Y.Z (date)"')
    released = dates[0] if dates[0] == dates[-1] else f'{dates[-1]} to {dates[0]}'
    intro = ' '.join(body.strip('\n').split('\n\n')[0].split()).replace('|', r'\|')
    return f'| [{minor}]({NOTES}{minor}.md) | {released} | {intro} |\n'


def bump_index(text, new, date):
    """CHANGELOG.md with its Unreleased entry become <new>'s, a new empty one
    above it, and a row in the table for each minor version past WITH_POINTS."""
    intro, listed = release_texts(text, new)
    if re.search(rf'^### {re.escape(new)} \(', text, re.M):
        raise BumpError(f'{new} is there already')
    if TABLE not in text:
        raise BumpError('no table "## Older versions"')
    found = unreleased_entry(text)
    before, rest = text[:found.start()] + UNRELEASED_ENTRY, text[found.end():]
    entry = f'### {new} ({date})\n\n{listed.rstrip()}\n\n'
    if intro:
        link = f'[Full notes]({minor_page(new)})'
        text = f'{before}## {minor_of(new)}\n\n{intro}\n\n{link}\n\n{entry}{rest}'
    else:
        # The minor version's own section: its introduction and link stay on top.
        own = re.search(rf'^## {re.escape(minor_of(new))}\n.*?(?=^### )', rest, re.M | re.S)
        if not own or '\n## ' in own[0]:
            raise BumpError(f'"## {minor_of(new)}" has no version, a line "### X.Y.Z (date)"')
        text = f'{before}{rest[:own.end()]}{entry}{rest[own.end():]}'
    past = list(re.finditer(r'^## (\d+\.\d+)\n(.*?)(?=^## )', text, re.M | re.S))[WITH_POINTS:]
    rows = ''.join(table_row(*entry.groups()) for entry in past)
    for entry in reversed(past):
        text = text[:entry.start()] + text[entry.end():]
    return text.replace(TABLE, TABLE + rows)


def list_minor(summary, version):
    """docs/SUMMARY.md with a new minor version's page above the others: the
    one that was the newest goes under the older ones, if they are folded."""
    first = re.search(r'^- \[\d+\.\d+\]\(changelog/', summary, re.M)
    if not first:
        raise BumpError('no list of versions, lines "- [X.Y](changelog/X.Y.md)"')
    minor = minor_of(version)
    current, archive, rest = summary[first.start():].partition('- [Earlier releases]()\n')
    if archive:
        current = ''.join('  ' + line for line in current.splitlines(keepends=True))
    return f'{summary[:first.start()]}- [{minor}](changelog/{minor}.md)\n{archive}{current}{rest}'


# What a build names as still to come: in this file, X_BUILT says whether the
# build carries it and X_RELEASE the minor version that will.
UPGRADE = 'crates/wasmkeep-cluster/src/upgrade.rs'
UNBUILT_ROWS = {'STATE_SEALING': ' and the rows `wasmkeep-sealed 1` and `wasmkeep-state-key 1`'}


def promises(text):
    """The pairs of upgrade.rs, as {X: (built, (major, minor))}."""
    built = dict(re.findall(r'^pub const ([A-Z_]+)_BUILT: bool = (true|false);', text, re.M))
    release = re.findall(r'^pub const ([A-Z_]+)_RELEASE: Minor = m\((\d+), (\d+)\);', text, re.M)
    return {name: (built[name] == 'true', (int(major), int(minor))) for name, major, minor in release if name in built}


def check_promises(text, new):
    """Refuses a minor release that is named as carrying what is not built.
    A unit test of the crate says it too, but only on the release's own pull
    request."""
    major, minor, patch = parse_version(new)
    errors = [f'{UPGRADE}: {name}_BUILT is false and {name}_RELEASE is {release[0]}.{release[1]}, not after '
              f'{major}.{minor}: build it, or first move {name}_RELEASE{UNBUILT_ROWS.get(name, "")} to '
              f'{major}.{minor + 1}'
              for name, (built, release) in sorted(promises(text).items())
              if patch == 0 and not built and release <= (major, minor)]
    if errors:
        raise BumpError('\n'.join(errors))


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


def versions(read, files, old, new):
    """The version itself, from old to new, in Cargo.toml and every SDK's own
    files: ({path: new text}, edit(path, change) for more of them).
    `read(path)` gives a file's text, `files` the tracked paths."""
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
    return edits, edit


def planned(read, files, old, new, date):
    """Every file the bump from old to new changes, as {path: new text}
    (`versions`, and the changelog and the docs)."""
    edits, edit = versions(read, files, old, new)
    texts = []
    edit('CHANGELOG.md', lambda t: texts.extend(release_texts(t, new)) or bump_index(t, new, date))
    edit(UNRELEASED, lambda t: texts.append(unreleased_notes(t)) or UNRELEASED_PAGE)
    intro, listed, notes = texts
    section, page = version_section(new, date, listed, notes), minor_page(new)
    if intro:
        if page in files:
            raise BumpError(f'{page} is there already')
        edits[page] = new_page(new, intro, section)
        edit('docs/SUMMARY.md', lambda t: list_minor(t, new))
    elif page in files:
        edit(page, lambda t: add_section(t, new, section))
    else:
        raise BumpError(f'no {page}, the page that {new} goes on')
    for path in files:
        if not path.endswith('.md') or PINNED_SKIP.match(path):
            continue
        text = edits[path] if path in edits else read(path)
        changed = bump_pinned(text, old, new)
        if changed != text:
            edits[path] = changed
    return {path: text for path, text in edits.items() if path not in files or read(path) != text}


def bump(root, old, new, date):
    """Writes every change; returns the files changed."""
    check_promises((root / UPGRADE).read_text(), new)
    edits = planned(lambda path: (root / path).read_text(), tracked(root), old, new, date)
    for path, text in edits.items():
        (root / path).write_text(text)
    return sorted(edits)


def try_next(root):
    """Writes the next minor version, and nothing else of a release; returns it."""
    def read(path):
        return (root / path).read_text()

    old = tomllib.loads(read('Cargo.toml'))['workspace']['package']['version']
    major, minor, _ = parse_version(old)
    new = f'{major}.{minor + 1}.0'
    for path, text in versions(read, tracked(root), old, new)[0].items():
        (root / path).write_text(text)
    return new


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
# the release's own changelog, which no build or test reads (the release text
# comes from it, and CI checks that it is there): CHANGELOG.md, unreleased.md
# and the minor version's page, the only file it may add.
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
        heading = re.search(r'^### ' + re.escape(version) + r' \((\d{4}-\d\d-\d\d)\)[ \t]*$',
                            read_commit('CHANGELOG.md'), re.M)
        if not heading:
            return [f'CHANGELOG.md has no dated entry for {version}']
        datetime.date.fromisoformat(heading.group(1))
        expected = planned(read_parent, parent_files, old, version, heading.group(1))
    except (BumpError, ValueError, KeyError, TypeError) as error:
        return [f'the bump of the parent cannot be planned: {error}']
    reasons += [f'at the commit, {error}' for error in check_versions(read_commit, version)]
    if not changes:
        return reasons + ['the commit changes nothing']
    for status, old_mode, new_mode, path in changes:
        if status == 'A' and path in expected and new_mode == '100644':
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
        if path in ('CHANGELOG.md', UNRELEASED, minor_page(version)):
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
    empty when GitHub gives none). SHA256SUMS lists every file but itself and
    its `.sigstore.json` bundle, the one signature of a release; nothing else is
    attached; each listed file's digest is the one listed."""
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
    expected = set(sums) | {'SHA256SUMS', 'SHA256SUMS.sigstore.json'}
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
    if argv == ['try-next']:
        print(try_next(ROOT))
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
        print(f'{len(assets)} files, each as SHA256SUMS says, and its bundle')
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
