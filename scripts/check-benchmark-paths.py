"""Reject local paths in staged documentation/benchmarks, a tree, or a PR range.

This is a path-publication check, not a general secret scanner. Read Git blobs
so unstaged redactions cannot hide private text that will be committed. Range
mode checks changed blobs in every introduced commit, including intermediate
content removed before HEAD, without rescanning untouched inherited files.
Diagnostics omit matched text. Only Python's standard library is used.
"""

import argparse
import hashlib
import ipaddress
import json
import lzma
import os
import re
import subprocess
import sys
import urllib.parse


SCOPES = ("bench", "docs", "CHANGELOG.md")
# CHANGELOG.md and the pages of docs/changelog are one document here: a path
# is reviewed when its entry is written, not when a release moves the entry
# from unreleased.md to the version's page.
CHANGELOG = "docs/changelog/"
SYSTEM_ROOTS = ("/proc", "/sys", "/usr", "/bin", "/sbin", "/etc", "/lib", "/lib64")
SYSTEM_DEVICES = {"/dev/null", "/dev/zero", "/dev/random", "/dev/urandom", "/dev/stdin", "/dev/stdout", "/dev/stderr"}
BARE_MARKERS = {"~/", "/tmp", "/tmp/"}
# A URL ends where a path list or a query begins: what follows a delimiter,
# or the query and fragment, is scanned like any other text.
URL = re.compile(r"(?:https?|wss?|s3|gs|az)://[^\s<>\"'`|,;()?#]+", re.IGNORECASE)
FILE_URI = re.compile(r"\bfile:(?://[^/\s<>\"'`]*)?", re.IGNORECASE)
UNICODE_ESCAPE = re.compile(r"\\u([0-9a-f]{4})", re.IGNORECASE)
ESCAPED_WHITESPACE = re.compile(r"(?<!\\)((?:\\\\)*)\\[nrt]")
# Markdown delimiters at a token boundary are not part of a relative filename.
# Keep glob/filename prefixes such as crates/*/tests and build_/logs intact.
EMPHASIS = re.compile(r"(?<![\w./\\])(?:\*+|_+)(?=[/~])")
IPV6_CIDR = re.compile(r"(?<![\w:.])[0-9a-f:.]*:[0-9a-f:.]+/[0-9]{1,3}(?!\w)", re.IGNORECASE)
# Match the entire quoted span: punctuation, whitespace and apostrophes can
# belong to a UNC share name, so masking its prefix could conceal a path.
REGEX_NOTATION = re.compile(r"""(?P<quote>[\x60"'])(?:\\\\[sSdDwWbBAZz](?:[+*?]|\{[0-9]+(?:,[0-9]*)?\})?){2,}(?P=quote)""")
PRINTF_FORMAT = re.compile(r"(?P<prefix>\bprintf[ \t]+(?P<quote>[\"']))(?P<body>[^\"'\r\n]*)(?P=quote)(?=$|\s)")
# The reviewed example's literal suffix is not a general UNC-share exception.
FORMAT_NOTATION = re.compile(r"^(?:\\\\[nrt]){2,}(?:indent)?$")
DRIVE_PREFIX = re.compile(r"(?<!\w)[A-Za-z]:[\\/]")
# `<word ...>` placeholders become `{word_...}` and HTML closing tags go;
# a shell redirection (`>/home/x`) has no opening `<word` and stays checked.
PLACEHOLDER = re.compile(r"<([A-Za-z][\w .,-]{0,40})>")
HTML_CLOSE = re.compile(r"</[A-Za-z][\w-]*>")
# Placeholders that stand for a directory: `{word}`, `${VAR}`, `[repo]` and
# `[scratch]` become plain words, so what follows is a relative path. Any
# other bracket before a slash (a log tag such as `[INFO]`) hides nothing.
BRACED = re.compile(r"(?:\$?\{([\w .,-]{1,40})\}|\[(repo|scratch)\])(?=/)")
# A one-letter option glued to a path (`-I/x`, `-L/x`) is not a word.
OPTION_PREFIX = re.compile(r"(?<![\w-])-[A-Za-z](?=/)")
ANSI_CSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
# A home directory anywhere in a path, absolute or after a placeholder.
HOME_DIR = re.compile(r"/(?:home|Users)/[\w.-]+")
PROC_ROOT = re.compile(r"^/proc/[^/]+/(?:root|cwd)(?:/|$)")
UNC_PREFIX = re.compile(r"\\\\[?.]\\")
PATH = re.compile(
    r"(?<![\w])(?P<drive>[A-Za-z]:[\\/][^\s`\"'<>\[\]()|,:;]*)"
    r"|(?<![\w])(?P<home>~[\w.-]*/[^\s`\"'<>\[\]()|,:;]*)"
    r"|(?<![\w./\\~*])(?P<posix>(?>/+)(?![\s*!])[^\s`\"'<>\[\]()|,:;]+)"
    r"|(?<![\w\\])(?P<unc>\\{2,}[A-Za-z0-9][A-Za-z0-9._-]*\\+[^\\\s`\"'<>\[\]()|,:;]+[^\s`\"'<>\[\]()|,:;]*)"
)

# Fonts as IBM publishes them: compressed, so their bytes read as text look like
# paths. Exactly these files, by their SHA-256; any other content is checked.
REVIEWED_FILES = {
    "docs/fonts/IBMPlexMono-Medium.woff2": "32eaf4b98b4fb864a47fb3fe6c907ed16531fbb722bdcab57ac919dd9154c589",
    "docs/fonts/IBMPlexMono-Regular.woff2": "5c306295c29ba36b0b6ab2e16e5663e3b19bea39c6b7cec1cf8de0291a71f867",
    "docs/fonts/IBMPlexSans-Regular.woff2": "f5f4cc2b23724126ede73f037594667c5cc1267d465ce92c618d4b54c2e94418",
    "docs/fonts/IBMPlexSans-SemiBold.woff2": "156cee7cc08da382bda184664276eda2de5f645ab1eb825a2e8a6d06a2a4c8a6",
}

# A checksum in an npm lock file: base64, whose slashes start no path.
INTEGRITY = re.compile(r'(?<="integrity": ")sha(?:256|384|512)-[A-Za-z0-9+/]+={0,2}(?=")')

# These are WasmKeep HTTP namespaces wherever they appear in documentation,
# rather than private directories. Other roots still require a reviewed example.
PUBLIC_DOC_ROUTE_PREFIXES = ("/actor/", "/_wasmkeep/")
PUBLIC_DOC_ROUTES = {"/metrics"}

# Additional application routes and deployment examples, reviewed per file. Match
# complete candidates rather than exempting a whole line, directory, or /var.
REVIEWED_PATHS = {
    # HTTP routes of the examples, and the user of a `mysql://` URL.
    CHANGELOG: {"/setup", "/user", "/api/live", "/api/team", "/history", "/about", "/rooms/lobby", "/rooms/lobby/join"},
    # Public ingress-policy grammar and literal HTTP route examples (ADR 0036).
    "docs/adr/0036-per-node-ingress-rate-limits.md": {"/api/*", "/api/", "/api", "/s", "/m", "/h"},
    "docs/adr/0029-a-database-client-as-an-sdk-pattern.md": {"/wasmkeep-db/v1/migrate"},
    # Addresses of a site of files: its pages, a header rule's folder, old addresses that lead on.
    "docs/adr/0030-files-and-static-assets.md": {"/about"},
    "docs/build/static-site.md": {"/about", "/about.html", "/old", "/guide/", "/guide"},
    "docs/deploy/deploying.md": {"/about"},
    "docs/build/static-assets.md": {
        "/about", "/about/", "/about.html", "/old", "/old/", "/old/*", "/old/start?q=1",
        "/docs", "/docs/", "/docs/*", "/docs-old/", "/docs/start?q=1",
    },
    "docs/build/live-rooms.md": {"/stats", "/rooms/", "/rooms/lobby", "/rooms/lobby/join"},
    "docs/reference/project-file.md": {"/signin", "/about", "/old", "/api/*", "/api/", "/api", "/s", "/m", "/h", "/a%2Fb", "/a/b"},
    "bench/compare/src/main.rs": {"/actor/counter/{name}", "/counter/{name}", "/work"},
    "bench/compare/src/cluster.rs": {
        "/actor/counter/{name}", "/counter/{name}",
        "/actor/ledger/{name}", "/ledger/{name}",
    },
    "bench/room/src/lib.rs": {"/actor/room/{name}"},
    # The routes that the comparison of runtimes asks for, and workerd's own schema.
    "bench/ledgerload/src/measure.rs": {
        "/gateway/ledger/action/{action}?rvt-namespace=default&rvt-method=get&rvt-key={actor}",
        "/actor/ledger/actor/op?id={id}", "/actor/ledger/actor/probe",
        "/actor/ledger/a{}/op?id=w{i}", "/ledger/actor/increment",
    },
    "bench/test_measure.py": {"/ledger/a0/increment", "/ledger/a0/read"},
    "bench/measure/worker.capnp": {"/workerd/workerd.capnp"},
    "bench/measure_load.py": {
        "/gateway/ledger/action/{endpoint}?rvt-namespace=default&rvt-method=getOrCreate",
    },
    "bench/measure_nodes.py": {"/pools/default/nodes?namespace=default"},
    # The channels bench app's HTTP routes (bench/channels-room/README.md).
    # What bench/kill/node.py answers: start, kill or stop its own node.
    "bench/kill/README.md": {"/start"},
    "bench/kill/collect.py": {"/actor/class_/{path}"},
    "bench/kill/extra.py": {"/actor/class_/{actor}?t={op}", "/actor/room/"},
    # Gated ledger socket and the call that records a numbered receipt.
    "bench/kill/gated.py": {"/actor/ledger/"},
    "bench/kill/trouble.py": {"/page?after={after}", "/{path}"},
    "bench/ledger/src/lib.rs": {"/op?id={pair}"},
    "bench/kill/relay.py": {"/pass", "/rule", "/rule?from=IP&how=HOW"},
    "bench/kill/getprobe/src/main.rs": {"/wal/"},
    "bench/kill/sample.py": {"/metrics"},
    "bench/kill/rule.py": {"/metrics"},
    "bench/kill/pairs.py": {"/actor/class_/{path}", "/actors/c/n/wal/", "/kill", "/_wasmkeep/ready"},
    "bench/kill/pairs_check.py": {"/actors/"},
    "bench/test_pairs_check.py": {"/b/x/state/kill/main/actors/a/wal/2-6-6.ltx"},
    # Routes of its control, and parts of S3 requests; the same in its test.
    "bench/kill/uploads.py": {"/actors/.+/wal/", "/hold", "/hold?how=late", "/hold?how=lost", "/hold?how=refuse", "/actors/.", "/pass", "/s3/aws4_request", "/{scope}"},
    "bench/test_uploads.py": {
        "/?lifecycle", "/?max-keys=2&prefix=J", "/b/absent", "/b/after", "/b/pieces", "/b/x", "/b/run/nodes/held-a",
        "/b/run/state/kill/held/owners/ledgerh/r0-0", "/b/run/state/kill/held/actors/ledgerh/r0-0/snapshot/0001-0001.ltx",
        "/b/run/state/kill/held/actors/ledgerh/r0-0/wal/0001-0001-0001.ltx",
        "/hold", "/hold?how=pass", "/hold?how=x", "/hold?how=refuse", "/hold?how=refuse&of=actors", "/hold?how=late&of=x", "/hold?how={how}", "/pass", "/x?how=late",
    },
    "bench/kill/node.py": {"/start", "/kill", "/stop", "/wipe"},
    # Routes of the todo app's front.
    "bench/fronts.py": {"/api", "/api/todos", "/metrics"},
    "bench/channels-room/README.md": {
        "/channels", "/r/*", "/r/R/join?name=U", "/r/R/publish?name=P",
        "/r/R/history?name=U", "/r/R/stats?name=U", "/r/R/revoke?name=U",
    },
    "bench/channels-room/src/api.ts": {"/channels", "/r/*"},
    "bench/channels-room/src/front.ts": {"/stats"},
    "bench/channels-room/test/api.test.mjs": {"/channels", "/r/"},
    "bench/test/channels-load.test.mjs": {"/r/"},
    # The sharded key-value example's routes, in shardload's own tests.
    "bench/shardload/src/main.rs": {
        "/actor/app/", "/actor/app/w0/kv/k1", "/admin/status",
        "/actor/app/status/admin/status", "/metrics",
    },
    # The routes of the guests that two versions are compared with.
    "bench/speed.py": {
        "/actor/counter/one", "/actor/counter/new-{self.made}",
        "/actor/t/driver/call?to=counter/one&path=/",
        "/actor/t/driver/call?to=wf/n-{STEPS}&path=/bench/replay",
        "/actor/t/driver/call?to=wf/n-{STEPS}&path=/wasmkeep-workflow/v1/start",
    },
    # The page-views front's routes, in aggload and its checker's test.
    "bench/aggload/src/main.rs": {"/paid", "/count/{page}", "/hit/", "/hit/{page}", "/metrics"},
    "bench/aggload/README.md": {"/count/{page}", "/counts", "/counts?after={page}", "/hit/{page}", "/paid", "/stats"},
    "bench/aggcheck.py": {"/counts", "/stats"},
    "bench/test_aggcheck.py": {"/stats", "/counts"},
    "examples/ts-page-views/README.md": {"/count/{page}", "/counts", "/paid", "/stats"},
    "examples/ts-page-views/src/front.ts": {"/^/count/", "/counts", "/paid", "/stats"},
    "bench/celld/cluster.js": {"/ledger/", "/ledger/{name}"},
    "bench/workerd/config.capnp": {"/workerd/workerd.capnp"},
    "bench/workerd/counter.js": {"/counter/", "/counter/{name}"},
    "docs/about/measurements.md": {"/work"},
    "docs/build/concepts.md": {"/history?limit=20", "/book/A1"},
    # A route of the examples of a sharded map.
    "docs/build/sharded-maps.md": {"/setup"},
    # The user of a connection's URL (`postgres://shop:PASSWORD@...`), and a bucket's path in one.
    "docs/connect/postgres.md": {"/shop", "/USER"},
    "docs/connect/mysql.md": {"/shop", "/USER"},
    "docs/connect/nats.md": {"/shop"},
    "docs/connect/redis.md": {"/app"},
    "docs/connect/s3.md": {"/my-bucket/images"},
    # The scheduled report handler's HTTP route, not a local directory.
    "docs/build/scheduled-jobs.md": {"/daily"},
    # Historical scheduler protocol route in the ADR, not a local directory.
    "docs/adr/0062-scheduled-jobs-in-a-version.md": {"/wasmkeep-jobs/v1/"},
    "docs/deploy/three-nodes.md": {"/var/lib/wasmkeep/data", "/var/lib/wasmkeep/cache"},
    "docs/deploy/front-door.md": {"/actor"},
    "docs/deploy/https.md": {
        "/var/lib/wasmkeep/app", "/var/lib/wasmkeep/data", "/var/lib/wasmkeep/cache",
        "/var/lib/wasmkeep/acme",
    },
    "docs/deploy/single-node.md": {
        "/var/lib/wasmkeep",
        "/var/lib/wasmkeep/app", "/var/lib/wasmkeep/data", "/var/lib/wasmkeep/cache",
        "/var/lib/wasmkeep/data/state", "/var/lib/wasmkeep/data/state.before", "/var/lib/wasmkeep/data/",
        "/var/backups/wasmkeep", "/var/backups/wasmkeep/2027-01-31-0300/state",
    },
    # The route of the example that the test kit's page tests.
    "docs/build/testing.md": {"/orders"},
    # The React tutorial's source files: URL paths and a regular expression
    # literal, and the dev server's proxy address, none of them files.
    "docs/build/react.md": {
        "/${input.id}", "/input.id/toggle", "/src/main.tsx", "/actor", "/l/groceries", "/l/{name}", "/assets/",
        "/rooms", "/rooms/", "/rooms/...", "/rooms/${name}", "/rooms/{name}",
        "/^/", "/.exec", "/toggle$/.exec", "/?$/.exec", "/^/l/",
    },


    # Where the guide keeps its second copy of a key: a medium that is taken out.
    "docs/deploy/encrypting-an-app.md": {"/media/safe/copy.key"},
    # Paths inside the toolchain image's container, not on a machine.
    "docs/deploy/toolchain.md": {"/src", "/src/counter", "/tmp", "/tmp/cargo", "/tmp/.npm", "/root/.npm"},
}
# A checkout may add reviewed paths for files of its own that this list does
# not know (notes kept outside the published tree, for example) in
# scripts/reviewed-paths.local.json: {"paths": {"file": ["/route", ...]},
# "doc_route_prefixes": ["/prefix/", ...]}. Absent, nothing is added.
_LOCAL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reviewed-paths.local.json")
if os.path.exists(_LOCAL):
    with open(_LOCAL, encoding="utf-8") as _f:
        _extra = json.load(_f)
    for _path, _routes in _extra.get("paths", {}).items():
        REVIEWED_PATHS.setdefault(_path, set()).update(_routes)
    PUBLIC_DOC_ROUTE_PREFIXES += tuple(_extra.get("doc_route_prefixes", ()))

# This shell expression is a documented backup destination, not a workstation
# path. Mask only this exact expression; other paths on the line remain checked.
REVIEWED_LITERALS = {
    # A tool's default folder, in anyone's home directory (0.16.1).
    CHANGELOG: ("`~/.wasi-sdk`",),
    # The names that a front lets in, as a pattern.
    "docs/build/react.md": ("(/^[a-z0-9-]{1,32}$/.test(list)",),
    # A step in a cron expression, not a filename.
    "docs/reference/project-file.md": ("`*/5 * * * *`",),
    # A Redis URL's database index, not a filename.
    "docs/connect/redis.md": ("`/0` to `/9999`",),
    # The seats that a front lets in, as a pattern.
    "docs/build/concepts.md": ('/^[A-Z][0-9]{1,2}$/.test(seat ?? "")',),
    # Where the install script and the page put the binary: a common place in anyone's home.
    "docs/start/quickstart.md": ("`~/.local/bin`",),
    "docs/start/install.md": ("~/.local/bin/", "~/.local/bin", "${f%.tar.gz}/wasmkeep"),
    # A certificate's subject, as openssl writes it.
    "docs/deploy/https.md": ("-subj /CN=shop.example.com",),
    "docs/deploy/single-node.md": (
        '"/var/backups/wasmkeep/$(date +%F-%H%M)"',
    ),
    # Reviewed sed programs, a find glob, suffix removal and a dirname-based
    # relative path contain slash-delimited syntax, not absolute filenames.
    "bench/run.sh": (
        "'s/^Model name: *//p'",
        r"'s/.*failover_ms=\([0-9]*\).*/\1/p'",
        r'"s/,\"$commit\",/,\"$commit-dirty\",/"',
        "'*/new/estimates.json'", "${bench%/new/estimates.json}",
        '$(dirname "$0")/..',
    ),
    # The same reviewed expressions in the soak's runner, and its sed
    # program reading the soak's metric lines.
    # The same reviewed expressions in the three-node comparison's runner.
    "bench/cluster.sh": (
        "'s/^Model name: *//p'",
        '$(dirname "$0")/..',
    ),
    # The lines of the project file that `sed` changes.
    "docs/start/first-app.md": (r"/^\[front\]/,/^watch/",),
    # The same reviewed expressions in the one-node bucket comparison's runner.
    "bench/bucket.sh": (
        "'s/^Model name: *//p'",
        '$(dirname "$0")/..',
    ),
    # The same reviewed expressions in the big room's runner.
    "bench/room.sh": (
        "'s/^Model name: *//p'",
        '$(dirname "$0")/..',
    ),
    "bench/soak.sh": (
        "'s/^Model name: *//p'",
        r"'s/^soak_metric \([^ ]*\) \([0-9]*\) \([a-z]*\)$/\1 \2 \3/p'",
        '$(dirname "$0")/..',
    ),
}


def git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.PIPE)


def resolve(revision, kind):
    # Resolve first: option-like user arguments must not become Git flags.
    return git("rev-parse", "--verify", "--end-of-options", revision + "^{" + kind + "}").decode().strip()


def revisions(args, parser):
    if args.range is None:
        return [resolve(args.rev, "tree") if args.rev else None]
    if "..." in args.range or args.range.count("..") != 1:
        parser.error("--range requires BASE..HEAD with both endpoints")
    base, head = args.range.split("..")
    if not base or not head:
        parser.error("--range requires BASE..HEAD with both endpoints")
    base, head = resolve(base, "commit"), resolve(head, "commit")
    return git("rev-list", "--reverse", base + ".." + head).decode().splitlines()


def changed_blobs(revision):
    """Read this commit's changes, including changes created by a merge.

    Each introduced side-branch commit is checked separately by rev-list. A
    merge is compared with its first parent so its own resolutions/imports are
    also checked. Root commits compare against the empty tree. Disable rename
    detection so an existing blob published at a new path is checked there.
    """
    parents = git("rev-list", "--parents", "-n", "1", revision).decode().split()[1:]
    endpoints = (parents[0], revision) if parents else (revision,)
    listing = git(
        "diff-tree", "--root", "--no-commit-id", "--raw", "-r", "-z", "--no-abbrev",
        "--no-relative", "--no-renames", "--diff-filter=AMT", *endpoints, "--",
        *(f":(top){scope}" for scope in SCOPES),
    ).split(b"\0")
    for metadata, path in zip(listing[::2], listing[1::2]):
        fields = metadata.split()
        if fields[1] == b"160000":
            continue
        yield path.decode(errors="replace"), fields[3].decode()


def blobs(revision, changed_only=False):
    if revision and changed_only:
        yield from changed_blobs(revision)
        return
    if revision:
        listing = git("ls-tree", "-rz", "--full-tree", revision, "--", *SCOPES)
    else:
        listing = git(
            "ls-files", "--full-name", "--stage", "-z", "--",
            *(f":(top){scope}" for scope in SCOPES),
        )
    for entry in listing.split(b"\0"):
        if not entry:
            continue
        metadata, path_bytes = entry.split(b"\t", 1)
        fields = metadata.split()
        # A gitlink names a commit, not a blob (both in the index and a tree).
        if fields[0] == b"160000" or (revision and fields[1] != b"blob"):
            continue
        path = path_bytes.decode(errors="replace")
        oid = fields[2] if revision else fields[1]
        yield path, oid.decode()


def normalize(line):
    # Decode common JSON and URI representations, including nested encoding.
    for _ in range(4):
        decoded = UNICODE_ESCAPE.sub(lambda match: chr(int(match[1], 16)), line)
        decoded = urllib.parse.unquote(decoded).replace(r"\/", "/")
        if decoded == line:
            break
        line = decoded
    return ANSI_CSI.sub("", line)


def mask_ipv6_cidr(match):
    try:
        ipaddress.IPv6Network(match[0], strict=False)
    except ValueError:
        return match[0]
    return " "


def problem_line(path, line, root):
    if path == "CHANGELOG.md" or path.startswith(CHANGELOG):
        path = CHANGELOG
    if UNC_PREFIX.search(line):
        return "Windows absolute path"
    line = HTML_CLOSE.sub(" ", line)
    line = PLACEHOLDER.sub(lambda match: "{" + match[1] + "}", line)
    # A file: URI still names a local path, unlike a public HTTP or S3 URL.
    line = FILE_URI.sub(" ", line)
    # A URL path is not an absolute local filename. Do not exempt its whole line.
    line = URL.sub(" ", line)
    # A drive prefix is decisive even when following components look like
    # regex/printf escapes (for example an encoded Windows path).
    if DRIVE_PREFIX.search(line):
        return "Windows absolute path"
    for literal in REVIEWED_LITERALS.get(path, ()):
        line = line.replace(literal, " ")
    if path.endswith("package-lock.json"):
        line = INTEGRITY.sub(" ", line)
    line = IPV6_CIDR.sub(mask_ipv6_cidr, line)
    line = REGEX_NOTATION.sub(" ", line)
    # Formatting escapes are ambiguous with one-letter UNC hosts; exempt them
    # only in printf's quoted format, leaving any following path to be scanned.
    line = PRINTF_FORMAT.sub(
        lambda match: match["prefix"] + FORMAT_NOTATION.sub(" ", match["body"]) + match["quote"],
        line,
    )
    line = EMPHASIS.sub(" ", line)
    line = OPTION_PREFIX.sub("- ", line)
    line = BRACED.sub(lambda match: (match[1] or match[2]).replace(" ", "_"), line)
    if HOME_DIR.search(line):
        return "home directory"
    for match in PATH.finditer(line):
        candidate = match[0].rstrip(",:;")
        # Trim sentence punctuation without erasing a terminal dot component.
        if candidate.rsplit("/", 1)[-1] not in {".", ".."}:
            candidate = candidate.rstrip(".")
        if candidate.strip("/") == "" or candidate in BARE_MARKERS:
            continue
        if match.lastgroup == "posix":
            # Extra leading slashes name the same file.
            candidate = "/" + candidate.lstrip("/")
        if match.lastgroup != "posix":
            return "home-relative directory" if match.lastgroup == "home" else "Windows absolute path"
        # Do not let a permitted lexical prefix conceal a traversal elsewhere.
        # Rejecting parent components is conservative even when they end inside
        # another system directory; published examples can use the direct path.
        if ".." in candidate.split("/"):
            return "absolute path with parent-directory traversal"
        # Even under a standard prefix, the current checkout itself is private.
        if candidate == root or candidate.startswith(root + "/"):
            return "absolute checkout directory"
        if PROC_ROOT.match(candidate):
            return "absolute path through another process's root"
        if candidate in SYSTEM_DEVICES or any(candidate == prefix or candidate.startswith(prefix + "/") for prefix in SYSTEM_ROOTS):
            continue
        if candidate in REVIEWED_PATHS.get(path, ()):
            continue
        if path.startswith("docs/"):
            if candidate in PUBLIC_DOC_ROUTES or candidate.startswith(PUBLIC_DOC_ROUTE_PREFIXES):
                continue
            # Only the documentation namespace is a generic site-relative link.
            # Markdown syntax alone must not hide ](/home/...) or ](/mnt/...).
            if candidate.startswith("/docs/") and line[max(0, match.start() - 2):match.start()] == "](":
                continue
        return "absolute local path"
    return None


def problem(path, line, root):
    line = normalize(line)
    # Inspect the original too: plain Windows paths can contain backslash-t/r/n.
    category = problem_line(path, line, root)
    if category:
        return category
    # An odd backslash run escapes whitespace; paired backslashes stay literal.
    separated = ESCAPED_WHITESPACE.sub(lambda match: match[1] + " ", line)
    if separated != line:
        return problem_line(path, separated, root)
    return None


def lines(path, blob):
    """The lines of a file as they are read: a compressed one by what is in it."""
    if path.endswith(".xz"):
        blob = lzma.decompress(blob)
    return blob.decode(errors="replace").splitlines()


def problems_in(path, blob, root):
    """Each line of the file with a problem, and which."""
    if hashlib.sha256(blob).hexdigest() == REVIEWED_FILES.get(path):
        return
    try:
        read = lines(path, blob)
    except (lzma.LZMAError, EOFError):
        yield 1, "cannot be decompressed"
        return
    for number, line in enumerate(read, 1):
        category = problem(path, line, root)
        if category:
            yield number, category


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--rev", help="inspect this committed tree instead of the index")
    mode.add_argument("--range", help="inspect every commit introduced by BASE..HEAD")
    args = parser.parse_args()
    trees = revisions(args, parser)
    problems = 0
    seen = set()
    root = git("rev-parse", "--show-toplevel").decode().strip()
    for revision in trees:
        for path, oid in blobs(revision, changed_only=args.range is not None):
            # Path matters: the same blob can be approved in a deployment guide
            # but inappropriate as private benchmark evidence elsewhere.
            if (path, oid) in seen:
                continue
            seen.add((path, oid))
            blob = git("cat-file", "blob", oid)
            for line_number, category in problems_in(path, blob, root):
                where = f" in {revision[:12]}" if args.range is not None else ""
                print(f"{path}:{line_number}: {category}{where}; redact before publishing", file=sys.stderr)
                problems += 1
    if problems:
        return 1
    print(f"Checked {len(seen)} documentation/benchmark blob versions: no local directory paths detected.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError:
        # Git errors can include local filenames; keep diagnostics path-free.
        print("Could not read Git evidence; check the repository and revision/history.", file=sys.stderr)
        sys.exit(2)
