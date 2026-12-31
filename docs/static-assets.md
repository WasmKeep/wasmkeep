# Static assets

Ship HTML, scripts, styles and images with an app. Every node serves them
without running a front or waking an actor. Assets belong to the app:
with a [node file](reference/node-file.md), the hostname selects the app
before any file lookup; an unknown hostname answers 421.
For a first deploy, follow [A static site](build/static-site.md).

## A site in the project file

```toml
[app]
tenant = "acme"
name = "site"

[assets]
dir = "web/dist"
build = "npm --prefix web run build"
watch = ["web/src"]
not-found = "spa"
front-first = ["api/", "auth/"]
immutable = ["assets/"]
```

Run `wasmkeep dev` locally, then `wasmkeep deploy --bucket s3://my-bucket`.
The [React app tutorial](build/react.md) builds one from an empty directory.
Paths are relative to the [project file](project-file.md). The assets build
runs before the front and class builds. A site can have assets and no code.
Removing `[assets]` removes the deployed assets on the next project deploy.

Without a project file:

```bash
wasmkeep deploy --no-project --app acme/site --bucket s3://my-bucket \
  --assets web/dist --assets-not-found spa --assets-immutable assets/
```

`--assets DIR` replaces assets; `--no-assets` removes them; neither keeps
the current index. Without a project file the deploy cannot know a
`[dev] connections` file of URLs ([project file](project-file.md)),
so it cannot refuse one: keep URL files, and any other secret, outside
every assets directory. `--assets-not-found`, `--assets-front-first` and
`--assets-immutable` require `--assets`. Prefixes end in `/` and match
whole segments. These version-setting flags conflict with a project file
and with `--rollback`. `--assets-verify` reads uploaded objects back to
check their digests, including on an unchanged deploy.

## Routes and browser caching

Server paths (`/_wasmkeep/`), admission limits and actor paths take
precedence. Next come `front-first` prefixes, redirects, files and the
`not-found` rule, in that order.
Only GET and HEAD without Upgrade serve assets; other requests reach the
front, or answer 404 without one. Assets never serve on the cluster port.
`Forwarded` and `X-Forwarded-Host` do not change the selected app.

Names are case-sensitive. `https://site.example/guide/` serves
`guide/index.html`; `https://site.example/guide`
redirects there with 308, preserving the query and using `no-cache`.
Paths are decoded once; encoded slashes, traversal and invalid UTF-8
never name a file. Escaped reserved prefixes answer 400.

A request for `/about` looks for `about` first. If there is a file
`about/index.html`, the node redirects to `/about/`. Otherwise it serves
`about.html` with 200. Both `/about` and `/about.html` then serve the same
bytes and ETag. Set `html-extension = false` under `[assets]` to skip the
last lookup. A trailing slash never triggers it.

For a missing file, `not-found` selects:

- `front` (default): the front, or 404 without one.
- `spa`: root `index.html` for navigation, otherwise the front or 404.
  Navigation means `Sec-Fetch-Mode: navigate`, or, without that header,
  `Accept: text/html` and no dot in the last path segment. A missing script
  therefore does not receive HTML. Navigation responses use `no-cache`;
  selection varies on `Sec-Fetch-Mode, Accept`.
- `404`: `404.html`, if present, with status 404; otherwise a plain 404.
  These responses use `no-store`.

Ordinary files use `public, max-age=0, must-revalidate`. Files under
`immutable` prefixes use `public, max-age=31536000, immutable`: use
content-hashed filenames there. A page found without its `.html` is not
kept that way: `about` may be another file in your next version. So it is
revalidated, also in such a folder, while `about.html` is kept.
Deploy refuses changed bytes at a name
that the preceding version declared immutable, or that any earlier version
served immutable, even after a deploy that dropped the prefix or removed
the name: the deploy carries those names in the assets index (the
newest 20,000; a deploy that drops older ones says so). Give changed
bytes a new name. The set is not carried across `--no-assets` or a
rollback. The previously served
index can supply missing immutable names after a switch, including after
restart. Missing immutable names are never cached as successful files.

Responses include a digest ETag, support If-None-Match, HEAD and single
byte ranges (206, or 416 for an unsatisfiable range). Ranges use identity
bytes. Content types and `X-Content-Type-Options: nosniff` come from the
index, never from bucket metadata. Compressed responses vary on
Accept-Encoding and have their own ETag.

## Headers and redirects

Add these tables to the project file. They belong to the version and
come back with it on rollback.

```toml
[[assets.headers]]
path = "/"
set = { "Content-Security-Policy" = "default-src 'self'" }

[[assets.redirects]]
from = "/old/*"
to = "/docs/*"
status = 308
```

A header rule matches the requested path, including on a range, a 304,
a single-page fallback or a custom 404 page. It never changes a redirect,
a plain error, or a reply from code. Use `/` for every file. Like
`front-first = ["docs/"]`, `path = "/docs/"` covers `/docs/` and everything
below it. It skips `/docs` and `/docs-old/`. Write
the folder's own name, with a space and not `%20`. Later rules replace earlier
values of the same name, regardless of case.

You can override `Cache-Control`, including the defaults above, but not on
a page sent for a missing file: a browser that kept it would not see the
file once you add it. The node
reserves its own headers such as `ETag` and `X-Content-Type-Options`, framing
and connection headers, `Location` and `Set-Cookie`. A deploy checks names
and values and refuses control characters. Use at most 64 assignments,
128 bytes per name, 4,096 per value and 16 KiB for all names and values.

Here `/old/start?q=1` goes to `/docs/start?q=1`, and `/old/` to `/docs/`.
`/old` itself needs a rule of its own. For one address, omit
`/*` on both sides. An exact match wins, then the longest matching prefix.
The target can include a query of its own to replace the original. Use a
path starting with `/` or an HTTPS URL. HTTP works only on loopback.
The status can be 301, 302, 307 or 308 (the default). Redirects use
`Cache-Control: no-cache`. Use at most 1,024 redirects. A deploy refuses
a duplicate source, a redirect to itself or one that hides a file.

## Files and types

Scanning an assets directory needs Unix (Linux or macOS): each entry is
opened relative to its directory without following links, and the file
read is the one checked. Elsewhere, a deploy with assets is refused.

Deploy refuses symlinks and non-regular files, reserved top-level `actor`
and `_wasmkeep` names, invalid UTF-8, control characters, backslashes and
traversal segments. DIR itself may be a symlink. Dotfiles are skipped,
except under `.well-known/`. Non-NFC Unicode names are warned about and
match as bytes. Limits: 20,000 files, 25 MiB per file, 512 MiB total,
1,024 bytes per name, and an 8 MiB index.

A sibling `X.br` or `X.gz` is a variant of X, verified to decompress to
exactly X. Without X it is an independent file. Deploy generates Brotli
and gzip for text types and Wasm when they save at least 10%.

| Extensions | Content-Type |
| --- | --- |
| html, htm | text/html;charset=utf-8 |
| css | text/css;charset=utf-8 |
| js, mjs | text/javascript;charset=utf-8 |
| json, map | application/json;charset=utf-8 |
| svg | image/svg+xml;charset=utf-8 |
| xml | application/xml;charset=utf-8 |
| txt | text/plain;charset=utf-8 |
| wasm | application/wasm |
| png, gif, webp, avif | image/png, image/gif, image/webp, image/avif respectively |
| jpg, jpeg | image/jpeg |
| ico | image/x-icon |
| woff, woff2 | font/woff, font/woff2 respectively |
| pdf, zip | application/pdf, application/zip respectively |
| other | application/octet-stream |

## Local development

`wasmkeep dev` serves the directory live. It builds assets at start,
reruns their build when a watched path changes, and rebuilds the table
when the directory changes. Files are opened from disk on each request;
the ETag changes when the table is rebuilt. Refused names are logged and
excluded without ending the session. Symlinks cannot escape the directory,
even if substituted after the table was built.

`wasmkeep serve --project .` uses the same local scan. Both commands
apply the same redirects, HTML lookup and header rules as a site deployed
to an app with an [upgrade floor](#repair-rollback-and-collection) of 0.30.
Dev creates and serves no compressed variants (siblings are
hidden, unchecked), does not enforce immutable names across versions,
has no previous index, and writes nothing to a bucket.

## Repair, rollback and collection

The three settings need an app upgrade floor of 0.30. Upgrade all nodes
and run `wasmkeep cluster upgrade finalize` before setting them. On a
lower floor, omitting them keeps the old lookup. Existing versions keep
their behavior until you deploy the files again.

A rollback restores assets together with the front and classes. Each app
has its own disk cache under `<data-dir>/assets/<tenant>/<app>/`; all apps
share the process's cache limit and eviction order. Asset
[metrics](monitoring.md) carry `tenant` and `app` labels.

A missing or corrupt content returns 503 for that file, with Retry-After
and `no-store`. A missing index prevents loading the version. Deploy the
same files again to repair missing objects, even when the version is
unchanged. Use `--assets-verify` to repair same-size corrupted objects.
A deploy keeping assets without local bytes cannot repair them: supply
`--assets` or the project's directory.

Deploy and rollback collect old versions, then unreferenced assets.
Every surviving manifest protects its index and contents, including
versions left by failed deploys or stepped back from by rollback. Deploy
and collection markers coordinate concurrent runs; a collection skips
while a deploy is active, or a deploy waits for an earlier collection.
To collect between frequent deployments:

```bash
wasmkeep assets collect --app acme/site --bucket s3://my-bucket \
  --version-retention-secs 3600
```

Retention defaults to 3600 seconds; zero permits immediate collection of
unreferenced objects. The current version and five predecessors remain.
Asset collection compares bucket timestamps, stops after five minutes,
and refuses unreadable manifests or indexes. See [ADR 0030, section
9](adr/0030-files-and-static-assets.md#9-static-assets) for the protocol
and its bounded timeout assumptions.

The compressed variants depend on the CLI version, including its pinned compression
crate versions and backend (gzip uses pure Rust `miniz_oxide`). A newer CLI can
turn an unchanged deploy into a changed deploy even when the source files are
identical: different compressed bytes produce a different index digest. To repair
assets with `unchanged, N repaired`, use the same CLI version that deployed them.
