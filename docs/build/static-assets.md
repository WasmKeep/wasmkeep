# Static assets

The exact rules for files that WasmKeep serves with your app: HTML, scripts,
styles, images. For a first site, follow [A static site](static-site.md).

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

Run `wasmkeep dev`, then `wasmkeep deploy --bucket s3://my-bucket`. An app can
have assets and no code. If you remove `[assets]`, the next deploy removes the
files. All keys are in the [project file](../reference/project-file.md).

Every node serves the files without waking an actor. They are part of the
version: a rollback brings them back with the code.

## Which file is served

The node looks in this order:

1. `/_wasmkeep/` and `/actor/`.
2. `front-first` prefixes: these go to your [front](concepts.md#the-front).
3. Redirects.
4. Files.
5. The `not-found` rule.

Only GET and HEAD get files. Other methods go to the front, or get a 404. Names
are case-sensitive. With [several apps on a node](../reference/node-file.md),
the host name selects the app first, and an unknown host gets `421`.

For `/about`, the node looks for:

1. a file `about`;
2. `about/index.html`: it redirects to `/about/` with a 308 and keeps the query;
3. `about.html`. Turn this step off with `html-extension = false`.

If there is no file:

| `not-found` | Answer |
| --- | --- |
| `front` (default) | The front, or a 404 if there is none |
| `spa` | `index.html` for a page visit. Other requests, such as a missing script, go to the front or get a 404 |
| `404` | Your `404.html`, or a plain 404 |

A page visit is a request with `Sec-Fetch-Mode: navigate`. Without that header,
it is one that accepts `text/html` and has no dot in the last part of its path.

## Caching

| Answer | `Cache-Control` |
| --- | --- |
| A file | `public, max-age=0, must-revalidate` |
| A file under an `immutable` prefix | `public, max-age=31536000, immutable` |
| A redirect, or `index.html` for a missing page | `no-cache` |
| A 404 page | `no-store` |

- **Use `immutable` only for names with a content hash.** A deploy refuses new
  content under a name that was immutable before, even if you dropped the prefix
  since. Give new content a new name. This memory holds 20,000 names.
  `--no-assets` clears it. A rollback brings back that of the older version.
- After a deploy, browsers that still have the old page can load its old
  immutable files, until the next deploy.
- A page found without its `.html` is always checked again.

Files have an `ETag`, and support 304, HEAD and one byte range (206 or 416).
They have `X-Content-Type-Options: nosniff`, and `Vary: Accept-Encoding` when
there are compressed copies.

## Headers and redirects

```toml
[[assets.headers]]
path = "/"
set = { "Content-Security-Policy" = "default-src 'self'" }

[[assets.redirects]]
from = "/old/*"
to = "/docs/*"
status = 308
```

**Headers:**

- `path = "/"` is every file. `path = "/docs/"` is everything in that folder,
  but not `/docs` itself. Write a space as a space, not `%20`.
- They apply to files, 304s, ranges, the single-page fallback and your 404 page.
  They do not apply to redirects, plain errors or answers from your code.
- A later rule replaces an earlier one with the same name.
- You can change `Cache-Control`, but not on a page sent for a missing file.
- You cannot set `Set-Cookie`, `Location`, `ETag`, `X-Content-Type-Options`, or
  connection and framing headers.
- At most 64 headers, 128 bytes for a name, 4,096 for a value, 16 KiB in all.

**Redirects:**

- `/old/start?q=1` goes to `/docs/start?q=1`, and `/old/` to `/docs/`. `/old`
  needs its own rule. For one address, leave out `/*` on both sides.
- An exact rule wins, then the longest prefix.
- The target is a path that starts with `/`, or an HTTPS address. HTTP works
  only for loopback. A query in the target replaces the visitor's.
- The status is 301, 302, 307 or 308 (default). At most 1,024 redirects.
- A deploy refuses two rules for one address, a redirect to itself, and one that
  hides a file.

## Which files you can deploy

- **Refused:** symlinks, special files, top names `actor` and `_wasmkeep`, and
  names with control characters, backslashes or invalid UTF-8. `dir` itself can
  be a symlink.
- **Skipped:** names that start with a dot, except in `.well-known/`.
- **At most** 20,000 files, 25 MiB for each, 512 MiB in all, 1,024 bytes for a
  path, and 8 MiB for the index.
- **Compressed copies:** a deploy makes Brotli and gzip copies of text and Wasm
  when they save at least 10%. If you have your own `X.br` or `X.gz` beside `X`,
  it is used, and must unpack to exactly `X`.
- You need Linux or macOS to deploy files.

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
| png, gif, webp, avif | image/png, image/gif, image/webp, image/avif |
| jpg, jpeg | image/jpeg |
| ico | image/x-icon |
| woff, woff2 | font/woff, font/woff2 |
| pdf, zip | application/pdf, application/zip |
| other | application/octet-stream |

## On your machine

`wasmkeep dev` serves the folder live. It runs the build at start and when a
`watch` path changes. `wasmkeep serve --project .` serves it on one server, but
does not build: build first, and restart it after each build. Both differ from a
deploy:

- no compressed copies;
- a changed immutable file is not refused;
- a refused file is left out, and the log says so.

## Deploy without a project file

```bash
wasmkeep deploy --no-project --app acme/site --bucket s3://my-bucket \
  --assets web/dist --assets-not-found spa --assets-immutable assets/
```

`--assets DIR` replaces the files, `--no-assets` removes them, and neither keeps
them. `--assets-front-first` takes prefixes too. These flags do not go with a
project file or with `--rollback`.

**Keep secrets out of the folder.** Without a project file, the deploy cannot
know which file holds your database URLs, so it cannot refuse it.

## Repair damaged files

If a file is missing or damaged in the bucket, visitors get a `503` for it. If
the index is missing, the version cannot load. Deploy the same files again. The
deploy repairs what is missing, also when nothing changed. Add `--assets-verify`
to read every file back and repair damaged ones.

Use the same `wasmkeep` version that deployed them. The
compressed variants depend on the CLI version: a newer one can turn an
unchanged deploy into a changed deploy.

## Remove old files

A deploy and a rollback remove files that no kept version uses. The current
version and the five before it are kept. To do it yourself:

```bash
wasmkeep assets collect --app acme/site --bucket s3://my-bucket \
  --version-retention-secs 3600
```

3600 seconds is the default. With `0`, unused files go at once. [ADR
0030](../adr/0030-files-and-static-assets.md#9-static-assets) explains how this
stays safe while a deploy runs.

## If the settings have no effect

Redirects, header rules and the `.html` step need an app whose [upgrade
floor](../operate/upgrading.md#versions-the-upgrade-floor-and-finalize) is 0.30.
Upgrade all nodes, run `wasmkeep cluster upgrade finalize`, and deploy the files
again.
