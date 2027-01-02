# A static site

Serve your HTML from your own server, and add an API later in the same app. If
you only have files, a static host is less work. If your readers are all over
the world, use a CDN.

## 1. The smallest site

[Install WasmKeep](../start/install.md). In an empty folder, make a folder
`public` with a page in it. **Everything in that folder becomes public: keep
secrets out of it.**

**`public/index.html`**

```html
<!doctype html><title>Home</title><h1>Hello</h1>
```

Beside `public`, write the project file. If you already have HTML, put your
folder's name in `dir`:

**`wasmkeep.toml`**

```toml
[app]
tenant = "acme"
name = "site"

[assets]
dir = "public"
```

Start it:

```bash
wasmkeep dev
```

Open <http://127.0.0.1:8080/>. Stop with Ctrl-C.

To put it online, you need an [S3-compatible bucket](../deploy/buckets.md) and
[your provider's
variables](../deploy/buckets.md#connection-settings-by-provider). Give a new site
its own `name`: a deploy replaces the app that has it. Use your bucket's name,
check the list of files, and type `y`:

```bash
wasmkeep deploy --bucket s3://my-bucket/wasmkeep
```

```text
acme/site from wasmkeep.toml, before switching:
  asset index.html: 49 bytes, text/html;charset=utf-8
  assets: added
Deploy these assets? [y/N] y
acme/site: version ... is current (deploy 1)
```

Then [start the server](#6-put-it-online).

## 2. With a generator

Set `dir` to the folder that your tool writes. For Vite:

```toml
[assets]
dir = "dist"
build = "npm run build"
watch = ["src", "index.html"]
immutable = ["assets/"]
```

`dev` and `deploy` run the build. `dev` runs it again when a `watch` path
changes.

**Use `immutable` only for folders where each file name has a content hash,**
such as `assets/main-B9NGg959.js`. Browsers keep these files for a year.

| Made with | Set in the framework | `dir` | `not-found` | `immutable` |
| --- | --- | --- | --- | --- |
| React, Vue, Svelte or Solid with Vite | Nothing | `dist` | `spa` | `assets/` |
| Angular, without server rendering | Nothing | `dist/NAME/browser` | `spa` | Leave out |
| SvelteKit, every page prerendered | `adapter-static` with `fallback: '404.html'`; `prerender = true` | `build` | `404` | `_app/immutable/` |
| SvelteKit, single-page app | `adapter-static` with `fallback: 'index.html'`; `ssr = false` | `build` | `spa` | `_app/immutable/` |
| Astro | Nothing | `dist` | `404` | `_astro/` |
| Next.js | `output: 'export'`, without `cacheComponents` or `partialPrefetching` | `out` | `404` | `_next/static/` |
| Nuxt, with `nuxi generate` | Nothing | `.output/public` | `404` | Leave out: `_nuxt/builds/latest.json` changes |
| Hugo, Zola | Nothing | `public` | `404` | Leave out |

Pages that a framework renders on the server for each visit need Node.js. See
[Use WasmKeep with your Node app](beside-node.md).

## 3. Pages, errors and redirects

| Address | File |
| --- | --- |
| `/about` and `/about.html` | `about.html` |
| `/guide/` | `guide/index.html`. `/guide` redirects to it |

- **Your own error page:** put `404.html` in the folder and set
  `not-found = "404"`.
- **A single-page app:** set `not-found = "spa"`. A missing page gets
  `index.html`, and a missing script gets a 404.
- **A redirect:** add this. It keeps the query, and uses status 308.

```toml
[[assets.redirects]]
from = "/old"
to = "/about"
```

## 4. Caching and headers

Browsers check each file again on every visit, and get a short 304 if it did not
change. Files under an `immutable` prefix are kept for a year. The deploy makes
Brotli and gzip copies when they save at least 10%.

Add headers for the whole site with `path = "/"`, or for one folder with
`path = "/guide/"`:

```toml
[[assets.headers]]
path = "/"
set = { "Content-Security-Policy" = "default-src 'self'" }
```

Test a policy on your pages first. Add `Strict-Transport-Security` only when
HTTPS works well. [Static assets](static-assets.md) has all the rules.

## 5. Add something live

Add the counter of [the Quickstart](../start/quickstart.md) to the same
project. With `access = "open"`, a page can POST to `/actor/counter/guide` to
add one, and GET it to read the count. Anyone else can too.

For your own code on some paths, add a [front](../start/first-app.md) and
`front-first = ["api/"]` under `[assets]`.

## 6. Put it online

1. Follow [One server](../deploy/single-node.md), with [a
   bucket](../deploy/single-node.md#5-start-with-a-bucket). Use
   `--app acme/site`, and the same bucket and prefix as in the deploy.
2. Add HTTPS, with a proxy or [in WasmKeep](../deploy/https.md).

Without a bucket, build the site, then run `wasmkeep serve --project .`. It
serves the folder without compression. Restart it after each build.

To [deploy from GitHub Actions](../deploy/from-github.md), package
`wasmkeep.toml` and the built folder, and set `yes: 'true'` on the action.

To go back one version:

```bash
wasmkeep deploy --bucket s3://my-bucket/wasmkeep --rollback
```

## Limits

At most 20,000 files, 25 MiB for each and 512 MiB in all. Links (symlinks) are
refused. The names `actor` and `_wasmkeep` at the top are reserved. You can
deploy from Linux or macOS.
