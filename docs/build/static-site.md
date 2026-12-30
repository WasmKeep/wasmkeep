# A static site

Put your HTML on your own server now and add an API later. WasmKeep is
a good fit when the pages, actors and API belong to one app. Every node
serves files without waking an actor. With a bucket, you deploy and roll
back files and code together. The deploy makes Brotli and gzip copies
of HTML, CSS and JavaScript when they save at least 10%.

For files alone, a static host is less work. For readers around the world,
a CDN keeps copies nearby. See [what it costs to run](../deploy/cost.md).

## 1. The smallest site

[Install WasmKeep](../../README.md#install) on Linux. Start in an empty folder.
Already have HTML? Skip the first two lines and replace `public` with
your folder's name. Keep secrets outside it.

```bash
mkdir public
printf '%s\n' '<!doctype html><title>Home</title><h1>Hello</h1>' > public/index.html
cat > wasmkeep.toml <<'EOF'
[app]
tenant = "acme"
name = "site"

[assets]
dir = "public"
EOF
wasmkeep dev
```

When you see `listening on http://127.0.0.1:8080`, run this in another terminal.

```bash
curl -s http://127.0.0.1:8080/
# <!doctype html><title>Home</title><h1>Hello</h1>
```

Open <http://127.0.0.1:8080/>, then stop `dev` with Ctrl-C.
Create an [S3-compatible bucket](../deploy/buckets.md) and set
[your provider's variables](../deploy/three-nodes.md#connection-settings-by-provider).
Replace `my-bucket` with its name. Use a new app name for a new site.
Check the list and type `y` to deploy. Then [start the server](#6-online).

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

## 2. With a generator

Point `dir` at the built site, relative to the [project file](../project-file.md).
For Vite with an npm build script, replace `[assets]` with this section.

```toml
[assets]
dir = "dist"
build = "npm run build"
watch = ["src", "index.html"]
immutable = ["assets/"]
```

`dev` and `deploy` run the build. In `dev`, changing `src/` or `index.html`
runs it again. Use `immutable` only for folders where each file name has
a content hash, as in `assets/main-B9NGg959.js`. New contents need a new name.

Other generators need other values. Each row but Hugo and Zola was built from a
starter project, and its pages were opened with `wasmkeep dev`.

| Made with | Set in the framework | `dir` | `not-found` | `immutable` |
| --- | --- | --- | --- | --- |
| React, Vue, Svelte or Solid with Vite | Nothing | `dist` | `spa` | `assets/` |
| Angular, without server rendering | Nothing | `dist/NAME/browser` | `spa` | Leave out |
| SvelteKit, every page prerendered | `adapter-static` with `fallback: '404.html'`; `prerender = true` and `trailingSlash = 'always'` | `build` | `404` | `_app/immutable/` |
| SvelteKit, single-page app | `adapter-static` with `fallback: 'index.html'`; `ssr = false` | `build` | `spa` | `_app/immutable/` |
| Astro | Nothing | `dist` | `404` | `_astro/` |
| Next.js | `output: 'export'` and `trailingSlash: true` | `out` | `404` | `_next/static/` |
| Nuxt, with `nuxi generate` | Nothing | `.output/public` | `404` | Leave out |
| Hugo, Zola | Nothing | `public` | `404` | Leave out |

- **SvelteKit and Next.js need the trailing slash.** Without it they write `about.html`, and
  WasmKeep does not look for that at `https://example.com/about`.
  The link works, but a reload gets 404.
- **Next.js:** `cacheComponents` and `partialPrefetching` do not go with `output: 'export'`.
- **Nuxt** writes `_nuxt/builds/latest.json` anew at each build, so `_nuxt/` is not immutable.

These are files only. Pages that a framework renders on the server for each visit need its
own Node.js server. See [Use WasmKeep with your Node app](beside-node.md).

## 3. Pages

Put the guide in `guide/index.html`. A visit to `https://example.com/guide`
gets a 308 redirect to `https://example.com/guide/`, keeping any query.

For a custom error page, put `404.html` at the root of the site and set
`not-found = "404"` under `[assets]`. A missing page still answers 404.

For a single-page app, set `not-found = "spa"` instead. On a missing path,
a browser navigation gets the root `index.html`. A script request still gets 404.

## 4. Caching and headers

| Response | `Cache-Control` |
| --- | --- |
| Ordinary file (check each time) | `public, max-age=0, must-revalidate` |
| File under an `immutable` prefix (keep for a year) | `public, max-age=31536000, immutable` |
| Redirect to a trailing slash or single-page app fallback | `no-cache` |
| Missing file (404) on a site of files alone | `no-store` |

Files come with `Content-Type`, `Content-Length`, `X-Content-Type-Options: nosniff`,
`Accept-Ranges: bytes` and an `ETag`. A matching `If-None-Match` on an
ordinary GET gives 304. Each encoding has its own tag. With compressed
copies, the node sends `Vary: Accept-Encoding` and marks compressed replies
with `Content-Encoding: br` or `gzip`. The single-page fallback also varies
on `Sec-Fetch-Mode, Accept`. See [Static assets](../static-assets.md).

A site of files alone cannot set its own headers or redirects yet.
Use Caddy as a proxy. Replace both names and test the policy on your
pages. Add `Strict-Transport-Security` only once HTTPS works reliably.

```caddyfile
www.example.com {
	redir https://example.com{uri} 308
}

example.com {
	header Content-Security-Policy "default-src 'self'"
	header Strict-Transport-Security "max-age=31536000"
	reverse_proxy 127.0.0.1:8080
}
```

Or write a [front](../tutorials/first-app.md) and set `front-first = ["guide/"]`
under `[assets]`. Your code must send the page or redirect itself for
`https://example.com/guide/` and all paths below it, even when a file exists.

## 5. Add something live

Add the counter actor from [Your first hour](../tutorials/first-actor.md).
With `access = "open"`, anyone can POST to `/actor/counter/guide` to add
one and GET the same address to read the count.

## 6. Online

- Follow [One server](../deploy/single-node.md) with [a bucket](../deploy/single-node.md#5-start-with-a-bucket).
  Use `--app acme/site` and the same bucket and prefix as the deploy.
- Without a bucket, `wasmkeep serve --project .` serves files uncompressed like `dev`.
- Use Caddy above or [serve HTTPS yourself](../deploy/https.md).
- For [GitHub Actions](../deploy/from-github.md), package `wasmkeep.toml`
  and the built folder. Set `yes: 'true'` on the action for changed assets.
- To [go back one version](../cluster-deploying.md#deploying), run
  `wasmkeep deploy --bucket s3://my-bucket/wasmkeep --rollback`.

## 7. Limits

- Use Linux or macOS to scan files. Keep symlinks out of the folder.
- At most 20,000 files, 25 MiB each and 512 MiB in all.
- At most 1,024 bytes per path and 8 MiB for the index.
- The top-level names `actor` and `_wasmkeep` are reserved.
