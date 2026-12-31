// The app on a real node, over HTTP. `npm test` needs the `wasmkeep` command, on PATH or in
// WASMKEEP_BIN (docs/build/testing.md).
import assert from "node:assert/strict";
import { test } from "node:test";
import { TestApp } from "@wasmkeep/sdk/test-kit";

const LINKS_TOKEN = "0123456789abcdef0123456789abcdef";
const start = () => TestApp.start(".", { values: { LINKS_TOKEN } });
const api = (app, path, method = "GET", body, token = LINKS_TOKEN) =>
  app.fetch(`/api/links${path}`, { method, headers: { authorization: `Bearer ${token}` }, body: body && JSON.stringify(body) });
const visit = (app, slug, method = "GET") => app.fetch(`/${slug}`, { method, redirect: "manual" });
const today = () => new Date().toISOString().slice(0, 10);

test("a link is made with the token, redirects, and counts its clicks", async () => {
  await using app = await start();
  const url = "https://example.com/sale?from=mail&x=1#top";
  for (const token of ["", "0123456789abcdef0123456789abcdee"]) {
    assert.equal((await api(app, "", "POST", { url, slug: "spring" }, token)).status, 401);
    assert.equal((await api(app, "/spring", "GET", undefined, token)).status, 401);
  }
  const made = await api(app, "", "POST", { url, slug: "spring" });
  assert.deepEqual([made.status, await made.json()], [201, { short: `${app.url}/spring`, slug: "spring", url, endsAt: null }]);
  const day = today();
  for (let i = 0; i < 3; i++) {
    const answer = await visit(app, "spring");
    assert.deepEqual([answer.status, answer.headers.get("location")], [302, url]);
  }
  assert.equal((await visit(app, "spring", "HEAD")).status, 302, "a look without a click");
  const stats = await (await api(app, "/spring")).json();
  assert.equal(stats.total, 3);
  if (day === today()) assert.deepEqual(stats.days, [{ day, clicks: 3 }]);

  // The same link again is the link that is there, with its clicks; another address is refused.
  assert.equal((await api(app, "", "POST", { url, slug: "spring" })).status, 201);
  assert.equal((await (await api(app, "/spring")).json()).total, 3);
  assert.equal((await api(app, "", "POST", { url: "https://example.org/", slug: "spring" })).status, 409);
  const { slug } = await (await api(app, "", "POST", { url })).json();
  assert.match(slug, /^[a-z2-9]{7}$/);

  assert.equal((await api(app, "/spring", "DELETE")).status, 200);
  assert.equal((await visit(app, "spring")).status, 404);
});

test("what is no web address is refused, and too many tries are", async () => {
  await using app = await start();
  for (const url of ["javascript:alert(1)", "https://", "//example.com", "https://a.example/\r\nset-cookie: a=1", 7]) {
    assert.equal((await api(app, "", "POST", { url, slug: "bad" })).status, 400, String(url));
  }
  assert.equal((await visit(app, "bad")).status, 404);
  for (const slug of ["api", "A b", "ab", "../x"]) assert.equal((await api(app, "", "POST", { url: "https://example.com", slug })).status, 400, slug);
  // Ten can come at once, then one every 2 seconds.
  let status, tries = 0;
  do {
    ({ status } = await api(app, "", "POST", { url: "https://example.com" }, "wrong"));
    assert.ok(status === 401 || status === 429, String(status));
  } while (status !== 429 && ++tries < 50);
  assert.equal(status, 429);
});

test("a link ends at its time, and its name is free again", async () => {
  await using app = await start();
  const url = "https://example.com/";
  assert.equal((await api(app, "", "POST", { url, slug: "flash", seconds: 2 })).status, 201);
  assert.equal((await visit(app, "flash")).status, 302);
  await new Promise((r) => setTimeout(r, 2500));
  assert.equal((await visit(app, "flash")).status, 404);
  assert.equal((await api(app, "", "POST", { url: "https://example.org/", slug: "flash" })).status, 201);
  assert.equal((await visit(app, "flash")).headers.get("location"), "https://example.org/");
  assert.equal((await (await api(app, "/flash")).json()).total, 1, "the clicks of the old link are gone");
});
