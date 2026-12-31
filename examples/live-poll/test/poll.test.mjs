// The app on a real node, over HTTP and WebSocket. `npm test` needs the `wasmkeep` command, on
// PATH or in WASMKEEP_BIN (docs/build/testing.md).
import assert from "node:assert/strict";
import { once } from "node:events";
import { get } from "node:http";
import { test } from "node:test";
import { TestApp } from "@wasmkeep/sdk/test-kit";

const post = (app, path, body, cookie) =>
  app.fetch(`/api/polls${path}`, { method: "POST", headers: cookie ? { cookie } : {}, body: JSON.stringify(body) });
const make = async (app, seconds) => (await (await post(app, "", { question: "Tea or coffee?", options: ["Tea", "Coffee"], seconds })).json()).id;
/** A visitor opens the poll, and has a cookie from then on. */
const visit = async (app, id) => (await app.fetch(`/api/polls/${id}`)).headers.get("set-cookie").split(";")[0];

/** An open page: every message it gets, and a wait for one. */
function page(app, id) {
  const socket = new WebSocket(`${app.url.replace("http", "ws")}/api/polls/${id}/live`);
  const got = [];
  let look = () => {};
  socket.onmessage = (event) => { got.push(JSON.parse(event.data)); look(); };
  const until = (wanted) => new Promise((done, fail) => {
    const late = setTimeout(() => fail(new Error(`not in time; it got ${JSON.stringify(got)}`)), 20_000);
    look = () => { const found = got.find(wanted); if (found) { clearTimeout(late); done(found); } };
    look();
  });
  return { until, close: () => socket.close() };
}
const votes = (poll) => poll.options.map((option) => option.votes);

test("one vote for each visitor, and every open page sees it", async () => {
  await using app = await TestApp.start(".");
  const id = await make(app, 600);
  const pages = [page(app, id), page(app, id)];
  for (const p of pages) assert.deepEqual(votes(await p.until(() => true)), [0, 0]);

  const [ann, bob] = [await visit(app, id), await visit(app, id)];
  assert.notEqual(ann, bob);
  assert.equal((await post(app, `/${id}/vote`, { option: 1 })).status, 401, "no cookie, no vote");
  assert.equal((await post(app, `/${id}/vote`, { option: 1 }, ann)).status, 200);
  for (const p of pages) await p.until((poll) => votes(poll)[1] === 1);

  // Another answer is refused; the same one again, as after a lost answer, counts once.
  const second = await post(app, `/${id}/vote`, { option: 0 }, ann);
  assert.deepEqual([second.status, await second.json()], [409, { error: "you have voted", yours: 1 }]);
  assert.equal((await post(app, `/${id}/vote`, { option: 1 }, ann)).status, 200);
  assert.equal((await post(app, `/${id}/vote`, { option: 0 }, bob)).status, 200);
  for (const p of pages) await p.until((poll) => String(votes(poll)) === "1,1");
  const seen = await (await app.fetch(`/api/polls/${id}`, { headers: { cookie: ann } })).json();
  assert.deepEqual([votes(seen), seen.yours, seen.closed], [[1, 1], 1, false]);
  for (const p of pages) p.close();

  for (const option of [2, -1, 0.5, "0", null]) assert.equal((await post(app, `/${id}/vote`, { option }, await visit(app, id))).status, 400);
  assert.equal((await app.fetch("/api/polls/0123456789abcdef")).status, 404);
  assert.equal((await post(app, "", { question: "Tea?", options: ["Yes"] })).status, 400);
  // A visit to the poll's address gets the page. Not with `fetch`, which says that it is no visit.
  const [visited] = await once(get(`${app.url}/p/${id}`, { headers: { accept: "text/html" } }), "response");
  assert.match(visited.headers["content-type"], /^text\/html/);
  visited.resume();
});

test("the poll closes itself: the pages are told, and a late vote is refused", async () => {
  await using app = await TestApp.start(".");
  const id = await make(app, 3);
  const cookie = await visit(app, id);
  const open = page(app, id);
  assert.equal((await open.until(() => true)).closed, false);
  await open.until((poll) => poll.closed);
  open.close();
  assert.equal((await post(app, `/${id}/vote`, { option: 0 }, cookie)).status, 410);
});
