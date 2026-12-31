// The app on a real node, over HTTP. `npm test` needs the `wasmkeep` command, on PATH or in
// WASMKEEP_BIN (docs/build/testing.md).
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { test } from "node:test";
import { TestApp } from "@wasmkeep/sdk/test-kit";

const OWNER_TOKEN = "0123456789abcdef0123456789abcdef";
const send = (app, fields) => app.fetch("/f/contact", { method: "POST", body: new URLSearchParams(fields), redirect: "manual" });
const owner = (app, method = "GET", path = "", token = OWNER_TOKEN) =>
  app.fetch(`/messages/contact${path}`, { method, headers: { authorization: `Bearer ${token}` } });
const ann = { name: "Ann", email: "ann@example.com", message: "Hello & <b>welcome</b>, 100%\nÀ bientôt", website: "" };

test("a message arrives, the honeypot and strangers do not get in", async () => {
  await using app = await TestApp.start(".", { values: { OWNER_TOKEN } });
  const answer = await send(app, ann);
  assert.deepEqual([answer.status, answer.headers.get("location")], [303, "/thanks"]);
  // A program that fills in the hidden field is thanked, and nothing is kept.
  const robot = await send(app, { ...ann, website: "https://spam.example" });
  assert.deepEqual([robot.status, robot.headers.get("location")], [303, "/thanks"]);
  assert.equal((await send(app, { ...ann, email: "nobody" })).status, 400);

  for (const token of ["", "0123456789abcdef0123456789abcdee", OWNER_TOKEN + "0"]) {
    assert.equal((await owner(app, "GET", "", token)).status, 401);
    assert.equal((await owner(app, "DELETE", "/1", token)).status, 401);
  }
  const { messages } = await (await owner(app)).json();
  assert.deepEqual(messages.map(({ at, ...rest }) => rest), [{ id: 1, name: "Ann", email: "ann@example.com", message: ann.message }]);
  assert.equal((await owner(app, "DELETE", "/1")).status, 200);
  assert.deepEqual(await (await owner(app)).json(), { messages: [] });

  // Three were sent: two more, and this visitor has to wait.
  const more = [await send(app, ann), await send(app, ann), await send(app, ann)].map((a) => a.status);
  assert.deepEqual(more, [303, 303, 429]);
  assert.match(await (await app.fetch("/thanks")).text(), /<h1>Thank you<\/h1>/);
});

test("the webhook is told again until it takes the message, with the same id", async () => {
  const got = [];
  const hook = createServer(async (req, res) => {
    let body = "";
    for await (const part of req) body += part;
    got.push({ key: req.headers["idempotency-key"], ...JSON.parse(body) });
    res.writeHead(got.length === 1 ? 500 : 200).end();
  });
  await once(hook.listen(0, "127.0.0.1"), "listening");
  try {
    await using app = await TestApp.start(".", {
      values: { OWNER_TOKEN, WEBHOOK_URL: `http://127.0.0.1:${hook.address().port}/` },
      serve: ["--allow-outbound", "127.0.0.1"],
    });
    // The server dies when the message is saved: the alarm was saved with it.
    await app.nodeDies({ after: "save", actor: "form/contact" });
    await assert.rejects(send(app, ann));
    for (let i = 0; got.length < 2 && i < 300; i++) await new Promise((r) => setTimeout(r, 100));
    assert.deepEqual(got[0], got[1]);
    assert.equal(got[0].key, got[0].id);
    assert.deepEqual([got[0].form, got[0].email, got[0].message], ["contact", ann.email, ann.message]);
    assert.ok(got[0].text.startsWith("Ann (ann@example.com) wrote:\nHello &amp; &lt;b&gt;welcome"));
    await new Promise((r) => setTimeout(r, 3000));
    assert.equal(got.length, 2, "a message that was taken is not told again");
  } finally {
    hook.close();
  }
});
