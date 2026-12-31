// The app on a real node, over HTTP. `npm test` needs the `wasmkeep` command, on PATH or in
// WASMKEEP_BIN (docs/build/testing.md).
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { test } from "node:test";
import { TestApp } from "@wasmkeep/sdk/test-kit";

const day = (ahead) => new Date(Date.now() + ahead * 86_400_000).toISOString().slice(0, 10);
const book = (app, path, name, key) =>
  app.fetch(path, {
    method: "POST",
    headers: key ? { "idempotency-key": key } : {},
    body: JSON.stringify({ name, email: `${name}@example.com` }),
  });

/** A webhook that refuses the first call, and keeps what it was sent. */
async function webhook() {
  const got = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const part of req) body += part;
    got.push({ key: req.headers["idempotency-key"], ...JSON.parse(body) });
    res.writeHead(got.length === 1 ? 500 : 204).end();
  });
  await once(server.listen(0, "127.0.0.1"), "listening");
  return { got, url: `http://127.0.0.1:${server.address().port}/`, [Symbol.dispose]: () => server.close() };
}

test("two people ask for the same hour: one gets it, the other is told that it is taken", async () => {
  await using app = await TestApp.start(".");
  const at = `/api/room-1/${day(30)}/14`;
  const answers = await Promise.all(["ann", "bob"].map((name) => book(app, at, name)));
  assert.deepEqual(answers.map((a) => a.status).sort(), [201, 409]);
  assert.deepEqual(await answers.find((a) => a.status === 409).json(), { error: "taken" });
  assert.deepEqual((await (await app.fetch(`/api/room-1/${day(30)}`)).json()).taken, [14]);
  // The same hour of another room or day is another booking.
  assert.equal((await book(app, `/api/room-2/${day(30)}/14`, "bob")).status, 201);

  // Only who has the secret cancels, and the hour is free again.
  const { secret } = await answers.find((a) => a.status === 201).json();
  const cancel = (bearer) => app.fetch(at, { method: "DELETE", headers: { authorization: `Bearer ${bearer}` } });
  assert.equal((await cancel("guess")).status, 404);
  assert.equal((await cancel(secret)).status, 200);
  assert.equal((await book(app, at, "bob")).status, 201);

  for (const wrong of [`/api/room-9/${day(1)}/14`, `/api/room-1/${day(-1)}/14`, `/api/room-1/${day(91)}/14`, `/api/room-1/2027-02-31/14`, `/api/room-1/${day(1)}/8`, `/api/room-1/${day(1)}/17`]) {
    const { status } = await book(app, wrong, "ann");
    assert.ok(status === 400 || status === 404, `${wrong}: ${status}`);
  }
  assert.match(await (await app.fetch("/")).text(), /<h1>Book a room<\/h1>/);
});

test("the server dies when the booking is saved: the same request again gets the booking", async () => {
  await using app = await TestApp.start(".");
  const [at, key] = [`/api/room-1/${day(30)}/10`, "0123456789abcdef"];
  await app.nodeDies({ after: "save", actor: `booking/room-1:${day(30)}` });
  await assert.rejects(book(app, at, "ann", key));
  const again = await app.fetchUntilAnswered(at, { method: "POST", headers: { "idempotency-key": key }, body: '{"name":"ann","email":"ann@example.com"}' });
  assert.equal(again.status, 201);
  assert.equal((await book(app, at, "bob", "fedcba9876543210")).status, 409);
});

test("the reminder is sent again until the webhook takes it, with the same id", async () => {
  using hook = await webhook();
  // 100 days before the hour is now: the reminder is due at once.
  await using app = await TestApp.start(".", {
    values: { WEBHOOK_URL: hook.url, REMIND_HOURS: "2400" },
    serve: ["--allow-outbound", "127.0.0.1"],
  });
  assert.equal((await book(app, `/api/room-3/${day(3)}/9`, "ann")).status, 201);
  for (let i = 0; hook.got.length < 2 && i < 300; i++) await new Promise((r) => setTimeout(r, 100));
  const [first, second] = hook.got;
  assert.deepEqual(first, second);
  assert.equal(first.key, first.id);
  assert.deepEqual([first.room, first.day, first.hour, first.email], ["room-3", day(3), 9, "ann@example.com"]);
  await new Promise((r) => setTimeout(r, 3000));
  assert.equal(hook.got.length, 2, "a reminder that was taken is not sent again");
});
