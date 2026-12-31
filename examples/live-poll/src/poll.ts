// Class `poll`: one actor for each poll, with its votes and the open pages. The node holds the
// sockets, so a poll that nobody votes in uses no memory while the pages stay open.
import { actors, alarms, defineActor, json, sockets, storage } from "@wasmkeep/sdk";

const KEEP_MS = 30 * 24 * 3_600_000; // a closed poll can be read for 30 days, then it is gone

const text = (value: unknown, max: number) => (typeof value === "string" && value.trim().length <= max ? value.trim() : "");

/** The poll as everybody sees it, or undefined if there is none here. */
function results() {
  const [poll] = storage.query("SELECT question, closes_at FROM poll");
  if (!poll) return undefined;
  const options = storage.query(
    "SELECT text, (SELECT count(*) FROM votes WHERE option = options.id) AS votes FROM options ORDER BY id",
  );
  return { question: poll.question, options, closesAt: Number(poll.closes_at), closed: Date.now() >= Number(poll.closes_at) };
}

/** Nobody made a poll here: the actor that this request created goes again. */
function nothing() {
  storage.deleteSelf();
  return json({ error: "no such poll" }, 404);
}

function make(input: { question?: unknown; options?: unknown; seconds?: unknown }) {
  const question = text(input?.question, 200);
  const options = Array.isArray(input?.options) ? input.options.map((o) => text(o, 100)) : [];
  const seconds = Number(input?.seconds ?? 3600);
  const wrong =
    !question ? "ask a question of 1 to 200 characters"
    : options.length < 2 || options.length > 10 || options.includes("") ? "give 2 to 10 answers of 1 to 100 characters"
    : !Number.isInteger(seconds) || seconds < 1 || seconds > 604_800 ? "`seconds` is 1 to 604800, a week"
    : undefined;
  if (wrong) {
    storage.deleteSelf();
    return json({ error: wrong }, 400);
  }
  const closesAt = Date.now() + seconds * 1000;
  // All of it or nothing, with the alarm that closes the poll; safe before the answer.
  storage.exec("BEGIN");
  storage.exec("INSERT INTO poll (id, question, closes_at) VALUES (1, ?, ?)", question, closesAt);
  options.forEach((option, i) => storage.exec("INSERT INTO options (id, text) VALUES (?, ?)", i, option));
  alarms.set(closesAt);
  storage.execDurable("COMMIT");
  return json({ id: actors.selfAddress().name, closesAt }, 201);
}

function vote(voter: string, input: { option?: unknown }) {
  const now = results();
  if (!now) return nothing();
  const option = input?.option;
  if (typeof option !== "number" || now.options[option] === undefined) return json({ error: "no such answer" }, 400);
  const [old] = storage.query("SELECT option FROM votes WHERE voter = ?", voter);
  if (old) {
    // The same vote again, because its answer was lost, is no second vote.
    if (Number(old.option) !== option) return json({ error: "you have voted", yours: Number(old.option) }, 409);
    storage.flush();
    return json({ ...now, yours: option });
  }
  // The clock decides, not the alarm: an alarm can be late.
  if (now.closed) return json({ error: "this poll is closed" }, 410);
  storage.execDurable("INSERT INTO votes (voter, option) VALUES (?, ?)", voter, option);
  const after = results()!;
  sockets.broadcast(JSON.stringify(after));
  return json({ ...after, yours: option });
}

export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS poll (id INTEGER PRIMARY KEY, question TEXT NOT NULL, closes_at INTEGER NOT NULL)");
    storage.exec("CREATE TABLE IF NOT EXISTS options (id INTEGER PRIMARY KEY, text TEXT NOT NULL)");
    storage.exec("CREATE TABLE IF NOT EXISTS votes (voter TEXT PRIMARY KEY, option INTEGER NOT NULL) WITHOUT ROWID");
  },

  // Only the front calls: it read the voter from the cookie.
  fetch(req) {
    if (req.method === "GET") {
      const now = results();
      if (!now) return nothing();
      const [mine] = storage.query("SELECT option FROM votes WHERE voter = ?", req.path.slice(1));
      return json({ ...now, yours: mine ? Number(mine.option) : null });
    }
    let input;
    try {
      input = req.json<Record<string, unknown>>();
    } catch {
      if (!results()) storage.deleteSelf();
      return json({ error: "the body must be JSON" }, 400);
    }
    return req.path === "/" ? make(input) : vote(req.path.slice("/vote/".length), input);
  },

  websocket: {
    open(conn) {
      const now = results();
      if (!now) {
        storage.deleteSelf();
        return false;
      }
      sockets.send(conn, JSON.stringify(now));
    },
    message() {}, // the pages only listen
  },

  // It can run twice: everything here can too.
  alarm() {
    const now = results();
    if (!now) return;
    if (Date.now() >= now.closesAt + KEEP_MS) return storage.deleteSelf();
    if (now.closed) sockets.broadcast(JSON.stringify(now));
    alarms.set(now.closed ? now.closesAt + KEEP_MS : now.closesAt);
  },
});
