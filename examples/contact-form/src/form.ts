// Class `form`: one actor for each form, such as `form/contact`. It keeps the messages, and
// tells the owner's webhook of each one.
import { actors, alarms, defineActor, env, http, json, storage } from "@wasmkeep/sdk";

/** A full form refuses new messages, so that nobody fills the disk. */
const MAX_MESSAGES = 5000;
const GIVE_UP_AFTER_MS = 3 * 24 * 3_600_000;

/** Everything that `work` writes, with the alarm it leads to, or nothing of it. Once this
 * returns, it is safe: a server that dies after the answer has lost nothing. */
function save(work: () => void): void {
  storage.exec("BEGIN");
  work();
  // An actor has one alarm: the first webhook call that is due.
  const [{ next }] = storage.query("SELECT min(tell_at) AS next FROM messages");
  if (next === null) alarms.clear();
  else alarms.set(Number(next));
  storage.execDurable("COMMIT");
}

function receive(input: { name: string; email: string; message: string }) {
  const [name, email, message] = [input.name.trim(), input.email.trim(), input.message.trim()];
  if (!name || name.length > 100) return { status: 400, body: "Give a name of 1 to 100 characters.\n" };
  if (email.length > 200 || !/^[^\s@]+@[^\s@]+$/.test(email)) return { status: 400, body: "Give an email address.\n" };
  if (!message || message.length > 5000) return { status: 400, body: "Write a message of 1 to 5000 characters.\n" };
  const [{ n }] = storage.query("SELECT count(*) AS n FROM messages");
  if (Number(n) >= MAX_MESSAGES) return { status: 503, body: "This form is full. Try again later.\n" };
  const now = Date.now();
  save(() =>
    storage.exec("INSERT INTO messages (at, name, email, message, tell_at, tell_id) VALUES (?, ?, ?, ?, ?, ?)", now, name, email, message, now, crypto.randomUUID()),
  );
  return { status: 201 };
}

/** Slack reads `<...>` as its own: without this, a visitor's `<!channel>` calls everybody. */
const forSlack = (text: string) => text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

/** Tells the webhook of one message. False: it did not say 2xx, so ask again later. */
function tell(row: Record<string, unknown>): boolean {
  const { tell_id: id, name, email, message } = row;
  const url = env.get("WEBHOOK_URL");
  if (!url) {
    console.log(`no WEBHOOK_URL: nobody is told of message ${row.id}`);
    return true;
  }
  try {
    const answer = http.fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json", "idempotency-key": String(id) },
      // Slack shows `text`; the rest is for a program of your own.
      body: JSON.stringify({ id, form: actors.selfAddress().name, name, email, message, text: forSlack(`${name} (${email}) wrote:\n${message}`) }),
      timeoutMs: 5000,
      limit: 1000,
    });
    if (answer.status >= 200 && answer.status < 300) return true;
    console.error(`message ${row.id}: the webhook answered ${answer.status}`);
  } catch (e) {
    console.error(`message ${row.id}:`, e);
  }
  return false;
}

export default defineActor({
  init() {
    storage.exec(`CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL,
      name TEXT NOT NULL, email TEXT NOT NULL, message TEXT NOT NULL,
      tell_at INTEGER, -- NULL: told, or given up
      tell_id TEXT NOT NULL, tries INTEGER NOT NULL DEFAULT 0)`);
  },

  // Only the front calls: it checked the owner's token.
  fetch(req) {
    if (req.method === "POST") return receive(req.json());
    if (req.method === "GET") {
      const messages = storage.query("SELECT id, at, name, email, message FROM messages ORDER BY id DESC LIMIT 100");
      return json({ messages });
    }
    let gone = 0;
    save(() => void (gone = storage.exec("DELETE FROM messages WHERE id = ?", Number(req.path.slice(1)))));
    return gone ? json({ deleted: true }) : json({ error: "no such message" }, 404);
  },

  // At least once: a server that dies after the webhook answered, and before `save`, leaves the
  // message to be told again, with the same id.
  alarm() {
    // One for each event: the next one is due at once, and visitors get a turn in between.
    const [due] = storage.query("SELECT * FROM messages WHERE tell_at <= ? ORDER BY tell_at LIMIT 1", Date.now());
    if (!due) return save(() => {});
    const done = tell(due) || Date.now() > Number(due.at) + GIVE_UP_AFTER_MS;
    const wait = Math.min(2 ** Number(due.tries), 300) * 1000; // 1 s, 2 s, 4 s, up to 5 minutes
    save(() => storage.exec("UPDATE messages SET tries = tries + 1, tell_at = ? WHERE id = ?", done ? null : Date.now() + wait, due.id));
  },
});
