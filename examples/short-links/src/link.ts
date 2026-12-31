// Class `link`: one actor for each short link, such as `link/spring-sale`, with its clicks of
// each day.
import { alarms, defineActor, json, storage } from "@wasmkeep/sdk";

/** The link, unless there is none here or it has ended. The clock decides, not the alarm: an
 * alarm can be late. */
function link() {
  const [row] = storage.query("SELECT url, ends_at FROM link");
  if (!row || (row.ends_at !== null && Date.now() >= Number(row.ends_at))) return undefined;
  return { url: String(row.url), endsAt: row.ends_at === null ? null : Number(row.ends_at) };
}

/** Nobody made this link: the actor that this request created goes again. */
function nothing() {
  storage.deleteSelf();
  return json({ error: "no such link" }, 404);
}

function make(input: { url?: unknown; seconds?: unknown }) {
  const { url, seconds } = input;
  const old = link();
  const wrong =
    // Only http and https: `javascript:` in a redirect or a page is an attack.
    typeof url !== "string" || url.length > 2000 || !/^https?:\/\/[a-z0-9.-]+(:\d{1,5})?([/?#][\x21-\x7e]*)?$/i.test(url) ? "`url` is an http or https address of at most 2000 characters"
    : seconds != null && !(Number.isInteger(seconds) && Number(seconds) >= 1 && Number(seconds) <= 315_360_000) ? "`seconds` is 1 to 315360000, ten years"
    : undefined;
  if (wrong) {
    if (!old) storage.deleteSelf();
    return json({ error: wrong }, 400);
  }
  if (old) {
    // The same link again, as after a lost answer: the link that is there.
    if (old.url !== url) return json({ error: "this short name is taken" }, 409);
    storage.flush();
    return json(old);
  }
  const endsAt = seconds == null ? null : Date.now() + Number(seconds) * 1000;
  // With the alarm that ends it, or nothing; safe before the answer. A link that has ended and
  // is not deleted yet makes room.
  storage.exec("BEGIN");
  storage.exec("DELETE FROM clicks");
  storage.exec("INSERT OR REPLACE INTO link (id, url, ends_at) VALUES (1, ?, ?)", String(url), endsAt);
  if (endsAt === null) alarms.clear();
  else alarms.set(endsAt);
  storage.execDurable("COMMIT");
  return json({ url, endsAt });
}

export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS link (id INTEGER PRIMARY KEY, url TEXT NOT NULL, ends_at INTEGER)");
    storage.exec("CREATE TABLE IF NOT EXISTS clicks (day TEXT PRIMARY KEY, n INTEGER NOT NULL)");
  },

  // Only the front calls: it checked the token.
  fetch(req) {
    if (req.method === "PUT") return make(req.json());
    const found = link();
    if (!found) return nothing();
    if (req.path === "/visit") {
      // A plain write: the visitor does not wait for it.
      if (req.method === "POST") {
        storage.exec("INSERT INTO clicks (day, n) VALUES (?, 1) ON CONFLICT (day) DO UPDATE SET n = n + 1", new Date().toISOString().slice(0, 10));
      }
      return { status: 200, headers: { location: found.url } };
    }
    if (req.method === "DELETE") {
      storage.deleteSelfDurable();
      return json({ deleted: true });
    }
    const days = storage.query("SELECT day, n AS clicks FROM clicks ORDER BY day DESC LIMIT 90");
    const [{ total }] = storage.query("SELECT coalesce(sum(n), 0) AS total FROM clicks");
    return json({ ...found, total, days });
  },

  // The end: the link, its clicks and its database are gone, and the name is free.
  alarm() {
    const found = link();
    if (!found) storage.deleteSelf();
    else if (found.endsAt !== null) alarms.set(found.endsAt);
  },
});
