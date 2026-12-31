// Class `booking`: one actor for each room and day, such as `booking/room-1:2027-03-12`.
// It handles one request at a time, so an hour that is free when it looks is still free when
// it writes. Hours are in UTC.
import { actors, alarms, defineActor, env, http, json, storage } from "@wasmkeep/sdk";

const [OPENS, CLOSES] = [9, 17]; // the last hour starts at 16
const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

/** `room-1:2027-03-12`, in its two parts. */
function self() {
  const [room, day] = actors.selfAddress().name.split(":");
  return { room, day, midnight: Date.parse(`${day}T00:00:00Z`) };
}

/** Everything that `work` writes, with the alarm it leads to, or nothing of it. Once this
 * returns, it is safe: a server that dies after the answer has lost nothing. */
function save(work: () => void): void {
  storage.exec("BEGIN");
  work();
  schedule();
  storage.execDurable("COMMIT");
}

/** An actor has one alarm: the next reminder, or the end of the data, a day after the day. */
function schedule(): void {
  const [{ next }] = storage.query("SELECT min(remind_at) AS next FROM bookings");
  alarms.set(next === null ? self().midnight + 2 * DAY_MS : Number(next));
}

function book(hour: number, key: string | undefined, input: { name?: unknown; email?: unknown }) {
  const name = typeof input?.name === "string" ? input.name.trim() : "";
  const email = typeof input?.email === "string" ? input.email.trim() : "";
  if (!name || name.length > 80) return json({ error: "give a name of 1 to 80 characters" }, 400);
  if (email.length > 200 || !/^[^\s@]+@[^\s@]+$/.test(email)) return json({ error: "give an email address" }, 400);
  if (key !== undefined && !/^[\w-]{16,64}$/.test(key)) return json({ error: "Idempotency-Key: 16 to 64 letters, digits, - or _" }, 400);
  const starts = self().midnight + hour * HOUR_MS;
  if (starts <= Date.now()) return json({ error: "this hour is over" }, 400);

  const [old] = storage.query("SELECT key, secret FROM bookings WHERE hour = ?", hour);
  if (old) {
    if (key === undefined || old.key !== key) return json({ error: "taken" }, 409);
    // The same request again, because its answer was lost: the same answer.
    storage.flush();
    return json({ hour, secret: old.secret }, 201);
  }
  const secret = crypto.randomUUID();
  const before = Number(env.get("REMIND_HOURS") ?? "24") * HOUR_MS;
  save(() =>
    storage.exec(
      "INSERT INTO bookings (hour, name, email, key, secret, remind_at, reminder_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
      hour, name, email, key ?? null, secret, Math.max(Date.now(), starts - before), crypto.randomUUID(),
    ),
  );
  return json({ hour, secret }, 201);
}

/** Tells the webhook of one booking. False: it did not say 2xx, so ask again later. */
function remind(booking: Record<string, unknown>): boolean {
  const { room, day } = self();
  const { reminder_id: id, hour, name, email } = booking;
  const url = env.get("WEBHOOK_URL");
  if (!url) {
    console.log(`no WEBHOOK_URL: the reminder for ${room} on ${day} at ${hour}:00 goes nowhere`);
    return true;
  }
  try {
    const answer = http.fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json", "idempotency-key": String(id) },
      body: JSON.stringify({ id, type: "reminder", room, day, hour, name, email }),
      timeoutMs: 5000,
      limit: 1000,
    });
    if (answer.status >= 200 && answer.status < 300) return true;
    console.error(`reminder ${id}: the webhook answered ${answer.status}`);
  } catch (e) {
    console.error(`reminder ${id}:`, e);
  }
  return false;
}

export default defineActor({
  init() {
    storage.exec(`CREATE TABLE IF NOT EXISTS bookings (
      hour INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL, key TEXT, secret TEXT NOT NULL,
      remind_at INTEGER, -- NULL: sent, or given up
      reminder_id TEXT NOT NULL, tries INTEGER NOT NULL DEFAULT 0)`);
    schedule();
  },

  fetch(req) {
    if (req.path === "/" && req.method === "GET") {
      const taken = storage.query("SELECT hour FROM bookings ORDER BY hour").map((row) => row.hour);
      return json({ opens: OPENS, closes: CLOSES, taken });
    }
    const hour = Number(req.path.slice(1));
    if (req.path === "/" || hour < OPENS || hour >= CLOSES) return json({ error: "no such hour" }, 404);
    if (req.method === "POST") {
      let input;
      try {
        input = req.json<{ name?: unknown; email?: unknown }>();
      } catch {
        return json({ error: "the body must be JSON" }, 400);
      }
      return book(hour, req.fields?.get("idempotency-key"), input);
    }
    if (req.method === "DELETE") {
      const secret = (req.fields?.get("authorization") ?? "").replace(/^Bearer /, "");
      let gone = 0;
      save(() => void (gone = storage.exec("DELETE FROM bookings WHERE hour = ? AND secret = ?", hour, secret)));
      return gone ? json({ cancelled: true }) : json({ error: "no such booking" }, 404);
    }
    return json({ error: "use GET, POST or DELETE" }, 405);
  },

  // At least once: a server that dies after the webhook answered, and before `save`, leaves the
  // reminder to be sent again, with the same id.
  alarm() {
    const now = Date.now();
    const { midnight } = self();
    if (now >= midnight + 2 * DAY_MS) return storage.deleteSelf();
    // One for each event: the next one is due at once, and requests get a turn in between.
    const [due] = storage.query("SELECT * FROM bookings WHERE remind_at <= ? ORDER BY remind_at LIMIT 1", now);
    if (!due) return schedule();
    const done = remind(due) || now >= midnight + Number(due.hour) * HOUR_MS;
    const wait = Math.min(2 ** Number(due.tries), 300) * 1000; // 1 s, 2 s, 4 s, up to 5 minutes
    save(() =>
      storage.exec("UPDATE bookings SET tries = tries + 1, remind_at = ? WHERE hour = ?", done ? null : Date.now() + wait, due.hour),
    );
  },
});
