// The front: it checks the room, the day and the hour, then asks the actor of that room and
// day. The page itself is a file (public/index.html), which the node serves.
import { actors, defineFront, json, unavailable } from "@wasmkeep/sdk/front";

const ROOMS = ["room-1", "room-2", "room-3"];
const DAYS_AHEAD = 90;
const DAY_MS = 86_400_000;

/** A real date, from today to DAYS_AHEAD days from now (UTC). Each name that gets past here can
 * become an actor with a database of its own, so nobody can make up others. */
function bookable(day: string): boolean {
  const at = Date.parse(`${day}T00:00:00Z`);
  if (Number.isNaN(at) || new Date(at).toISOString().slice(0, 10) !== day) return false;
  const today = Math.floor(Date.now() / DAY_MS) * DAY_MS;
  return at >= today && at <= today + DAYS_AHEAD * DAY_MS;
}

export default defineFront({
  fetch(req) {
    // /api/room-1/2027-03-12 is a day, /api/room-1/2027-03-12/14 an hour of it.
    const parts = /^\/api\/([a-z0-9-]+)\/(\d{4}-\d{2}-\d{2})(\/\d{1,2})?$/.exec(req.path);
    if (!parts) return json({ error: "not found" }, 404);
    const [, room, day, hour = "/"] = parts;
    if (!ROOMS.includes(room)) return json({ error: "no such room" }, 404);
    if (!bookable(day)) return json({ error: `choose a day in the next ${DAYS_AHEAD} days` }, 400);
    const body = req.bytes(2000);
    if (body === undefined) return json({ error: "too long" }, 413);
    const headers: Record<string, string> = {};
    for (const name of ["idempotency-key", "authorization"]) {
      const value = req.fields?.get(name);
      if (value) headers[name] = value;
    }
    try {
      const answer = actors.call(`booking/${room}:${day}`, { method: req.method, path: hour, headers, body });
      return { status: answer.status, headers: { "content-type": "application/json" }, body: answer.body };
    } catch (e) {
      console.error(`booking/${room}:${day}:`, e);
      return unavailable(e);
    }
  },
});
